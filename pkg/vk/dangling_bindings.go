package vk

import (
	"context"
	"log"
	"time"

	"github.com/aibrix/neocloud-node/pkg/core"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
)

const (
	danglingRetryInitial = 15 * time.Second
	danglingRetryMax     = 5 * time.Minute
)

type danglingBackoff struct {
	delay       time.Duration
	nextAttempt time.Time
}

func (p *Provider) runDanglingCleanup(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.deleteDanglingBindings(ctx)
			p.sweepOrphanedEndpointSlices(ctx)
		}
	}
}

// deleteDanglingBindings deletes the remote resource of each binding created by
// this node whose Pod no longer exists, or now has another UID. Virtual Kubelet
// never calls DeletePod for a Pod that was force-deleted while the controller
// was down. A single node-scoped Pod list avoids per-binding apiserver GETs for
// live Pods, while each missing candidate is still confirmed with a GET before
// deletion. Failed remote deletes back off exponentially so they do not hammer
// the provider API every tick.
func (p *Provider) deleteDanglingBindings(ctx context.Context) {
	p.deleteDanglingBindingsAt(ctx, p.clock())
}

func (p *Provider) deleteDanglingBindingsAt(ctx context.Context, now time.Time) {
	if p.podClient == nil {
		return
	}
	bindings, err := p.store.List(ctx)
	if err != nil {
		log.Printf("neocloud-node dangling binding check: list bindings: %v", err)
		return
	}

	owned := make([]core.Binding, 0, len(bindings))
	ownedUIDs := make(map[string]struct{}, len(bindings))
	for _, binding := range bindings {
		if binding.NodeName != p.nodeName {
			continue
		}
		owned = append(owned, binding)
		ownedUIDs[binding.Namespace+"/"+binding.WorkloadUID] = struct{}{}
	}
	p.pruneDanglingBackoffs(ownedUIDs)
	if len(owned) == 0 {
		return
	}

	var liveUIDs map[string]types.UID
	selector := fields.OneTermEqualSelector("spec.nodeName", p.nodeName).String()
	if podList, err := p.podClient.Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{FieldSelector: selector}); err == nil {
		liveUIDs = make(map[string]types.UID, len(podList.Items))
		for i := range podList.Items {
			pod := &podList.Items[i]
			liveUIDs[podKey(pod.Namespace, pod.Name)] = pod.UID
		}
	} else {
		log.Printf("neocloud-node dangling binding check: list pods: %v", err)
	}

	for _, binding := range owned {
		if ctx.Err() != nil {
			return
		}
		uidKey := binding.Namespace + "/" + binding.WorkloadUID
		if liveUIDs != nil {
			if uid, ok := liveUIDs[podKey(binding.Namespace, binding.Name)]; ok && string(uid) == binding.WorkloadUID {
				p.clearDanglingBackoff(uidKey)
				continue
			}
		}
		if p.danglingDeleteDeferred(uidKey, now) {
			continue
		}
		pod, err := p.podClient.Pods(binding.Namespace).Get(ctx, binding.Name, metav1.GetOptions{})
		if err == nil && string(pod.UID) == binding.WorkloadUID {
			p.clearDanglingBackoff(uidKey)
			continue
		}
		if err != nil && !apierrors.IsNotFound(err) {
			log.Printf("neocloud-node dangling binding check: read pod %s/%s: %v", binding.Namespace, binding.Name, err)
			continue
		}
		log.Printf("neocloud-node deleting dangling binding %s/%s uid=%s remote=%s: its Pod is gone",
			binding.Namespace, binding.Name, binding.WorkloadUID, binding.RemoteID)
		p.deleteDanglingBinding(ctx, binding, uidKey)
	}
}

func (p *Provider) deleteDanglingBinding(ctx context.Context, binding core.Binding, uidKey string) {
	unlock := p.lockUID(binding.Namespace, binding.WorkloadUID)
	defer unlock()
	// Drop any cached Pod and pending create retry before deleting so a
	// concurrent retryCreates cannot recreate the binding after deletion.
	p.forgetPod(podKey(binding.Namespace, binding.Name), binding.WorkloadUID)
	p.deletePodEndpointSlicesLocked(ctx, binding.Namespace, binding.WorkloadUID)
	if err := p.lifecycle.EnsureDeleted(ctx, binding.Namespace, binding.WorkloadUID); err != nil {
		delay := p.recordDanglingBackoff(uidKey, p.clock())
		log.Printf("neocloud-node dangling binding %s/%s: %v (retrying after %s)", binding.Namespace, binding.Name, err, delay)
		return
	}
	p.clearDanglingBackoff(uidKey)
}

func (p *Provider) danglingDeleteDeferred(uidKey string, now time.Time) bool {
	p.mu.RLock()
	entry, ok := p.danglingBackoffs[uidKey]
	p.mu.RUnlock()
	return ok && now.Before(entry.nextAttempt)
}

func (p *Provider) recordDanglingBackoff(uidKey string, now time.Time) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.danglingBackoffs == nil {
		p.danglingBackoffs = make(map[string]danglingBackoff)
	}
	delay := danglingRetryInitial
	if prev, ok := p.danglingBackoffs[uidKey]; ok && prev.delay > 0 {
		delay = min(prev.delay*2, danglingRetryMax)
	}
	p.danglingBackoffs[uidKey] = danglingBackoff{delay: delay, nextAttempt: now.Add(delay)}
	return delay
}

func (p *Provider) clearDanglingBackoff(uidKey string) {
	p.mu.Lock()
	delete(p.danglingBackoffs, uidKey)
	p.mu.Unlock()
}

func (p *Provider) pruneDanglingBackoffs(ownedUIDs map[string]struct{}) {
	p.mu.Lock()
	for uidKey := range p.danglingBackoffs {
		if _, ok := ownedUIDs[uidKey]; !ok {
			delete(p.danglingBackoffs, uidKey)
		}
	}
	p.mu.Unlock()
}
