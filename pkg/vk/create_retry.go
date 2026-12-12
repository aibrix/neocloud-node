package vk

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
)

const (
	createRetryInitialDelay = 15 * time.Second
	createRetryMaxDelay     = 5 * time.Minute
)

// createRetry tracks a Pod whose create failed and is tried again, for
// example while the provider has no capacity. The lifecycle decides how long
// a create may be retried; this only paces the attempts.
type createRetry struct {
	attempts int
	next     time.Time
}

func (p *Provider) scheduleCreateRetry(key string, now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	retry := p.createRetries[key]
	delay := createRetryInitialDelay << min(retry.attempts, 5)
	retry.attempts++
	retry.next = now.Add(min(delay, createRetryMaxDelay))
	p.createRetries[key] = retry
}

func (p *Provider) hasCreateRetry(key string) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	_, ok := p.createRetries[key]
	return ok
}

// forgetPod drops the cached Pod and its create retry when they belong to
// the Pod with this UID.
func (p *Provider) forgetPod(key string, uid string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if cached, ok := p.pods[key]; ok && string(cached.UID) == uid {
		delete(p.pods, key)
		delete(p.createRetries, key)
	}
}

// retryCreates creates again the Pods whose retry is due.
func (p *Provider) retryCreates(ctx context.Context, now time.Time) {
	p.mu.RLock()
	var due []string
	for key, retry := range p.createRetries {
		if !now.Before(retry.next) {
			due = append(due, key)
		}
	}
	p.mu.RUnlock()

	for _, key := range due {
		if ctx.Err() != nil {
			return
		}
		pod := p.getCachedPod(key)
		if pod == nil || pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
			p.mu.Lock()
			delete(p.createRetries, key)
			p.mu.Unlock()
			continue
		}
		p.retryCreatePod(ctx, key, pod)
	}
}

func (p *Provider) retryCreatePod(ctx context.Context, key string, pod *corev1.Pod) {
	unlock := p.lockUID(pod.Namespace, string(pod.UID))
	defer unlock()
	current := p.getCachedPod(key)
	if current == nil || current.UID != pod.UID || !p.hasCreateRetry(key) ||
		current.Status.Phase == corev1.PodFailed || current.Status.Phase == corev1.PodSucceeded {
		return
	}
	_ = p.upsertPod(ctx, current, true)
}
