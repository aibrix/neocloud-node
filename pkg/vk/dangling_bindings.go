package vk

import (
	"context"
	"log"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// deleteDanglingBindings deletes the remote resource of each binding created by
// this node whose Pod no longer exists, or now has another UID. Virtual Kubelet
// never calls DeletePod for a Pod that was force-deleted while the controller
// was down. A failed Pod lookup keeps the binding.
func (p *Provider) deleteDanglingBindings(ctx context.Context) {
	if p.podClient == nil {
		return
	}
	bindings, err := p.store.List(ctx)
	if err != nil {
		log.Printf("neocloud-node dangling binding check: list bindings: %v", err)
		return
	}
	for _, binding := range bindings {
		if ctx.Err() != nil {
			return
		}
		if binding.NodeName != p.nodeName {
			continue
		}
		pod, err := p.podClient.Pods(binding.Namespace).Get(ctx, binding.Name, metav1.GetOptions{})
		if err == nil && string(pod.UID) == binding.WorkloadUID {
			continue
		}
		if err != nil && !apierrors.IsNotFound(err) {
			log.Printf("neocloud-node dangling binding check: read pod %s/%s: %v", binding.Namespace, binding.Name, err)
			continue
		}
		log.Printf("neocloud-node deleting dangling binding %s/%s uid=%s remote=%s: its Pod is gone",
			binding.Namespace, binding.Name, binding.WorkloadUID, binding.RemoteID)
		if err := p.lifecycle.EnsureDeleted(ctx, binding.Namespace, binding.WorkloadUID); err != nil {
			log.Printf("neocloud-node dangling binding %s/%s: %v", binding.Namespace, binding.Name, err)
			continue
		}
		// A create retry of the gone Pod would otherwise create the binding again.
		p.forgetPod(podKey(binding.Namespace, binding.Name), binding.WorkloadUID)
	}
}
