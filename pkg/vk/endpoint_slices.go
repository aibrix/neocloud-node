package vk

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/aibrix/neocloud-node/pkg/core"
)

const (
	endpointSliceManagedByValue = "neocloud-node.cloud.aibrix.ai"
	endpointSliceNodeLabel      = "cloud.aibrix.ai/node-name"
	endpointSlicePodUIDLabel    = "cloud.aibrix.ai/pod-uid"
)

// syncPodEndpointSlices reconciles controller-managed EndpointSlices for a
// remote Pod across all non-headless, selector-less Services in the Pod's
// namespace that opt in via cloud.aibrix.ai/pod-selector. Writing one slice
// per (Service, Pod) allows kube-proxy to route in-cluster Service traffic to
// provider-remapped public ports.
func (p *Provider) syncPodEndpointSlices(ctx context.Context, pod *corev1.Pod, binding core.Binding) {
	if p.serviceClient == nil || p.endpointSliceClient == nil || pod == nil || pod.UID == "" {
		return
	}
	unlock := p.lockUID(pod.Namespace, string(pod.UID))
	defer unlock()
	p.syncPodEndpointSlicesLocked(ctx, pod, binding)
}

func (p *Provider) syncPodEndpointSlicesLocked(ctx context.Context, pod *corev1.Pod, binding core.Binding) {
	if p.serviceClient == nil || p.endpointSliceClient == nil || pod == nil || pod.UID == "" {
		return
	}
	// Re-validate cache membership under the per-UID lock so an in-flight
	// status sync cannot recreate slices after DeletePod or dangling cleanup,
	// and always build slices from currentPod with the latest readiness probe
	// state so an older sync snapshot cannot overwrite a newer readiness transition.
	key := podKey(pod.Namespace, pod.Name)
	currentPod := p.getCachedPod(key)
	if currentPod == nil || currentPod.UID != pod.UID || currentPod.DeletionTimestamp != nil ||
		pod.DeletionTimestamp != nil || binding.Deleting || len(binding.Endpoints) == 0 ||
		currentPod.Status.Phase == corev1.PodFailed || currentPod.Status.Phase == corev1.PodSucceeded {
		p.deletePodEndpointSlicesLocked(ctx, pod.Namespace, string(pod.UID))
		return
	}
	pod = currentPod
	if pod.Status.Phase == corev1.PodRunning && p.readiness != nil {
		if ready, message, found := p.readiness.result(key, pod.UID); found {
			setPodReadiness(pod, ready, message)
		}
	}

	serviceList, err := p.serviceClient.Services(pod.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		p.recordPodEvent(pod, corev1.EventTypeWarning, "EndpointSliceSyncFailed", fmt.Sprintf("list services: %v", err))
		return
	}

	desired := make(map[string]*discoveryv1.EndpointSlice)
	for i := range serviceList.Items {
		svc := &serviceList.Items[i]
		// Never interfere with selector-based Services managed by Kubernetes,
		// and skip headless Services because kube-proxy does not perform port
		// translation for them.
		if len(svc.Spec.Selector) > 0 || svc.Spec.ClusterIP == corev1.ClusterIPNone {
			continue
		}
		rawSelector := strings.TrimSpace(svc.Annotations[core.AnnotationPodSelector])
		if rawSelector == "" {
			continue
		}
		selector, err := labels.Parse(rawSelector)
		if err != nil || !selector.Matches(labels.Set(pod.Labels)) {
			continue
		}
		slice := buildPodEndpointSlice(p.nodeName, svc, pod, binding.Endpoints)
		if slice == nil {
			continue
		}
		desired[slice.Name] = slice
	}

	existingList, err := p.endpointSliceClient.EndpointSlices(pod.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: podSliceLabelSelector(p.nodeName, string(pod.UID)),
	})
	if err != nil {
		p.recordPodEvent(pod, corev1.EventTypeWarning, "EndpointSliceSyncFailed", fmt.Sprintf("list endpointslices: %v", err))
		return
	}
	existing := make(map[string]*discoveryv1.EndpointSlice, len(existingList.Items))
	for i := range existingList.Items {
		item := &existingList.Items[i]
		existing[item.Name] = item
	}

	for name, want := range desired {
		current, ok := existing[name]
		if !ok {
			if _, err := p.endpointSliceClient.EndpointSlices(pod.Namespace).Create(ctx, want, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
				p.recordPodEvent(pod, corev1.EventTypeWarning, "EndpointSliceSyncFailed", fmt.Sprintf("create endpointslice %s: %v", name, err))
			}
			continue
		}
		if endpointSliceEqual(current, want) {
			continue
		}
		// AddressType is immutable on EndpointSlice; replace on family change.
		if current.AddressType != want.AddressType {
			if err := p.endpointSliceClient.EndpointSlices(pod.Namespace).Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				p.recordPodEvent(pod, corev1.EventTypeWarning, "EndpointSliceSyncFailed", fmt.Sprintf("replace endpointslice %s: %v", name, err))
				continue
			}
			if _, err := p.endpointSliceClient.EndpointSlices(pod.Namespace).Create(ctx, want, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
				p.recordPodEvent(pod, corev1.EventTypeWarning, "EndpointSliceSyncFailed", fmt.Sprintf("recreate endpointslice %s: %v", name, err))
			}
			continue
		}
		updated := current.DeepCopy()
		updated.Labels = want.Labels
		updated.OwnerReferences = want.OwnerReferences
		updated.Endpoints = want.Endpoints
		updated.Ports = want.Ports
		if _, err := p.endpointSliceClient.EndpointSlices(pod.Namespace).Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
			p.recordPodEvent(pod, corev1.EventTypeWarning, "EndpointSliceSyncFailed", fmt.Sprintf("update endpointslice %s: %v", name, err))
		}
	}

	for name := range existing {
		if _, keep := desired[name]; keep {
			continue
		}
		if err := p.endpointSliceClient.EndpointSlices(pod.Namespace).Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			p.recordPodEvent(pod, corev1.EventTypeWarning, "EndpointSliceSyncFailed", fmt.Sprintf("delete endpointslice %s: %v", name, err))
		}
	}
}

func (p *Provider) deletePodEndpointSlices(ctx context.Context, namespace string, uid string) {
	if p.endpointSliceClient == nil || namespace == "" || uid == "" {
		return
	}
	unlock := p.lockUID(namespace, uid)
	defer unlock()
	p.deletePodEndpointSlicesLocked(ctx, namespace, uid)
}

func (p *Provider) deletePodEndpointSlicesLocked(ctx context.Context, namespace string, uid string) {
	if p.endpointSliceClient == nil || namespace == "" || uid == "" {
		return
	}
	existingList, err := p.endpointSliceClient.EndpointSlices(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: podSliceLabelSelector(p.nodeName, uid),
	})
	if err != nil {
		return
	}
	for i := range existingList.Items {
		_ = p.endpointSliceClient.EndpointSlices(namespace).Delete(ctx, existingList.Items[i].Name, metav1.DeleteOptions{})
	}
}

// syncPodEndpointSlicesFromStore reconciles EndpointSlices after a readiness
// probe transition without waiting for or depending on a remote provider poll.
func (p *Provider) syncPodEndpointSlicesFromStore(pod *corev1.Pod) {
	if p.serviceClient == nil || p.endpointSliceClient == nil || pod == nil || pod.UID == "" {
		return
	}
	baseCtx := p.syncCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	ctx, cancel := context.WithTimeout(baseCtx, 10*time.Second)
	defer cancel()
	binding, err := p.store.GetByWorkloadUID(ctx, pod.Namespace, string(pod.UID))
	if err != nil {
		return
	}
	p.syncPodEndpointSlices(ctx, pod, binding)
}

// sweepOrphanedEndpointSlices removes controller-managed EndpointSlices owned
// by this node whose Pod is no longer active (for example after a transient
// API error during DeletePod or dangling cleanup).
func (p *Provider) sweepOrphanedEndpointSlices(ctx context.Context) {
	if p.endpointSliceClient == nil {
		return
	}
	selector := labels.Set{
		discoveryv1.LabelManagedBy: endpointSliceManagedByValue,
		endpointSliceNodeLabel:     p.nodeName,
	}.AsSelector().String()
	slices, err := p.endpointSliceClient.EndpointSlices(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
		LabelSelector: selector,
	})
	if err != nil {
		return
	}
	if len(slices.Items) == 0 {
		return
	}

	activeUIDs := make(map[string]struct{})
	p.mu.RLock()
	for _, pod := range p.pods {
		if pod != nil && pod.UID != "" && pod.DeletionTimestamp == nil &&
			pod.Status.Phase != corev1.PodFailed && pod.Status.Phase != corev1.PodSucceeded {
			activeUIDs[pod.Namespace+"/"+string(pod.UID)] = struct{}{}
		}
	}
	p.mu.RUnlock()

	for i := range slices.Items {
		if ctx.Err() != nil {
			return
		}
		slice := &slices.Items[i]
		uid := slice.Labels[endpointSlicePodUIDLabel]
		if uid == "" {
			continue
		}
		if _, active := activeUIDs[slice.Namespace+"/"+uid]; active {
			continue
		}
		unlock := p.lockUID(slice.Namespace, uid)
		keep := p.hasActivePodUID(slice.Namespace, uid)
		if !keep {
			binding, err := p.store.GetByWorkloadUID(ctx, slice.Namespace, uid)
			if err != nil {
				// Only confirmed not-found authorizes deletion; transient store
				// errors preserve serving slices.
				keep = !errors.Is(err, core.ErrBindingNotFound)
			} else {
				keep = binding.NodeName == p.nodeName && !binding.Deleting &&
					binding.Phase != core.BindingFailed && binding.Phase != core.BindingSucceeded && binding.Phase != core.BindingDeleted
			}
		}
		if !keep {
			_ = p.endpointSliceClient.EndpointSlices(slice.Namespace).Delete(ctx, slice.Name, metav1.DeleteOptions{})
		}
		unlock()
	}
}

func (p *Provider) hasActivePodUID(namespace, uid string) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	for _, pod := range p.pods {
		if pod != nil && pod.Namespace == namespace && string(pod.UID) == uid &&
			pod.DeletionTimestamp == nil && pod.Status.Phase != corev1.PodFailed && pod.Status.Phase != corev1.PodSucceeded {
			return true
		}
	}
	return false
}

func podSliceLabelSelector(nodeName, uid string) string {
	return labels.Set{
		discoveryv1.LabelManagedBy: endpointSliceManagedByValue,
		endpointSliceNodeLabel:     nodeName,
		endpointSlicePodUIDLabel:   uid,
	}.AsSelector().String()
}

func endpointSliceName(serviceName, podUID string) string {
	sum := sha256.Sum256([]byte(serviceName + "/" + podUID))
	suffix := "-" + hex.EncodeToString(sum[:6])
	prefix := "neocloud-" + strings.ToLower(serviceName)
	maxPrefix := 63 - len(suffix)
	if len(prefix) > maxPrefix {
		prefix = strings.TrimRight(prefix[:maxPrefix], "-.")
	}
	return prefix + suffix
}

func buildPodEndpointSlice(nodeName string, svc *corev1.Service, pod *corev1.Pod, endpoints []core.Endpoint) *discoveryv1.EndpointSlice {
	if len(svc.Spec.Ports) == 0 || len(endpoints) == 0 {
		return nil
	}
	allowedFamilies := allowedIPFamilies(svc)
	var hostIP string
	var addressType discoveryv1.AddressType
	ports := make([]discoveryv1.EndpointPort, 0, len(svc.Spec.Ports))

	for _, svcPort := range svc.Spec.Ports {
		targetPort, ok := resolveServiceTargetPort(svcPort, pod)
		if !ok {
			continue
		}
		proto := svcPort.Protocol
		if proto == "" {
			proto = corev1.ProtocolTCP
		}
		matched, found := findMatchingEndpoint(endpoints, targetPort, string(proto), hostIP, allowedFamilies)
		if !found {
			continue
		}
		parsedIP := net.ParseIP(matched.Host)
		if parsedIP == nil {
			continue
		}
		if hostIP == "" {
			hostIP = parsedIP.String()
			if parsedIP.To4() != nil {
				addressType = discoveryv1.AddressTypeIPv4
			} else {
				addressType = discoveryv1.AddressTypeIPv6
			}
		}
		portName := svcPort.Name
		publishedPort := int32(matched.Port)
		protocol := proto
		ports = append(ports, discoveryv1.EndpointPort{
			Name:     &portName,
			Protocol: &protocol,
			Port:     &publishedPort,
		})
	}
	if hostIP == "" || len(ports) == 0 {
		return nil
	}

	serving := podReady(pod.Status.Conditions) == corev1.ConditionTrue
	ready := serving || svc.Spec.PublishNotReadyAddresses
	terminating := pod.DeletionTimestamp != nil
	sliceLabels := map[string]string{
		discoveryv1.LabelServiceName: svc.Name,
		discoveryv1.LabelManagedBy:   endpointSliceManagedByValue,
		endpointSliceNodeLabel:       nodeName,
		endpointSlicePodUIDLabel:     string(pod.UID),
	}
	var ownerRefs []metav1.OwnerReference
	if svc.UID != "" {
		ownerRefs = []metav1.OwnerReference{{
			APIVersion: "v1",
			Kind:       "Service",
			Name:       svc.Name,
			UID:        svc.UID,
		}}
	}
	return &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:            endpointSliceName(svc.Name, string(pod.UID)),
			Namespace:       pod.Namespace,
			Labels:          sliceLabels,
			OwnerReferences: ownerRefs,
		},
		AddressType: addressType,
		Endpoints: []discoveryv1.Endpoint{{
			Addresses: []string{hostIP},
			Conditions: discoveryv1.EndpointConditions{
				Ready:       &ready,
				Serving:     &serving,
				Terminating: &terminating,
			},
			TargetRef: &corev1.ObjectReference{
				Kind:      "Pod",
				Namespace: pod.Namespace,
				Name:      pod.Name,
				UID:       pod.UID,
			},
		}},
		Ports: ports,
	}
}

func allowedIPFamilies(svc *corev1.Service) map[corev1.IPFamily]bool {
	if len(svc.Spec.IPFamilies) == 0 {
		return nil
	}
	out := make(map[corev1.IPFamily]bool, len(svc.Spec.IPFamilies))
	for _, family := range svc.Spec.IPFamilies {
		out[family] = true
	}
	return out
}

func ipFamilyOf(ip net.IP) corev1.IPFamily {
	if ip.To4() != nil {
		return corev1.IPv4Protocol
	}
	return corev1.IPv6Protocol
}

func resolveServiceTargetPort(svcPort corev1.ServicePort, pod *corev1.Pod) (int, bool) {
	switch svcPort.TargetPort.Type {
	case intstr.Int:
		if svcPort.TargetPort.IntVal > 0 {
			return int(svcPort.TargetPort.IntVal), true
		}
		if svcPort.Port > 0 {
			return int(svcPort.Port), true
		}
		return 0, false
	case intstr.String:
		name := svcPort.TargetPort.StrVal
		if name == "" {
			if svcPort.Port > 0 {
				return int(svcPort.Port), true
			}
			return 0, false
		}
		for _, container := range pod.Spec.Containers {
			for _, port := range container.Ports {
				if port.Name == name && port.ContainerPort > 0 {
					return int(port.ContainerPort), true
				}
			}
		}
		return 0, false
	default:
		if svcPort.Port > 0 {
			return int(svcPort.Port), true
		}
		return 0, false
	}
}

func findMatchingEndpoint(endpoints []core.Endpoint, containerPort int, protocol string, preferredIP string, allowedFamilies map[corev1.IPFamily]bool) (core.Endpoint, bool) {
	var fallback *core.Endpoint
	for i := range endpoints {
		ep := endpoints[i]
		if ep.ContainerPort != containerPort || ep.Port <= 0 {
			continue
		}
		epProto := ep.Protocol
		if epProto == "" {
			epProto = string(corev1.ProtocolTCP)
		}
		if !strings.EqualFold(epProto, protocol) {
			continue
		}
		parsed := net.ParseIP(ep.Host)
		if parsed == nil {
			continue
		}
		if len(allowedFamilies) > 0 && !allowedFamilies[ipFamilyOf(parsed)] {
			continue
		}
		if preferredIP != "" && parsed.String() == preferredIP {
			return ep, true
		}
		if fallback == nil {
			epCopy := ep
			fallback = &epCopy
		}
	}
	if fallback != nil && preferredIP == "" {
		return *fallback, true
	}
	return core.Endpoint{}, false
}

func endpointSliceEqual(a, b *discoveryv1.EndpointSlice) bool {
	return a.AddressType == b.AddressType &&
		reflect.DeepEqual(a.Labels, b.Labels) &&
		reflect.DeepEqual(a.OwnerReferences, b.OwnerReferences) &&
		reflect.DeepEqual(a.Endpoints, b.Endpoints) &&
		reflect.DeepEqual(a.Ports, b.Ports)
}
