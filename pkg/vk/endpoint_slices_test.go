package vk

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	kubefake "k8s.io/client-go/kubernetes/fake"

	"github.com/aibrix/neocloud-node/pkg/core"
)

func TestEndpointSlicesMapRemappedPortsForSelectorlessService(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "default",
			Name:        "qwen-svc",
			UID:         types.UID("svc-uid-1"),
			Annotations: map[string]string{core.AnnotationPodSelector: "app=qwen"},
		},
		Spec: corev1.ServiceSpec{
			Ports: []corev1.ServicePort{
				{Name: "http", Port: 80, TargetPort: intstr.FromInt(8000), Protocol: corev1.ProtocolTCP},
				{Name: "metrics", Port: 9090, TargetPort: intstr.FromString("metrics"), Protocol: corev1.ProtocolTCP},
			},
		},
	}
	selectorSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "default",
			Name:        "ignored-selector-svc",
			UID:         types.UID("svc-uid-2"),
			Annotations: map[string]string{core.AnnotationPodSelector: "app=qwen"},
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": "qwen"},
			Ports:    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromInt(8000)}},
		},
	}
	foreignSlice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default",
			Name:      "other-node-slice",
			Labels: map[string]string{
				discoveryv1.LabelServiceName: "qwen-svc",
				discoveryv1.LabelManagedBy:   endpointSliceManagedByValue,
				endpointSliceNodeLabel:       "other-node",
				endpointSlicePodUIDLabel:     "uid-pod-1",
			},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
	}

	pod1 := gpuPod("qwen-1", "uid-pod-1")
	pod1.Labels = map[string]string{"app": "qwen"}
	pod1.Spec.Containers[0].Ports = []corev1.ContainerPort{
		{Name: "http", ContainerPort: 8000, Protocol: corev1.ProtocolTCP},
		{Name: "metrics", ContainerPort: 9000, Protocol: corev1.ProtocolTCP},
	}
	pod2 := gpuPod("qwen-2", "uid-pod-2")
	pod2.Labels = map[string]string{"app": "qwen"}
	pod2.Spec.Containers[0].Ports = []corev1.ContainerPort{
		{Name: "http", ContainerPort: 8000, Protocol: corev1.ProtocolTCP},
	}

	clientset := kubefake.NewSimpleClientset(svc, selectorSvc, foreignSlice, pod1, pod2)
	adapter := core.NewFakeProvider("runpod")
	provider := newTestProviderWithConfig(t, Config{
		Store:               core.NewMemoryBindingStore(),
		Adapter:             adapter,
		NodeName:            "node-a",
		PodClient:           clientset.CoreV1(),
		ServiceClient:       clientset.CoreV1(),
		EndpointSliceClient: clientset.DiscoveryV1(),
	})

	if err := provider.CreatePod(ctx, pod1); err != nil {
		t.Fatalf("CreatePod(pod1) error = %v", err)
	}
	if err := provider.CreatePod(ctx, pod2); err != nil {
		t.Fatalf("CreatePod(pod2) error = %v", err)
	}
	b1, _ := provider.lifecycle.SyncStatus(ctx, "default", "uid-pod-1")
	b2, _ := provider.lifecycle.SyncStatus(ctx, "default", "uid-pod-2")

	// Two pods receive different remapped public ports on different IPs.
	if err := adapter.SetEndpoints(b1.RemoteID, []core.Endpoint{
		{ContainerPort: 8000, Protocol: "TCP", Host: "203.0.113.10", Port: 41001},
		{ContainerPort: 9000, Protocol: "TCP", Host: "203.0.113.10", Port: 41002},
	}); err != nil {
		t.Fatal(err)
	}
	if err := adapter.SetEndpoints(b2.RemoteID, []core.Endpoint{
		{ContainerPort: 8000, Protocol: "TCP", Host: "203.0.113.20", Port: 52001},
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := provider.GetPodStatus(ctx, "default", "qwen-1"); err != nil {
		t.Fatalf("GetPodStatus(qwen-1) error = %v", err)
	}
	if _, err := provider.GetPodStatus(ctx, "default", "qwen-2"); err != nil {
		t.Fatalf("GetPodStatus(qwen-2) error = %v", err)
	}

	slices, err := clientset.DiscoveryV1().EndpointSlices("default").List(ctx, metav1.ListOptions{
		LabelSelector: discoveryv1.LabelServiceName + "=qwen-svc," + endpointSliceNodeLabel + "=node-a",
	})
	if err != nil {
		t.Fatalf("List EndpointSlices error = %v", err)
	}
	if len(slices.Items) != 2 {
		t.Fatalf("got %d slices, want 2: %#v", len(slices.Items), slices.Items)
	}

	// Verify selector-based Service was never touched.
	ignored, err := clientset.DiscoveryV1().EndpointSlices("default").List(ctx, metav1.ListOptions{
		LabelSelector: discoveryv1.LabelServiceName + "=ignored-selector-svc",
	})
	if err != nil {
		t.Fatalf("List ignored slices error = %v", err)
	}
	if len(ignored.Items) != 0 {
		t.Fatalf("selector-based service got %d slices, want 0", len(ignored.Items))
	}

	byUID := make(map[string]discoveryv1.EndpointSlice)
	for _, s := range slices.Items {
		byUID[s.Labels[endpointSlicePodUIDLabel]] = s
	}
	s1 := byUID["uid-pod-1"]
	if len(s1.Endpoints) != 1 || s1.Endpoints[0].Addresses[0] != "203.0.113.10" || !*s1.Endpoints[0].Conditions.Ready {
		t.Fatalf("pod1 endpoints = %#v, want ready 203.0.113.10", s1.Endpoints)
	}
	if len(s1.Ports) != 2 || *s1.Ports[0].Port != 41001 || *s1.Ports[1].Port != 41002 {
		t.Fatalf("pod1 ports = %#v, want 41001 and 41002", s1.Ports)
	}
	s2 := byUID["uid-pod-2"]
	if len(s2.Endpoints) != 1 || s2.Endpoints[0].Addresses[0] != "203.0.113.20" || len(s2.Ports) != 1 || *s2.Ports[0].Port != 52001 {
		t.Fatalf("pod2 slice = %#v, want 203.0.113.20:52001", s2)
	}

	// Stopping pod1 removes pod1's slice while leaving pod2's slice and foreignSlice intact.
	if err := adapter.SetStatus(b1.RemoteID, core.RemoteFailed, "Error", "exited"); err != nil {
		t.Fatal(err)
	}
	if _, err := provider.GetPodStatus(ctx, "default", "qwen-1"); err != nil {
		t.Fatal(err)
	}
	slicesAfterStop, err := clientset.DiscoveryV1().EndpointSlices("default").List(ctx, metav1.ListOptions{
		LabelSelector: discoveryv1.LabelServiceName + "=qwen-svc," + endpointSliceNodeLabel + "=node-a",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(slicesAfterStop.Items) != 1 || slicesAfterStop.Items[0].Labels[endpointSlicePodUIDLabel] != "uid-pod-2" {
		t.Fatalf("slices after pod1 stop = %#v, want only pod2", slicesAfterStop.Items)
	}
	if _, err := clientset.DiscoveryV1().EndpointSlices("default").Get(ctx, "other-node-slice", metav1.GetOptions{}); err != nil {
		t.Fatalf("foreign node slice should not be deleted: %v", err)
	}

	// Deleting pod2 removes pod2's slice as well.
	if err := provider.DeletePod(ctx, pod2); err != nil {
		t.Fatal(err)
	}
	slicesAfterDelete, err := clientset.DiscoveryV1().EndpointSlices("default").List(ctx, metav1.ListOptions{
		LabelSelector: discoveryv1.LabelServiceName + "=qwen-svc," + endpointSliceNodeLabel + "=node-a",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(slicesAfterDelete.Items) != 0 {
		t.Fatalf("slices after pod2 delete = %#v, want 0", slicesAfterDelete.Items)
	}
}

func TestEndpointSlicesEdgeCasesAndOrphanSweep(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	headlessSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "default",
			Name:        "headless-svc",
			UID:         types.UID("svc-headless"),
			Annotations: map[string]string{core.AnnotationPodSelector: "app=demo"},
		},
		Spec: corev1.ServiceSpec{
			ClusterIP: corev1.ClusterIPNone,
			Ports:     []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromInt(8000)}},
		},
	}
	notReadySvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "default",
			Name:        "notready-svc",
			UID:         types.UID("svc-notready"),
			Annotations: map[string]string{core.AnnotationPodSelector: "app=demo"},
		},
		Spec: corev1.ServiceSpec{
			PublishNotReadyAddresses: true,
			IPFamilies:               []corev1.IPFamily{corev1.IPv4Protocol},
			Ports:                    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromInt(8000)}},
		},
	}
	ipv6Svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "default",
			Name:        "family-svc",
			UID:         types.UID("svc-family"),
			Annotations: map[string]string{core.AnnotationPodSelector: "app=demo"},
		},
		Spec: corev1.ServiceSpec{
			Ports: []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromInt(8000)}},
		},
	}
	orphanedSlice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default",
			Name:      "neocloud-stale-000000000000",
			Labels: map[string]string{
				discoveryv1.LabelServiceName: "notready-svc",
				discoveryv1.LabelManagedBy:   endpointSliceManagedByValue,
				endpointSliceNodeLabel:       "node-a",
				endpointSlicePodUIDLabel:     "uid-gone",
			},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
	}

	pod := gpuPod("demo-1", "uid-demo-1")
	pod.Labels = map[string]string{"app": "demo"}
	pod.Spec.Containers[0].Ports = []corev1.ContainerPort{{ContainerPort: 8000, Protocol: corev1.ProtocolTCP}}

	clientset := kubefake.NewSimpleClientset(headlessSvc, notReadySvc, ipv6Svc, orphanedSlice, pod)
	adapter := core.NewFakeProvider("runpod")
	provider := newTestProviderWithConfig(t, Config{
		Store:               core.NewMemoryBindingStore(),
		Adapter:             adapter,
		NodeName:            "node-a",
		PodClient:           clientset.CoreV1(),
		ServiceClient:       clientset.CoreV1(),
		EndpointSliceClient: clientset.DiscoveryV1(),
	})

	if err := provider.CreatePod(ctx, pod); err != nil {
		t.Fatal(err)
	}
	binding, _ := provider.lifecycle.SyncStatus(ctx, "default", "uid-demo-1")
	// Dual-stack endpoints with IPv6 listed first; notReadySvc restricts to IPv4.
	if err := adapter.SetEndpoints(binding.RemoteID, []core.Endpoint{
		{ContainerPort: 8000, Protocol: "TCP", Host: "2001:db8::1", Port: 42000},
		{ContainerPort: 8000, Protocol: "TCP", Host: "203.0.113.5", Port: 42001},
	}); err != nil {
		t.Fatal(err)
	}
	binding, _ = provider.lifecycle.SyncStatus(ctx, "default", "uid-demo-1")

	// Mark Pod not-ready in cache and sync: PublishNotReadyAddresses -> Ready=true, Serving=false.
	notReadyPod := pod.DeepCopy()
	notReadyPod.Status.Phase = corev1.PodRunning
	notReadyPod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
	provider.mu.Lock()
	provider.pods[podKey(pod.Namespace, pod.Name)] = notReadyPod.DeepCopy()
	provider.mu.Unlock()
	// Pass a stale Ready=true snapshot to verify syncPodEndpointSlices uses current cached readiness.
	staleReadyPod := pod.DeepCopy()
	staleReadyPod.Status.Phase = corev1.PodRunning
	staleReadyPod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	provider.syncPodEndpointSlices(ctx, staleReadyPod, binding)

	headlessSlices, _ := clientset.DiscoveryV1().EndpointSlices("default").List(ctx, metav1.ListOptions{
		LabelSelector: discoveryv1.LabelServiceName + "=headless-svc",
	})
	if len(headlessSlices.Items) != 0 {
		t.Fatalf("headless service got %d slices, want 0", len(headlessSlices.Items))
	}

	nrSlices, _ := clientset.DiscoveryV1().EndpointSlices("default").List(ctx, metav1.ListOptions{
		LabelSelector: discoveryv1.LabelServiceName + "=notready-svc," + endpointSlicePodUIDLabel + "=uid-demo-1",
	})
	if len(nrSlices.Items) != 1 {
		t.Fatalf("notready-svc slices = %#v, want 1", nrSlices.Items)
	}
	ep := nrSlices.Items[0].Endpoints[0]
	if nrSlices.Items[0].AddressType != discoveryv1.AddressTypeIPv4 || ep.Addresses[0] != "203.0.113.5" {
		t.Fatalf("notready-svc slice = %s/%v, want IPv4 203.0.113.5", nrSlices.Items[0].AddressType, ep.Addresses)
	}
	if !*ep.Conditions.Ready || *ep.Conditions.Serving {
		t.Fatalf("conditions = ready:%v serving:%v, want ready:true serving:false", *ep.Conditions.Ready, *ep.Conditions.Serving)
	}

	// Switch family-svc endpoint from IPv6 to IPv4: slice must be replaced cleanly.
	binding.Endpoints = []core.Endpoint{{ContainerPort: 8000, Protocol: "TCP", Host: "203.0.113.9", Port: 43000}}
	provider.syncPodEndpointSlices(ctx, notReadyPod, binding)
	famSlices, _ := clientset.DiscoveryV1().EndpointSlices("default").List(ctx, metav1.ListOptions{
		LabelSelector: discoveryv1.LabelServiceName + "=family-svc",
	})
	if len(famSlices.Items) != 1 || famSlices.Items[0].AddressType != discoveryv1.AddressTypeIPv4 || famSlices.Items[0].Endpoints[0].Addresses[0] != "203.0.113.9" {
		t.Fatalf("family-svc after IPv6->IPv4 = %#v, want IPv4 203.0.113.9", famSlices.Items)
	}

	// Orphan sweep deletes stale slice for uid-gone while keeping active uid-demo-1.
	provider.sweepOrphanedEndpointSlices(ctx)
	if _, err := clientset.DiscoveryV1().EndpointSlices("default").Get(ctx, "neocloud-stale-000000000000", metav1.GetOptions{}); err == nil {
		t.Fatal("orphaned slice neocloud-stale-000000000000 was not deleted by sweep")
	}

	// Stale sync after DeletePod must not recreate EndpointSlices.
	if err := provider.DeletePod(ctx, pod); err != nil {
		t.Fatal(err)
	}
	provider.syncPodEndpointSlices(ctx, notReadyPod, binding)
	remaining, _ := clientset.DiscoveryV1().EndpointSlices("default").List(ctx, metav1.ListOptions{
		LabelSelector: endpointSlicePodUIDLabel + "=uid-demo-1",
	})
	if len(remaining.Items) != 0 {
		t.Fatalf("slices recreated after DeletePod = %#v, want 0", remaining.Items)
	}
}

type failingLookupStore struct {
	core.BindingStore
	err error
}

func (s failingLookupStore) GetByWorkloadUID(context.Context, string, string) (core.Binding, error) {
	return core.Binding{}, s.err
}

func TestEndpointSlicesRetryCreateNoDeadlockAndStoreErrorPreservesSlices(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "default",
			Name:        "retry-svc",
			UID:         types.UID("svc-retry"),
			Annotations: map[string]string{core.AnnotationPodSelector: "app=retry"},
		},
		Spec: corev1.ServiceSpec{
			Ports: []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromInt(8000)}},
		},
	}
	pod := gpuPod("retry-pod", "uid-retry-ep")
	pod.Labels = map[string]string{"app": "retry"}
	pod.Spec.Containers[0].Ports = []corev1.ContainerPort{{ContainerPort: 8000, Protocol: corev1.ProtocolTCP}}

	clientset := kubefake.NewSimpleClientset(svc, pod)
	store := core.NewMemoryBindingStore()
	adapter := core.NewFakeProvider("runpod")
	provider := newTestProviderWithConfig(t, Config{
		Store:               store,
		Adapter:             adapter,
		NodeName:            "node-a",
		PodClient:           clientset.CoreV1(),
		ServiceClient:       clientset.CoreV1(),
		EndpointSliceClient: clientset.DiscoveryV1(),
		CreateRetryWindow:   30 * time.Minute,
	})

	// Exercise retryCreatePod with EndpointSlice clients configured; must not deadlock.
	key := podKey(pod.Namespace, pod.Name)
	provider.mu.Lock()
	provider.pods[key] = pod.DeepCopy()
	provider.createRetries[key] = createRetry{attempts: 1, next: time.Now().Add(-time.Second)}
	provider.mu.Unlock()
	provider.retryCreatePod(ctx, key, pod)

	// Verify transient store errors do not delete serving EndpointSlices during sweep.
	stale := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default",
			Name:      "neocloud-transient-111111111111",
			Labels: map[string]string{
				discoveryv1.LabelServiceName: "retry-svc",
				discoveryv1.LabelManagedBy:   endpointSliceManagedByValue,
				endpointSliceNodeLabel:       "node-a",
				endpointSlicePodUIDLabel:     "uid-unknown",
			},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
	}
	if _, err := clientset.DiscoveryV1().EndpointSlices("default").Create(ctx, stale, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	errProvider := newTestProviderWithConfig(t, Config{
		Store:               failingLookupStore{BindingStore: store, err: errors.New("apiserver timeout")},
		Adapter:             adapter,
		NodeName:            "node-a",
		EndpointSliceClient: clientset.DiscoveryV1(),
	})
	errProvider.sweepOrphanedEndpointSlices(ctx)
	if _, err := clientset.DiscoveryV1().EndpointSlices("default").Get(ctx, stale.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("transient store error should preserve slice, got err = %v", err)
	}
}
