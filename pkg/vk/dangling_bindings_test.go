package vk

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/aibrix/neocloud-node/pkg/core"
)

func TestDeleteDanglingBindings(t *testing.T) {
	livePod := func(name string, uid types.UID) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name, UID: uid}}
	}
	tests := []struct {
		name       string
		apiPods    []runtime.Object
		getErr     error
		nodeName   string
		wantDelete bool
	}{
		{name: "pod gone", wantDelete: true},
		{name: "pod recreated with another UID", apiPods: []runtime.Object{livePod("work", "uid-new")}, wantDelete: true},
		{name: "pod still exists", apiPods: []runtime.Object{livePod("work", "uid-work")}},
		{name: "pod lookup fails", getErr: errors.New("apiserver unavailable")},
		{name: "binding of another node", nodeName: "node-b"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			store := core.NewMemoryBindingStore()
			adapter := core.NewFakeProvider("runpod")
			client := kubefake.NewSimpleClientset(tt.apiPods...)
			if tt.getErr != nil {
				client.PrependReactor("get", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, tt.getErr
				})
			}
			owner := tt.nodeName
			if owner == "" {
				owner = "node-a"
			}
			creator := newTestProviderWithConfig(t, Config{Store: store, Adapter: adapter, NodeName: owner})
			if err := creator.CreatePod(ctx, gpuPod("work", "uid-work")); err != nil {
				t.Fatalf("CreatePod() error = %v", err)
			}
			created, err := store.GetByWorkloadUID(ctx, "default", "uid-work")
			if err != nil {
				t.Fatalf("GetByWorkloadUID() error = %v", err)
			}

			provider := newTestProviderWithConfig(t, Config{Store: store, Adapter: adapter, NodeName: "node-a", PodClient: client.CoreV1()})
			provider.deleteDanglingBindings(ctx)

			_, err = store.GetByWorkloadUID(ctx, "default", "uid-work")
			remote, getErr := adapter.Get(ctx, created.RemoteID)
			if tt.wantDelete {
				if !errors.Is(err, core.ErrBindingNotFound) {
					t.Fatalf("binding lookup error = %v, want ErrBindingNotFound", err)
				}
				if getErr == nil && remote.Phase != core.RemoteDeleted {
					t.Fatalf("remote %s phase = %s, want deleted", created.RemoteID, remote.Phase)
				}
				return
			}
			if err != nil {
				t.Fatalf("binding lookup error = %v, want binding kept", err)
			}
			if getErr != nil || remote.Phase == core.RemoteDeleted {
				t.Fatalf("remote %s = %v, %v, want kept", created.RemoteID, remote.Phase, getErr)
			}
		})
	}
}

func TestDeleteDanglingBindingsKeepsBindingsWithoutNodeName(t *testing.T) {
	ctx := context.Background()
	store := core.NewMemoryBindingStore()
	if _, _, err := store.CreateOrGet(ctx, core.Binding{Namespace: "default", Name: "legacy", WorkloadUID: "uid-legacy", RemoteID: "remote-legacy"}); err != nil {
		t.Fatalf("CreateOrGet() error = %v", err)
	}
	provider := newTestProviderWithConfig(t, Config{Store: store, Adapter: core.NewFakeProvider("runpod"), NodeName: "node-a", PodClient: kubefake.NewSimpleClientset().CoreV1()})
	provider.deleteDanglingBindings(ctx)
	if _, err := store.GetByWorkloadUID(ctx, "default", "uid-legacy"); err != nil {
		t.Fatalf("legacy binding lookup error = %v, want kept", err)
	}
}

func TestDeleteDanglingBindingsAvoidsPerBindingPodGetsForLivePods(t *testing.T) {
	ctx := context.Background()
	store := core.NewMemoryBindingStore()
	adapter := core.NewFakeProvider("runpod")
	var livePods []runtime.Object
	creator := newTestProviderWithConfig(t, Config{Store: store, Adapter: adapter, NodeName: "node-a"})
	for i := 0; i < 10; i++ {
		name := fmt.Sprintf("work-%d", i)
		uid := fmt.Sprintf("uid-%d", i)
		pod := gpuPod(name, types.UID(uid))
		pod.Spec.NodeName = "node-a"
		if err := creator.CreatePod(ctx, pod); err != nil {
			t.Fatalf("CreatePod(%s) error = %v", name, err)
		}
		livePods = append(livePods, pod)
	}

	client := kubefake.NewSimpleClientset(livePods...)
	var listCount, getCount atomic.Int32
	client.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		listCount.Add(1)
		return false, nil, nil
	})
	client.PrependReactor("get", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		getCount.Add(1)
		return false, nil, nil
	})

	provider := newTestProviderWithConfig(t, Config{Store: store, Adapter: adapter, NodeName: "node-a", PodClient: client.CoreV1()})
	provider.deleteDanglingBindings(ctx)

	if listCount.Load() != 1 || getCount.Load() != 0 {
		t.Fatalf("listCount=%d getCount=%d, want 1 list and 0 gets for live pods", listCount.Load(), getCount.Load())
	}
}

type failingDeleteProvider struct {
	*core.FakeProvider
	fail atomic.Bool
	dels atomic.Int32
}

func (p *failingDeleteProvider) Delete(ctx context.Context, remoteID string) error {
	p.dels.Add(1)
	if p.fail.Load() {
		return errors.New("provider unavailable")
	}
	return p.FakeProvider.Delete(ctx, remoteID)
}

func TestDeleteDanglingBindingsBacksOffFailedDeletes(t *testing.T) {
	ctx := context.Background()
	store := core.NewMemoryBindingStore()
	adapter := &failingDeleteProvider{FakeProvider: core.NewFakeProvider("runpod")}
	creator := newTestProviderWithConfig(t, Config{Store: store, Adapter: adapter, NodeName: "node-a"})
	if err := creator.CreatePod(ctx, gpuPod("work", "uid-work")); err != nil {
		t.Fatalf("CreatePod() error = %v", err)
	}

	adapter.fail.Store(true)
	provider := newTestProviderWithConfig(t, Config{Store: store, Adapter: adapter, NodeName: "node-a", PodClient: kubefake.NewSimpleClientset().CoreV1()})
	now := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC)
	provider.now = func() time.Time { return now }

	// First failure: simulates a slow delete where failure returns at t0+20s.
	provider.deleteDanglingBindingsAt(ctx, now)
	if adapter.dels.Load() != 1 {
		t.Fatalf("dels after t0 = %d, want 1", adapter.dels.Load())
	}
	now = now.Add(10 * time.Second)
	provider.deleteDanglingBindingsAt(ctx, now)
	if adapter.dels.Load() != 1 {
		t.Fatalf("dels after t0+10s = %d, want 1 (backed off)", adapter.dels.Load())
	}
	now = now.Add(5 * time.Second) // t0+15s
	provider.deleteDanglingBindingsAt(ctx, now)
	if adapter.dels.Load() != 2 {
		t.Fatalf("dels after t0+15s = %d, want 2", adapter.dels.Load())
	}
	now = now.Add(25 * time.Second) // t0+40s (next is t0+15+30=t0+45s)
	provider.deleteDanglingBindingsAt(ctx, now)
	if adapter.dels.Load() != 2 {
		t.Fatalf("dels after t0+40s = %d, want 2 (backed off for 30s)", adapter.dels.Load())
	}

	adapter.fail.Store(false)
	now = now.Add(5 * time.Second) // t0+45s
	provider.deleteDanglingBindingsAt(ctx, now)
	if adapter.dels.Load() != 3 {
		t.Fatalf("dels after t0+45s = %d, want 3", adapter.dels.Load())
	}
	if _, err := store.GetByWorkloadUID(ctx, "default", "uid-work"); !errors.Is(err, core.ErrBindingNotFound) {
		t.Fatalf("binding lookup after recovery = %v, want ErrBindingNotFound", err)
	}
}

func TestDeleteDanglingBindingsListFailureFallsBackToGet(t *testing.T) {
	ctx := context.Background()
	store := core.NewMemoryBindingStore()
	adapter := core.NewFakeProvider("runpod")
	creator := newTestProviderWithConfig(t, Config{Store: store, Adapter: adapter, NodeName: "node-a"})
	if err := creator.CreatePod(ctx, gpuPod("work", "uid-work")); err != nil {
		t.Fatalf("CreatePod() error = %v", err)
	}

	client := kubefake.NewSimpleClientset()
	client.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("list forbidden")
	})
	provider := newTestProviderWithConfig(t, Config{Store: store, Adapter: adapter, NodeName: "node-a", PodClient: client.CoreV1()})
	provider.deleteDanglingBindings(ctx)

	if _, err := store.GetByWorkloadUID(ctx, "default", "uid-work"); !errors.Is(err, core.ErrBindingNotFound) {
		t.Fatalf("binding lookup after list fallback = %v, want ErrBindingNotFound", err)
	}
}

func TestRetryCreatePodDoesNotResurrectDanglingDeletedBinding(t *testing.T) {
	ctx := context.Background()
	store := core.NewMemoryBindingStore()
	adapter := core.NewFakeProvider("runpod")
	provider := newTestProviderWithConfig(t, Config{
		Store:             store,
		Adapter:           adapter,
		NodeName:          "node-a",
		PodClient:         kubefake.NewSimpleClientset().CoreV1(),
		CreateRetryWindow: 30 * time.Minute,
	})

	pod := gpuPod("retry-pod", "uid-retry")
	// Seed a pending binding and cached create retry, as after a capacity error.
	if _, _, err := store.CreateOrGet(ctx, core.Binding{
		Namespace:   pod.Namespace,
		Name:        pod.Name,
		WorkloadUID: string(pod.UID),
		NodeName:    "node-a",
		Phase:       core.BindingPending,
		Request:     core.WorkloadRequest{Image: "busybox:1.36", GPUCount: 1, Provider: "runpod"},
	}); err != nil {
		t.Fatalf("CreateOrGet() error = %v", err)
	}
	key := podKey(pod.Namespace, pod.Name)
	provider.mu.Lock()
	provider.pods[key] = pod.DeepCopy()
	provider.createRetries[key] = createRetry{attempts: 1, next: time.Now().Add(-time.Second)}
	provider.mu.Unlock()

	// Capture pod as retryCreates would before acquiring the per-UID lock.
	captured := provider.getCachedPod(key)
	// Dangling cleanup runs first and deletes the gone Pod's binding.
	provider.deleteDanglingBindings(ctx)
	// Now the paused retry resumes with its captured Pod copy.
	provider.retryCreatePod(ctx, key, captured)

	if _, err := store.GetByWorkloadUID(ctx, pod.Namespace, string(pod.UID)); !errors.Is(err, core.ErrBindingNotFound) {
		t.Fatalf("binding lookup = %v, want ErrBindingNotFound (retry must not resurrect deleted binding)", err)
	}
	remotes, err := adapter.ListRemoteResources(ctx)
	if err != nil {
		t.Fatalf("ListRemoteResources() error = %v", err)
	}
	if len(remotes) != 0 {
		t.Fatalf("remotes = %#v, want 0 (retry must not create remote for deleted pod)", remotes)
	}
}
