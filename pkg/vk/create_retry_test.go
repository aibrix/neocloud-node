package vk

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/record"

	"github.com/aibrix/neocloud-node/pkg/core"
)

type flakyAdapter struct {
	*core.FakeProvider
	failures int
	class    core.ErrorClass
}

func (a *flakyAdapter) Create(ctx context.Context, key string, request core.WorkloadRequest) (core.RemoteResource, error) {
	if a.failures > 0 {
		a.failures--
		class := a.class
		if class == "" {
			class = core.ErrorClassCapacity
		}
		return core.RemoteResource{}, &core.ProviderError{Provider: "runpod", Operation: "create", Class: class, Message: "create failed"}
	}
	return a.FakeProvider.Create(ctx, key, request)
}

func TestCreatePodWaitsPendingForCapacity(t *testing.T) {
	ctx := context.Background()
	adapter := &flakyAdapter{FakeProvider: core.NewFakeProvider("runpod"), failures: 2}
	provider := newTestProviderWithConfig(t, Config{Adapter: adapter, EventRecorder: record.NewFakeRecorder(20), CreateRetryWindow: 30 * time.Minute})
	pod := gpuPod("wait", "uid-wait")
	// Virtual Kubelet fails a Never Pod whose CreatePod returns an error.
	pod.Spec.RestartPolicy = corev1.RestartPolicyNever

	if err := provider.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod() error = %v, want nil while waiting for capacity", err)
	}
	assertWaiting := func(when string) {
		t.Helper()
		cached, err := provider.GetPod(ctx, "default", "wait")
		if err != nil {
			t.Fatal(err)
		}
		waiting := cached.Status.ContainerStatuses[0].State.Waiting
		if cached.Status.Phase != corev1.PodPending || waiting == nil || waiting.Reason != string(core.ErrorClassCapacity) {
			t.Fatalf("%s: phase=%s waiting=%#v, want Pending waiting for Capacity", when, cached.Status.Phase, waiting)
		}
	}
	assertWaiting("after the first attempt")

	now := time.Now()
	provider.retryCreates(ctx, now)
	if adapter.failures != 1 {
		t.Fatalf("failures left = %d, want no retry before the backoff", adapter.failures)
	}
	provider.retryCreates(ctx, now.Add(time.Minute))
	assertWaiting("after the second attempt")
	provider.retryCreates(ctx, now.Add(time.Hour))

	cached, err := provider.GetPod(ctx, "default", "wait")
	if err != nil || cached.Status.Phase != corev1.PodRunning || adapter.CreateCount() != 1 {
		t.Fatalf("phase=%v creates=%d err=%v, want Running after one create", cached.Status.Phase, adapter.CreateCount(), err)
	}
	if len(provider.createRetries) != 0 {
		t.Fatalf("pending retries = %d, want none after success", len(provider.createRetries))
	}
}

func TestDeletePodStopsCreateRetries(t *testing.T) {
	ctx := context.Background()
	adapter := &flakyAdapter{FakeProvider: core.NewFakeProvider("runpod"), failures: 100}
	provider := newTestProviderWithConfig(t, Config{Adapter: adapter, CreateRetryWindow: 30 * time.Minute})
	pod := gpuPod("wait-delete", "uid-wait-delete")
	if err := provider.CreatePod(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if err := provider.DeletePod(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if len(provider.createRetries) != 0 {
		t.Fatalf("pending retries = %d, want none after delete", len(provider.createRetries))
	}
}

func TestCreateRetriesStopWhenTheErrorCannotWait(t *testing.T) {
	ctx := context.Background()
	adapter := &flakyAdapter{FakeProvider: core.NewFakeProvider("runpod"), failures: 100}
	provider := newTestProviderWithConfig(t, Config{Adapter: adapter, CreateRetryWindow: 30 * time.Minute})
	pod := gpuPod("wait-auth", "uid-wait-auth")
	if err := provider.CreatePod(ctx, pod); err != nil || len(provider.createRetries) != 1 {
		t.Fatalf("CreatePod() err=%v retries=%d, want a scheduled retry", err, len(provider.createRetries))
	}

	adapter.class = core.ErrorClassAuth
	provider.retryCreates(ctx, time.Now().Add(time.Hour))
	cached, err := provider.GetPod(ctx, "default", "wait-auth")
	if err != nil || cached.Status.Phase != corev1.PodFailed || len(provider.createRetries) != 0 {
		t.Fatalf("phase=%v retries=%d err=%v, want Failed without retries", cached.Status.Phase, len(provider.createRetries), err)
	}
}

// flakyStore fails CreateOrGet while failing is set.
type flakyStore struct {
	core.BindingStore
	failing bool
}

func (s *flakyStore) CreateOrGet(ctx context.Context, binding core.Binding) (core.Binding, bool, error) {
	if s.failing {
		return core.Binding{}, false, errors.New("apiserver unavailable")
	}
	return s.BindingStore.CreateOrGet(ctx, binding)
}

func TestCreateRetrySurvivesAStoreError(t *testing.T) {
	ctx := context.Background()
	adapter := &flakyAdapter{FakeProvider: core.NewFakeProvider("runpod"), failures: 1}
	store := &flakyStore{BindingStore: core.NewMemoryBindingStore()}
	provider := newTestProviderWithConfig(t, Config{Store: store, Adapter: adapter, CreateRetryWindow: 30 * time.Minute})
	if err := provider.CreatePod(ctx, gpuPod("wait-store", "uid-wait-store")); err != nil {
		t.Fatal(err)
	}

	store.failing = true
	provider.retryCreates(ctx, time.Now().Add(time.Hour))
	if len(provider.createRetries) != 1 {
		t.Fatalf("retries = %d, want the retry kept after a store error", len(provider.createRetries))
	}
	store.failing = false
	provider.retryCreates(ctx, time.Now().Add(2*time.Hour))
	cached, err := provider.GetPod(ctx, "default", "wait-store")
	if err != nil || cached.Status.Phase != corev1.PodRunning {
		t.Fatalf("phase=%v err=%v, want Running once the store recovers", cached.Status.Phase, err)
	}
}

func TestCreateRetryStopsWhenTheUpdateIsInvalid(t *testing.T) {
	ctx := context.Background()
	adapter := &flakyAdapter{FakeProvider: core.NewFakeProvider("runpod"), failures: 100}
	provider := newTestProviderWithConfig(t, Config{Adapter: adapter, CreateRetryWindow: 30 * time.Minute})
	pod := gpuPod("wait-invalid", "uid-wait-invalid")
	if err := provider.CreatePod(ctx, pod); err != nil {
		t.Fatal(err)
	}
	invalid := pod.DeepCopy()
	invalid.Spec.InitContainers = []corev1.Container{{Name: "init", Image: "busybox"}}
	_ = provider.UpdatePod(ctx, invalid)
	if len(provider.createRetries) != 0 {
		t.Fatalf("retries = %d, want none after the Pod became unsupported", len(provider.createRetries))
	}
}

func TestDanglingCleanupStopsCreateRetries(t *testing.T) {
	ctx := context.Background()
	adapter := &flakyAdapter{FakeProvider: core.NewFakeProvider("runpod"), failures: 100}
	provider := newTestProviderWithConfig(t, Config{
		Adapter: adapter, NodeName: "node-a", CreateRetryWindow: 30 * time.Minute,
		PodClient: kubefake.NewSimpleClientset().CoreV1(),
	})
	if err := provider.CreatePod(ctx, gpuPod("wait-gone", "uid-wait-gone")); err != nil {
		t.Fatal(err)
	}
	provider.deleteDanglingBindings(ctx)
	if len(provider.createRetries) != 0 || provider.getCachedPod(podKey("default", "wait-gone")) != nil {
		t.Fatalf("retries=%d cached=%v, want both cleared once the Pod is gone", len(provider.createRetries), provider.getCachedPod(podKey("default", "wait-gone")) != nil)
	}
}
