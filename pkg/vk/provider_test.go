package vk

import (
	"context"
	"errors"
	"io"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"strings"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	"github.com/virtual-kubelet/virtual-kubelet/node/nodeutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"

	"github.com/aibrix/neocloud-node/pkg/core"
)

func TestProviderImplementsVirtualKubeletProvider(t *testing.T) {
	var _ nodeutil.Provider = (*Provider)(nil)
}

func TestCreatePodLaunchesRemoteWorkloadAndCachesRunningStatus(t *testing.T) {
	ctx := context.Background()
	adapter := core.NewFakeProvider("runpod")
	provider := newTestProvider(t, adapter)
	pod := gpuPod("training", "uid-training")

	var notified []*corev1.Pod
	provider.NotifyPods(ctx, func(pod *corev1.Pod) {
		notified = append(notified, pod.DeepCopy())
	})

	if err := provider.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod() error = %v", err)
	}
	if got := adapter.CreateCount(); got != 1 {
		t.Fatalf("remote Create count = %d, want 1", got)
	}

	cached, err := provider.GetPod(ctx, "default", "training")
	if err != nil {
		t.Fatalf("GetPod() error = %v", err)
	}
	if cached == pod {
		t.Fatal("GetPod() returned the caller-owned pod pointer")
	}
	assertRunningPod(t, cached)

	status, err := provider.GetPodStatus(ctx, "default", "training")
	if err != nil {
		t.Fatalf("GetPodStatus() error = %v", err)
	}
	if status.Phase != corev1.PodRunning {
		t.Fatalf("GetPodStatus().Phase = %s, want %s", status.Phase, corev1.PodRunning)
	}
	if len(notified) != 1 {
		t.Fatalf("notifier calls = %d, want 1", len(notified))
	}
	assertRunningPod(t, notified[0])
}

func TestCreatePodUsesConfiguredCandidatePlanner(t *testing.T) {
	ctx := context.Background()
	runpod := core.NewFakeProvider("runpod")
	lambda := core.NewFakeProvider("lambda")
	provider := newTestProviderWithConfig(t, Config{
		Adapter: runpod,
		FallbackAdapters: map[string]core.ProviderAdapter{
			"runpod": runpod,
			"lambda": lambda,
		},
		CandidatePlanner: vkStaticCandidatePlanner{
			candidates: []core.CreateCandidate{
				{
					Provider: "lambda",
					Request: core.WorkloadRequest{
						Image:      "ghcr.io/example/train:latest",
						GPUCount:   1,
						GPUType:    "NVIDIA A100",
						Provider:   "lambda",
						RegionHint: "us-west-1",
					},
				},
			},
		},
	})

	if err := provider.CreatePod(ctx, gpuPod("planned", "uid-planned")); err != nil {
		t.Fatalf("CreatePod() error = %v", err)
	}
	if runpod.CreateCount() != 0 {
		t.Fatalf("runpod CreateCount = %d, want planner to bypass primary", runpod.CreateCount())
	}
	if lambda.CreateCount() != 1 {
		t.Fatalf("lambda CreateCount = %d, want planner-selected lambda create", lambda.CreateCount())
	}
}

func TestCreatePodFallbackSuccessDoesNotExposeStaleCapacityCondition(t *testing.T) {
	ctx := context.Background()
	recorder := record.NewFakeRecorder(10)
	runpod := failingProvider{
		err: &core.ProviderError{
			Provider:  "runpod",
			Operation: "create",
			Class:     core.ErrorClassCapacity,
			Message:   "no A40 capacity",
		},
	}
	lambda := core.NewFakeProvider("lambda")
	provider := newTestProviderWithConfig(t, Config{
		Adapter: runpod,
		FallbackAdapters: map[string]core.ProviderAdapter{
			"runpod": runpod,
			"lambda": lambda,
		},
		FallbackOrder: []string{"lambda"},
		EventRecorder: recorder,
	})

	if err := provider.CreatePod(ctx, gpuPod("fallback-clean", "uid-fallback-clean")); err != nil {
		t.Fatalf("CreatePod() error = %v", err)
	}

	cached, err := provider.GetPod(ctx, "default", "fallback-clean")
	if err != nil {
		t.Fatalf("GetPod() error = %v", err)
	}
	if cached.Status.Phase != corev1.PodRunning {
		t.Fatalf("cached phase = %s, want Running", cached.Status.Phase)
	}
	ready := podReadyCondition(cached.Status.Conditions)
	if ready.Status != corev1.ConditionTrue {
		t.Fatalf("PodReady = %#v, want true after fallback success", ready)
	}
	if ready.Reason == string(core.ErrorClassCapacity) || strings.Contains(ready.Message, "no A40 capacity") {
		t.Fatalf("PodReady = %#v, want no stale capacity error after fallback success", ready)
	}
	assertRecordedEvent(t, recorder, "Warning FallbackAttempt Trying provider lambda after provider runpod failed (Capacity)")
	if err := provider.UpdatePod(ctx, cached); err != nil {
		t.Fatal(err)
	}
	assertNoRecordedEvent(t, recorder)
}

func TestCreatePodAuthFailureDoesNotEmitFallbackAttempt(t *testing.T) {
	recorder := record.NewFakeRecorder(10)
	runpod := failingProvider{err: &core.ProviderError{Provider: "runpod", Class: core.ErrorClassAuth}}
	lambda := core.NewFakeProvider("lambda")
	provider := newTestProviderWithConfig(t, Config{
		Adapter: runpod, FallbackOrder: []string{"lambda"}, EventRecorder: recorder,
		FallbackAdapters: map[string]core.ProviderAdapter{"runpod": runpod, "lambda": lambda},
	})
	if err := provider.CreatePod(context.Background(), gpuPod("auth-failure", "uid-auth-failure")); err == nil {
		t.Fatal("CreatePod() succeeded with invalid credentials")
	}
	if lambda.CreateCount() != 0 {
		t.Fatal("fallback provider called after auth failure")
	}
	assertEventContains(t, recorder, "Warning", "Auth")
	assertNoRecordedEvent(t, recorder)
}

func TestCreatePodRejectsUnsupportedSpecBeforeLaunchingRemoteWorkload(t *testing.T) {
	ctx := context.Background()
	adapter := core.NewFakeProvider("runpod")
	recorder := record.NewFakeRecorder(10)
	provider := newTestProviderWithConfig(t, Config{Adapter: adapter, EventRecorder: recorder})
	pod := gpuPod("host-network", "uid-host-network")
	pod.Spec.HostNetwork = true
	var notified []*corev1.Pod
	provider.NotifyPods(ctx, func(pod *corev1.Pod) {
		notified = append(notified, pod.DeepCopy())
	})

	err := provider.CreatePod(ctx, pod)
	if err == nil {
		t.Fatal("CreatePod() error = nil, want invalid input")
	}
	if !errdefs.IsInvalidInput(err) {
		t.Fatalf("CreatePod() error = %T %[1]v, want errdefs.InvalidInput", err)
	}
	if got := adapter.CreateCount(); got != 0 {
		t.Fatalf("remote Create count = %d, want 0", got)
	}
	cached, err := provider.GetPod(ctx, "default", "host-network")
	if err != nil {
		t.Fatalf("GetPod() error = %v, want cached failed pod", err)
	}
	if cached.Status.Phase != corev1.PodFailed {
		t.Fatalf("cached phase = %s, want Failed", cached.Status.Phase)
	}
	if got := podReadyCondition(cached.Status.Conditions).Reason; got != string(core.ErrorClassUnsupportedSpec) {
		t.Fatalf("PodReady reason = %q, want %q", got, core.ErrorClassUnsupportedSpec)
	}
	if got := cached.Status.ContainerStatuses[0].State.Terminated.Reason; got != string(core.ErrorClassUnsupportedSpec) {
		t.Fatalf("terminated reason = %q, want %q", got, core.ErrorClassUnsupportedSpec)
	}
	if len(notified) != 1 || notified[0].Status.Phase != corev1.PodFailed {
		t.Fatalf("notified = %#v, want one failed pod notification", notified)
	}
	assertEventContains(t, recorder, "Warning", string(core.ErrorClassUnsupportedSpec))
}

func TestCreatePodCachesProviderFailureForDeletion(t *testing.T) {
	ctx := context.Background()
	recorder := record.NewFakeRecorder(10)
	provider := newTestProviderWithConfig(t, Config{Adapter: failingProvider{
		err: &core.ProviderError{
			Provider:  "runpod",
			Operation: "post",
			Class:     core.ErrorClassCapacity,
			Message:   "no A40 capacity",
		},
	}, EventRecorder: recorder})
	pod := gpuPod("capacity-failed", "uid-capacity-failed")

	err := provider.CreatePod(ctx, pod)
	if err == nil {
		t.Fatal("CreatePod() error = nil, want provider failure")
	}

	cached, err := provider.GetPod(ctx, "default", "capacity-failed")
	if err != nil {
		t.Fatalf("GetPod() error = %v, want cached failed pod", err)
	}
	if cached.Status.Phase != corev1.PodFailed {
		t.Fatalf("cached phase = %s, want Failed", cached.Status.Phase)
	}
	if got := podReadyCondition(cached.Status.Conditions).Reason; got != string(core.ErrorClassCapacity) {
		t.Fatalf("PodReady reason = %q, want %q", got, core.ErrorClassCapacity)
	}
	assertEventContains(t, recorder, "Warning", string(core.ErrorClassCapacity))

	if err := provider.DeletePod(ctx, pod); err != nil {
		t.Fatalf("DeletePod() error = %v", err)
	}
	if _, err := provider.GetPod(ctx, "default", "capacity-failed"); !errdefs.IsNotFound(err) {
		t.Fatalf("GetPod() after delete error = %T %[1]v, want not found", err)
	}
}

func TestDeletePodIsIdempotentAndRemovesCachedPod(t *testing.T) {
	ctx := context.Background()
	recorder := record.NewFakeRecorder(10)
	provider := newTestProviderWithConfig(t, Config{Adapter: core.NewFakeProvider("runpod"), EventRecorder: recorder})
	pod := gpuPod("batch", "uid-batch")

	if err := provider.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod() error = %v", err)
	}
	if err := provider.DeletePod(ctx, pod); err != nil {
		t.Fatalf("DeletePod() first call error = %v", err)
	}
	if err := provider.DeletePod(ctx, pod); err != nil {
		t.Fatalf("DeletePod() second call error = %v", err)
	}

	_, err := provider.GetPod(ctx, "default", "batch")
	if err == nil {
		t.Fatal("GetPod() error = nil after delete, want not found")
	}
	if !errdefs.IsNotFound(err) {
		t.Fatalf("GetPod() error = %T %[1]v, want errdefs.NotFound", err)
	}
	assertNoRecordedEvent(t, recorder)
}

func TestGetPodsReturnsDeepCopies(t *testing.T) {
	ctx := context.Background()
	provider := newTestProvider(t, core.NewFakeProvider("runpod"))
	pod := gpuPod("copy-check", "uid-copy-check")

	if err := provider.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod() error = %v", err)
	}
	pods, err := provider.GetPods(ctx)
	if err != nil {
		t.Fatalf("GetPods() error = %v", err)
	}
	if len(pods) != 1 {
		t.Fatalf("len(GetPods()) = %d, want 1", len(pods))
	}

	pods[0].Status.Phase = corev1.PodFailed
	pods[0].Annotations["changed"] = "true"

	cached, err := provider.GetPod(ctx, "default", "copy-check")
	if err != nil {
		t.Fatalf("GetPod() error = %v", err)
	}
	if cached.Status.Phase != corev1.PodRunning {
		t.Fatalf("cached phase = %s, want %s", cached.Status.Phase, corev1.PodRunning)
	}
	if _, ok := cached.Annotations["changed"]; ok {
		t.Fatal("mutating GetPods() result changed provider cache")
	}
}

func TestUnsupportedStreamingMethodsReturnInvalidInput(t *testing.T) {
	ctx := context.Background()
	provider := newTestProvider(t, core.NewFakeProvider("runpod"))

	assertInvalidInput(t, "RunInContainer", provider.RunInContainer(ctx, "default", "pod", "main", []string{"nvidia-smi"}, nil))
	assertInvalidInput(t, "AttachToContainer", provider.AttachToContainer(ctx, "default", "pod", "main", nil))
	assertInvalidInput(t, "PortForward", provider.PortForward(ctx, "default", "pod", 8000, nopReadWriteCloser{}))
}

func TestStatsSummaryIncludesKnownPods(t *testing.T) {
	ctx := context.Background()
	provider := newTestProvider(t, core.NewFakeProvider("runpod"))
	pod := gpuPod("stats", "uid-stats")

	if err := provider.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod() error = %v", err)
	}
	summary, err := provider.GetStatsSummary(ctx)
	if err != nil {
		t.Fatalf("GetStatsSummary() error = %v", err)
	}
	if summary == nil {
		t.Fatal("GetStatsSummary() = nil, want summary")
	}
	if len(summary.Pods) != 1 {
		t.Fatalf("len(summary.Pods) = %d, want 1", len(summary.Pods))
	}
	if summary.Pods[0].PodRef.Namespace != "default" || summary.Pods[0].PodRef.Name != "stats" || summary.Pods[0].PodRef.UID != "uid-stats" {
		t.Fatalf("summary pod ref = %#v, want default/stats uid-stats", summary.Pods[0].PodRef)
	}

	metrics, err := provider.GetMetricsResource(ctx)
	if err != nil {
		t.Fatalf("GetMetricsResource() error = %v", err)
	}
	if metrics == nil {
		t.Fatal("GetMetricsResource() = nil, want empty slice")
	}
}

func TestMetricsResourceIncludesBindingBurnRate(t *testing.T) {
	ctx := context.Background()
	provider := newTestProvider(t, pricedProvider{
		remoteID:   "remote-cost",
		provider:   "runpod",
		phase:      core.RemoteRunning,
		hourlyCost: 0.74,
		costSource: "runpod.adjustedCostPerHr",
	})
	pod := gpuPod("costed", "uid-costed")
	pod.Annotations = map[string]string{
		core.AnnotationGPUType:    "A40",
		core.AnnotationMarketType: core.MarketTypeSpot,
	}

	if err := provider.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod() error = %v", err)
	}
	metrics, err := provider.GetMetricsResource(ctx)
	if err != nil {
		t.Fatalf("GetMetricsResource() error = %v", err)
	}
	family := requireMetricFamily(t, metrics, "gpu_burst_node_current_burn_rate_usd_per_hour")
	value := requireGaugeValue(t, family, map[string]string{
		"namespace":   "default",
		"pod":         "costed",
		"provider":    "runpod",
		"gpu_type":    "A40",
		"market_type": "spot",
		"remote_id":   "remote-cost",
	})
	if value != 0.74 {
		t.Fatalf("burn rate = %.2f, want 0.74", value)
	}

	// Zero-cost / unknown-cost running binding still exports 0 with cost_source=unknown,
	// and market aliases like "interruptible" normalize to canonical "spot".
	unknownFamilies := bindingMetricFamilies([]core.Binding{
		{
			Namespace:   "team-a",
			Name:        "uncosted",
			WorkloadUID: "uid-uncosted",
			RemoteID:    "remote-uncosted",
			Phase:       core.BindingRunning,
			Placement:   core.Placement{Provider: "lambda", GPUType: "gpu_1x_a10"},
		},
		{
			Namespace:   "team-a",
			Name:        "spot-alias",
			WorkloadUID: "uid-spot-alias",
			RemoteID:    "remote-spot-alias",
			Phase:       core.BindingRunning,
			Request:     core.WorkloadRequest{MarketType: "interruptible", GPUType: "RTX_4090"},
			Placement:   core.Placement{Provider: "vast", GPUType: "RTX_4090"},
			Cost:        core.CostStatus{HourlyUSD: 0.35, Source: "vast.bid_price"},
		},
	})
	unknownFamily := requireMetricFamily(t, unknownFamilies, "gpu_burst_node_current_burn_rate_usd_per_hour")
	if got := requireGaugeValue(t, unknownFamily, map[string]string{
		"namespace":   "team-a",
		"pod":         "uncosted",
		"provider":    "lambda",
		"gpu_type":    "gpu_1x_a10",
		"market_type": "on-demand",
		"cost_source": "unknown",
	}); got != 0 {
		t.Fatalf("unknown-cost burn rate = %.2f, want 0", got)
	}
	if got := requireGaugeValue(t, unknownFamily, map[string]string{
		"namespace":   "team-a",
		"pod":         "spot-alias",
		"provider":    "vast",
		"gpu_type":    "RTX_4090",
		"market_type": "spot",
		"cost_source": "vast.bid_price",
	}); got != 0.35 {
		t.Fatalf("spot-alias burn rate = %.2f, want 0.35", got)
	}

	phaseFamily := requireMetricFamily(t, metrics, "gpu_burst_node_binding_phase")
	if got := requireGaugeValue(t, phaseFamily, map[string]string{
		"namespace": "default",
		"pod":       "costed",
		"provider":  "runpod",
		"phase":     string(core.BindingRunning),
	}); got != 1 {
		t.Fatalf("phase gauge = %.2f, want 1", got)
	}
}

func TestGetPodStatusSyncsRemoteProviderPhase(t *testing.T) {
	ctx := context.Background()
	adapter := &phaseProvider{phase: core.RemoteRunning}
	provider := newTestProvider(t, adapter)
	pod := gpuPod("sync", "uid-sync")

	if err := provider.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod() error = %v", err)
	}
	adapter.setPhase(core.RemoteSucceeded)

	status, err := provider.GetPodStatus(ctx, "default", "sync")
	if err != nil {
		t.Fatalf("GetPodStatus() error = %v", err)
	}
	if status.Phase != corev1.PodSucceeded {
		t.Fatalf("GetPodStatus().Phase = %s, want %s", status.Phase, corev1.PodSucceeded)
	}

	cached, err := provider.GetPod(ctx, "default", "sync")
	if err != nil {
		t.Fatalf("GetPod() error = %v", err)
	}
	if cached.Status.Phase != corev1.PodSucceeded {
		t.Fatalf("cached phase = %s, want %s", cached.Status.Phase, corev1.PodSucceeded)
	}
}

func TestStatusSyncLoopUpdatesCachedPodWithoutExternalStatusRead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	adapter := &phaseProvider{phase: core.RemotePending}
	provider := newTestProviderWithConfig(t, Config{
		Adapter:            adapter,
		StatusSyncContext:  ctx,
		StatusSyncInterval: 10 * time.Millisecond,
	})
	pod := gpuPod("sync-loop", "uid-sync-loop")

	var mu sync.Mutex
	var notified []corev1.PodPhase
	provider.NotifyPods(ctx, func(pod *corev1.Pod) {
		mu.Lock()
		defer mu.Unlock()
		notified = append(notified, pod.Status.Phase)
	})

	if err := provider.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod() error = %v", err)
	}
	if cached := provider.getCachedPod(podKey("default", "sync-loop")); cached.Status.Phase != corev1.PodPending {
		t.Fatalf("cached phase after create = %s, want Pending", cached.Status.Phase)
	}

	adapter.setPhase(core.RemoteRunning)
	deadline := time.After(time.Second)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-deadline:
			cached := provider.getCachedPod(podKey("default", "sync-loop"))
			mu.Lock()
			defer mu.Unlock()
			t.Fatalf("cached phase = %s, want Running; notified=%v", cached.Status.Phase, notified)
		case <-ticker.C:
			cached := provider.getCachedPod(podKey("default", "sync-loop"))
			if cached.Status.Phase != corev1.PodRunning {
				continue
			}
			mu.Lock()
			defer mu.Unlock()
			for _, phase := range notified {
				if phase == corev1.PodRunning {
					return
				}
			}
			t.Fatalf("cached phase is Running but notifier never sent Running; notified=%v", notified)
		}
	}
}

func TestGetPodStatusSurfacesRemoteDeletedCondition(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	adapter := core.NewFakeProvider("runpod")
	recorder := record.NewFakeRecorder(10)
	provider := newTestProviderWithConfig(t, Config{Adapter: adapter, EventRecorder: recorder})
	pod := gpuPod("remote-deleted", "uid-remote-deleted")

	if err := provider.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod() error = %v", err)
	}
	binding, err := provider.lifecycle.SyncStatus(ctx, "default", "uid-remote-deleted")
	if err != nil {
		t.Fatalf("SyncStatus() setup error = %v", err)
	}
	if err := adapter.Delete(ctx, binding.RemoteID); err != nil {
		t.Fatalf("fake Delete() setup error = %v", err)
	}

	var synced sync.WaitGroup
	for range 4 {
		synced.Go(func() {
			if _, err := provider.syncPodStatus(ctx, pod); err != nil {
				t.Error(err)
			}
		})
	}
	synced.Wait()
	status, err := provider.GetPodStatus(ctx, "default", "remote-deleted")
	if err != nil {
		t.Fatalf("GetPodStatus() error = %v", err)
	}
	if status.Phase != corev1.PodFailed {
		t.Fatalf("phase = %s, want Failed", status.Phase)
	}
	if len(status.ContainerStatuses) != 1 || status.ContainerStatuses[0].State.Terminated == nil {
		t.Fatalf("container statuses = %#v, want terminated", status.ContainerStatuses)
	}
	if got := status.ContainerStatuses[0].State.Terminated.Reason; got != string(core.ErrorClassRemoteNotFound) {
		t.Fatalf("terminated reason = %q, want %q", got, core.ErrorClassRemoteNotFound)
	}
	if got := podReadyCondition(status.Conditions).Message; got == "" {
		t.Fatal("PodReady message is empty, want provider error message")
	}
	assertRecordedEvent(t, recorder, "Warning RemoteNotFound "+podReadyCondition(status.Conditions).Message)
	assertNoRecordedEvent(t, recorder)
}

func TestGetPodStatusReportsRemoteExitAsFailed(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	adapter := core.NewFakeProvider("runpod")
	provider := newTestProvider(t, adapter)
	pod := gpuPod("remote-exited", "uid-remote-exited")

	if err := provider.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod() error = %v", err)
	}
	binding, err := provider.lifecycle.SyncStatus(ctx, "default", "uid-remote-exited")
	if err != nil {
		t.Fatalf("SyncStatus() setup error = %v", err)
	}
	if err := adapter.SetStatus(binding.RemoteID, core.RemoteFailed, "RemoteExited", "exit code unavailable"); err != nil {
		t.Fatalf("SetStatus() setup error = %v", err)
	}

	status, err := provider.GetPodStatus(ctx, "default", "remote-exited")
	if err != nil {
		t.Fatalf("GetPodStatus() error = %v", err)
	}
	if status.Phase != corev1.PodFailed {
		t.Fatalf("phase = %s, want Failed", status.Phase)
	}
	if len(status.ContainerStatuses) != 1 || status.ContainerStatuses[0].State.Terminated == nil {
		t.Fatalf("container statuses = %#v, want terminated", status.ContainerStatuses)
	}
	terminated := status.ContainerStatuses[0].State.Terminated
	if terminated.Reason != "RemoteExited" || terminated.Message != "exit code unavailable" {
		t.Fatalf("terminated = %q/%q, want RemoteExited/exit code unavailable", terminated.Reason, terminated.Message)
	}
	if ready := podReadyCondition(status.Conditions); ready.Status != corev1.ConditionFalse {
		t.Fatalf("PodReady = %s, want False", ready.Status)
	}
}

func TestRestartPolicyAlwaysPodFailsWhenRemoteExits(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	adapter := core.NewFakeProvider("runpod")
	provider := newTestProvider(t, adapter)
	pod := gpuPod("serve", "uid-serve")
	pod.Spec.RestartPolicy = corev1.RestartPolicyAlways

	if err := provider.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod() error = %v", err)
	}
	if got := adapter.CreateCount(); got != 1 {
		t.Fatalf("remote Create count = %d, want 1", got)
	}
	running, err := provider.GetPodStatus(ctx, "default", "serve")
	if err != nil {
		t.Fatalf("GetPodStatus() error = %v", err)
	}
	if running.Phase != corev1.PodRunning {
		t.Fatalf("phase = %s, want Running", running.Phase)
	}

	binding, err := provider.lifecycle.SyncStatus(ctx, "default", "uid-serve")
	if err != nil {
		t.Fatalf("SyncStatus() setup error = %v", err)
	}
	if binding.Request.RestartPolicy != string(core.RestartPolicyAlways) {
		t.Fatalf("binding restart policy = %q, want Always", binding.Request.RestartPolicy)
	}
	if err := adapter.SetStatus(binding.RemoteID, core.RemoteFailed, "RemoteExited", "exit code unavailable"); err != nil {
		t.Fatalf("SetStatus() setup error = %v", err)
	}

	// The remote container is never restarted in place. The Pod fails so that
	// its ReplicaSet replaces it with a new Pod and a new remote workload.
	exited, err := provider.GetPodStatus(ctx, "default", "serve")
	if err != nil {
		t.Fatalf("GetPodStatus() error = %v", err)
	}
	if exited.Phase != corev1.PodFailed {
		t.Fatalf("phase = %s, want Failed", exited.Phase)
	}
	if got := exited.ContainerStatuses[0].State.Terminated.Reason; got != "RemoteExited" {
		t.Fatalf("terminated reason = %q, want RemoteExited", got)
	}
	if got := adapter.CreateCount(); got != 1 {
		t.Fatalf("remote Create count after exit = %d, want 1", got)
	}
}

func TestContainerRestartIsReportedOnPod(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		policy     corev1.RestartPolicy
		wantPhase  corev1.PodPhase
		wantStops  int
		wantReason string
	}{
		{name: "always restarts in place", policy: corev1.RestartPolicyAlways, wantPhase: corev1.PodRunning},
		{name: "never fails", policy: corev1.RestartPolicyNever, wantPhase: corev1.PodFailed, wantStops: 1, wantReason: core.ReasonContainerExited},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			adapter := core.NewFakeProvider("runpod")
			recorder := record.NewFakeRecorder(20)
			provider := newTestProviderWithConfig(t, Config{Adapter: adapter, EventRecorder: recorder})
			pod := gpuPod("restart", "uid-restart")
			pod.Spec.RestartPolicy = tt.policy
			if err := provider.CreatePod(ctx, pod); err != nil {
				t.Fatalf("CreatePod() error = %v", err)
			}
			binding, err := provider.lifecycle.SyncStatus(ctx, "default", "uid-restart")
			if err != nil {
				t.Fatalf("SyncStatus() setup error = %v", err)
			}
			if err := adapter.SetContainerUptime(binding.RemoteID, time.Minute); err != nil {
				t.Fatalf("SetContainerUptime() error = %v", err)
			}
			if _, err := provider.GetPodStatus(ctx, "default", "restart"); err != nil {
				t.Fatalf("GetPodStatus() baseline error = %v", err)
			}
			if err := adapter.SetContainerRestarts(binding.RemoteID, 1); err != nil {
				t.Fatalf("SetContainerRestarts() error = %v", err)
			}

			status, err := provider.GetPodStatus(ctx, "default", "restart")
			if err != nil {
				t.Fatalf("GetPodStatus() error = %v", err)
			}
			if status.Phase != tt.wantPhase {
				t.Fatalf("phase = %s, want %s", status.Phase, tt.wantPhase)
			}
			if got := status.ContainerStatuses[0].RestartCount; got != 1 {
				t.Fatalf("restart count = %d, want 1", got)
			}
			if tt.wantReason != "" {
				if got := status.ContainerStatuses[0].State.Terminated.Reason; got != tt.wantReason {
					t.Fatalf("terminated reason = %q, want %q", got, tt.wantReason)
				}
			}
			if got := adapter.StopCount(); got != tt.wantStops {
				t.Fatalf("stop count = %d, want %d", got, tt.wantStops)
			}
			assertEventContains(t, recorder, corev1.EventTypeWarning, "ContainerRestarted")
		})
	}
}

func TestNewProviderFuncBuildsNodeutilProvider(t *testing.T) {
	ctx := context.Background()
	factory := NewProviderFunc(Config{
		Store:   core.NewMemoryBindingStore(),
		Adapter: core.NewFakeProvider("runpod"),
	})
	provider, nodeProvider, err := factory(nodeutil.ProviderConfig{
		Node: &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "neocloud-node"},
		},
	})
	if err != nil {
		t.Fatalf("factory() error = %v", err)
	}
	if provider == nil {
		t.Fatal("factory() provider = nil, want provider")
	}
	if nodeProvider != nil {
		t.Fatalf("factory() node provider = %#v, want nil so nodeutil can use its default", nodeProvider)
	}

	if err := provider.CreatePod(ctx, gpuPod("factory", "uid-factory")); err != nil {
		t.Fatalf("CreatePod() error = %v", err)
	}
	summary, err := provider.GetStatsSummary(ctx)
	if err != nil {
		t.Fatalf("GetStatsSummary() error = %v", err)
	}
	if summary.Node.NodeName != "neocloud-node" {
		t.Fatalf("summary node name = %s, want neocloud-node", summary.Node.NodeName)
	}
}

func newTestProvider(t *testing.T, adapter core.ProviderAdapter) *Provider {
	t.Helper()

	provider := newTestProviderWithConfig(t, Config{Adapter: adapter})
	return provider
}

func newTestProviderWithConfig(t *testing.T, config Config) *Provider {
	t.Helper()

	if config.Store == nil {
		config.Store = core.NewMemoryBindingStore()
	}
	provider, err := NewProvider(config)
	if err != nil {
		t.Fatalf("NewProvider() error = %v", err)
	}
	return provider
}

func gpuPod(name string, uid types.UID) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:         "default",
			Name:              name,
			UID:               uid,
			CreationTimestamp: metav1.Unix(1700000000, 0),
			Annotations: map[string]string{
				core.AnnotationProvider: "runpod",
				core.AnnotationGPUType:  "NVIDIA A100",
			},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{
				{
					Name:    "main",
					Image:   "ghcr.io/example/train:latest",
					Command: []string{"python"},
					Args:    []string{"train.py"},
					Env: []corev1.EnvVar{
						{Name: "MODEL", Value: "llama"},
					},
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{
							corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
						},
					},
				},
			},
		},
	}
}

func assertRunningPod(t *testing.T, pod *corev1.Pod) {
	t.Helper()

	if pod.Status.Phase != corev1.PodRunning {
		t.Fatalf("pod phase = %s, want %s", pod.Status.Phase, corev1.PodRunning)
	}
	if len(pod.Status.ContainerStatuses) != 1 {
		t.Fatalf("container status count = %d, want 1", len(pod.Status.ContainerStatuses))
	}
	status := pod.Status.ContainerStatuses[0]
	if status.Name != "main" {
		t.Fatalf("container status name = %s, want main", status.Name)
	}
	if !status.Ready {
		t.Fatal("container status Ready = false, want true")
	}
	if status.State.Running == nil {
		t.Fatalf("container state = %#v, want running", status.State)
	}
}

func podReadyCondition(conditions []corev1.PodCondition) corev1.PodCondition {
	for _, condition := range conditions {
		if condition.Type == corev1.PodReady {
			return condition
		}
	}
	return corev1.PodCondition{}
}

func assertInvalidInput(t *testing.T, method string, err error) {
	t.Helper()

	if err == nil {
		t.Fatalf("%s() error = nil, want invalid input", method)
	}
	if !errdefs.IsInvalidInput(err) {
		t.Fatalf("%s() error = %T %[2]v, want errdefs.InvalidInput", method, err)
	}
}

func requireMetricFamily(t *testing.T, families []*dto.MetricFamily, name string) *dto.MetricFamily {
	t.Helper()

	for _, family := range families {
		if family.GetName() == name {
			return family
		}
	}
	t.Fatalf("metric family %q not found in %#v", name, families)
	return nil
}

func requireGaugeValue(t *testing.T, family *dto.MetricFamily, labels map[string]string) float64 {
	t.Helper()

	for _, metric := range family.Metric {
		if metricLabelsMatch(metric, labels) {
			if metric.Gauge == nil {
				t.Fatalf("metric %#v has no gauge", metric)
			}
			return metric.Gauge.GetValue()
		}
	}
	t.Fatalf("metric labels %#v not found in family %#v", labels, family)
	return 0
}

type vkStaticCandidatePlanner struct {
	candidates []core.CreateCandidate
}

func (p vkStaticCandidatePlanner) CreateCandidates(ctx context.Context, binding core.Binding) ([]core.CreateCandidate, error) {
	return append([]core.CreateCandidate(nil), p.candidates...), nil
}

func metricLabelsMatch(metric *dto.Metric, labels map[string]string) bool {
	for key, want := range labels {
		var found bool
		for _, label := range metric.Label {
			if label.GetName() == key {
				if label.GetValue() != want {
					return false
				}
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func assertEventContains(t *testing.T, recorder *record.FakeRecorder, eventType string, reason string) {
	t.Helper()

	select {
	case event := <-recorder.Events:
		if !strings.Contains(event, eventType+" "+reason) {
			t.Fatalf("event = %q, want %s %s", event, eventType, reason)
		}
	default:
		t.Fatalf("no event recorded, want %s %s", eventType, reason)
	}
}

func assertRecordedEvent(t *testing.T, recorder *record.FakeRecorder, want string) {
	t.Helper()
	select {
	case event := <-recorder.Events:
		if event != want {
			t.Fatalf("event = %q, want %q", event, want)
		}
	default:
		t.Fatalf("no event recorded, want %q", want)
	}
}

func assertNoRecordedEvent(t *testing.T, recorder *record.FakeRecorder) {
	t.Helper()
	select {
	case event := <-recorder.Events:
		t.Fatalf("unexpected event: %q", event)
	default:
	}
}

type nopReadWriteCloser struct{}

func (nopReadWriteCloser) Read(_ []byte) (int, error) {
	return 0, io.EOF
}

func (nopReadWriteCloser) Write(p []byte) (int, error) {
	return len(p), nil
}

func (nopReadWriteCloser) Close() error {
	return nil
}

type phaseProvider struct {
	mu    sync.RWMutex
	phase core.RemotePhase
}

type pricedProvider struct {
	remoteID   string
	provider   string
	phase      core.RemotePhase
	hourlyCost float64
	costSource string
}

type failingProvider struct {
	err error
}

func (p failingProvider) Create(context.Context, string, core.WorkloadRequest) (core.RemoteResource, error) {
	return core.RemoteResource{}, p.err
}

func (p failingProvider) Get(context.Context, string) (core.RemoteResource, error) {
	return core.RemoteResource{}, errors.New("unexpected get")
}

func (p failingProvider) Delete(context.Context, string) error {
	return nil
}

func (p *phaseProvider) Create(ctx context.Context, idempotencyKey string, request core.WorkloadRequest) (core.RemoteResource, error) {
	return core.RemoteResource{
		ID:             "remote-sync",
		IdempotencyKey: idempotencyKey,
		Provider:       "runpod",
		Phase:          p.currentPhase(),
		Request:        request,
	}, nil
}

func (p *phaseProvider) Get(ctx context.Context, remoteID string) (core.RemoteResource, error) {
	return core.RemoteResource{
		ID:       remoteID,
		Provider: "runpod",
		Phase:    p.currentPhase(),
	}, nil
}

func (p *phaseProvider) Delete(ctx context.Context, remoteID string) error {
	return nil
}

func (p *phaseProvider) setPhase(phase core.RemotePhase) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.phase = phase
}

func (p *phaseProvider) currentPhase() core.RemotePhase {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.phase
}

func (p pricedProvider) Create(ctx context.Context, idempotencyKey string, request core.WorkloadRequest) (core.RemoteResource, error) {
	return core.RemoteResource{
		ID:             p.remoteID,
		IdempotencyKey: idempotencyKey,
		Provider:       p.provider,
		Phase:          p.phase,
		Request:        request,
		HourlyCost:     p.hourlyCost,
		CostSource:     p.costSource,
	}, nil
}

func (p pricedProvider) Get(ctx context.Context, remoteID string) (core.RemoteResource, error) {
	return core.RemoteResource{
		ID:         remoteID,
		Provider:   p.provider,
		Phase:      p.phase,
		HourlyCost: p.hourlyCost,
		CostSource: p.costSource,
	}, nil
}

func (p pricedProvider) Delete(ctx context.Context, remoteID string) error {
	return nil
}

func TestRemoteEndpointsSetPodIPAndAnnotation(t *testing.T) {
	ctx := context.Background()
	adapter := core.NewFakeProvider("runpod")
	pod := gpuPod("serve", "uid-serve")
	pod.Spec.Containers[0].Ports = []corev1.ContainerPort{{Name: "http", ContainerPort: 8000, Protocol: corev1.ProtocolTCP}}
	clientset := kubefake.NewSimpleClientset(pod.DeepCopy())
	provider := newTestProviderWithConfig(t, Config{Adapter: adapter, PodClient: clientset.CoreV1()})

	var mu sync.Mutex
	var notified []*corev1.Pod
	provider.NotifyPods(ctx, func(pod *corev1.Pod) {
		mu.Lock()
		defer mu.Unlock()
		notified = append(notified, pod.DeepCopy())
	})

	if err := provider.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod() error = %v", err)
	}
	created, err := provider.GetPodStatus(ctx, "default", "serve")
	if err != nil {
		t.Fatalf("GetPodStatus() error = %v", err)
	}
	if created.Phase != corev1.PodRunning || created.PodIP != "" {
		t.Fatalf("status = %s/%q, want Running without Pod IP", created.Phase, created.PodIP)
	}

	// The provider publishes the address after the workload is already running.
	binding, err := provider.lifecycle.SyncStatus(ctx, "default", "uid-serve")
	if err != nil {
		t.Fatalf("SyncStatus() setup error = %v", err)
	}
	if err := adapter.SetEndpoints(binding.RemoteID, []core.Endpoint{
		{ContainerPort: 8000, Protocol: "TCP", Host: "203.0.113.10", Port: 40123},
	}); err != nil {
		t.Fatalf("SetEndpoints() setup error = %v", err)
	}
	mu.Lock()
	notified = nil
	mu.Unlock()

	status, err := provider.GetPodStatus(ctx, "default", "serve")
	if err != nil {
		t.Fatalf("GetPodStatus() error = %v", err)
	}
	if status.PodIP != "203.0.113.10" || len(status.PodIPs) != 1 || status.PodIPs[0].IP != "203.0.113.10" {
		t.Fatalf("pod IPs = %q/%#v, want 203.0.113.10", status.PodIP, status.PodIPs)
	}
	mu.Lock()
	if len(notified) != 1 || notified[0].Status.PodIP != "203.0.113.10" {
		mu.Unlock()
		t.Fatalf("notified = %d pods, want one notification with the Pod IP", len(notified))
	}
	mu.Unlock()

	stored, err := clientset.CoreV1().Pods("default").Get(ctx, "serve", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get pod error = %v", err)
	}
	want := `[{"containerPort":8000,"protocol":"TCP","host":"203.0.113.10","port":40123}]`
	if got := stored.Annotations[core.AnnotationEndpoints]; got != want {
		t.Fatalf("endpoints annotation = %q, want %q", got, want)
	}

	// The Pod IP is set once. A later address change does not rewrite it.
	if err := adapter.SetEndpoints(binding.RemoteID, []core.Endpoint{
		{ContainerPort: 8000, Protocol: "TCP", Host: "198.51.100.7", Port: 40999},
	}); err != nil {
		t.Fatalf("SetEndpoints() setup error = %v", err)
	}
	changed, err := provider.GetPodStatus(ctx, "default", "serve")
	if err != nil {
		t.Fatalf("GetPodStatus() error = %v", err)
	}
	if changed.PodIP != "203.0.113.10" {
		t.Fatalf("pod IP = %q, want unchanged 203.0.113.10", changed.PodIP)
	}

	// A stopped workload removes the annotation even if the provider still
	// reports its ports. The Pod IP stays, as kubelet keeps it after exit.
	if err := adapter.SetStatus(binding.RemoteID, core.RemoteFailed, "RemoteExited", "exited"); err != nil {
		t.Fatalf("SetStatus() setup error = %v", err)
	}
	stopped, err := provider.GetPodStatus(ctx, "default", "serve")
	if err != nil {
		t.Fatalf("GetPodStatus() error = %v", err)
	}
	if stopped.Phase != corev1.PodFailed || stopped.PodIP != "203.0.113.10" {
		t.Fatalf("status = %s/%q, want Failed with the original Pod IP", stopped.Phase, stopped.PodIP)
	}
	stored, err = clientset.CoreV1().Pods("default").Get(ctx, "serve", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get pod error = %v", err)
	}
	if got, ok := stored.Annotations[core.AnnotationEndpoints]; ok {
		t.Fatalf("endpoints annotation = %q, want removed after the workload stopped", got)
	}
}

func TestRemoteEndpointsWithoutPodClientOnlySetPodIP(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	adapter := core.NewFakeProvider("runpod")
	provider := newTestProvider(t, adapter)
	pod := gpuPod("serve", "uid-serve-no-client")

	if err := provider.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod() error = %v", err)
	}
	binding, err := provider.lifecycle.SyncStatus(ctx, "default", "uid-serve-no-client")
	if err != nil {
		t.Fatalf("SyncStatus() setup error = %v", err)
	}
	if err := adapter.SetEndpoints(binding.RemoteID, []core.Endpoint{
		{ContainerPort: 8000, Protocol: "TCP", Host: "proxy.example.com", Port: 443},
		{ContainerPort: 9000, Protocol: "TCP", Host: "203.0.113.10", Port: 40123},
	}); err != nil {
		t.Fatalf("SetEndpoints() setup error = %v", err)
	}

	status, err := provider.GetPodStatus(ctx, "default", "serve")
	if err != nil {
		t.Fatalf("GetPodStatus() error = %v", err)
	}
	if status.PodIP != "203.0.113.10" {
		t.Fatalf("pod IP = %q, want first IP endpoint 203.0.113.10", status.PodIP)
	}
}

func TestPodReportsTheProviderExitCode(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	adapter := core.NewFakeProvider("runpod")
	provider := newTestProvider(t, adapter)
	pod := gpuPod("exit-code", "uid-exit-code")
	if err := provider.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod() error = %v", err)
	}
	binding, err := provider.lifecycle.SyncStatus(ctx, "default", "uid-exit-code")
	if err != nil {
		t.Fatalf("SyncStatus() setup error = %v", err)
	}
	if err := adapter.SetExitCode(binding.RemoteID, 3); err != nil {
		t.Fatal(err)
	}
	status, err := provider.GetPodStatus(ctx, "default", "exit-code")
	if err != nil {
		t.Fatalf("GetPodStatus() error = %v", err)
	}
	terminated := status.ContainerStatuses[0].State.Terminated
	if status.Phase != corev1.PodFailed || terminated == nil || terminated.ExitCode != 3 {
		t.Fatalf("phase=%s terminated=%#v, want Failed with exit code 3", status.Phase, terminated)
	}
}

func TestPodReportsPreemptionAsDisruptionTargetWithEventAndMetric(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	adapter := core.NewFakeProvider("vast")
	recorder := record.NewFakeRecorder(10)
	provider, err := NewProvider(Config{
		Store:         core.NewMemoryBindingStore(),
		Adapter:       adapter,
		EventRecorder: recorder,
	})
	if err != nil {
		t.Fatalf("NewProvider() error = %v", err)
	}
	pod := gpuPod("spot-job", "uid-spot-preempted")
	pod.Annotations = map[string]string{
		core.AnnotationProvider: "vast",
		core.AnnotationGPUType:  "RTX_4090",
	}
	if err := provider.CreatePod(ctx, pod); err != nil {
		t.Fatalf("CreatePod() error = %v", err)
	}
	binding, err := provider.lifecycle.SyncStatus(ctx, "default", "uid-spot-preempted")
	if err != nil {
		t.Fatalf("SyncStatus() setup error = %v", err)
	}
	if err := adapter.SetStatus(binding.RemoteID, core.RemoteFailed, core.ReasonPreempted, "Vast interruptible instance was outbid"); err != nil {
		t.Fatalf("SetStatus() error = %v", err)
	}

	status, err := provider.GetPodStatus(ctx, "default", "spot-job")
	if err != nil {
		t.Fatalf("GetPodStatus() error = %v", err)
	}
	if status.Phase != corev1.PodFailed || status.Reason != core.ReasonPreempted {
		t.Fatalf("phase/reason = %s/%q, want Failed/Preempted", status.Phase, status.Reason)
	}
	if got := podConditionStatus(status.Conditions, corev1.DisruptionTarget); got != corev1.ConditionTrue {
		t.Fatalf("DisruptionTarget condition = %q, want True (conditions=%#v)", got, status.Conditions)
	}
	var events []string
	for len(recorder.Events) > 0 {
		events = append(events, <-recorder.Events)
	}
	foundPreemptEvent := false
	for _, ev := range events {
		if strings.Contains(ev, "Warning Preempted ") {
			foundPreemptEvent = true
			break
		}
	}
	if !foundPreemptEvent {
		t.Fatalf("events = %#v, want Warning Preempted event", events)
	}

	// A transient sync failure after preemption must not cause Preempted to fire again.
	provider.recordStatusSyncFailure(pod, binding, errors.New("cleanup error"))
	_, _ = provider.GetPodStatus(ctx, "default", "spot-job")
	for len(recorder.Events) > 0 {
		if ev := <-recorder.Events; strings.Contains(ev, "Warning Preempted ") {
			t.Fatalf("unexpected duplicate Preempted event: %q", ev)
		}
	}

	// Preemptions owned by another virtual node must not be counted by this node.
	_, _, err = provider.store.CreateOrGet(ctx, core.Binding{
		Namespace:   "default",
		Name:        "foreign-spot",
		WorkloadUID: "uid-foreign-spot",
		NodeName:    "other-node",
		Phase:       core.BindingFailed,
		Placement:   core.Placement{Provider: "vast", GPUType: "RTX_4090"},
		Conditions: []core.BindingCondition{{
			Type:   core.ConditionPreempted,
			Status: core.ConditionTrue,
			Reason: core.ReasonPreempted,
		}},
	})
	if err != nil {
		t.Fatalf("CreateOrGet(foreign) error = %v", err)
	}

	families, err := provider.GetMetricsResource(ctx)
	if err != nil {
		t.Fatalf("GetMetricsResource() error = %v", err)
	}
	foundMetric := false
	for _, family := range families {
		if family.GetName() != "gpu_burst_node_preemptions_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			if got := metric.GetCounter().GetValue(); got != 1 {
				t.Fatalf("gpu_burst_node_preemptions_total = %v, want 1", got)
			}
			foundMetric = true
		}
	}
	if !foundMetric {
		t.Fatalf("metrics = %#v, want gpu_burst_node_preemptions_total=1", families)
	}
}
