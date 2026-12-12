package core

import (
	"context"
	"errors"
	"testing"
	"time"
)

func newRestartTestService(t *testing.T, provider ProviderAdapter, policy RestartPolicy) (*LifecycleService, BindingStore, Binding) {
	t.Helper()

	store := NewMemoryBindingStore()
	service := NewLifecycleService(store, provider)
	binding, err := service.EnsureCreated(context.Background(), Binding{
		Namespace:   "default",
		Name:        "job",
		WorkloadUID: "pod-restart",
		Request: WorkloadRequest{
			Image:         "example.com/job:latest",
			GPUCount:      1,
			Provider:      "runpod",
			RestartPolicy: string(policy),
		},
	})
	if err != nil {
		t.Fatalf("EnsureCreated() error = %v", err)
	}
	return service, store, binding
}

func syncWithUptime(t *testing.T, service *LifecycleService, provider *FakeProvider, remoteID string, seconds int) (Binding, error) {
	t.Helper()

	if err := provider.SetContainerUptime(remoteID, time.Duration(seconds)*time.Second); err != nil {
		t.Fatalf("SetContainerUptime() error = %v", err)
	}
	return service.SyncStatus(context.Background(), "default", "pod-restart")
}

func syncWithRestarts(t *testing.T, service *LifecycleService, provider *FakeProvider, remoteID string, restarts int) (Binding, error) {
	t.Helper()

	if err := provider.SetContainerRestarts(remoteID, restarts); err != nil {
		t.Fatalf("SetContainerRestarts() error = %v", err)
	}
	return service.SyncStatus(context.Background(), "default", "pod-restart")
}

func TestContainerRestartIsCountedForRestartPolicyAlways(t *testing.T) {
	t.Parallel()

	provider := NewFakeProvider("runpod")
	service, store, binding := newRestartTestService(t, provider, RestartPolicyAlways)

	for _, seconds := range []int{26, 55} {
		synced, err := syncWithUptime(t, service, provider, binding.RemoteID, seconds)
		if err != nil {
			t.Fatalf("SyncStatus() error = %v", err)
		}
		if synced.RestartCount != 0 || synced.ContainerUptime != time.Duration(seconds)*time.Second {
			t.Fatalf("after uptime %ds: restarts=%d uptime=%s, want 0 restarts", seconds, synced.RestartCount, synced.ContainerUptime)
		}
	}

	synced, err := syncWithRestarts(t, service, provider, binding.RemoteID, 1)
	if err != nil {
		t.Fatalf("SyncStatus() error = %v", err)
	}
	if synced.Phase != BindingRunning || synced.RestartCount != 1 {
		t.Fatalf("binding = %s restarts=%d, want Running/1", synced.Phase, synced.RestartCount)
	}
	synced, err = syncWithRestarts(t, service, provider, binding.RemoteID, 3)
	if err != nil || synced.RestartCount != 3 {
		t.Fatalf("restart count after two more restarts = %d, %v; want 3", synced.RestartCount, err)
	}
	if got := provider.StopCount(); got != 0 {
		t.Fatalf("stop count = %d, want 0 for restartPolicy Always", got)
	}
	stored, err := store.GetByWorkloadUID(context.Background(), "default", "pod-restart")
	if err != nil || stored.RestartCount != 3 {
		t.Fatalf("stored restart count = %d, %v; want 3", stored.RestartCount, err)
	}
}

func TestContainerExitStopsRemoteForBatchPolicies(t *testing.T) {
	t.Parallel()

	for _, policy := range []RestartPolicy{RestartPolicyNever, RestartPolicyOnFailure} {
		t.Run(string(policy), func(t *testing.T) {
			t.Parallel()

			provider := NewFakeProvider("runpod")
			service, _, binding := newRestartTestService(t, provider, policy)
			for _, seconds := range []int{10, 10, 39} {
				if _, err := syncWithUptime(t, service, provider, binding.RemoteID, seconds); err != nil {
					t.Fatalf("SyncStatus() error = %v", err)
				}
			}
			if got := provider.StopCount(); got != 0 {
				t.Fatalf("stop count before a restart = %d, want 0", got)
			}

			synced, err := syncWithRestarts(t, service, provider, binding.RemoteID, 1)
			if err != nil {
				t.Fatalf("SyncStatus() error = %v", err)
			}
			if got := provider.StopCount(); got != 1 {
				t.Fatalf("stop count = %d, want 1", got)
			}
			if synced.Phase != BindingFailed || synced.RestartCount != 1 {
				t.Fatalf("binding = %s restarts=%d, want Failed/1", synced.Phase, synced.RestartCount)
			}
			condition := FindCondition(synced.Conditions, ConditionProviderError)
			if condition == nil || condition.Reason != ReasonContainerExited {
				t.Fatalf("provider error condition = %#v, want %s", condition, ReasonContainerExited)
			}
			if ready := FindCondition(synced.Conditions, ConditionReady); ready == nil || ready.Status != ConditionFalse {
				t.Fatalf("ready condition = %#v, want False", ready)
			}

			// The binding is terminal; later syncs do not stop the remote again.
			if _, err := service.SyncStatus(context.Background(), "default", "pod-restart"); err != nil {
				t.Fatalf("SyncStatus() after failure error = %v", err)
			}
			if got := provider.StopCount(); got != 1 {
				t.Fatalf("stop count after terminal sync = %d, want 1", got)
			}
		})
	}
}

func TestContainerExitRetriesFailedStop(t *testing.T) {
	t.Parallel()

	provider := NewFakeProvider("runpod")
	service, store, binding := newRestartTestService(t, provider, RestartPolicyNever)
	if _, err := syncWithUptime(t, service, provider, binding.RemoteID, 60); err != nil {
		t.Fatalf("SyncStatus() error = %v", err)
	}

	stopErr := &ProviderError{Provider: "runpod", Operation: "post", Class: ErrorClassTransient, Message: "unavailable"}
	provider.SetStopError(stopErr)
	synced, err := syncWithRestarts(t, service, provider, binding.RemoteID, 1)
	if !errors.Is(err, stopErr) {
		t.Fatalf("SyncStatus() error = %v, want stop error", err)
	}
	if synced.Phase != BindingRunning || synced.RestartCount != 0 {
		t.Fatalf("binding after failed stop = %s restarts=%d, want Running/0", synced.Phase, synced.RestartCount)
	}
	stored, err := store.GetByWorkloadUID(context.Background(), "default", "pod-restart")
	if err != nil {
		t.Fatalf("GetByWorkloadUID() error = %v", err)
	}
	if condition := FindCondition(stored.Conditions, ConditionProviderError); condition == nil || condition.Reason != reasonStopFailed {
		t.Fatalf("stored provider error condition = %#v, want %s", condition, reasonStopFailed)
	}

	// The retry happens because of the failed stop recorded on the binding.
	provider.SetStopError(nil)
	synced, err = syncWithUptime(t, service, provider, binding.RemoteID, 90)
	if err != nil {
		t.Fatalf("SyncStatus() retry error = %v", err)
	}
	if synced.Phase != BindingFailed || synced.RestartCount != 1 || provider.StopCount() != 1 {
		t.Fatalf("binding after retry = %s restarts=%d stops=%d, want Failed/1/1",
			synced.Phase, synced.RestartCount, provider.StopCount())
	}
}

// deleteOnlyProvider hides FakeProvider.Stop.
type deleteOnlyProvider struct {
	ProviderAdapter
}

func TestContainerExitDeletesRemoteWhenProviderCannotStop(t *testing.T) {
	t.Parallel()

	fake := NewFakeProvider("runpod")
	service, _, binding := newRestartTestService(t, deleteOnlyProvider{fake}, RestartPolicyNever)
	if _, err := syncWithUptime(t, service, fake, binding.RemoteID, 60); err != nil {
		t.Fatalf("SyncStatus() error = %v", err)
	}
	synced, err := syncWithRestarts(t, service, fake, binding.RemoteID, 1)
	if err != nil {
		t.Fatalf("SyncStatus() error = %v", err)
	}
	if synced.Phase != BindingFailed {
		t.Fatalf("phase = %s, want Failed", synced.Phase)
	}
	if _, err := fake.Get(context.Background(), binding.RemoteID); !errors.Is(err, ErrRemoteNotFound) {
		t.Fatalf("remote Get() error = %v, want deleted remote", err)
	}
}

func TestContainerUptimeIsIgnoredUntilRunning(t *testing.T) {
	t.Parallel()

	provider := NewFakeProvider("runpod")
	service, _, binding := newRestartTestService(t, provider, RestartPolicyNever)
	if err := provider.SetStatus(binding.RemoteID, RemotePending, "", ""); err != nil {
		t.Fatalf("SetStatus() error = %v", err)
	}
	synced, err := syncWithUptime(t, service, provider, binding.RemoteID, 30)
	if err != nil {
		t.Fatalf("SyncStatus() error = %v", err)
	}
	if synced.ContainerUptime != 0 {
		t.Fatalf("container uptime = %s, want unset while the remote is not running", synced.ContainerUptime)
	}
}

// RunPod's reported uptime can go backwards without a restart: measured on
// 2026-12-12 as 2, 7, 5 seconds while restarts.count stayed 0. Only the
// provider's restart count shows a restart.
func TestUptimeGoingBackwardsWithoutRestartIsNotAnExit(t *testing.T) {
	t.Parallel()

	provider := NewFakeProvider("runpod")
	service, _, binding := newRestartTestService(t, provider, RestartPolicyNever)
	for _, seconds := range []int{2, 7, 5, 5, 31} {
		synced, err := syncWithUptime(t, service, provider, binding.RemoteID, seconds)
		if err != nil {
			t.Fatalf("SyncStatus() error = %v", err)
		}
		if synced.Phase != BindingRunning || synced.RestartCount != 0 {
			t.Fatalf("after uptime %ds: binding = %s restarts=%d, want Running/0", seconds, synced.Phase, synced.RestartCount)
		}
	}
	if got := provider.StopCount(); got != 0 {
		t.Fatalf("stop count = %d, want 0", got)
	}
}

// When the provider applies OnFailure itself, a restart after a failed run is
// what kubelet would do: it is counted and the remote keeps running.
func TestRestartIsOnlyCountedWhenProviderAppliesOnFailure(t *testing.T) {
	t.Parallel()

	provider := NewFakeProvider("runpod")
	service, _, binding := newRestartTestService(t, provider, RestartPolicyOnFailure)
	if err := provider.SetContainerRestartPolicy(binding.RemoteID, RestartPolicyOnFailure); err != nil {
		t.Fatal(err)
	}
	synced, err := syncWithRestarts(t, service, provider, binding.RemoteID, 1)
	if err != nil {
		t.Fatalf("SyncStatus() error = %v", err)
	}
	if synced.Phase != BindingRunning || synced.RestartCount != 1 || provider.StopCount() != 0 {
		t.Fatalf("binding = %s restarts=%d stops=%d, want Running/1/0", synced.Phase, synced.RestartCount, provider.StopCount())
	}
}

// The remote can restart and then stop between two syncs; its last restart
// count is still reported.
func TestRestartCountIsKeptWhenAppliedPolicyEndsTheRemote(t *testing.T) {
	t.Parallel()

	provider := NewFakeProvider("runpod")
	service, _, binding := newRestartTestService(t, provider, RestartPolicyOnFailure)
	if err := provider.SetContainerRestartPolicy(binding.RemoteID, RestartPolicyOnFailure); err != nil {
		t.Fatal(err)
	}
	if err := provider.SetContainerRestarts(binding.RemoteID, 2); err != nil {
		t.Fatal(err)
	}
	if err := provider.SetStatus(binding.RemoteID, RemoteFailed, "Error", "the container exited with code 3"); err != nil {
		t.Fatal(err)
	}
	synced, err := service.SyncStatus(context.Background(), "default", "pod-restart")
	if err != nil {
		t.Fatalf("SyncStatus() error = %v", err)
	}
	if synced.Phase != BindingFailed || synced.RestartCount != 2 || provider.StopCount() != 0 {
		t.Fatalf("binding = %s restarts=%d stops=%d, want Failed/2/0", synced.Phase, synced.RestartCount, provider.StopCount())
	}
}

func TestExitCodeReportedByTheProviderIsRecorded(t *testing.T) {
	t.Parallel()

	provider := NewFakeProvider("runpod")
	service, store, binding := newRestartTestService(t, provider, RestartPolicyNever)
	if err := provider.SetExitCode(binding.RemoteID, 3); err != nil {
		t.Fatal(err)
	}
	if _, err := service.SyncStatus(context.Background(), "default", "pod-restart"); err != nil {
		t.Fatalf("SyncStatus() error = %v", err)
	}
	stored, err := store.GetByWorkloadUID(context.Background(), "default", "pod-restart")
	if err != nil || stored.ExitCode == nil || *stored.ExitCode != 3 || stored.Phase != BindingFailed {
		t.Fatalf("stored exit code = %v phase=%s err=%v, want 3/Failed", stored.ExitCode, stored.Phase, err)
	}
}

// endedOnCreate stands for a create whose recovery finds a remote that has
// already ended, as RunPod's FindByExternalName can.
type endedOnCreate struct {
	*FakeProvider
	code int
}

func (p *endedOnCreate) Create(ctx context.Context, key string, request WorkloadRequest) (RemoteResource, error) {
	remote, err := p.FakeProvider.Create(ctx, key, request)
	if err != nil {
		return remote, err
	}
	if err := p.FakeProvider.SetExitCode(remote.ID, p.code); err != nil {
		return RemoteResource{}, err
	}
	return p.FakeProvider.Get(ctx, remote.ID)
}

func TestExitCodeOfARemoteThatEndedDuringCreateIsRecorded(t *testing.T) {
	t.Parallel()

	provider := &endedOnCreate{FakeProvider: NewFakeProvider("runpod"), code: 3}
	_, store, _ := newRestartTestService(t, provider, RestartPolicyNever)
	stored, err := store.GetByWorkloadUID(context.Background(), "default", "pod-restart")
	if err != nil || stored.ExitCode == nil || *stored.ExitCode != 3 {
		t.Fatalf("stored exit code = %v err=%v, want 3", stored.ExitCode, err)
	}
}
