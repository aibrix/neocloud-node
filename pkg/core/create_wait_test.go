package core

import (
	"context"
	"testing"
	"time"
)

// flakyCreateProvider fails the first creates with err, then creates normally.
type flakyCreateProvider struct {
	*FakeProvider
	failures int
	err      error
}

func (p *flakyCreateProvider) Create(ctx context.Context, idempotencyKey string, request WorkloadRequest) (RemoteResource, error) {
	if p.failures > 0 {
		p.failures--
		return RemoteResource{}, p.err
	}
	return p.FakeProvider.Create(ctx, idempotencyKey, request)
}

func capacityError() error {
	return &ProviderError{Provider: "runpod", Operation: "create", Class: ErrorClassCapacity, Message: "no instances available"}
}

func newWaitTestService(provider ProviderAdapter, window time.Duration, now *time.Time) *LifecycleService {
	service := NewLifecycleService(NewMemoryBindingStore(), provider, WithCreateRetryWindow(window))
	service.now = func() time.Time { return *now }
	return service
}

func waitTestBinding() Binding {
	return Binding{Namespace: "default", Name: "job", WorkloadUID: "uid-wait", Request: WorkloadRequest{
		Image: "example.com/job:latest", GPUCount: 1, Provider: "runpod",
	}}
}

func TestCapacityErrorKeepsBindingPendingUntilCreateSucceeds(t *testing.T) {
	t.Parallel()

	now := time.Unix(1_800_000_000, 0)
	provider := &flakyCreateProvider{FakeProvider: NewFakeProvider("runpod"), failures: 2, err: capacityError()}
	service := newWaitTestService(provider, 30*time.Minute, &now)

	for attempt := 1; attempt <= 2; attempt++ {
		binding, err := service.EnsureCreated(context.Background(), waitTestBinding())
		if err == nil || binding.Phase != BindingPending || binding.RemoteID != "" {
			t.Fatalf("attempt %d: binding = %s remote=%q err=%v, want Pending without remote and an error", attempt, binding.Phase, binding.RemoteID, err)
		}
		if !CreateRetryPending(binding) {
			t.Fatalf("attempt %d: CreateRetryPending() = false, want true", attempt)
		}
		now = now.Add(time.Minute)
	}

	binding, err := service.EnsureCreated(context.Background(), waitTestBinding())
	if err != nil || binding.Phase != BindingRunning || binding.RemoteID == "" {
		t.Fatalf("binding = %s remote=%q err=%v, want Running with a remote", binding.Phase, binding.RemoteID, err)
	}
	if CreateRetryPending(binding) || provider.CreateCount() != 1 {
		t.Fatalf("retry pending=%v creates=%d, want false/1", CreateRetryPending(binding), provider.CreateCount())
	}
}

func TestCapacityErrorFailsAfterRetryWindow(t *testing.T) {
	t.Parallel()

	now := time.Unix(1_800_000_000, 0)
	provider := &flakyCreateProvider{FakeProvider: NewFakeProvider("runpod"), failures: 100, err: capacityError()}
	service := newWaitTestService(provider, 30*time.Minute, &now)

	if binding, _ := service.EnsureCreated(context.Background(), waitTestBinding()); binding.Phase != BindingPending {
		t.Fatalf("first attempt phase = %s, want Pending", binding.Phase)
	}
	now = now.Add(31 * time.Minute)
	binding, err := service.EnsureCreated(context.Background(), waitTestBinding())
	if err == nil || binding.Phase != BindingFailed || CreateRetryPending(binding) {
		t.Fatalf("binding = %s pending=%v err=%v, want Failed after the window", binding.Phase, CreateRetryPending(binding), err)
	}
}

func TestCreateErrorsThatCannotWaitFailAtOnce(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name   string
		window time.Duration
		err    error
	}{
		{"auth error", 30 * time.Minute, &ProviderError{Provider: "runpod", Operation: "create", Class: ErrorClassAuth, Message: "unauthorized"}},
		{"waiting disabled", 0, capacityError()},
		// The remote may have been created; another create could duplicate it.
		{"timeout", 30 * time.Minute, &ProviderError{Provider: "runpod", Operation: "create", Class: ErrorClassTimeout, Message: "deadline exceeded"}},
		{"transient error", 30 * time.Minute, &ProviderError{Provider: "runpod", Operation: "create", Class: ErrorClassTransient, Message: "bad gateway"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Unix(1_800_000_000, 0)
			provider := &flakyCreateProvider{FakeProvider: NewFakeProvider("runpod"), failures: 1, err: tt.err}
			binding, err := newWaitTestService(provider, tt.window, &now).EnsureCreated(context.Background(), waitTestBinding())
			if err == nil || binding.Phase != BindingFailed || CreateRetryPending(binding) {
				t.Fatalf("binding = %s pending=%v err=%v, want Failed at once", binding.Phase, CreateRetryPending(binding), err)
			}
		})
	}
}

func TestCreateRetriesKeepTheLatestAttempts(t *testing.T) {
	t.Parallel()

	now := time.Unix(1_800_000_000, 0)
	provider := &flakyCreateProvider{FakeProvider: NewFakeProvider("runpod"), failures: 100, err: capacityError()}
	service := newWaitTestService(provider, time.Hour, &now)
	var binding Binding
	for range 3 * maxRecordedAttempts {
		binding, _ = service.EnsureCreated(context.Background(), waitTestBinding())
		now = now.Add(time.Second)
	}
	if len(binding.Attempts) != maxRecordedAttempts || binding.Phase != BindingPending {
		t.Fatalf("attempts = %d phase=%s, want %d/Pending", len(binding.Attempts), binding.Phase, maxRecordedAttempts)
	}
}
