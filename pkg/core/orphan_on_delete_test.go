package core

import (
	"context"
	"errors"
	"testing"
)

// namedFinder stands for a provider that can find a remote workload by the
// external name Create derives from the idempotency key.
type namedFinder struct {
	*FakeProvider
	findCalls int
}

func (p *namedFinder) ManagedResourceName(idempotencyKey string) string {
	return ManagedExternalName(idempotencyKey)
}

func (p *namedFinder) FindByExternalName(ctx context.Context, name string) (RemoteResource, error) {
	p.findCalls++
	remotes, err := p.ListRemoteResources(ctx)
	if err != nil {
		return RemoteResource{}, err
	}
	for _, remote := range remotes {
		if remote.ExternalName == name && remote.Phase != RemoteDeleted {
			return remote, nil
		}
	}
	return RemoteResource{}, ErrRemoteNotFound
}

func newUnrecordedRemote(t *testing.T, provider *namedFinder, binding Binding) RemoteResource {
	t.Helper()
	remote, err := provider.Create(context.Background(), idempotencyKey(binding), binding.Request)
	if err != nil {
		t.Fatal(err)
	}
	return remote
}

// A create that reached the provider but whose ID never got persisted, because
// the controller stopped in between, must not leave the remote workload running.
func TestDeleteFindsARemoteThatWasNeverRecorded(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	provider := &namedFinder{FakeProvider: NewFakeProvider("runpod")}
	store := NewMemoryBindingStore()
	service := NewLifecycleService(store, provider)
	desired := Binding{Namespace: "default", Name: "job", WorkloadUID: "uid-lost", Request: WorkloadRequest{Image: "img", GPUCount: 1, Provider: "runpod"}}
	binding, _, err := store.CreateOrGet(ctx, desired)
	if err != nil {
		t.Fatal(err)
	}
	remote := newUnrecordedRemote(t, provider, binding)

	if err := service.EnsureDeleted(ctx, "default", "uid-lost"); err != nil {
		t.Fatalf("EnsureDeleted() error = %v", err)
	}
	got, err := provider.Get(ctx, remote.ID)
	if err != nil && !errors.Is(err, ErrRemoteNotFound) {
		t.Fatal(err)
	}
	if err == nil && got.Phase != RemoteDeleted {
		t.Fatalf("remote phase = %s, want deleted", got.Phase)
	}
	if _, err := store.GetByWorkloadUID(ctx, "default", "uid-lost"); !errors.Is(err, ErrBindingNotFound) {
		t.Fatalf("binding lookup error = %v, want ErrBindingNotFound", err)
	}
}

// With no remote of that name the delete still completes, and a binding that
// already has a remote ID does not pay for a lookup.
func TestDeleteSkipsTheLookupWhenTheRemoteIsKnown(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	provider := &namedFinder{FakeProvider: NewFakeProvider("runpod")}
	service := NewLifecycleService(NewMemoryBindingStore(), provider)
	if _, err := service.EnsureCreated(ctx, Binding{Namespace: "default", Name: "job", WorkloadUID: "uid-known", Request: WorkloadRequest{Image: "img", GPUCount: 1, Provider: "runpod"}}); err != nil {
		t.Fatal(err)
	}
	before := provider.findCalls
	if err := service.EnsureDeleted(ctx, "default", "uid-known"); err != nil {
		t.Fatalf("EnsureDeleted() error = %v", err)
	}
	if provider.findCalls != before {
		t.Fatalf("find calls = %d, want no lookup for a known remote", provider.findCalls-before)
	}
}

// A create can land on a fallback provider the binding never records, so
// cleanup must search every configured provider.
func TestDeleteFindsARemoteOnAFallbackProvider(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	asked := &namedFinder{FakeProvider: NewFakeProvider("runpod")}
	fallback := &namedFinder{FakeProvider: NewFakeProvider("vast")}
	store := NewMemoryBindingStore()
	service := NewLifecycleService(store, asked, WithFallbackProviders(
		map[string]ProviderAdapter{"runpod": asked, "vast": fallback}, []string{"vast"}))
	desired := Binding{Namespace: "default", Name: "job", WorkloadUID: "uid-fallback",
		Request: WorkloadRequest{Image: "img", GPUCount: 1, Provider: "runpod"}}
	binding, _, err := store.CreateOrGet(ctx, desired)
	if err != nil {
		t.Fatal(err)
	}
	remote := newUnrecordedRemote(t, fallback, binding)

	if err := service.EnsureDeleted(ctx, "default", "uid-fallback"); err != nil {
		t.Fatalf("EnsureDeleted() error = %v", err)
	}
	got, err := fallback.Get(ctx, remote.ID)
	if err != nil && !errors.Is(err, ErrRemoteNotFound) {
		t.Fatal(err)
	}
	if err == nil && got.Phase != RemoteDeleted {
		t.Fatalf("remote phase = %s, want the fallback provider's remote deleted", got.Phase)
	}
}
