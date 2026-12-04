package core

import (
	"context"
	"errors"
	"slices"
	"testing"
)

func TestOrphanSweeperDeletesManagedRemoteWithoutBinding(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := NewMemoryBindingStore()
	provider := &sweeperProvider{
		remotes: []RemoteResource{
			{ID: "live", ExternalName: ManagedExternalName("default/live"), Provider: "runpod"},
			{ID: "orphan", ExternalName: ManagedExternalName("default/orphan"), Provider: "runpod"},
			{ID: "manual", ExternalName: "manual-resource", Provider: "runpod"},
		},
		onList: func() {
			_, _, err := store.CreateOrGet(ctx, Binding{
				Namespace:   "default",
				Name:        "live",
				WorkloadUID: "live",
				RemoteID:    "live",
				Placement:   Placement{Provider: "runpod"},
				Phase:       BindingRunning,
			})
			if err != nil {
				t.Fatalf("CreateOrGet() error = %v", err)
			}
		},
	}

	report, err := (OrphanSweeper{Store: store, Provider: provider}).Sweep(ctx)
	if err != nil {
		t.Fatalf("Sweep() error = %v", err)
	}
	if len(report.Orphans) != 1 || report.Orphans[0].ID != "orphan" {
		t.Fatalf("orphans = %#v, want orphan only", report.Orphans)
	}
	if len(provider.deleted) != 1 || provider.deleted[0] != "orphan" {
		t.Fatalf("deleted = %#v, want orphan", provider.deleted)
	}
}

func TestOrphanSweeperDryRunDoesNotDelete(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	provider := &sweeperProvider{
		remotes: []RemoteResource{
			{ID: "orphan", ExternalName: ManagedExternalName("default/orphan"), Provider: "runpod"},
		},
	}

	report, err := (OrphanSweeper{
		Store:        NewMemoryBindingStore(),
		ProviderName: "runpod",
		Provider:     provider,
		DryRun:       true,
	}).Sweep(ctx)
	if err != nil {
		t.Fatalf("Sweep() error = %v", err)
	}
	if len(report.Orphans) != 1 || len(provider.deleted) != 0 {
		t.Fatalf("orphans/deleted = %#v/%#v, want one orphan and no deletes", report.Orphans, provider.deleted)
	}
}

func TestOrphanSweeperConfinesBindingIDsToTheirProvider(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := NewMemoryBindingStore()
	for _, binding := range []Binding{
		{Namespace: "default", WorkloadUID: "placed", RemoteID: "shared", Placement: Placement{Provider: "runpod"}},
		{Namespace: "default", WorkloadUID: "legacy", RemoteID: "unplaced", Request: WorkloadRequest{Provider: "runpod"}},
		{Namespace: "default", WorkloadUID: "creating", Request: WorkloadRequest{Provider: "runpod"}},
		{Namespace: "default", WorkloadUID: "deleted", RemoteID: "leaked", Placement: Placement{Provider: "lambda"}, Phase: BindingDeleted},
	} {
		if _, _, err := store.CreateOrGet(ctx, binding); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name    string
		deleted []string
		active  int
	}{
		{name: "runpod", active: 1},
		{name: "lambda", deleted: []string{"shared", "leaked"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := &sweeperProvider{remotes: []RemoteResource{
				{ID: "shared", ExternalName: ManagedExternalName("default/placed")},
				{ID: "unplaced", ExternalName: ManagedExternalName("default/legacy")},
				{ID: "creating", ExternalName: ManagedExternalName("default/creating")},
			}}
			if tc.name == "lambda" {
				provider.remotes = append(provider.remotes, RemoteResource{ID: "leaked", ExternalName: ManagedExternalName("default/deleted")})
			}
			report, err := (OrphanSweeper{Store: store, ProviderName: tc.name, Provider: provider}).Sweep(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if report.ActiveBindings != tc.active || report.Deferred != 2 || !slices.Equal(provider.deleted, tc.deleted) {
				t.Fatalf("report = %+v, deleted = %v, want active = %d, deferred = 2, deleted = %v", report, provider.deleted, tc.active, tc.deleted)
			}
		})
	}
}

func TestOrphanSweeperSkipsDeletionOnBindingListError(t *testing.T) {
	t.Parallel()

	wantErr := errors.New("store unavailable")
	provider := &sweeperProvider{remotes: []RemoteResource{{ID: "orphan", IdempotencyKey: "test-key"}}}
	report, err := (OrphanSweeper{
		Store:        sweepFailingStore{err: wantErr},
		ProviderName: "runpod",
		Provider:     provider,
	}).Sweep(context.Background())
	if !errors.Is(err, wantErr) || report.ObservedRemoteResources != 1 || len(provider.deleted) != 0 {
		t.Fatalf("report = %+v, error = %v, deleted = %v", report, err, provider.deleted)
	}
}

type sweepFailingStore struct {
	BindingStore
	err error
}

func (s sweepFailingStore) List(context.Context) ([]Binding, error) {
	return nil, s.err
}

type sweeperProvider struct {
	remotes []RemoteResource
	deleted []string
	onList  func()
}

func (p *sweeperProvider) ListRemoteResources(ctx context.Context) ([]RemoteResource, error) {
	if p.onList != nil {
		p.onList()
	}
	return append([]RemoteResource(nil), p.remotes...), nil
}

func (p *sweeperProvider) Delete(ctx context.Context, remoteID string) error {
	p.deleted = append(p.deleted, remoteID)
	return nil
}
