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
			{ID: "live", ExternalName: ManagedExternalName(ManagedIdempotencyKey("cluster-a", "default", "live")), Provider: "runpod"},
			{ID: "orphan", ExternalName: ManagedExternalName(ManagedIdempotencyKey("cluster-a", "default", "orphan")), Provider: "runpod"},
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

	report, err := (OrphanSweeper{Store: store, Provider: provider, ClusterID: "cluster-a"}).Sweep(ctx)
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
			{ID: "orphan", ExternalName: ManagedExternalName(ManagedIdempotencyKey("cluster-a", "default", "orphan")), Provider: "runpod"},
		},
	}

	report, err := (OrphanSweeper{
		Store:        NewMemoryBindingStore(),
		ProviderName: "runpod",
		Provider:     provider,
		ClusterID:    "cluster-a",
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
				{ID: "shared", ExternalName: ManagedExternalName(ManagedIdempotencyKey("cluster-a", "default", "placed"))},
				{ID: "unplaced", ExternalName: ManagedExternalName(ManagedIdempotencyKey("cluster-a", "default", "legacy"))},
				{ID: "creating", ExternalName: ManagedExternalName(ManagedIdempotencyKey("cluster-a", "default", "creating"))},
			}}
			if tc.name == "lambda" {
				provider.remotes = append(provider.remotes, RemoteResource{ID: "leaked", ExternalName: ManagedExternalName(ManagedIdempotencyKey("cluster-a", "default", "deleted"))})
			}
			report, err := (OrphanSweeper{Store: store, ProviderName: tc.name, Provider: provider, ClusterID: "cluster-a"}).Sweep(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if report.ActiveBindings != tc.active || report.Deferred != 2 || !slices.Equal(provider.deleted, tc.deleted) {
				t.Fatalf("report = %+v, deleted = %v, want active = %d, deferred = 2, deleted = %v", report, provider.deleted, tc.active, tc.deleted)
			}
		})
	}
}

func TestOrphanSweeperScopesDeletionByClusterIdentity(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	provider := &sweeperProvider{
		remotes: []RemoteResource{
			{ID: "same", ExternalName: ManagedExternalName(ManagedIdempotencyKey("cluster-a", "default", "same")), Provider: "runpod"},
			{ID: "foreign", ExternalName: ManagedExternalName(ManagedIdempotencyKey("cluster-b", "default", "foreign")), Provider: "runpod"},
			{ID: "missing", ExternalName: ManagedExternalName("default/legacy"), Provider: "runpod"},
			{ID: "masquerade", ExternalName: ManagedExternalName("cid-" + ClusterTag("cluster-a") + "/uid-legacy"), Provider: "runpod"},
			{
				ID:             "conflict",
				ExternalName:   ManagedExternalName(ManagedIdempotencyKey("cluster-a", "default", "conflict")),
				IdempotencyKey: ManagedIdempotencyKey("cluster-b", "default", "conflict"),
				Provider:       "lambda",
			},
			{ID: "manual", ExternalName: "manual-pod", Provider: "runpod"},
		},
	}

	report, err := (OrphanSweeper{
		Store:        NewMemoryBindingStore(),
		ProviderName: "runpod",
		Provider:     provider,
		ClusterID:    "cluster-a",
	}).Sweep(ctx)
	if err != nil {
		t.Fatalf("Sweep() error = %v", err)
	}
	if len(report.Orphans) != 1 || report.Orphans[0].ID != "same" {
		t.Fatalf("orphans = %#v, want [same]", report.Orphans)
	}
	if !slices.Equal(provider.deleted, []string{"same"}) {
		t.Fatalf("deleted = %v, want [same]", provider.deleted)
	}
	if len(report.Foreign) != 2 || report.Foreign[0].ID != "foreign" || report.Foreign[1].ID != "conflict" {
		t.Fatalf("foreign = %#v, want [foreign conflict]", report.Foreign)
	}
	if len(report.MissingClusterID) != 2 || report.MissingClusterID[0].ID != "missing" || report.MissingClusterID[1].ID != "masquerade" {
		t.Fatalf("missingClusterID = %#v, want [missing masquerade]", report.MissingClusterID)
	}
}

func TestOrphanSweeperWithoutClusterIDNeverDeletes(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	provider := &sweeperProvider{
		remotes: []RemoteResource{
			{ID: "tagged", ExternalName: ManagedExternalName(ManagedIdempotencyKey("cluster-a", "default", "tagged"))},
			{ID: "untagged", ExternalName: ManagedExternalName("default/untagged")},
		},
	}

	report, err := (OrphanSweeper{
		Store:    NewMemoryBindingStore(),
		Provider: provider,
	}).Sweep(ctx)
	if err != nil {
		t.Fatalf("Sweep() error = %v", err)
	}
	if len(report.Orphans) != 0 || len(provider.deleted) != 0 {
		t.Fatalf("orphans/deleted = %#v/%#v, want none when ClusterID is empty", report.Orphans, provider.deleted)
	}
	if len(report.Foreign) != 1 || report.Foreign[0].ID != "tagged" {
		t.Fatalf("foreign = %#v, want [tagged]", report.Foreign)
	}
	if len(report.MissingClusterID) != 1 || report.MissingClusterID[0].ID != "untagged" {
		t.Fatalf("missingClusterID = %#v, want [untagged]", report.MissingClusterID)
	}
}

func TestLifecycleServiceEmbedsClusterIDInExternalName(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := NewMemoryBindingStore()
	provider := NewFakeProvider("fake")
	service := NewLifecycleService(store, provider, WithClusterID("prod-us1"))

	binding, err := service.EnsureCreated(ctx, Binding{
		Namespace:   "default",
		Name:        "worker",
		WorkloadUID: "uid-1",
		Request:     WorkloadRequest{Image: "busybox:1.36", GPUCount: 1, Provider: "fake"},
	})
	if err != nil {
		t.Fatalf("EnsureCreated() error = %v", err)
	}
	remote, err := provider.Get(ctx, binding.RemoteID)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	wantTag := ClusterTag("prod-us1")
	if got := ClusterTagFromExternalName(remote.ExternalName); got != wantTag {
		t.Fatalf("ClusterTagFromExternalName(%q) = %q, want %q", remote.ExternalName, got, wantTag)
	}
	if got := WorkloadIdentityFromIdempotencyKey(remote.IdempotencyKey); got != "default/uid-1" {
		t.Fatalf("WorkloadIdentityFromIdempotencyKey(%q) = %q, want default/uid-1", remote.IdempotencyKey, got)
	}
	if got := ClusterTagFromIdempotencyKey("-cid-0123456789ab/uid-1"); got != "" {
		t.Fatalf("ClusterTagFromIdempotencyKey(2-part) = %q, want empty", got)
	}
	if got := WorkloadIdentityFromIdempotencyKey("-cid-0123456789ab/uid-1"); got != "-cid-0123456789ab/uid-1" {
		t.Fatalf("WorkloadIdentityFromIdempotencyKey(2-part) = %q, want unchanged", got)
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
