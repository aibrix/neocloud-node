package core

import (
	"context"
	"errors"
	"fmt"
)

type RemoteResourceLister interface {
	ListRemoteResources(ctx context.Context) ([]RemoteResource, error)
}

type RemoteResourceCleaner interface {
	RemoteResourceLister
	Delete(ctx context.Context, remoteID string) error
}

// ManagedResourceNamer returns the same external name that Create assigns to a
// workload. Providers with naming limits can override ManagedExternalName.
type ManagedResourceNamer interface {
	ManagedResourceName(idempotencyKey string) string
}

type OrphanSweeper struct {
	Store    BindingStore
	Provider RemoteResourceCleaner
	DryRun   bool
	// ProviderName scopes binding matches when the store serves multiple providers.
	ProviderName string
}

type OrphanSweepReport struct {
	ObservedRemoteResources int
	ActiveBindings          int
	Deferred                int
	Orphans                 []RemoteResource
	Deleted                 []RemoteResource
	DeleteErrors            []OrphanDeleteError
}

type OrphanDeleteError struct {
	RemoteID string
	Err      error
}

func (e OrphanDeleteError) Error() string {
	if e.Err == nil {
		return e.RemoteID
	}
	return fmt.Sprintf("%s: %v", e.RemoteID, e.Err)
}

func (s OrphanSweeper) Sweep(ctx context.Context) (OrphanSweepReport, error) {
	if err := ctx.Err(); err != nil {
		return OrphanSweepReport{}, err
	}
	if s.Store == nil {
		return OrphanSweepReport{}, errors.New("missing binding store")
	}
	if s.Provider == nil {
		return OrphanSweepReport{}, errors.New("missing provider")
	}
	remotes, err := s.Provider.ListRemoteResources(ctx)
	if err != nil {
		return OrphanSweepReport{}, fmt.Errorf("list remote resources: %w", err)
	}
	report := OrphanSweepReport{ObservedRemoteResources: len(remotes)}
	// Read bindings after the provider inventory so creations recorded during
	// the remote list are visible to this sweep.
	bindings, err := s.Store.List(ctx)
	if err != nil {
		return report, fmt.Errorf("list bindings: %w", err)
	}

	externalNameFor := ManagedExternalName
	if namer, ok := s.Provider.(ManagedResourceNamer); ok {
		externalNameFor = namer.ManagedResourceName
	}
	boundRemoteIDs := make(map[string]bool)
	unplacedRemoteIDs := make(map[string]bool)
	unresolvedWorkloadKeys := make(map[string]bool)
	unresolvedExternalNames := make(map[string]bool)
	for _, binding := range bindings {
		if binding.Phase == BindingDeleted {
			continue
		}
		switch {
		case binding.RemoteID == "":
			if binding.WorkloadUID == "" {
				continue
			}
			// A create can already be visible remotely while its binding is
			// unresolved. Any configured provider could be the fallback.
			workloadKey := idempotencyKey(binding)
			unresolvedWorkloadKeys[workloadKey] = true
			unresolvedExternalNames[externalNameFor(workloadKey)] = true
		case s.ProviderName == "" || binding.Placement.Provider == s.ProviderName:
			boundRemoteIDs[binding.RemoteID] = true
		case binding.Placement.Provider == "":
			unplacedRemoteIDs[binding.RemoteID] = true
		}
	}

	report.ActiveBindings = len(boundRemoteIDs)
	var joined error
	for _, remote := range remotes {
		if remote.ID == "" || remote.Phase == RemoteDeleted || !isManagedRemote(remote) {
			continue
		}
		if boundRemoteIDs[remote.ID] {
			continue
		}
		if unplacedRemoteIDs[remote.ID] || unresolvedWorkloadKeys[remote.IdempotencyKey] || unresolvedExternalNames[remote.ExternalName] {
			report.Deferred++
			continue
		}
		report.Orphans = append(report.Orphans, remote)
		if s.DryRun {
			continue
		}
		if err := ctx.Err(); err != nil {
			return report, errors.Join(joined, err)
		}
		if err := s.Provider.Delete(ctx, remote.ID); err != nil && !errors.Is(err, ErrRemoteNotFound) {
			deleteErr := OrphanDeleteError{RemoteID: remote.ID, Err: err}
			report.DeleteErrors = append(report.DeleteErrors, deleteErr)
			joined = errors.Join(joined, deleteErr)
			continue
		}
		report.Deleted = append(report.Deleted, remote)
	}
	return report, joined
}

func isManagedRemote(remote RemoteResource) bool {
	return remote.IdempotencyKey != "" || IsManagedExternalName(remote.ExternalName)
}
