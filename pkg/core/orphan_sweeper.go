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
	// ProviderName scopes binding matches. An empty name keeps single-provider matching.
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

	resourceName := ManagedExternalName
	if namer, ok := s.Provider.(ManagedResourceNamer); ok {
		resourceName = namer.ManagedResourceName
	}
	liveRemoteIDs := make(map[string]struct{})
	unplacedRemoteIDs := make(map[string]struct{})
	unresolvedKeys := make(map[string]struct{})
	unresolvedNames := make(map[string]struct{})
	for _, binding := range bindings {
		if binding.Phase == BindingDeleted {
			continue
		}
		switch {
		case binding.RemoteID == "" && binding.WorkloadUID != "":
			// A create can already be visible remotely while its binding is
			// unresolved. Any configured provider could be the fallback.
			key := idempotencyKey(binding)
			unresolvedKeys[key] = struct{}{}
			unresolvedNames[resourceName(key)] = struct{}{}
		case binding.RemoteID != "" && (s.ProviderName == "" || binding.Placement.Provider == s.ProviderName):
			liveRemoteIDs[binding.RemoteID] = struct{}{}
		case binding.RemoteID != "" && binding.Placement.Provider == "":
			unplacedRemoteIDs[binding.RemoteID] = struct{}{}
		}
	}

	report.ActiveBindings = len(liveRemoteIDs)
	var joined error
	for _, remote := range remotes {
		if remote.ID == "" || remote.Phase == RemoteDeleted || !isManagedRemote(remote) {
			continue
		}
		if _, ok := liveRemoteIDs[remote.ID]; ok {
			continue
		}
		_, ambiguousID := unplacedRemoteIDs[remote.ID]
		_, unresolvedKey := unresolvedKeys[remote.IdempotencyKey]
		_, unresolvedName := unresolvedNames[remote.ExternalName]
		if ambiguousID || unresolvedKey || unresolvedName {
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
