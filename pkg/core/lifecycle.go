package core

import (
	"context"
	"errors"
	"hash/fnv"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type LifecycleService struct {
	// Bounded lock stripes serialize remote operations for each binding locally.
	locks                  [64]sync.Mutex
	terminalCleanupDelay   time.Duration
	createRetryWindow      time.Duration
	runnerBootstrapTimeout time.Duration
	onRemoteCleanup        func(Binding)
	now                    func() time.Time
	store                  BindingStore
	provider               ProviderAdapter
	providers              map[string]ProviderAdapter
	fallbackOrder          []string
	guard                  *LaunchGuard
	candidatePlanner       CreateCandidatePlanner
	envReader              EnvSourceReader
	clusterID              string
}

type LifecycleOption func(*LifecycleService)

type CreateCandidate struct {
	Provider            string
	Request             WorkloadRequest
	EstimatedHourlyCost float64
	CostSource          string
}

type CreateCandidatePlanner interface {
	CreateCandidates(ctx context.Context, binding Binding) ([]CreateCandidate, error)
}

func NewLifecycleService(store BindingStore, provider ProviderAdapter, options ...LifecycleOption) *LifecycleService {
	service := &LifecycleService{
		store:    store,
		now:      time.Now,
		provider: provider,
	}
	for _, option := range options {
		option(service)
	}
	return service
}

// WithRunnerBootstrapTimeout fails a running binding when no VM runner callback
// is received within timeout after StartedAt. Zero disables the timeout.
func WithRunnerBootstrapTimeout(timeout time.Duration) LifecycleOption {
	return func(service *LifecycleService) {
		if timeout > 0 {
			service.runnerBootstrapTimeout = timeout
		}
	}
}

// WithCreateRetryWindow keeps a binding Pending after a create fails because
// the provider has no capacity or limits the request rate, until the
// window has passed since its first attempt. Zero fails the binding at once.
func WithCreateRetryWindow(window time.Duration) LifecycleOption {
	return func(service *LifecycleService) {
		service.createRetryWindow = window
	}
}

// createCanWait reports a create the provider refused without creating
// anything, so that trying again cannot duplicate a remote. A timeout or a
// transient error may follow a create that succeeded, so it does not wait.
func createCanWait(err error) bool {
	class := ClassifyError(err)
	return class == ErrorClassCapacity || class == ErrorClassRateLimited
}

// CreateRetryPending reports a binding whose create failed and is to be tried
// again.
func CreateRetryPending(binding Binding) bool {
	return binding.Phase == BindingPending && binding.RemoteID == "" && !binding.Deleting && len(binding.Attempts) > 0
}

func WithLaunchGuard(guard LaunchGuard) LifecycleOption {
	return func(service *LifecycleService) {
		service.guard = &guard
	}
}

func WithFallbackProviders(providers map[string]ProviderAdapter, fallbackOrder []string) LifecycleOption {
	return func(service *LifecycleService) {
		if len(providers) > 0 {
			service.providers = make(map[string]ProviderAdapter, len(providers))
			for name, provider := range providers {
				if name == "" || provider == nil {
					continue
				}
				service.providers[name] = provider
			}
		}
		service.fallbackOrder = append([]string(nil), fallbackOrder...)
	}
}

// WithEnvSourceReader resolves Secret and ConfigMap environment references when
// the remote workload is created.
func WithEnvSourceReader(reader EnvSourceReader) LifecycleOption {
	return func(service *LifecycleService) {
		service.envReader = reader
	}
}

func WithCreateCandidatePlanner(planner CreateCandidatePlanner) LifecycleOption {
	return func(service *LifecycleService) {
		service.candidatePlanner = planner
	}
}

// WithClusterID embeds a cluster identity tag into workload idempotency keys
// and external names so the orphan sweeper can distinguish this cluster's
// remote resources from other control planes sharing the same provider account.
func WithClusterID(clusterID string) LifecycleOption {
	return func(service *LifecycleService) {
		service.clusterID = clusterID
	}
}

func (s *LifecycleService) EnsureCreated(ctx context.Context, desired Binding) (Binding, error) {
	return s.EnsureCreatedWithFallbackObserver(ctx, desired, nil)
}

func (s *LifecycleService) EnsureCreatedWithFallbackObserver(ctx context.Context, desired Binding, onFallback func(from, to CreateCandidate, class ErrorClass)) (Binding, error) {
	unlock := s.lockBinding(desired.Namespace, desired.WorkloadUID)
	defer unlock()
	binding, _, err := s.store.CreateOrGet(ctx, desired)
	if err != nil {
		return Binding{}, err
	}
	if binding.RemoteID != "" {
		return binding, nil
	}
	if s.guard != nil {
		if err := s.guard.Validate(binding.Request); err != nil {
			binding.Phase = BindingFailed
			binding.LastError = err.Error()
			SetCondition(&binding, BindingCondition{
				Type:    ConditionUnsupportedSpec,
				Status:  ConditionTrue,
				Reason:  ClassifyError(err).String(),
				Message: err.Error(),
			})
			_ = s.persistBinding(ctx, &binding)
			return binding, err
		}
	}

	remote, candidate, err := s.createWithFallback(ctx, &binding, onFallback)
	if err != nil {
		if s.createRetryWindow > 0 && createCanWait(err) && s.now().Sub(binding.Attempts[0].Timestamp) < s.createRetryWindow {
			binding.Phase = BindingPending
		}
		_ = s.persistBinding(ctx, &binding)
		return binding, err
	}
	request := candidate.Request

	binding.RemoteID = remote.ID
	binding.Phase = bindingPhaseFromRemote(remote.Phase)
	if remote.ExitCode != nil {
		// Recovery after a create error can find a remote that already ended.
		binding.ExitCode = remote.ExitCode
	}
	binding.Placement.Provider = remote.Provider
	if binding.Placement.Provider == "" {
		binding.Placement.Provider = request.Provider
	}
	binding.Placement.Region = defaultString(remote.Request.RegionHint, request.RegionHint)
	binding.Placement.GPUType = defaultString(remote.Request.GPUType, request.GPUType)
	if resolvedMarket := canonicalMarketType(defaultString(remote.Request.MarketType, request.MarketType)); resolvedMarket != "" {
		binding.Request.MarketType = resolvedMarket
	}
	binding.LastError = ""
	recordCreateSuccess(&binding)
	if remote.RunnerCallbackExpected {
		SetCondition(&binding, BindingCondition{
			Type:               ConditionRunnerCallback,
			Status:             ConditionFalse,
			Reason:             "RunnerPending",
			Message:            "waiting for VM runner callback",
			LastTransitionTime: s.now(),
		})
	}
	recordRemoteFailure(&binding, remote)
	recordCandidateCost(&binding, candidate)
	recordRemoteCost(&binding, remote)
	recordRemoteEndpoints(&binding, remote)
	recordStartedAt(&binding, s.now())
	if err := s.persistBinding(ctx, &binding); err != nil {
		return Binding{}, err
	}
	return binding, nil
}

func (s *LifecycleService) createWithFallback(ctx context.Context, binding *Binding, onFallback func(from, to CreateCandidate, class ErrorClass)) (RemoteResource, CreateCandidate, error) {
	var lastErr error
	candidates, err := s.createCandidates(ctx, *binding)
	if err != nil {
		recordProviderFailure(binding, s.now(), binding.Request.Provider, binding.Request.RegionHint, "PlacementFailed", err)
		return RemoteResource{}, CreateCandidate{Provider: binding.Request.Provider, Request: binding.Request}, err
	}
	// Resolved values are passed to the provider only; the binding keeps the
	// references so that Secret values are never stored in its status.
	env, err := ResolveEnv(ctx, s.envReader, binding.Namespace, binding.Request)
	if err != nil {
		recordProviderFailure(binding, s.now(), binding.Request.Provider, binding.Request.RegionHint, "EnvResolutionFailed", err)
		return RemoteResource{}, CreateCandidate{Provider: binding.Request.Provider, Request: binding.Request}, err
	}
	registryAuth, err := ResolveRegistryAuth(ctx, s.envReader, binding.Namespace, binding.Request)
	if err != nil {
		recordProviderFailure(binding, s.now(), binding.Request.Provider, binding.Request.RegionHint, "RegistryAuthResolutionFailed", err)
		return RemoteResource{}, CreateCandidate{Provider: binding.Request.Provider, Request: binding.Request}, err
	}
	for index, candidate := range candidates {
		adapter := s.providerFor(candidate.Provider)
		if adapter == nil {
			lastErr = &ProviderError{
				Provider:  candidate.Provider,
				Operation: "create",
				Class:     ErrorClassUnsupportedSpec,
				Message:   "provider adapter is not configured",
			}
			recordProviderFailure(binding, s.now(), candidate.Provider, candidate.Request.RegionHint, "CreateFailed", lastErr)
			return RemoteResource{}, candidate, lastErr
		}
		if index > 0 && onFallback != nil {
			onFallback(candidates[index-1], candidate, ClassifyError(lastErr))
		}
		remote, err := adapter.Create(ctx, s.idempotencyKey(*binding), requestWithSecrets(candidate.Request, env, registryAuth))
		if err == nil {
			return remote, candidate, nil
		}
		lastErr = err
		recordProviderFailure(binding, s.now(), candidate.Provider, candidate.Request.RegionHint, "CreateFailed", err)
		if index == len(candidates)-1 || !AllowsFallback(err) {
			return RemoteResource{}, candidate, err
		}
	}
	if lastErr == nil {
		lastErr = errors.New("no provider candidate configured")
	}
	return RemoteResource{}, CreateCandidate{Provider: binding.Request.Provider, Request: binding.Request}, lastErr
}

func requestWithSecrets(request WorkloadRequest, env map[string]string, registryAuth *RegistryCredentials) WorkloadRequest {
	request.Env = env
	request.EnvRefs = nil
	request.EnvFrom = nil
	request.RegistryAuth = registryAuth
	return request
}

func (s *LifecycleService) SyncStatus(ctx context.Context, namespace string, workloadUID string) (Binding, error) {
	return s.syncStatus(ctx, namespace, workloadUID, nil)
}

// SyncStatusWithSnapshot uses one periodic provider snapshot while retaining the
// same binding update and remote-not-found semantics as a direct SyncStatus.
func (s *LifecycleService) SyncStatusWithSnapshot(ctx context.Context, namespace string, workloadUID string, snapshot RemoteStatusSnapshot) (Binding, error) {
	return s.syncStatus(ctx, namespace, workloadUID, &snapshot)
}

func (s *LifecycleService) syncStatus(ctx context.Context, namespace string, workloadUID string, snapshot *RemoteStatusSnapshot) (Binding, error) {
	unlock := s.lockBinding(namespace, workloadUID)
	defer unlock()
	binding, err := s.store.GetByWorkloadUID(ctx, namespace, workloadUID)
	if err != nil {
		return Binding{}, err
	}
	if binding.RemoteID == "" || binding.Deleting {
		return binding, nil
	}
	if isTerminalBindingPhase(binding.Phase) {
		return s.cleanupTerminal(ctx, binding)
	}

	provider := s.providerForBinding(binding)
	if provider == nil {
		err := &ProviderError{
			Provider:  selectedProvider(binding),
			Operation: "get",
			Class:     ErrorClassUnsupportedSpec,
			Message:   "provider adapter is not configured",
		}
		return binding, err
	}
	var remote RemoteResource
	if snapshot == nil {
		remote, err = provider.Get(ctx, binding.RemoteID)
	} else {
		remote, err = snapshot.lookup(ctx, selectedProvider(binding), provider, binding.RemoteID)
	}
	if err != nil {
		if errors.Is(err, ErrRemoteNotFound) {
			binding.Phase = BindingFailed
			binding.LastError = ErrRemoteNotFound.Error()
			SetCondition(&binding, BindingCondition{
				Type:    ConditionRemoteDeleted,
				Status:  ConditionTrue,
				Reason:  string(ErrorClassRemoteNotFound),
				Message: "remote resource is missing; it may have been deleted outside the controller",
			})
			clearStoppedEndpoints(&binding)
			if err := s.persistBinding(ctx, &binding); err != nil {
				return Binding{}, err
			}
		}
		return binding, err
	}

	binding.Phase = bindingPhaseFromRemote(remote.Phase)
	if binding.Placement.GPUType == "" && remote.Request.GPUType != "" {
		binding.Placement.GPUType = remote.Request.GPUType
	}
	if binding.Placement.Region == "" && remote.Request.RegionHint != "" {
		binding.Placement.Region = remote.Request.RegionHint
	}
	if resolvedMarket := canonicalMarketType(remote.Request.MarketType); resolvedMarket != "" {
		binding.Request.MarketType = resolvedMarket
	}
	recordStartedAt(&binding, s.now())
	recordRemoteFailure(&binding, remote)
	if remote.ExitCode != nil {
		binding.ExitCode = remote.ExitCode
	}
	recordRemoteCost(&binding, remote)
	recordRemoteEndpoints(&binding, remote)
	if err := handleContainerRestart(ctx, provider, &binding, remote); err != nil {
		_ = s.persistBinding(ctx, &binding)
		return binding, err
	}
	s.applyRunnerBootstrapTimeout(&binding)
	clearStoppedEndpoints(&binding)
	if err := s.persistBinding(ctx, &binding); err != nil {
		return Binding{}, err
	}
	return binding, nil
}

const (
	// ReasonContainerExited marks a Pod whose container exited and was
	// restarted in place by the provider, which its restartPolicy forbids.
	ReasonContainerExited = "ContainerExited"
	reasonStopFailed      = "StopFailed"
)

// handleContainerRestart applies the Pod restartPolicy when the provider
// reports that it restarted the container in place, that is when its restart
// count exceeds the one recorded on the binding. The reported uptime is not
// used: RunPod's can go backwards without a restart. With Always, or when the
// provider applies the Pod's restartPolicy itself, that matches kubelet and is
// only counted. Otherwise, with Never or OnFailure, the original command has
// finished; the controller stops the remote workload so that it does not run
// again, and fails the Pod. The exit code is not known, so the Pod cannot be
// reported as Succeeded. The restart is recorded only after the stop
// succeeds, and a failed stop is retried on the next sync.
func handleContainerRestart(ctx context.Context, provider ProviderAdapter, binding *Binding, remote RemoteResource) error {
	if binding == nil {
		return nil
	}
	policy := binding.Request.RestartPolicy
	providerApplies := remote.ContainerRestartPolicy != "" && string(remote.ContainerRestartPolicy) == policy
	if remote.Phase != RemoteRunning {
		// The remote may have restarted and stopped since the last sync.
		if providerApplies && remote.ContainerRestarts > binding.RestartCount {
			binding.RestartCount = remote.ContainerRestarts
		}
		return nil
	}
	if remote.ContainerUptime > 0 {
		binding.ContainerUptime = remote.ContainerUptime
	}
	if remote.ContainerRestarts <= binding.RestartCount && !stopPending(binding) {
		return nil
	}

	if policy == string(RestartPolicyAlways) || providerApplies {
		binding.RestartCount = remote.ContainerRestarts
		return nil
	}

	if err := stopRemote(ctx, provider, binding.RemoteID); err != nil {
		message := "the container exited and the provider restarted it; stopping the remote workload failed: " + err.Error()
		binding.LastError = message
		SetCondition(binding, BindingCondition{
			Type:    ConditionProviderError,
			Status:  ConditionTrue,
			Reason:  reasonStopFailed,
			Message: message,
		})
		return err
	}
	binding.RestartCount = remote.ContainerRestarts
	binding.Phase = BindingFailed
	message := "the container exited and the provider restarted it, which restartPolicy " +
		defaultString(binding.Request.RestartPolicy, string(RestartPolicyNever)) +
		" does not allow; the remote workload was stopped. The exit code is not available"
	binding.LastError = message
	for _, conditionType := range []ConditionType{ConditionReady, ConditionProviderError} {
		status := ConditionTrue
		if conditionType == ConditionReady {
			status = ConditionFalse
		}
		SetCondition(binding, BindingCondition{
			Type:    conditionType,
			Status:  status,
			Reason:  ReasonContainerExited,
			Message: message,
		})
	}
	return nil
}

// stopPending reports a restart whose stop failed, so that the stop is retried
// on the next sync.
func stopPending(binding *Binding) bool {
	condition := FindCondition(binding.Conditions, ConditionProviderError)
	return condition != nil && condition.Status == ConditionTrue && condition.Reason == reasonStopFailed
}

// stopRemote stops the remote workload, or deletes it when the provider
// cannot stop one, so that a finished container stops billing compute.
func stopRemote(ctx context.Context, provider ProviderAdapter, remoteID string) error {
	if stopper, ok := provider.(RemoteStopper); ok {
		err := stopper.Stop(ctx, remoteID)
		if errors.Is(err, ErrRemoteNotFound) {
			return nil
		}
		return err
	}
	err := provider.Delete(ctx, remoteID)
	if errors.Is(err, ErrRemoteNotFound) {
		return nil
	}
	return err
}

// recordRemoteFailure explains a failed remote workload on the binding so the
// Pod reports the provider's reason instead of a generic failure.
func recordRemoteFailure(binding *Binding, remote RemoteResource) {
	if binding == nil || remote.Phase != RemoteFailed {
		return
	}
	reason := defaultString(remote.StatusReason, "RemoteFailed")
	message := defaultString(remote.StatusMessage, "remote workload failed")
	binding.LastError = message
	SetCondition(binding, BindingCondition{
		Type:    ConditionReady,
		Status:  ConditionFalse,
		Reason:  reason,
		Message: message,
	})
	if reason == ReasonPreempted {
		SetCondition(binding, BindingCondition{
			Type:    ConditionPreempted,
			Status:  ConditionTrue,
			Reason:  ReasonPreempted,
			Message: message,
		})
		return
	}
	SetCondition(binding, BindingCondition{
		Type:    ConditionProviderError,
		Status:  ConditionTrue,
		Reason:  reason,
		Message: message,
	})
}

func (s *LifecycleService) EnsureDeleted(ctx context.Context, namespace string, workloadUID string) error {
	unlock := s.lockBinding(namespace, workloadUID)
	defer unlock()
	binding, err := s.store.MarkDeleting(ctx, namespace, workloadUID)
	if err != nil {
		if errors.Is(err, ErrBindingNotFound) {
			return nil
		}
		return err
	}

	if binding.RemoteID == "" && !RemoteCleanedUp(binding) {
		// The create may have reached the provider and its ID never been
		// recorded, for example because the controller stopped in between.
		// Leaving that remote workload behind would keep billing.
		if err := s.deleteUnrecordedRemote(ctx, &binding); err != nil {
			recordDeleteFailure(&binding, err)
			_ = s.persistBinding(ctx, &binding)
			return err
		}
	}
	if binding.RemoteID != "" && !RemoteCleanedUp(binding) {
		provider := s.providerForBinding(binding)
		if provider == nil {
			err := &ProviderError{
				Provider:  selectedProvider(binding),
				Operation: "delete",
				Class:     ErrorClassUnsupportedSpec,
				Message:   "provider adapter is not configured",
			}
			recordDeleteFailure(&binding, err)
			_ = s.persistBinding(ctx, &binding)
			return err
		}
		if err := provider.Delete(ctx, binding.RemoteID); err != nil && !errors.Is(err, ErrRemoteNotFound) {
			recordDeleteFailure(&binding, err)
			_ = s.persistBinding(ctx, &binding)
			return err
		}
	}
	return s.store.CompleteDelete(ctx, namespace, workloadUID)
}

func RecordRunnerStatus(ctx context.Context, store BindingStore, namespace string, workloadUID string, status RunnerStatus) (Binding, error) {
	if err := ctx.Err(); err != nil {
		return Binding{}, err
	}
	if store == nil {
		return Binding{}, errors.New("missing binding store")
	}
	binding, err := store.GetByWorkloadUID(ctx, namespace, workloadUID)
	if err != nil {
		return Binding{}, err
	}
	if isTerminalBindingPhase(binding.Phase) || binding.Deleting {
		return binding, nil
	}
	phase := status.Phase
	if phase == "" {
		phase = runnerPhaseFromExitCode(status.ExitCode)
	}
	switch phase {
	case RunnerPhaseRunning:
		binding.Phase = BindingRunning
		binding.LastError = ""
		now := time.Now()
		recordStartedAt(&binding, now)
		reason := defaultString(status.Reason, "RunnerRunning")
		message := defaultString(status.Message, "runner is running")
		SetCondition(&binding, BindingCondition{
			Type:               ConditionReady,
			Status:             ConditionTrue,
			Reason:             reason,
			Message:            message,
			LastTransitionTime: now,
		})
		SetCondition(&binding, BindingCondition{
			Type:               ConditionRunnerCallback,
			Status:             ConditionTrue,
			Reason:             reason,
			Message:            message,
			LastTransitionTime: now,
		})
	case RunnerPhaseSucceeded:
		binding.Phase = BindingSucceeded
		binding.LastError = ""
		exitCode := 0
		binding.ExitCode = &exitCode
		SetCondition(&binding, BindingCondition{
			Type:    ConditionReady,
			Status:  ConditionTrue,
			Reason:  defaultString(status.Reason, "RunnerSucceeded"),
			Message: defaultString(status.Message, "runner completed successfully"),
		})
		SetCondition(&binding, BindingCondition{
			Type:    ConditionRunnerCallback,
			Status:  ConditionTrue,
			Reason:  defaultString(status.Reason, "RunnerSucceeded"),
			Message: defaultString(status.Message, "runner completed successfully"),
		})
		clearCreateFailureCondition(&binding, ConditionProviderError)
	case RunnerPhaseFailed:
		binding.Phase = BindingFailed
		binding.LastError = runnerFailureMessage(status.ExitCode, status.Message)
		if status.ExitCode != 0 {
			exitCode := status.ExitCode
			binding.ExitCode = &exitCode
		}
		SetCondition(&binding, BindingCondition{
			Type:    ConditionProviderError,
			Status:  ConditionTrue,
			Reason:  defaultString(status.Reason, "RunnerExitCode"),
			Message: binding.LastError,
		})
		SetCondition(&binding, BindingCondition{
			Type:    ConditionRunnerCallback,
			Status:  ConditionTrue,
			Reason:  defaultString(status.Reason, "RunnerExitCode"),
			Message: binding.LastError,
		})
	default:
		return Binding{}, &ProviderError{
			Provider:  binding.Request.Provider,
			Operation: "runner-status",
			Class:     ErrorClassUnsupportedSpec,
			Message:   "unsupported runner phase " + string(phase),
		}
	}
	clearStoppedEndpoints(&binding)
	recordTerminal(&binding, time.Now())
	return store.Update(ctx, binding)
}

func (s *LifecycleService) applyRunnerBootstrapTimeout(binding *Binding) {
	if binding == nil || s.runnerBootstrapTimeout <= 0 || binding.Phase != BindingRunning || binding.StartedAt.IsZero() {
		return
	}
	cond := FindCondition(binding.Conditions, ConditionRunnerCallback)
	if cond == nil || cond.Status != ConditionFalse {
		return
	}
	now := s.now()
	if now.Sub(binding.StartedAt) < s.runnerBootstrapTimeout {
		return
	}
	msg := "runner did not report status within " + s.runnerBootstrapTimeout.String() + " after instance started"
	binding.Phase = BindingFailed
	binding.LastError = msg
	SetCondition(binding, BindingCondition{
		Type:               ConditionProviderError,
		Status:             ConditionTrue,
		Reason:             ReasonRunnerTimeout,
		Message:            msg,
		LastTransitionTime: now,
	})
	SetCondition(binding, BindingCondition{
		Type:               ConditionReady,
		Status:             ConditionFalse,
		Reason:             ReasonRunnerTimeout,
		Message:            msg,
		LastTransitionTime: now,
	})
	recordTerminal(binding, now)
}

func runnerPhaseFromExitCode(exitCode int) RunnerPhase {
	if exitCode == 0 {
		return RunnerPhaseSucceeded
	}
	return RunnerPhaseFailed
}

func runnerFailureMessage(exitCode int, message string) string {
	if message != "" {
		return message
	}
	return "runner exited with code " + strconv.Itoa(exitCode)
}

func defaultString(value string, fallback string) string {
	if value != "" {
		return value
	}
	return fallback
}

// maxRecordedAttempts bounds the attempts kept on a binding whose create is
// retried. The first attempt is kept: it starts the retry window.
const maxRecordedAttempts = 10

func recordProviderFailure(binding *Binding, now time.Time, provider string, region string, reason string, err error) {
	if binding == nil {
		return
	}
	class := ClassifyError(err)
	binding.Phase = BindingFailed
	binding.LastError = err.Error()
	binding.Attempts = append(binding.Attempts, Attempt{
		Provider:        provider,
		Region:          region,
		Class:           class,
		Reason:          reason,
		Message:         err.Error(),
		Retryable:       IsRetryableClass(class),
		FallbackAllowed: AllowsFallbackClass(class),
		Timestamp:       now.UTC(),
	})
	if len(binding.Attempts) > maxRecordedAttempts {
		binding.Attempts = append(binding.Attempts[:1], binding.Attempts[len(binding.Attempts)-maxRecordedAttempts+1:]...)
	}
	SetCondition(binding, BindingCondition{
		Type:    conditionTypeForErrorClass(class),
		Status:  ConditionTrue,
		Reason:  string(class),
		Message: err.Error(),
	})
}

func recordCreateSuccess(binding *Binding) {
	if binding == nil {
		return
	}
	SetCondition(binding, BindingCondition{
		Type:    ConditionReady,
		Status:  ConditionTrue,
		Reason:  "RemoteCreated",
		Message: "remote resource created",
	})
	for _, conditionType := range []ConditionType{
		ConditionUnsupportedSpec,
		ConditionAuth,
		ConditionCapacity,
		ConditionProviderError,
	} {
		clearCreateFailureCondition(binding, conditionType)
	}
}

func clearCreateFailureCondition(binding *Binding, conditionType ConditionType) {
	condition := FindCondition(binding.Conditions, conditionType)
	if condition == nil || condition.Status != ConditionTrue {
		return
	}
	SetCondition(binding, BindingCondition{
		Type:    conditionType,
		Status:  ConditionFalse,
		Reason:  "RemoteCreated",
		Message: "condition cleared after successful remote create",
	})
}

func (s *LifecycleService) createCandidates(ctx context.Context, binding Binding) ([]CreateCandidate, error) {
	if s.candidatePlanner != nil {
		return s.candidatePlanner.CreateCandidates(ctx, binding)
	}

	providers := make([]string, 0, 1+len(s.fallbackOrder))
	seen := map[string]bool{}
	add := func(provider string) {
		if seen[provider] {
			return
		}
		seen[provider] = true
		providers = append(providers, provider)
	}
	add(binding.Request.Provider)
	for _, provider := range s.fallbackOrder {
		add(provider)
	}
	if len(providers) == 0 {
		providers = append(providers, "")
	}

	candidates := make([]CreateCandidate, 0, len(providers))
	for _, provider := range providers {
		request := binding.Request
		if provider != "" {
			request.Provider = provider
		}
		candidates = append(candidates, CreateCandidate{
			Provider: provider,
			Request:  request,
		})
	}
	return candidates, nil
}

// RemoteFinder is implemented by providers that can find a remote workload by
// the external name Create derives from the idempotency key.
type RemoteFinder interface {
	FindByExternalName(ctx context.Context, name string) (RemoteResource, error)
}

// deleteUnrecordedRemote looks for a remote workload this binding may have
// created without recording its ID, and deletes it.
func (s *LifecycleService) deleteUnrecordedRemote(ctx context.Context, binding *Binding) error {
	for _, provider := range s.candidateProvidersForCleanup(*binding) {
		adapter := s.providerFor(provider)
		finder, ok := adapter.(RemoteFinder)
		if !ok {
			continue
		}
		namer, ok := adapter.(ManagedResourceNamer)
		name := ManagedExternalName(idempotencyKey(*binding))
		if ok {
			name = namer.ManagedResourceName(idempotencyKey(*binding))
		}
		remote, err := finder.FindByExternalName(ctx, name)
		if err != nil {
			if errors.Is(err, ErrRemoteNotFound) {
				continue
			}
			return err
		}
		if err := adapter.Delete(ctx, remote.ID); err != nil && !errors.Is(err, ErrRemoteNotFound) {
			return err
		}
	}
	return nil
}

// candidateProvidersForCleanup lists, without repeats, every provider that may
// hold a remote workload for this binding. A create is dispatched before its
// attempt is recorded, and a fallback can land on a provider the binding never
// names, so every configured provider is searched.
func (s *LifecycleService) candidateProvidersForCleanup(binding Binding) []string {
	providers := make([]string, 0, len(binding.Attempts)+len(s.providers)+1)
	seen := map[string]bool{}
	add := func(provider string) {
		if seen[provider] {
			return
		}
		seen[provider] = true
		providers = append(providers, provider)
	}
	for _, attempt := range binding.Attempts {
		add(attempt.Provider)
	}
	add(selectedProvider(binding))
	for provider := range s.providers {
		add(provider)
	}
	return providers
}

func (s *LifecycleService) providerForBinding(binding Binding) ProviderAdapter {
	return s.providerFor(selectedProvider(binding))
}

func (s *LifecycleService) providerFor(provider string) ProviderAdapter {
	if provider != "" && len(s.providers) > 0 {
		if adapter := s.providers[provider]; adapter != nil {
			return adapter
		}
		return nil
	}
	return s.provider
}

func selectedProvider(binding Binding) string {
	if binding.Placement.Provider != "" {
		return binding.Placement.Provider
	}
	return binding.Request.Provider
}

func recordDeleteFailure(binding *Binding, err error) {
	if binding == nil {
		return
	}
	class := ClassifyError(err)
	binding.LastError = err.Error()
	SetCondition(binding, BindingCondition{
		Type:    ConditionDeleteFailure,
		Status:  ConditionTrue,
		Reason:  string(class),
		Message: err.Error(),
	})
}

func conditionTypeForErrorClass(class ErrorClass) ConditionType {
	switch class {
	case ErrorClassCapacity:
		return ConditionCapacity
	case ErrorClassAuth:
		return ConditionAuth
	default:
		return ConditionProviderError
	}
}

// recordStartedAt notes when a binding was first observed with a running
// remote. Providers may return a pending remote on create, so the create path,
// status sync, and runner callbacks all call this; the first running
// observation wins and later ones leave the instant alone.
func recordStartedAt(binding *Binding, now time.Time) {
	if binding == nil || !binding.StartedAt.IsZero() {
		return
	}
	if binding.RemoteID == "" || binding.Phase != BindingRunning {
		return
	}
	binding.StartedAt = now.UTC()
}

func recordRemoteCost(binding *Binding, remote RemoteResource) {
	if binding == nil {
		return
	}
	if remote.HourlyCost <= 0 {
		return
	}
	binding.Cost = CostStatus{
		HourlyUSD:  remote.HourlyCost,
		Source:     remote.CostSource,
		ObservedAt: time.Now().UTC(),
	}
}

// recordRemoteEndpoints keeps the last published endpoints. Providers often
// report an address only after the workload starts, so an empty observation
// does not clear endpoints that were already published. They are cleared
// once the workload stops; see clearStoppedEndpoints.
func recordRemoteEndpoints(binding *Binding, remote RemoteResource) {
	if binding == nil {
		return
	}
	endpoints := append([]Endpoint(nil), remote.Endpoints...)
	if len(endpoints) == 0 && remote.DirectEndpointHost != "" {
		for _, port := range binding.Request.Ports {
			if port.ContainerPort < 1 || port.ContainerPort > 65535 || (port.Protocol != "" && port.Protocol != "TCP") {
				continue
			}
			endpoints = append(endpoints, Endpoint{
				ContainerPort: port.ContainerPort,
				Protocol:      "TCP",
				Host:          remote.DirectEndpointHost,
				Port:          port.ContainerPort,
			})
		}
	}
	if len(endpoints) == 0 {
		return
	}
	sort.SliceStable(endpoints, func(i, j int) bool {
		if endpoints[i].ContainerPort != endpoints[j].ContainerPort {
			return endpoints[i].ContainerPort < endpoints[j].ContainerPort
		}
		return endpoints[i].Protocol < endpoints[j].Protocol
	})
	binding.Endpoints = endpoints
}

func recordCandidateCost(binding *Binding, candidate CreateCandidate) {
	if binding == nil || candidate.EstimatedHourlyCost <= 0 {
		return
	}
	source := candidate.CostSource
	if source == "" {
		source = CostSourcePlacementEstimate
	}
	binding.Cost = CostStatus{
		HourlyUSD:  candidate.EstimatedHourlyCost,
		Source:     source,
		ObservedAt: time.Now().UTC(),
	}
}

func (class ErrorClass) String() string {
	if class == "" {
		return string(ErrorClassUnknown)
	}
	return string(class)
}

func (s *LifecycleService) idempotencyKey(binding Binding) string {
	return ManagedIdempotencyKey(s.clusterID, binding.Namespace, binding.WorkloadUID)
}

func idempotencyKey(binding Binding) string {
	return binding.Namespace + "/" + binding.WorkloadUID
}

func canonicalMarketType(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case MarketTypeSpot, "interruptible", "preemptible", "bid":
		return MarketTypeSpot
	case MarketTypeOnDemand, "ondemand":
		return MarketTypeOnDemand
	default:
		return ""
	}
}

func bindingPhaseFromRemote(phase RemotePhase) BindingPhase {
	switch phase {
	case RemoteRunning:
		return BindingRunning
	case RemoteSucceeded:
		return BindingSucceeded
	case RemoteFailed:
		return BindingFailed
	case RemoteDeleted:
		return BindingDeleted
	default:
		return BindingPending
	}
}

// clearStoppedEndpoints drops the published addresses of a stopped workload.
// They no longer accept connections, although a provider may keep reporting
// them, for example RunPod for an EXITED pod.
func clearStoppedEndpoints(binding *Binding) {
	if binding != nil && isTerminalBindingPhase(binding.Phase) {
		binding.Endpoints = nil
	}
}

func isTerminalBindingPhase(phase BindingPhase) bool {
	switch phase {
	case BindingSucceeded, BindingFailed, BindingDeleted:
		return true
	default:
		return false
	}
}

func (s *LifecycleService) lockBinding(namespace, uid string) func() {
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(bindingKey(namespace, uid)))
	mutex := &s.locks[hash.Sum32()%uint32(len(s.locks))]
	mutex.Lock()
	return mutex.Unlock
}
