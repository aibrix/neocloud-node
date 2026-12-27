package vk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net"
	"sort"
	"strings"
	"sync"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	"github.com/virtual-kubelet/virtual-kubelet/node"
	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	"github.com/virtual-kubelet/virtual-kubelet/node/nodeutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	discoveryv1client "k8s.io/client-go/kubernetes/typed/discovery/v1"
	stats "k8s.io/kubelet/pkg/apis/stats/v1alpha1"

	"github.com/aibrix/neocloud-node/pkg/core"
	"github.com/aibrix/neocloud-node/pkg/kube"
)

const defaultStatsNodeName = "neocloud-node"

type PodTransformer interface {
	TransformPod(pod *corev1.Pod) (core.Binding, error)
}

type EventRecorder interface {
	Eventf(object runtime.Object, eventtype, reason, messageFmt string, args ...interface{})
}

type Config struct {
	LogReaders       map[string]core.ProviderLogReader
	Executors        map[string]core.ProviderExecutor
	Store            core.BindingStore
	Adapter          core.ProviderAdapter
	FallbackAdapters map[string]core.ProviderAdapter
	FallbackOrder    []string
	CandidatePlanner core.CreateCandidatePlanner
	EnvSourceReader  core.EnvSourceReader
	Transformer      PodTransformer
	LaunchGuard      *core.LaunchGuard
	NodeName         string
	ClusterID        string
	EventRecorder    EventRecorder
	// PodClient publishes endpoints and validates persisted Pods during cleanup.
	// It is required when TerminalCleanupDelay is enabled.
	PodClient corev1client.PodsGetter
	// ServiceClient and EndpointSliceClient maintain per-Pod EndpointSlices for
	// selector-less Services that opt in via cloud.aibrix.ai/pod-selector.
	ServiceClient       corev1client.ServicesGetter
	EndpointSliceClient discoveryv1client.EndpointSlicesGetter

	StatusSyncContext    context.Context
	StatusSyncInterval   time.Duration
	TerminalCleanupDelay time.Duration
	// RunnerBootstrapTimeout fails a running binding if no VM runner callback
	// arrives within this duration after StartedAt. Zero disables the timeout.
	RunnerBootstrapTimeout time.Duration
	// CreateRetryWindow keeps a Pod Pending and retries its create while the
	// provider has no capacity, up to this long. Zero fails the Pod at once.
	CreateRetryWindow time.Duration
}

type Provider struct {
	logReaders          map[string]core.ProviderLogReader
	executors           map[string]core.ProviderExecutor
	transformer         PodTransformer
	lifecycle           *core.LifecycleService
	store               core.BindingStore
	nodeName            string
	recorder            EventRecorder
	podClient           corev1client.PodsGetter
	serviceClient       corev1client.ServicesGetter
	endpointSliceClient discoveryv1client.EndpointSlicesGetter
	syncCtx             context.Context
	readiness           *readinessManager

	mu               sync.RWMutex
	uidLocks         [64]sync.Mutex
	now              func() time.Time
	pods             map[string]*corev1.Pod
	statusEvents     map[string]statusEvent
	createRetries    map[string]createRetry
	danglingBackoffs map[string]danglingBackoff
	preemptedUIDs    map[string]struct{}
	preemptionCount  map[preemptionKey]float64
	notifier         func(*corev1.Pod)
}

type preemptionKey struct {
	provider string
	gpuType  string
}

var _ nodeutil.Provider = (*Provider)(nil)
var _ node.PodNotifier = (*Provider)(nil)

func NewProvider(config Config) (*Provider, error) {
	if config.Store == nil {
		return nil, errdefs.InvalidInput("missing binding store")
	}
	if config.Adapter == nil {
		return nil, errdefs.InvalidInput("missing provider adapter")
	}
	if config.TerminalCleanupDelay > 0 && config.PodClient == nil {
		return nil, errdefs.InvalidInput("missing Pod client for terminal cleanup")
	}
	if config.Transformer == nil {
		config.Transformer = kube.Transformer{}
	}
	if config.NodeName == "" {
		config.NodeName = defaultStatsNodeName
	}

	options := []core.LifecycleOption{
		core.WithTerminalCleanupDelay(config.TerminalCleanupDelay),
		core.WithRunnerBootstrapTimeout(config.RunnerBootstrapTimeout),
		core.WithCreateRetryWindow(config.CreateRetryWindow),
		core.WithClusterID(config.ClusterID),
	}
	if config.LaunchGuard != nil {
		options = append(options, core.WithLaunchGuard(*config.LaunchGuard))
	}
	if len(config.FallbackAdapters) > 0 || len(config.FallbackOrder) > 0 {
		options = append(options, core.WithFallbackProviders(config.FallbackAdapters, config.FallbackOrder))
	}
	if config.CandidatePlanner != nil {
		options = append(options, core.WithCreateCandidatePlanner(config.CandidatePlanner))
	}
	if config.EnvSourceReader != nil {
		options = append(options, core.WithEnvSourceReader(config.EnvSourceReader))
	}

	provider := &Provider{
		logReaders:          config.LogReaders,
		executors:           config.Executors,
		transformer:         config.Transformer,
		store:               config.Store,
		nodeName:            config.NodeName,
		recorder:            config.EventRecorder,
		podClient:           config.PodClient,
		serviceClient:       config.ServiceClient,
		endpointSliceClient: config.EndpointSliceClient,
		syncCtx:             config.StatusSyncContext,
		now:                 time.Now,
		pods:                make(map[string]*corev1.Pod),
		statusEvents:        make(map[string]statusEvent),
		createRetries:       make(map[string]createRetry),
		danglingBackoffs:    make(map[string]danglingBackoff),
		preemptedUIDs:       make(map[string]struct{}),
		preemptionCount:     make(map[preemptionKey]float64),
	}
	provider.lifecycle = core.NewLifecycleService(config.Store, config.Adapter, append(options,
		core.WithRemoteCleanupObserver(func(binding core.Binding) {
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
				Namespace: binding.Namespace, Name: binding.Name, UID: types.UID(binding.WorkloadUID),
			}}
			provider.recordPodEvent(pod, corev1.EventTypeNormal, "RemoteCleanedUp", "remote resource cleaned up")
		}))...)
	if config.TerminalCleanupDelay > 0 {
		ctx := config.StatusSyncContext
		if ctx == nil {
			ctx = context.Background()
		}
		interval := config.StatusSyncInterval
		if interval <= 0 {
			interval = 15 * time.Second
		}
		go provider.runTerminalCleanup(ctx, interval)
	}
	provider.readiness = newReadinessManager(config.StatusSyncContext, provider.onReadinessChange)
	if config.StatusSyncInterval > 0 {
		syncContext := config.StatusSyncContext
		if syncContext == nil {
			syncContext = context.Background()
		}
		go provider.runStatusSync(syncContext, config.StatusSyncInterval)
		go provider.runDanglingCleanup(syncContext, config.StatusSyncInterval)
	}
	return provider, nil
}

func NewProviderFunc(config Config) nodeutil.NewProviderFunc {
	return func(providerConfig nodeutil.ProviderConfig) (nodeutil.Provider, node.NodeProvider, error) {
		resolved := config
		if resolved.NodeName == "" && providerConfig.Node != nil {
			resolved.NodeName = providerConfig.Node.Name
		}

		provider, err := NewProvider(resolved)
		if err != nil {
			return nil, nil, err
		}
		return provider, nil, nil
	}
}

func (p *Provider) CreatePod(ctx context.Context, pod *corev1.Pod) error {
	return p.upsertPod(ctx, pod, false)
}

func (p *Provider) UpdatePod(ctx context.Context, pod *corev1.Pod) error {
	return p.upsertPod(ctx, pod, false)
}

func (p *Provider) DeletePod(ctx context.Context, pod *corev1.Pod) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if pod == nil {
		return errdefs.InvalidInput("pod is nil")
	}

	key := podKey(pod.Namespace, pod.Name)
	cached := p.getCachedPod(key)
	if err := p.lifecycle.EnsureDeleted(ctx, pod.Namespace, string(pod.UID)); err != nil {
		if cached != nil {
			p.recordPodEvent(cached, corev1.EventTypeWarning, "DeleteFailure", err.Error())
		} else {
			p.recordPodEvent(pod, corev1.EventTypeWarning, "DeleteFailure", err.Error())
		}
		return normalizeProviderError(err)
	}

	p.mu.Lock()
	delete(p.pods, key)
	delete(p.statusEvents, key)
	delete(p.createRetries, key)
	p.mu.Unlock()
	p.readiness.stop(key)
	p.deletePodEndpointSlices(ctx, pod.Namespace, string(pod.UID))

	if cached != nil {
		terminal := podWithTerminalStatus(cached)
		p.notify(terminal)
	}
	return nil
}

func (p *Provider) GetPod(ctx context.Context, namespace, name string) (*corev1.Pod, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	pod := p.getCachedPod(podKey(namespace, name))
	if pod == nil {
		return nil, errdefs.NotFoundf("pod %q is not known to the provider", namespace+"/"+name)
	}
	return p.syncPodStatus(ctx, pod)
}

func (p *Provider) GetPodStatus(ctx context.Context, namespace, name string) (*corev1.PodStatus, error) {
	pod, err := p.GetPod(ctx, namespace, name)
	if err != nil {
		return nil, err
	}
	return pod.Status.DeepCopy(), nil
}

func (p *Provider) GetPods(ctx context.Context) ([]*corev1.Pod, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	p.mu.RLock()
	keys := make([]string, 0, len(p.pods))
	for key := range p.pods {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	pods := make([]*corev1.Pod, 0, len(keys))
	for _, key := range keys {
		pods = append(pods, p.pods[key].DeepCopy())
	}
	p.mu.RUnlock()

	synced := make([]*corev1.Pod, 0, len(pods))
	for _, pod := range pods {
		out, err := p.syncPodStatus(ctx, pod)
		if err != nil {
			return nil, err
		}
		synced = append(synced, out)
	}
	return synced, nil
}

func (p *Provider) NotifyPods(ctx context.Context, notifier func(*corev1.Pod)) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.notifier = notifier
}

func (p *Provider) GetContainerLogs(ctx context.Context, namespace, podName, containerName string, opts api.ContainerLogOpts) (io.ReadCloser, error) {
	return p.containerLogs(ctx, namespace, podName, containerName, opts)
}

func (p *Provider) RunInContainer(ctx context.Context, namespace, podName, containerName string, cmd []string, attach api.AttachIO) error {
	return p.runInContainer(ctx, namespace, podName, containerName, cmd, attach)
}

func (p *Provider) AttachToContainer(ctx context.Context, namespace, podName, containerName string, attach api.AttachIO) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return unsupportedMethod("attach")
}

func (p *Provider) PortForward(ctx context.Context, namespace, pod string, port int32, stream io.ReadWriteCloser) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return unsupportedMethod("port-forward")
}

func (p *Provider) GetStatsSummary(ctx context.Context) (*stats.Summary, error) {
	pods, err := p.GetPods(ctx)
	if err != nil {
		return nil, err
	}

	summary := &stats.Summary{
		Node: stats.NodeStats{
			NodeName: p.nodeName,
		},
		Pods: make([]stats.PodStats, 0, len(pods)),
	}
	for _, pod := range pods {
		summary.Pods = append(summary.Pods, podStats(pod))
	}
	return summary, nil
}

func (p *Provider) GetMetricsResource(ctx context.Context) ([]*dto.MetricFamily, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	bindings, err := p.store.List(ctx)
	if err != nil {
		return nil, err
	}
	for _, binding := range bindings {
		if binding.NodeName != "" && binding.NodeName != p.nodeName {
			continue
		}
		p.observePreemption(binding)
	}
	families := bindingMetricFamilies(bindings)
	if preemptions := p.preemptionMetricFamily(); preemptions != nil {
		families = append(families, preemptions)
	}
	return families, nil
}

func (p *Provider) runStatusSync(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.retryCreates(ctx, time.Now())
			p.syncCachedPods(ctx)
		}
	}
}

func (p *Provider) syncCachedPods(ctx context.Context) {
	p.mu.RLock()
	pods := make([]*corev1.Pod, 0, len(p.pods))
	for _, pod := range p.pods {
		pods = append(pods, pod.DeepCopy())
	}
	p.mu.RUnlock()
	if len(pods) == 0 {
		return
	}
	keys := make(map[struct{ namespace, uid string }]struct{}, len(pods))
	for _, pod := range pods {
		keys[struct{ namespace, uid string }{pod.Namespace, string(pod.UID)}] = struct{}{}
	}
	bindings, err := p.store.List(ctx)
	if err != nil {
		for _, pod := range pods {
			if ctx.Err() != nil {
				return
			}
			_, _ = p.syncPodStatus(ctx, pod)
		}
		return
	}
	relevant := make([]core.Binding, 0, len(pods))
	for _, binding := range bindings {
		if _, found := keys[struct{ namespace, uid string }{binding.Namespace, binding.WorkloadUID}]; found {
			relevant = append(relevant, binding)
		}
	}
	snapshot := p.lifecycle.SnapshotRemoteStatuses(ctx, relevant)
	for provider, err := range snapshot.Errors() {
		log.Printf("neocloud-node status list failed: provider=%s error=%v", provider, err)
	}

	for _, pod := range pods {
		if ctx.Err() != nil {
			return
		}
		_, _ = p.syncPodStatusWith(ctx, pod, func(ctx context.Context, namespace, uid string) (core.Binding, error) {
			return p.lifecycle.SyncStatusWithSnapshot(ctx, namespace, uid, snapshot)
		})
	}
}

func (p *Provider) upsertPod(ctx context.Context, pod *corev1.Pod, uidLocked bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	binding, err := p.transformer.TransformPod(pod)
	if err != nil {
		cached := podWithErrorStatus(pod, core.ClassifyError(err), err.Error())
		p.mu.Lock()
		p.pods[podKey(cached.Namespace, cached.Name)] = cached.DeepCopy()
		delete(p.createRetries, podKey(cached.Namespace, cached.Name))
		p.mu.Unlock()
		p.notify(cached)
		p.recordPodEvent(cached, corev1.EventTypeWarning, string(core.ClassifyError(err)), err.Error())
		return normalizeProviderError(err)
	}

	binding.NodeName = p.nodeName
	binding, err = p.lifecycle.EnsureCreatedWithFallbackObserver(ctx, binding, func(from, to core.CreateCandidate, class core.ErrorClass) {
		p.recordPodEvent(pod, corev1.EventTypeWarning, "FallbackAttempt",
			fmt.Sprintf("Trying %s after %s failed (%s)", describeCreateCandidate(to), describeCreateCandidate(from), class))
	})
	if err != nil {
		cached := podWithBindingStatus(pod, binding)
		p.mu.Lock()
		p.pods[podKey(cached.Namespace, cached.Name)] = cached.DeepCopy()
		p.mu.Unlock()
		p.notify(cached)
		reason, message := podReasonMessage(binding)
		if reason == "" {
			reason = string(core.ClassifyError(err))
		}
		if message == "" {
			message = err.Error()
		}
		p.recordPodEvent(cached, corev1.EventTypeWarning, reason, message)
		if core.CreateRetryPending(binding) {
			// Returning the error would make Virtual Kubelet fail a Never Pod.
			p.scheduleCreateRetry(podKey(cached.Namespace, cached.Name), time.Now())
			return nil
		}
		if binding.Phase == core.BindingFailed {
			p.mu.Lock()
			delete(p.createRetries, podKey(cached.Namespace, cached.Name))
			p.mu.Unlock()
		} else if p.hasCreateRetry(podKey(cached.Namespace, cached.Name)) {
			// For example the binding store failed: keep trying.
			p.scheduleCreateRetry(podKey(cached.Namespace, cached.Name), time.Now())
		}
		return normalizeProviderError(err)
	}

	cached := p.podWithStatus(pod, binding)
	p.publishEndpoints(ctx, cached, binding)
	p.mu.Lock()
	p.pods[podKey(cached.Namespace, cached.Name)] = cached.DeepCopy()
	delete(p.createRetries, podKey(cached.Namespace, cached.Name))
	p.mu.Unlock()
	if uidLocked {
		p.syncPodEndpointSlicesLocked(ctx, cached, binding)
	} else {
		p.syncPodEndpointSlices(ctx, cached, binding)
	}
	p.observePreemption(binding)
	if !binding.Deleting {
		p.recordStatusSyncResult(cached, binding)
	}

	p.notify(cached)
	return nil
}

func (p *Provider) getCachedPod(key string) *corev1.Pod {
	p.mu.RLock()
	defer p.mu.RUnlock()

	pod, ok := p.pods[key]
	if !ok {
		return nil
	}
	return pod.DeepCopy()
}

func (p *Provider) syncPodStatus(ctx context.Context, pod *corev1.Pod) (*corev1.Pod, error) {
	return p.syncPodStatusWith(ctx, pod, p.lifecycle.SyncStatus)
}

func (p *Provider) syncPodStatusWith(ctx context.Context, pod *corev1.Pod, syncStatus func(context.Context, string, string) (core.Binding, error)) (*corev1.Pod, error) {
	if pod == nil || pod.UID == "" {
		return pod, nil
	}

	binding, err := syncStatus(ctx, pod.Namespace, string(pod.UID))
	if errors.Is(err, core.ErrBindingNotFound) && pod.Status.Phase == corev1.PodFailed {
		return pod.DeepCopy(), nil
	}
	if err != nil && !errors.Is(err, core.ErrRemoteNotFound) {
		if ctx.Err() == nil && binding.RemoteID != "" && !binding.Deleting {
			p.recordStatusSyncFailure(pod, binding, err)
		}
		return nil, normalizeProviderError(err)
	}

	synced := p.podWithStatus(pod, binding)
	p.publishEndpoints(ctx, synced, binding)
	p.mu.Lock()
	key := podKey(synced.Namespace, synced.Name)
	if current, ok := p.pods[key]; ok && current.UID == synced.UID {
		p.pods[key] = synced.DeepCopy()
	}
	p.mu.Unlock()
	p.syncPodEndpointSlices(ctx, synced, binding)
	if !binding.Deleting {
		p.recordStatusSyncResult(synced, binding)
	}
	p.observePreemption(binding)

	if restarts := restartCount(synced.Status) - restartCount(pod.Status); restarts > 0 && len(pod.Status.ContainerStatuses) > 0 {
		p.recordPodEvent(synced, corev1.EventTypeWarning, "ContainerRestarted",
			"the provider restarted the container in place after it exited; the exit code is not available")
	}
	if podStatusChanged(pod.Status, synced.Status) {
		p.notify(synced)
	}
	return synced, nil
}

// podWithStatus builds the Pod status from the binding. For a running Pod with
// a readiness probe, Ready follows the probe instead of the remote phase.
func (p *Provider) podWithStatus(pod *corev1.Pod, binding core.Binding) *corev1.Pod {
	out := podWithBindingStatus(pod, binding)
	seedReady := podReady(pod.Status.Conditions) == corev1.ConditionTrue
	key := podKey(out.Namespace, out.Name)
	if applies, ready, message := p.readiness.observe(key, out, binding.Endpoints, seedReady); applies {
		setPodReadiness(out, ready, message)
	}
	return out
}

// onReadinessChange publishes a readiness probe transition without waiting
// for the next remote status sync.
func (p *Provider) onReadinessChange(key string) {
	p.mu.RLock()
	cached, ok := p.pods[key]
	if ok {
		cached = cached.DeepCopy()
	}
	p.mu.RUnlock()
	if !ok || cached.Status.Phase != corev1.PodRunning {
		return
	}
	ready, message, found := p.readiness.result(key, cached.UID)
	if !found {
		return
	}
	before := podReady(cached.Status.Conditions)
	setPodReadiness(cached, ready, message)
	if before == podReady(cached.Status.Conditions) {
		return
	}

	p.mu.Lock()
	if current, ok := p.pods[key]; ok && current.UID == cached.UID {
		p.pods[key] = cached.DeepCopy()
	}
	p.mu.Unlock()
	p.syncPodEndpointSlicesFromStore(cached)
	p.notify(cached)
}

// publishEndpoints writes the binding endpoints to the Pod annotation so that
// callers can find remapped public ports without reading CloudPodBindings.
// The annotation is removed when the binding has no endpoints, for example
// after the workload stopped. Failures are reported as events and retried on
// the next status sync.
func (p *Provider) publishEndpoints(ctx context.Context, pod *corev1.Pod, binding core.Binding) {
	if p.podClient == nil || pod == nil {
		return
	}
	current, published := pod.Annotations[core.AnnotationEndpoints]
	// A nil value encodes as JSON null, which removes the annotation.
	var value *string
	if len(binding.Endpoints) > 0 {
		encoded, err := endpointsAnnotation(binding.Endpoints)
		if err != nil || (published && current == encoded) {
			return
		}
		value = &encoded
	} else if !published {
		return
	}
	patch, err := json.Marshal(map[string]interface{}{
		"metadata": map[string]interface{}{
			"annotations": map[string]*string{core.AnnotationEndpoints: value},
		},
	})
	if err != nil {
		return
	}
	_, err = p.podClient.Pods(pod.Namespace).Patch(ctx, pod.Name, types.MergePatchType, patch, metav1.PatchOptions{})
	if err != nil {
		p.recordPodEvent(pod, corev1.EventTypeWarning, "EndpointPublishFailed", err.Error())
		return
	}
	if value == nil {
		delete(pod.Annotations, core.AnnotationEndpoints)
		return
	}
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations[core.AnnotationEndpoints] = *value
}

type endpointAnnotation struct {
	ContainerPort int    `json:"containerPort"`
	Protocol      string `json:"protocol"`
	Host          string `json:"host"`
	Port          int    `json:"port"`
}

func endpointsAnnotation(endpoints []core.Endpoint) (string, error) {
	values := make([]endpointAnnotation, 0, len(endpoints))
	for _, endpoint := range endpoints {
		values = append(values, endpointAnnotation{
			ContainerPort: endpoint.ContainerPort,
			Protocol:      endpoint.Protocol,
			Host:          endpoint.Host,
			Port:          endpoint.Port,
		})
	}
	data, err := json.Marshal(values)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func podStatusChanged(before corev1.PodStatus, after corev1.PodStatus) bool {
	if before.Phase != after.Phase || before.Reason != after.Reason || before.PodIP != after.PodIP || restartCount(before) != restartCount(after) {
		return true
	}
	return podReady(before.Conditions) != podReady(after.Conditions) ||
		podConditionStatus(before.Conditions, corev1.DisruptionTarget) != podConditionStatus(after.Conditions, corev1.DisruptionTarget)
}

func podConditionStatus(conditions []corev1.PodCondition, conditionType corev1.PodConditionType) corev1.ConditionStatus {
	for _, condition := range conditions {
		if condition.Type == conditionType {
			return condition.Status
		}
	}
	return ""
}

func restartCount(status corev1.PodStatus) int32 {
	var count int32
	for _, container := range status.ContainerStatuses {
		count += container.RestartCount
	}
	return count
}

func podReady(conditions []corev1.PodCondition) corev1.ConditionStatus {
	for _, condition := range conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status
		}
	}
	return ""
}

func (p *Provider) notify(pod *corev1.Pod) {
	p.mu.RLock()
	notifier := p.notifier
	p.mu.RUnlock()

	if notifier != nil {
		notifier(pod.DeepCopy())
	}
}

func (p *Provider) recordPodEvent(pod *corev1.Pod, eventType string, reason string, message string) {
	if p.recorder == nil || pod == nil {
		return
	}
	if reason == "" {
		reason = string(core.ErrorClassUnknown)
	}
	p.recorder.Eventf(pod, eventType, reason, "%s", message)
}

func podWithBindingStatus(pod *corev1.Pod, binding core.Binding) *corev1.Pod {
	out := pod.DeepCopy()
	now := metav1.Now()
	phase := podPhase(binding.Phase)
	reason, message := podReasonMessage(binding)
	out.Status.Phase = phase
	out.Status.StartTime = startTime(out, now)
	out.Status.Conditions = podConditions(phase, reason, message)
	if core.IsPreempted(binding) {
		out.Status.Reason = core.ReasonPreempted
		out.Status.Message = message
		out.Status.Conditions = append(out.Status.Conditions, corev1.PodCondition{
			Type:               corev1.DisruptionTarget,
			Status:             corev1.ConditionTrue,
			Reason:             core.ReasonPreempted,
			Message:            message,
			LastTransitionTime: now,
		})
	}
	out.Status.ContainerStatuses = containerStatuses(out.Spec.Containers, phase, now, reason, message)
	for index := range out.Status.ContainerStatuses {
		status := &out.Status.ContainerStatuses[index]
		status.RestartCount = int32(binding.RestartCount)
		if status.State.Terminated != nil && binding.ExitCode != nil {
			status.State.Terminated.ExitCode = int32(*binding.ExitCode)
		}
	}
	applyEndpointAddress(&out.Status, binding.Endpoints)
	return out
}

// applyEndpointAddress reports the remote public IP as the Pod IP. The address
// is set once and never changed, matching kubelet behavior. Published ports can
// differ from container ports; see the cloud.aibrix.ai/endpoints annotation.
func applyEndpointAddress(status *corev1.PodStatus, endpoints []core.Endpoint) {
	if status == nil || status.PodIP != "" {
		return
	}
	for _, endpoint := range endpoints {
		ip := net.ParseIP(endpoint.Host)
		if ip == nil {
			continue
		}
		status.PodIP = ip.String()
		status.PodIPs = []corev1.PodIP{{IP: status.PodIP}}
		return
	}
}

func podWithTerminalStatus(pod *corev1.Pod) *corev1.Pod {
	out := pod.DeepCopy()
	now := metav1.Now()
	out.Status.Phase = corev1.PodSucceeded
	out.Status.Conditions = podConditions(corev1.PodSucceeded, "RemoteWorkloadDeleted", "remote workload was deleted")
	out.Status.ContainerStatuses = containerStatuses(out.Spec.Containers, corev1.PodSucceeded, now, "RemoteWorkloadDeleted", "remote workload was deleted")
	return out
}

func podWithErrorStatus(pod *corev1.Pod, class core.ErrorClass, message string) *corev1.Pod {
	out := pod.DeepCopy()
	now := metav1.Now()
	reason := string(class)
	if reason == "" {
		reason = string(core.ErrorClassUnknown)
	}
	out.Status.Phase = corev1.PodFailed
	out.Status.StartTime = startTime(out, now)
	out.Status.Conditions = podConditions(corev1.PodFailed, reason, message)
	out.Status.ContainerStatuses = containerStatuses(out.Spec.Containers, corev1.PodFailed, now, reason, message)
	return out
}

func podStats(pod *corev1.Pod) stats.PodStats {
	start := pod.CreationTimestamp
	if pod.Status.StartTime != nil {
		start = *pod.Status.StartTime
	}

	podStats := stats.PodStats{
		PodRef: stats.PodReference{
			Name:      pod.Name,
			Namespace: pod.Namespace,
			UID:       string(pod.UID),
		},
		StartTime: start,
	}
	for _, container := range pod.Spec.Containers {
		podStats.Containers = append(podStats.Containers, stats.ContainerStats{
			Name:      container.Name,
			StartTime: start,
		})
	}
	return podStats
}

func bindingMetricFamilies(bindings []core.Binding) []*dto.MetricFamily {
	sort.SliceStable(bindings, func(i, j int) bool {
		if bindings[i].Namespace != bindings[j].Namespace {
			return bindings[i].Namespace < bindings[j].Namespace
		}
		return bindings[i].Name < bindings[j].Name
	})

	phaseFamily := gaugeFamily(
		"gpu_burst_node_binding_phase",
		"Current CloudPodBinding phase by pod.",
	)
	burnRateFamily := gaugeFamily(
		"gpu_burst_node_current_burn_rate_usd_per_hour",
		"Current estimated provider burn rate in USD per hour by pod.",
	)

	for _, binding := range bindings {
		provider := firstNonEmpty(binding.Placement.Provider, binding.Request.Provider)
		gpuType := firstNonEmpty(binding.Placement.GPUType, binding.Request.GPUType, "unknown")
		marketType := canonicalBurnRateMarketType(binding.Request.MarketType)
		phaseFamily.Metric = append(phaseFamily.Metric, gaugeMetric(1,
			label("namespace", binding.Namespace),
			label("pod", binding.Name),
			label("provider", provider),
			label("phase", string(binding.Phase)),
		))
		remoteGone := core.RemoteCleanedUp(binding) || func() bool {
			c := core.FindCondition(binding.Conditions, core.ConditionRemoteDeleted)
			return c != nil && c.Status == core.ConditionTrue
		}()
		if binding.Cost.HourlyUSD > 0 || (binding.Phase == core.BindingRunning && !remoteGone) {
			hourlyUSD := binding.Cost.HourlyUSD
			if remoteGone {
				hourlyUSD = 0
			}
			burnRateFamily.Metric = append(burnRateFamily.Metric, gaugeMetric(hourlyUSD,
				label("namespace", binding.Namespace),
				label("pod", binding.Name),
				label("provider", provider),
				label("gpu_type", gpuType),
				label("market_type", marketType),
				label("remote_id", binding.RemoteID),
				label("cost_source", firstNonEmpty(binding.Cost.Source, "unknown")),
			))
		}
	}

	return []*dto.MetricFamily{phaseFamily, burnRateFamily}
}

func (p *Provider) observePreemption(binding core.Binding) {
	if !core.IsPreempted(binding) || binding.WorkloadUID == "" {
		return
	}
	uidKey := binding.Namespace + "/" + binding.WorkloadUID
	provider := firstNonEmpty(binding.Placement.Provider, binding.Request.Provider)
	gpuType := firstNonEmpty(binding.Placement.GPUType, binding.Request.GPUType)
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, seen := p.preemptedUIDs[uidKey]; seen {
		return
	}
	p.preemptedUIDs[uidKey] = struct{}{}
	p.preemptionCount[preemptionKey{provider: provider, gpuType: gpuType}]++
}

func (p *Provider) preemptionMetricFamily() *dto.MetricFamily {
	p.mu.RLock()
	if len(p.preemptionCount) == 0 {
		p.mu.RUnlock()
		return nil
	}
	keys := make([]preemptionKey, 0, len(p.preemptionCount))
	counts := make(map[preemptionKey]float64, len(p.preemptionCount))
	for k, v := range p.preemptionCount {
		keys = append(keys, k)
		counts[k] = v
	}
	p.mu.RUnlock()

	sort.Slice(keys, func(i, j int) bool {
		if keys[i].provider != keys[j].provider {
			return keys[i].provider < keys[j].provider
		}
		return keys[i].gpuType < keys[j].gpuType
	})
	name := "gpu_burst_node_preemptions_total"
	help := "Total number of remote workload preemptions observed by provider and GPU type."
	metricType := dto.MetricType_COUNTER
	family := &dto.MetricFamily{Name: &name, Help: &help, Type: &metricType}
	for _, k := range keys {
		value := counts[k]
		family.Metric = append(family.Metric, &dto.Metric{
			Label: []*dto.LabelPair{
				label("provider", k.provider),
				label("gpu_type", k.gpuType),
			},
			Counter: &dto.Counter{Value: &value},
		})
	}
	return family
}

func canonicalBurnRateMarketType(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case core.MarketTypeSpot, "interruptible", "preemptible", "bid":
		return core.MarketTypeSpot
	case core.MarketTypeOnDemand, "ondemand", "":
		return core.MarketTypeOnDemand
	default:
		return strings.ToLower(strings.TrimSpace(raw))
	}
}

func gaugeFamily(name string, help string) *dto.MetricFamily {
	metricType := dto.MetricType_GAUGE
	return &dto.MetricFamily{
		Name: &name,
		Help: &help,
		Type: &metricType,
	}
}

func gaugeMetric(value float64, labels ...*dto.LabelPair) *dto.Metric {
	return &dto.Metric{
		Label: labels,
		Gauge: &dto.Gauge{Value: &value},
	}
}

func label(name string, value string) *dto.LabelPair {
	return &dto.LabelPair{Name: &name, Value: &value}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func podPhase(phase core.BindingPhase) corev1.PodPhase {
	switch phase {
	case core.BindingRunning:
		return corev1.PodRunning
	case core.BindingSucceeded, core.BindingDeleted:
		return corev1.PodSucceeded
	case core.BindingFailed:
		return corev1.PodFailed
	default:
		return corev1.PodPending
	}
}

func podConditions(phase corev1.PodPhase, reason string, message string) []corev1.PodCondition {
	readyStatus := corev1.ConditionFalse
	if phase == corev1.PodRunning {
		readyStatus = corev1.ConditionTrue
	}
	return []corev1.PodCondition{
		{Type: corev1.PodInitialized, Status: corev1.ConditionTrue},
		{Type: corev1.PodScheduled, Status: corev1.ConditionTrue},
		{Type: corev1.PodReady, Status: readyStatus, Reason: reason, Message: message},
		{Type: corev1.ContainersReady, Status: readyStatus, Reason: reason, Message: message},
	}
}

func containerStatuses(containers []corev1.Container, phase corev1.PodPhase, now metav1.Time, reason string, message string) []corev1.ContainerStatus {
	statuses := make([]corev1.ContainerStatus, 0, len(containers))
	for _, container := range containers {
		status := corev1.ContainerStatus{
			Name:         container.Name,
			Image:        container.Image,
			Ready:        phase == corev1.PodRunning,
			RestartCount: 0,
		}
		switch phase {
		case corev1.PodRunning:
			status.State.Running = &corev1.ContainerStateRunning{StartedAt: now}
		case corev1.PodSucceeded:
			status.State.Terminated = &corev1.ContainerStateTerminated{
				ExitCode:   0,
				Reason:     reasonOrDefault(reason, "RemoteWorkloadSucceeded"),
				Message:    message,
				FinishedAt: now,
			}
		case corev1.PodFailed:
			status.State.Terminated = &corev1.ContainerStateTerminated{
				ExitCode:   1,
				Reason:     reasonOrDefault(reason, "RemoteWorkloadFailed"),
				Message:    message,
				FinishedAt: now,
			}
		default:
			status.State.Waiting = &corev1.ContainerStateWaiting{
				Reason:  reasonOrDefault(reason, "RemoteWorkloadPending"),
				Message: message,
			}
		}
		statuses = append(statuses, status)
	}
	return statuses
}

func podReasonMessage(binding core.Binding) (string, string) {
	for _, conditionType := range []core.ConditionType{
		core.ConditionPreempted,
		core.ConditionUnsupportedSpec,
		core.ConditionAuth,
		core.ConditionCapacity,
		core.ConditionDeleteFailure,
		core.ConditionRemoteDeleted,
		core.ConditionProviderError,
	} {
		condition := core.FindCondition(binding.Conditions, conditionType)
		if condition != nil && condition.Status == core.ConditionTrue {
			return condition.Reason, condition.Message
		}
	}
	if binding.LastError != "" {
		return "RemoteWorkloadError", binding.LastError
	}
	return "", ""
}

func startTime(pod *corev1.Pod, fallback metav1.Time) *metav1.Time {
	if pod.Status.StartTime != nil {
		return pod.Status.StartTime.DeepCopy()
	}
	return &fallback
}

func reasonOrDefault(reason string, fallback string) string {
	if reason != "" {
		return reason
	}
	return fallback
}

func (p *Provider) clock() time.Time {
	if p.now != nil {
		return p.now()
	}
	return time.Now()
}

func (p *Provider) lockUID(namespace, uid string) func() {
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(namespace + "/" + uid))
	mu := &p.uidLocks[hash.Sum32()%uint32(len(p.uidLocks))]
	mu.Lock()
	return mu.Unlock
}

func podKey(namespace string, name string) string {
	return namespace + "/" + name
}

func unsupportedMethod(method string) error {
	return errdefs.InvalidInput(fmt.Sprintf("%s is not supported by NeoCloud Node provider yet", method))
}

func normalizeProviderError(err error) error {
	if err == nil {
		return nil
	}

	var unsupported *core.UnsupportedSpecError
	if errors.As(err, &unsupported) {
		return errdefs.AsInvalidInput(err)
	}
	var policyViolation *core.PolicyViolationError
	if errors.As(err, &policyViolation) {
		return errdefs.AsInvalidInput(err)
	}
	if errors.Is(err, core.ErrBindingNotFound) {
		return errdefs.AsNotFound(err)
	}
	return err
}
