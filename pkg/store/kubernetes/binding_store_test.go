package kubernetes

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/aibrix/neocloud-node/pkg/core"
)

func TestCreateOrGetCreatesCloudPodBinding(t *testing.T) {
	ctx := context.Background()
	store := newTestBindingStore()
	binding := testBinding()

	got, created, err := store.CreateOrGet(ctx, binding)
	if err != nil {
		t.Fatalf("CreateOrGet() error = %v", err)
	}
	if !created {
		t.Fatal("CreateOrGet() created = false, want true")
	}
	if got.Phase != core.BindingPending {
		t.Fatalf("phase = %s, want %s", got.Phase, core.BindingPending)
	}

	object, err := store.client.Resource(CloudPodBindingsGVR).Namespace(binding.Namespace).Get(ctx, BindingName(binding.WorkloadUID), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("created object Get() error = %v", err)
	}
	if object.GetAPIVersion() != CloudPodBindingAPIVersion {
		t.Fatalf("apiVersion = %s, want %s", object.GetAPIVersion(), CloudPodBindingAPIVersion)
	}
	if object.GetKind() != CloudPodBindingKind {
		t.Fatalf("kind = %s, want %s", object.GetKind(), CloudPodBindingKind)
	}
	if object.GetLabels()[LabelPodUID] != binding.WorkloadUID {
		t.Fatalf("pod uid label = %q, want %q", object.GetLabels()[LabelPodUID], binding.WorkloadUID)
	}
	if !hasString(object.GetFinalizers(), CloudPodBindingFinalizer) {
		t.Fatalf("finalizers = %#v, want %s", object.GetFinalizers(), CloudPodBindingFinalizer)
	}
	if _, ok := asMap(object.Object["status"])["startedAt"]; ok {
		t.Fatal("unset start was written as an empty date-time")
	}

	roundTrip, err := store.GetByWorkloadUID(ctx, binding.Namespace, binding.WorkloadUID)
	if err != nil {
		t.Fatalf("GetByWorkloadUID() error = %v", err)
	}
	if roundTrip.Request.Image != binding.Request.Image || roundTrip.Request.GPUCount != binding.Request.GPUCount {
		t.Fatalf("round trip request = %#v, want %#v", roundTrip.Request, binding.Request)
	}
	if !reflect.DeepEqual(roundTrip.Request.EnvRefs, binding.Request.EnvRefs) ||
		!reflect.DeepEqual(roundTrip.Request.EnvFrom, binding.Request.EnvFrom) {
		t.Fatalf("round trip env references = %#v/%#v, want %#v/%#v",
			roundTrip.Request.EnvRefs, roundTrip.Request.EnvFrom, binding.Request.EnvRefs, binding.Request.EnvFrom)
	}
}

func TestCreateOrGetReturnsExistingBindingWithoutOverwritingRemoteState(t *testing.T) {
	ctx := context.Background()
	store := newTestBindingStore()
	binding := testBinding()

	if _, _, err := store.CreateOrGet(ctx, binding); err != nil {
		t.Fatalf("CreateOrGet() setup error = %v", err)
	}
	binding.RemoteID = "remote-1"
	binding.Phase = core.BindingRunning
	binding.Placement.Provider = "runpod"
	if _, err := store.Update(ctx, binding); err != nil {
		t.Fatalf("Update() setup error = %v", err)
	}

	desired := testBinding()
	got, created, err := store.CreateOrGet(ctx, desired)
	if err != nil {
		t.Fatalf("CreateOrGet() error = %v", err)
	}
	if created {
		t.Fatal("CreateOrGet() created = true, want false")
	}
	if got.RemoteID != "remote-1" || got.Phase != core.BindingRunning || got.Placement.Provider != "runpod" {
		t.Fatalf("existing binding = %#v, want persisted remote state", got)
	}
}

func TestUpdatePersistsRemoteStatus(t *testing.T) {
	ctx := context.Background()
	store := newTestBindingStore()
	binding := testBinding()
	if _, _, err := store.CreateOrGet(ctx, binding); err != nil {
		t.Fatalf("CreateOrGet() setup error = %v", err)
	}

	binding.RemoteID = "rp-123"
	binding.Phase = core.BindingRunning
	binding.LastError = ""
	binding.Cost = core.CostStatus{
		HourlyUSD:  0.44,
		Source:     "runpod.costPerHr",
		ObservedAt: time.Date(2026, 6, 6, 8, 0, 0, 0, time.UTC),
	}
	binding.Attempts = []core.Attempt{
		{
			Provider:        "runpod",
			Region:          "US-TX-3",
			Class:           core.ErrorClassCapacity,
			Reason:          "Selected",
			Message:         "first offer",
			Retryable:       false,
			FallbackAllowed: true,
		},
	}
	binding.Conditions = []core.BindingCondition{
		{
			Type:    core.ConditionCapacity,
			Status:  core.ConditionTrue,
			Reason:  string(core.ErrorClassCapacity),
			Message: "runpod had no capacity in US-TX-3",
		},
	}
	binding.ContainerUptime = 90 * time.Second
	binding.RestartCount = 2
	binding.StartedAt = time.Date(2026, 6, 6, 8, 1, 0, 0, time.UTC)
	binding.Endpoints = []core.Endpoint{
		{ContainerPort: 8000, Protocol: "TCP", Host: "203.0.113.10", Port: 40123},
	}
	updated, err := store.Update(ctx, binding)
	if err != nil {
		t.Fatalf("Update() error = %v", err)
	}
	if updated.RemoteID != "rp-123" || updated.Phase != core.BindingRunning {
		t.Fatalf("Update() result = %#v, want persisted remote state", updated)
	}

	got, err := store.GetByWorkloadUID(ctx, binding.Namespace, binding.WorkloadUID)
	if err != nil {
		t.Fatalf("GetByWorkloadUID() error = %v", err)
	}
	if got.RemoteID != "rp-123" || got.Phase != core.BindingRunning {
		t.Fatalf("binding = %#v, want remote running state", got)
	}
	if got.Cost.HourlyUSD != 0.44 || got.Cost.Source != "runpod.costPerHr" || !got.Cost.ObservedAt.Equal(binding.Cost.ObservedAt) {
		t.Fatalf("cost = %#v, want %#v", got.Cost, binding.Cost)
	}
	if len(got.Attempts) != 1 || got.Attempts[0].Region != "US-TX-3" {
		t.Fatalf("attempts = %#v, want one RunPod attempt", got.Attempts)
	}
	if got.Attempts[0].Class != core.ErrorClassCapacity || !got.Attempts[0].FallbackAllowed {
		t.Fatalf("attempt = %#v, want capacity fallback attempt", got.Attempts[0])
	}
	condition := core.FindCondition(got.Conditions, core.ConditionCapacity)
	if condition == nil || condition.Status != core.ConditionTrue {
		t.Fatalf("conditions = %#v, want capacity condition", got.Conditions)
	}
	if got.ContainerUptime != binding.ContainerUptime || got.RestartCount != 2 {
		t.Fatalf("container restart state = %s/%d, want %s/2", got.ContainerUptime, got.RestartCount, binding.ContainerUptime)
	}
	if !got.StartedAt.Equal(binding.StartedAt) {
		t.Fatalf("started at = %s, want %s", got.StartedAt, binding.StartedAt)
	}
	if !reflect.DeepEqual(got.Endpoints, binding.Endpoints) {
		t.Fatalf("endpoints = %#v, want %#v", got.Endpoints, binding.Endpoints)
	}
}

func TestListReturnsBindingsAcrossNamespaces(t *testing.T) {
	ctx := context.Background()
	store := newTestBindingStore()

	first := testBinding()
	second := testBinding()
	second.Namespace = "other"
	second.Name = "train-2"
	second.WorkloadUID = "22222222-2222-3333-4444-555555555555"
	if _, _, err := store.CreateOrGet(ctx, first); err != nil {
		t.Fatalf("CreateOrGet() first error = %v", err)
	}
	if _, _, err := store.CreateOrGet(ctx, second); err != nil {
		t.Fatalf("CreateOrGet() second error = %v", err)
	}

	bindings, err := store.List(ctx)
	if err != nil {
		t.Fatalf("List() error = %v", err)
	}
	if len(bindings) != 2 {
		t.Fatalf("len(List()) = %d, want 2", len(bindings))
	}
}

func TestMarkDeletingAndCompleteDelete(t *testing.T) {
	ctx := context.Background()
	store := newTestBindingStore()
	binding := testBinding()
	if _, _, err := store.CreateOrGet(ctx, binding); err != nil {
		t.Fatalf("CreateOrGet() setup error = %v", err)
	}

	deleting, err := store.MarkDeleting(ctx, binding.Namespace, binding.WorkloadUID)
	if err != nil {
		t.Fatalf("MarkDeleting() error = %v", err)
	}
	if !deleting.Deleting || deleting.Phase != core.BindingDeleting {
		t.Fatalf("deleting binding = %#v, want deleting phase", deleting)
	}

	if err := store.CompleteDelete(ctx, binding.Namespace, binding.WorkloadUID); err != nil {
		t.Fatalf("CompleteDelete() error = %v", err)
	}
	_, err = store.GetByWorkloadUID(ctx, binding.Namespace, binding.WorkloadUID)
	if !errors.Is(err, core.ErrBindingNotFound) {
		t.Fatalf("GetByWorkloadUID() error = %v, want ErrBindingNotFound", err)
	}
}

func TestGetByWorkloadUIDReturnsBindingNotFound(t *testing.T) {
	ctx := context.Background()
	store := newTestBindingStore()

	_, err := store.GetByWorkloadUID(ctx, "default", "missing")
	if !errors.Is(err, core.ErrBindingNotFound) {
		t.Fatalf("GetByWorkloadUID() error = %v, want ErrBindingNotFound", err)
	}
}

func testBinding() core.Binding {
	return core.Binding{
		Namespace:   "default",
		Name:        "train",
		WorkloadUID: "11111111-2222-3333-4444-555555555555",
		Phase:       core.BindingPending,
		Request: core.WorkloadRequest{
			Image:   "ghcr.io/example/train:latest",
			Command: []string{"python"},
			Args:    []string{"train.py"},
			Env:     map[string]string{"MODEL": "llama"},
			EnvRefs: []core.EnvRef{
				{Name: "HF_TOKEN", SecretKeyRef: &core.EnvKeyRef{Name: "hf", Key: "token"}},
				{Name: "MODE", ConfigMapKeyRef: &core.EnvKeyRef{Name: "settings", Key: "mode", Optional: true}},
			},
			EnvFrom: []core.EnvFromRef{
				{Prefix: "APP_", ConfigMapName: "settings", Optional: true},
				{SecretName: "creds"},
			},
			GPUCount:      1,
			GPUType:       "NVIDIA A100",
			GPUMemory:     "80Gi",
			MarketType:    core.MarketTypeSpot,
			Provider:      "runpod",
			RegionHint:    "US-TX-3",
			RestartPolicy: string(corev1.RestartPolicyNever),
			Ports: []core.Port{
				{Name: "http", ContainerPort: 8080, Protocol: "TCP"},
			},
			ProviderHints: map[string]string{
				core.AnnotationRunPodTemplateID: "template-1",
			},
		},
	}
}

func newTestBindingStore() *BindingStore {
	return NewBindingStore(fake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			CloudPodBindingsGVR: CloudPodBindingKind + "List",
		},
	))
}

func hasString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func TestBindingUpdateRejectsStaleResourceVersion(t *testing.T) {
	ctx := context.Background()
	store := newTestBindingStore()
	binding, _, err := store.CreateOrGet(ctx, testBinding())
	if err != nil {
		t.Fatal(err)
	}
	resource := store.client.Resource(CloudPodBindingsGVR).Namespace(binding.Namespace)
	object, err := resource.Get(ctx, BindingName(binding.WorkloadUID), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	object.SetResourceVersion("2")
	if _, err := resource.Update(ctx, object, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Update(ctx, binding); !errors.Is(err, core.ErrBindingConflict) {
		t.Fatalf("stale Update = %v", err)
	}
	current, err := store.GetByWorkloadUID(ctx, binding.Namespace, binding.WorkloadUID)
	if err != nil {
		t.Fatal(err)
	}
	if current.ResourceVersion != "2" {
		t.Fatalf("resource version = %s", current.ResourceVersion)
	}
	finished := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	current.Phase = core.BindingSucceeded
	core.SetCondition(&current, core.BindingCondition{Type: core.ConditionTerminal, Status: core.ConditionTrue, LastTransitionTime: finished})
	core.SetCondition(&current, core.BindingCondition{Type: core.ConditionRemoteCleanedUp, Status: core.ConditionFalse, Reason: "DeletionRequested", LastTransitionTime: finished.Add(time.Minute)})
	if _, err := store.Update(ctx, current); err != nil {
		t.Fatal(err)
	}
	// Reopen the store to verify these conditions survive controller restarts.
	restored, err := NewBindingStore(store.client).GetByWorkloadUID(ctx, binding.Namespace, binding.WorkloadUID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(current.Conditions, restored.Conditions) {
		t.Fatalf("conditions did not round trip: %+v", restored.Conditions)
	}
}

func TestBindingUpdateConflictDoesNotFallBackToFullUpdate(t *testing.T) {
	ctx := context.Background()
	store := newTestBindingStore()
	binding, _, err := store.CreateOrGet(ctx, testBinding())
	if err != nil {
		t.Fatal(err)
	}
	client := store.client.(*fake.FakeDynamicClient)
	updates := 0
	client.PrependReactor("update", "cloudpodbindings", func(action ktesting.Action) (bool, runtime.Object, error) {
		updates++
		if action.GetSubresource() != "status" {
			t.Error("conflict retried as full-object update")
		}
		return true, nil, apierrors.NewConflict(CloudPodBindingsGVR.GroupResource(), binding.Name, errors.New("concurrent write"))
	})
	if _, err := store.Update(ctx, binding); !errors.Is(err, core.ErrBindingConflict) {
		t.Fatalf("Update = %v", err)
	}
	if updates != 1 {
		t.Fatalf("update attempts = %d", updates)
	}
}

func TestNodeNamePersistsAcrossStatusUpdates(t *testing.T) {
	ctx := context.Background()
	store := newTestBindingStore()
	binding := testBinding()
	binding.NodeName = "neocloud-node"

	created, _, err := store.CreateOrGet(ctx, binding)
	if err != nil {
		t.Fatalf("CreateOrGet() error = %v", err)
	}
	created.RemoteID = "remote-1"
	if _, err := store.Update(ctx, created); err != nil {
		t.Fatalf("Update() error = %v", err)
	}
	got, err := store.GetByWorkloadUID(ctx, binding.Namespace, binding.WorkloadUID)
	if err != nil {
		t.Fatalf("GetByWorkloadUID() error = %v", err)
	}
	if got.NodeName != "neocloud-node" {
		t.Fatalf("NodeName = %q, want neocloud-node", got.NodeName)
	}
}

func TestExitCodeRoundTrips(t *testing.T) {
	ctx := context.Background()
	store := newTestBindingStore()
	binding := testBinding()

	created, _, err := store.CreateOrGet(ctx, binding)
	if err != nil {
		t.Fatalf("CreateOrGet() error = %v", err)
	}
	if created.ExitCode != nil {
		t.Fatalf("new binding exit code = %d, want unset", *created.ExitCode)
	}
	for _, code := range []int{0, 3} {
		created.ExitCode = &code
		updated, err := store.Update(ctx, created)
		if err != nil {
			t.Fatalf("Update() error = %v", err)
		}
		got, err := store.GetByWorkloadUID(ctx, binding.Namespace, binding.WorkloadUID)
		if err != nil || got.ExitCode == nil || *got.ExitCode != code {
			t.Fatalf("exit code = %v, %v; want %d", got.ExitCode, err, code)
		}
		created = updated
	}
}

func TestCreateOrGetAdoptsABindingThatHasNoNodeName(t *testing.T) {
	ctx := context.Background()
	store := newTestBindingStore()

	// A binding written by a release that did not record the node yet.
	legacy := testBinding()
	if _, _, err := store.CreateOrGet(ctx, legacy); err != nil {
		t.Fatalf("CreateOrGet() setup error = %v", err)
	}
	object, err := store.client.Resource(CloudPodBindingsGVR).Namespace(legacy.Namespace).
		Get(ctx, BindingName(legacy.WorkloadUID), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("setup Get() error = %v", err)
	}
	if _, found := object.GetAnnotations()[AnnotationNodeName]; found {
		t.Fatal("setup binding already carries the node name")
	}

	desired := testBinding()
	desired.NodeName = "neocloud-node"
	got, created, err := store.CreateOrGet(ctx, desired)
	if err != nil {
		t.Fatalf("CreateOrGet() error = %v", err)
	}
	if created {
		t.Fatal("CreateOrGet() created = true, want false")
	}
	if got.NodeName != "neocloud-node" {
		t.Fatalf("returned NodeName = %q, want neocloud-node", got.NodeName)
	}

	stored, err := store.GetByWorkloadUID(ctx, legacy.Namespace, legacy.WorkloadUID)
	if err != nil {
		t.Fatalf("GetByWorkloadUID() error = %v", err)
	}
	if stored.NodeName != "neocloud-node" {
		t.Fatalf("stored NodeName = %q, want neocloud-node", stored.NodeName)
	}
}

func TestCreateOrGetKeepsTheNodeNameOfAnotherNode(t *testing.T) {
	ctx := context.Background()
	store := newTestBindingStore()

	owned := testBinding()
	owned.NodeName = "neocloud-node-a"
	if _, _, err := store.CreateOrGet(ctx, owned); err != nil {
		t.Fatalf("CreateOrGet() setup error = %v", err)
	}

	desired := testBinding()
	desired.NodeName = "neocloud-node-b"
	got, _, err := store.CreateOrGet(ctx, desired)
	if err != nil {
		t.Fatalf("CreateOrGet() error = %v", err)
	}
	if got.NodeName != "neocloud-node-a" {
		t.Fatalf("returned NodeName = %q, want neocloud-node-a", got.NodeName)
	}
}

func TestCreateOrGetSurvivesAnAdoptionThatIsRefused(t *testing.T) {
	ctx := context.Background()
	store := newTestBindingStore()
	legacy := testBinding()
	if _, _, err := store.CreateOrGet(ctx, legacy); err != nil {
		t.Fatalf("CreateOrGet() setup error = %v", err)
	}

	client := store.client.(*fake.FakeDynamicClient)
	refused := 0
	client.PrependReactor("update", "cloudpodbindings", func(action ktesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() != "" {
			return false, nil, nil
		}
		refused++
		return true, nil, apierrors.NewForbidden(CloudPodBindingsGVR.GroupResource(), legacy.Name, errors.New("no update"))
	})

	desired := testBinding()
	desired.NodeName = "neocloud-node"
	got, created, err := store.CreateOrGet(ctx, desired)
	if err != nil {
		t.Fatalf("CreateOrGet() error = %v, want the existing binding", err)
	}
	if created {
		t.Fatal("CreateOrGet() created = true, want false")
	}
	if got.WorkloadUID != legacy.WorkloadUID {
		t.Fatalf("binding = %#v, want the existing binding", got)
	}
	if refused == 0 {
		t.Fatal("adoption was never attempted")
	}
}
