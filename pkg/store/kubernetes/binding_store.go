package kubernetes

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
	"unicode"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/aibrix/neocloud-node/pkg/core"
)

const (
	CloudPodBindingGroup      = "cloud.aibrix.ai"
	CloudPodBindingVersion    = "v1alpha1"
	CloudPodBindingKind       = "CloudPodBinding"
	CloudPodBindingResource   = "cloudpodbindings"
	CloudPodBindingAPIVersion = CloudPodBindingGroup + "/" + CloudPodBindingVersion

	CloudPodBindingFinalizer = "cloud.aibrix.ai/finalizer"
	LabelPodUID              = "cloud.aibrix.ai/pod-uid"
	LabelPodName             = "cloud.aibrix.ai/pod-name"
	AnnotationNodeName       = "cloud.aibrix.ai/node-name"
)

var CloudPodBindingsGVR = schema.GroupVersionResource{
	Group:    CloudPodBindingGroup,
	Version:  CloudPodBindingVersion,
	Resource: CloudPodBindingResource,
}

type BindingStore struct {
	client dynamic.Interface
}

func NewBindingStore(client dynamic.Interface) *BindingStore {
	return &BindingStore{client: client}
}

func (s *BindingStore) CreateOrGet(ctx context.Context, binding core.Binding) (core.Binding, bool, error) {
	if err := ctx.Err(); err != nil {
		return core.Binding{}, false, err
	}

	existing, err := s.getObject(ctx, binding.Namespace, binding.WorkloadUID)
	if err == nil {
		parsed, parseErr := s.existingBinding(ctx, existing, binding.NodeName)
		return parsed, false, parseErr
	}
	if !apierrors.IsNotFound(err) {
		return core.Binding{}, false, err
	}

	if binding.Phase == "" {
		binding.Phase = core.BindingPending
	}
	created, err := s.resource(binding.Namespace).Create(ctx, objectForBinding(binding), metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		existing, getErr := s.getObject(ctx, binding.Namespace, binding.WorkloadUID)
		if getErr != nil {
			return core.Binding{}, false, getErr
		}
		parsed, parseErr := s.existingBinding(ctx, existing, binding.NodeName)
		return parsed, false, parseErr
	}
	if err != nil {
		return core.Binding{}, false, err
	}

	updated, err := s.persistStatus(ctx, created, binding)
	if err != nil {
		return core.Binding{}, false, err
	}
	parsed, err := bindingFromObject(updated)
	return parsed, true, err
}

func (s *BindingStore) GetByWorkloadUID(ctx context.Context, namespace string, workloadUID string) (core.Binding, error) {
	if err := ctx.Err(); err != nil {
		return core.Binding{}, err
	}

	object, err := s.getObject(ctx, namespace, workloadUID)
	if apierrors.IsNotFound(err) {
		return core.Binding{}, core.ErrBindingNotFound
	}
	if err != nil {
		return core.Binding{}, err
	}
	return bindingFromObject(object)
}

func (s *BindingStore) List(ctx context.Context) ([]core.Binding, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	list, err := s.client.Resource(CloudPodBindingsGVR).Namespace(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	bindings := make([]core.Binding, 0, len(list.Items))
	for index := range list.Items {
		binding, err := bindingFromObject(&list.Items[index])
		if err != nil {
			return nil, err
		}
		bindings = append(bindings, binding)
	}
	return bindings, nil
}

func (s *BindingStore) Update(ctx context.Context, binding core.Binding) (core.Binding, error) {
	if err := ctx.Err(); err != nil {
		return core.Binding{}, err
	}

	object, err := s.getObject(ctx, binding.Namespace, binding.WorkloadUID)
	if apierrors.IsNotFound(err) {
		return core.Binding{}, core.ErrBindingNotFound
	}
	if err != nil {
		return core.Binding{}, err
	}
	if object.GetResourceVersion() != binding.ResourceVersion {
		return core.Binding{}, core.ErrBindingConflict
	}
	updated, err := s.persistStatus(ctx, object, binding)
	if err != nil {
		return core.Binding{}, err
	}
	return bindingFromObject(updated)
}

func (s *BindingStore) MarkDeleting(ctx context.Context, namespace string, workloadUID string) (core.Binding, error) {
	if err := ctx.Err(); err != nil {
		return core.Binding{}, err
	}

	object, err := s.getObject(ctx, namespace, workloadUID)
	if apierrors.IsNotFound(err) {
		return core.Binding{}, core.ErrBindingNotFound
	}
	if err != nil {
		return core.Binding{}, err
	}

	binding, err := bindingFromObject(object)
	if err != nil {
		return core.Binding{}, err
	}
	binding.Deleting = true
	binding.Phase = core.BindingDeleting

	updated, err := s.persistStatus(ctx, object, binding)
	if err != nil {
		return core.Binding{}, err
	}
	return bindingFromObject(updated)
}

func (s *BindingStore) CompleteDelete(ctx context.Context, namespace string, workloadUID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	object, err := s.getObject(ctx, namespace, workloadUID)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}

	object = object.DeepCopy()
	object.SetFinalizers(removeString(object.GetFinalizers(), CloudPodBindingFinalizer))
	if _, err := s.resource(namespace).Update(ctx, object, metav1.UpdateOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if err := s.resource(namespace).Delete(ctx, BindingName(workloadUID), metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

// existingBinding reads a binding this store did not just create, and records
// nodeName on it when it names no node yet. A release that did not track the
// node wrote such a binding: the dangling check skips it, so the remote of a
// Pod force-deleted later would keep billing, and the Pod this node holds names
// the owner. Recording it is best effort, because failing here would stop the
// Pod from being created and the binding is then no worse off than before.
func (s *BindingStore) existingBinding(ctx context.Context, object *unstructured.Unstructured, nodeName string) (core.Binding, error) {
	parsed, err := bindingFromObject(object)
	if err != nil {
		return core.Binding{}, err
	}
	if parsed.NodeName != "" || nodeName == "" {
		return parsed, nil
	}
	adopted, err := s.adoptNodeName(ctx, object, nodeName)
	if err != nil {
		return parsed, nil
	}
	return adopted, nil
}

// adoptNodeName records the node of a binding that has none. It writes the
// object the caller already read, so a status written in between makes the
// write conflict rather than go back; the next sync adopts the binding instead.
// It updates rather than patches because the controller's role grants update.
func (s *BindingStore) adoptNodeName(ctx context.Context, object *unstructured.Unstructured, nodeName string) (core.Binding, error) {
	updated := object.DeepCopy()
	annotations := updated.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations[AnnotationNodeName] = nodeName
	updated.SetAnnotations(annotations)

	out, err := s.resource(updated.GetNamespace()).Update(ctx, updated, metav1.UpdateOptions{})
	if err != nil {
		return core.Binding{}, err
	}
	return bindingFromObject(out)
}

func (s *BindingStore) getObject(ctx context.Context, namespace string, workloadUID string) (*unstructured.Unstructured, error) {
	return s.resource(namespace).Get(ctx, BindingName(workloadUID), metav1.GetOptions{})
}

func (s *BindingStore) persistStatus(ctx context.Context, object *unstructured.Unstructured, binding core.Binding) (*unstructured.Unstructured, error) {
	updated := object.DeepCopy()
	updated.Object["status"] = statusFromBinding(binding)

	out, err := s.resource(binding.Namespace).UpdateStatus(ctx, updated, metav1.UpdateOptions{})
	if apierrors.IsConflict(err) {
		return nil, core.ErrBindingConflict
	}
	if err == nil {
		return out, nil
	}
	// Only clients without the status subresource need the full-object fallback.
	if !apierrors.IsNotFound(err) && !apierrors.IsMethodNotSupported(err) {
		return nil, err
	}
	out, err = s.resource(binding.Namespace).Update(ctx, updated, metav1.UpdateOptions{})
	if apierrors.IsConflict(err) {
		return nil, core.ErrBindingConflict
	}
	return out, err
}

func (s *BindingStore) resource(namespace string) dynamic.ResourceInterface {
	return s.client.Resource(CloudPodBindingsGVR).Namespace(namespace)
}

func objectForBinding(binding core.Binding) *unstructured.Unstructured {
	object := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": CloudPodBindingAPIVersion,
			"kind":       CloudPodBindingKind,
			"metadata": map[string]interface{}{
				"name":      BindingName(binding.WorkloadUID),
				"namespace": binding.Namespace,
				"labels": map[string]interface{}{
					LabelPodUID:  binding.WorkloadUID,
					LabelPodName: binding.Name,
				},
				"finalizers": []interface{}{CloudPodBindingFinalizer},
			},
			"spec": map[string]interface{}{
				"podName":     binding.Name,
				"workloadUID": binding.WorkloadUID,
			},
			"status": statusFromBinding(binding),
		},
	}
	if binding.NodeName != "" {
		object.SetAnnotations(map[string]string{AnnotationNodeName: binding.NodeName})
	}
	return object
}

func statusFromBinding(binding core.Binding) map[string]interface{} {
	status := map[string]interface{}{
		"podName":                binding.Name,
		"workloadUID":            binding.WorkloadUID,
		"phase":                  string(binding.Phase),
		"remoteID":               binding.RemoteID,
		"request":                requestToMap(binding.Request),
		"placement":              placementToMap(binding.Placement),
		"cost":                   costToMap(binding.Cost),
		"attempts":               attemptsToSlice(binding.Attempts),
		"conditions":             conditionsToSlice(binding.Conditions),
		"endpoints":              endpointsToSlice(binding.Endpoints),
		"containerUptimeSeconds": int64(binding.ContainerUptime / time.Second),
		"restartCount":           int64(binding.RestartCount),
		"deleting":               binding.Deleting,
		"lastError":              binding.LastError,
	}
	// The schema requires a date-time, so an unset start must be omitted rather
	// than written as an empty string.
	if startedAt := timeToString(binding.StartedAt); startedAt != "" {
		status["startedAt"] = startedAt
	}
	if binding.ExitCode != nil {
		status["exitCode"] = int64(*binding.ExitCode)
	}
	return status
}

func bindingFromObject(object *unstructured.Unstructured) (core.Binding, error) {
	spec := asMap(object.Object["spec"])
	status := asMap(object.Object["status"])

	namespace := object.GetNamespace()
	name := stringValue(status["podName"])
	if name == "" {
		name = stringValue(spec["podName"])
	}
	workloadUID := stringValue(status["workloadUID"])
	if workloadUID == "" {
		workloadUID = stringValue(spec["workloadUID"])
	}

	return core.Binding{
		ResourceVersion: object.GetResourceVersion(),
		Namespace:       namespace,
		Name:            name,
		WorkloadUID:     workloadUID,
		NodeName:        object.GetAnnotations()[AnnotationNodeName],
		Request:         requestFromMap(asMap(status["request"])),
		RemoteID:        stringValue(status["remoteID"]),
		Phase:           core.BindingPhase(stringValue(status["phase"])),
		Placement:       placementFromMap(asMap(status["placement"])),
		Cost:            costFromMap(asMap(status["cost"])),
		Attempts:        attemptsFromSlice(asSlice(status["attempts"])),
		Conditions:      conditionsFromSlice(asSlice(status["conditions"])),
		Endpoints:       endpointsFromSlice(asSlice(status["endpoints"])),
		StartedAt:       timeFromString(stringValue(status["startedAt"])),
		ContainerUptime: time.Duration(intValue(status["containerUptimeSeconds"])) * time.Second,
		ExitCode:        optionalInt(status["exitCode"]),
		RestartCount:    intValue(status["restartCount"]),
		Deleting:        boolValue(status["deleting"]),
		LastError:       stringValue(status["lastError"]),
	}, nil
}

func BindingName(workloadUID string) string {
	normalized := strings.Trim(sanitizeName(workloadUID), "-.")
	if normalized == "" {
		normalized = hashString(workloadUID)
	}
	name := "pod-" + normalized
	if len(name) > 63 {
		name = "pod-" + hashString(workloadUID)
	}
	return strings.Trim(name, "-.")
}

func sanitizeName(value string) string {
	value = strings.ToLower(value)
	var builder strings.Builder
	for _, r := range value {
		switch {
		case unicode.IsLetter(r) && r <= unicode.MaxASCII:
			builder.WriteRune(r)
		case unicode.IsDigit(r):
			builder.WriteRune(r)
		case r == '-' || r == '.':
			builder.WriteRune(r)
		default:
			builder.WriteRune('-')
		}
	}
	return builder.String()
}

func hashString(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])[:32]
}

func requestToMap(request core.WorkloadRequest) map[string]interface{} {
	return map[string]interface{}{
		"image":                 request.Image,
		"command":               stringSliceToInterface(request.Command),
		"args":                  stringSliceToInterface(request.Args),
		"env":                   stringMapToInterface(request.Env),
		"envRefs":               envRefsToSlice(request.EnvRefs),
		"envFrom":               envFromToSlice(request.EnvFrom),
		"gpuCount":              int64(request.GPUCount),
		"memoryBytes":           request.MemoryBytes,
		"ephemeralStorageBytes": request.EphemeralStorageBytes,
		"cpuMilli":              request.CPUMilli,
		"gpuType":               request.GPUType,
		"gpuMemory":             request.GPUMemory,
		"maxPrice":              request.MaxPrice,
		"marketType":            request.MarketType,
		"provider":              request.Provider,
		"regionHint":            request.RegionHint,
		"restartPolicy":         request.RestartPolicy,
		"imagePullSecrets":      stringSliceToInterface(request.ImagePullSecrets),
		"ports":                 portsToSlice(request.Ports),
		"providerHints":         stringMapToInterface(request.ProviderHints),
	}
}

func requestFromMap(values map[string]interface{}) core.WorkloadRequest {
	return core.WorkloadRequest{
		Image:                 stringValue(values["image"]),
		Command:               stringSliceFromInterface(asSlice(values["command"])),
		Args:                  stringSliceFromInterface(asSlice(values["args"])),
		Env:                   stringMapFromInterface(asMap(values["env"])),
		EnvRefs:               envRefsFromSlice(asSlice(values["envRefs"])),
		EnvFrom:               envFromFromSlice(asSlice(values["envFrom"])),
		GPUCount:              intValue(values["gpuCount"]),
		MemoryBytes:           int64Value(values["memoryBytes"]),
		EphemeralStorageBytes: int64Value(values["ephemeralStorageBytes"]),
		CPUMilli:              int64Value(values["cpuMilli"]),
		GPUType:               stringValue(values["gpuType"]),
		GPUMemory:             stringValue(values["gpuMemory"]),
		MaxPrice:              stringValue(values["maxPrice"]),
		MarketType:            stringValue(values["marketType"]),
		Provider:              stringValue(values["provider"]),
		RegionHint:            stringValue(values["regionHint"]),
		RestartPolicy:         stringValue(values["restartPolicy"]),
		ImagePullSecrets:      stringSliceFromInterface(asSlice(values["imagePullSecrets"])),
		Ports:                 portsFromSlice(asSlice(values["ports"])),
		ProviderHints:         stringMapFromInterface(asMap(values["providerHints"])),
	}
}

// envRefsToSlice stores only Secret and ConfigMap references, never values.
func envRefsToSlice(refs []core.EnvRef) []interface{} {
	if len(refs) == 0 {
		return nil
	}
	out := make([]interface{}, 0, len(refs))
	for _, ref := range refs {
		item := map[string]interface{}{"name": ref.Name}
		if ref.SecretKeyRef != nil {
			item["secretKeyRef"] = envKeyRefToMap(*ref.SecretKeyRef)
		}
		if ref.ConfigMapKeyRef != nil {
			item["configMapKeyRef"] = envKeyRefToMap(*ref.ConfigMapKeyRef)
		}
		out = append(out, item)
	}
	return out
}

func envRefsFromSlice(values []interface{}) []core.EnvRef {
	if len(values) == 0 {
		return nil
	}
	out := make([]core.EnvRef, 0, len(values))
	for _, value := range values {
		item := asMap(value)
		ref := core.EnvRef{Name: stringValue(item["name"])}
		if keyRef := asMap(item["secretKeyRef"]); len(keyRef) > 0 {
			parsed := envKeyRefFromMap(keyRef)
			ref.SecretKeyRef = &parsed
		}
		if keyRef := asMap(item["configMapKeyRef"]); len(keyRef) > 0 {
			parsed := envKeyRefFromMap(keyRef)
			ref.ConfigMapKeyRef = &parsed
		}
		out = append(out, ref)
	}
	return out
}

func envKeyRefToMap(ref core.EnvKeyRef) map[string]interface{} {
	return map[string]interface{}{
		"name":     ref.Name,
		"key":      ref.Key,
		"optional": ref.Optional,
	}
}

func envKeyRefFromMap(values map[string]interface{}) core.EnvKeyRef {
	return core.EnvKeyRef{
		Name:     stringValue(values["name"]),
		Key:      stringValue(values["key"]),
		Optional: boolValue(values["optional"]),
	}
}

func envFromToSlice(sources []core.EnvFromRef) []interface{} {
	if len(sources) == 0 {
		return nil
	}
	out := make([]interface{}, 0, len(sources))
	for _, source := range sources {
		out = append(out, map[string]interface{}{
			"prefix":        source.Prefix,
			"secretName":    source.SecretName,
			"configMapName": source.ConfigMapName,
			"optional":      source.Optional,
		})
	}
	return out
}

func envFromFromSlice(values []interface{}) []core.EnvFromRef {
	if len(values) == 0 {
		return nil
	}
	out := make([]core.EnvFromRef, 0, len(values))
	for _, value := range values {
		item := asMap(value)
		out = append(out, core.EnvFromRef{
			Prefix:        stringValue(item["prefix"]),
			SecretName:    stringValue(item["secretName"]),
			ConfigMapName: stringValue(item["configMapName"]),
			Optional:      boolValue(item["optional"]),
		})
	}
	return out
}

func placementToMap(placement core.Placement) map[string]interface{} {
	return map[string]interface{}{
		"provider": placement.Provider,
		"region":   placement.Region,
		"gpuType":  placement.GPUType,
	}
}

func placementFromMap(values map[string]interface{}) core.Placement {
	return core.Placement{
		Provider: stringValue(values["provider"]),
		Region:   stringValue(values["region"]),
		GPUType:  stringValue(values["gpuType"]),
	}
}

func costToMap(cost core.CostStatus) map[string]interface{} {
	if cost.HourlyUSD <= 0 && cost.Source == "" && cost.ObservedAt.IsZero() {
		return nil
	}
	out := map[string]interface{}{
		"hourlyUSD": cost.HourlyUSD,
		"source":    cost.Source,
	}
	if observedAt := timeToString(cost.ObservedAt); observedAt != "" {
		out["observedAt"] = observedAt
	}
	return out
}

func costFromMap(values map[string]interface{}) core.CostStatus {
	if len(values) == 0 {
		return core.CostStatus{}
	}
	return core.CostStatus{
		HourlyUSD:  floatValue(values["hourlyUSD"]),
		Source:     stringValue(values["source"]),
		ObservedAt: timeFromString(stringValue(values["observedAt"])),
	}
}

func attemptsToSlice(attempts []core.Attempt) []interface{} {
	if len(attempts) == 0 {
		return nil
	}
	out := make([]interface{}, 0, len(attempts))
	for _, attempt := range attempts {
		item := map[string]interface{}{
			"provider":        attempt.Provider,
			"region":          attempt.Region,
			"class":           string(attempt.Class),
			"reason":          attempt.Reason,
			"message":         attempt.Message,
			"retryable":       attempt.Retryable,
			"fallbackAllowed": attempt.FallbackAllowed,
		}
		if timestamp := timeToString(attempt.Timestamp); timestamp != "" {
			item["timestamp"] = timestamp
		}
		out = append(out, item)
	}
	return out
}

func attemptsFromSlice(values []interface{}) []core.Attempt {
	if len(values) == 0 {
		return nil
	}
	out := make([]core.Attempt, 0, len(values))
	for _, value := range values {
		item := asMap(value)
		out = append(out, core.Attempt{
			Provider:        stringValue(item["provider"]),
			Region:          stringValue(item["region"]),
			Class:           core.ErrorClass(stringValue(item["class"])),
			Reason:          stringValue(item["reason"]),
			Message:         stringValue(item["message"]),
			Retryable:       boolValue(item["retryable"]),
			FallbackAllowed: boolValue(item["fallbackAllowed"]),
			Timestamp:       timeFromString(stringValue(item["timestamp"])),
		})
	}
	return out
}

func conditionsToSlice(conditions []core.BindingCondition) []interface{} {
	if len(conditions) == 0 {
		return nil
	}
	out := make([]interface{}, 0, len(conditions))
	for _, condition := range conditions {
		item := map[string]interface{}{
			"type":    string(condition.Type),
			"status":  string(condition.Status),
			"reason":  condition.Reason,
			"message": condition.Message,
		}
		if transitionTime := timeToString(condition.LastTransitionTime); transitionTime != "" {
			item["lastTransitionTime"] = transitionTime
		}
		out = append(out, item)
	}
	return out
}

func conditionsFromSlice(values []interface{}) []core.BindingCondition {
	if len(values) == 0 {
		return nil
	}
	out := make([]core.BindingCondition, 0, len(values))
	for _, value := range values {
		item := asMap(value)
		out = append(out, core.BindingCondition{
			Type:               core.ConditionType(stringValue(item["type"])),
			Status:             core.ConditionStatus(stringValue(item["status"])),
			Reason:             stringValue(item["reason"]),
			Message:            stringValue(item["message"]),
			LastTransitionTime: timeFromString(stringValue(item["lastTransitionTime"])),
		})
	}
	return out
}

func endpointsToSlice(endpoints []core.Endpoint) []interface{} {
	if len(endpoints) == 0 {
		return nil
	}
	values := make([]interface{}, 0, len(endpoints))
	for _, endpoint := range endpoints {
		values = append(values, map[string]interface{}{
			"containerPort": int64(endpoint.ContainerPort),
			"protocol":      endpoint.Protocol,
			"host":          endpoint.Host,
			"port":          int64(endpoint.Port),
		})
	}
	return values
}

func endpointsFromSlice(values []interface{}) []core.Endpoint {
	if len(values) == 0 {
		return nil
	}
	endpoints := make([]core.Endpoint, 0, len(values))
	for _, value := range values {
		item := asMap(value)
		endpoints = append(endpoints, core.Endpoint{
			ContainerPort: intValue(item["containerPort"]),
			Protocol:      stringValue(item["protocol"]),
			Host:          stringValue(item["host"]),
			Port:          intValue(item["port"]),
		})
	}
	return endpoints
}

func portsToSlice(ports []core.Port) []interface{} {
	if len(ports) == 0 {
		return nil
	}
	out := make([]interface{}, 0, len(ports))
	for _, port := range ports {
		out = append(out, map[string]interface{}{
			"name":          port.Name,
			"containerPort": int64(port.ContainerPort),
			"protocol":      port.Protocol,
		})
	}
	return out
}

func portsFromSlice(values []interface{}) []core.Port {
	if len(values) == 0 {
		return nil
	}
	out := make([]core.Port, 0, len(values))
	for _, value := range values {
		item := asMap(value)
		out = append(out, core.Port{
			Name:          stringValue(item["name"]),
			ContainerPort: intValue(item["containerPort"]),
			Protocol:      stringValue(item["protocol"]),
		})
	}
	return out
}

func stringSliceToInterface(values []string) []interface{} {
	if len(values) == 0 {
		return nil
	}
	out := make([]interface{}, 0, len(values))
	for _, value := range values {
		out = append(out, value)
	}
	return out
}

func stringSliceFromInterface(values []interface{}) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, 0, len(values))
	for _, value := range values {
		out = append(out, stringValue(value))
	}
	return out
}

func stringMapToInterface(values map[string]string) map[string]interface{} {
	if len(values) == 0 {
		return nil
	}
	out := make(map[string]interface{}, len(values))
	for key, value := range values {
		out[key] = value
	}
	return out
}

func stringMapFromInterface(values map[string]interface{}) map[string]string {
	if len(values) == 0 {
		return nil
	}
	out := make(map[string]string, len(values))
	for key, value := range values {
		out[key] = stringValue(value)
	}
	return out
}

func asMap(value interface{}) map[string]interface{} {
	if value == nil {
		return nil
	}
	if out, ok := value.(map[string]interface{}); ok {
		return out
	}
	return nil
}

func asSlice(value interface{}) []interface{} {
	if value == nil {
		return nil
	}
	if out, ok := value.([]interface{}); ok {
		return out
	}
	return nil
}

func stringValue(value interface{}) string {
	if value == nil {
		return ""
	}
	if out, ok := value.(string); ok {
		return out
	}
	return fmt.Sprint(value)
}

func intValue(value interface{}) int {
	return int(int64Value(value))
}

func int64Value(value interface{}) int64 {
	switch typed := value.(type) {
	case int:
		return int64(typed)
	case int32:
		return int64(typed)
	case int64:
		return typed
	case float64:
		return int64(typed)
	default:
		return 0
	}
}

func floatValue(value interface{}) float64 {
	switch typed := value.(type) {
	case float64:
		return typed
	case float32:
		return float64(typed)
	case int:
		return float64(typed)
	case int32:
		return float64(typed)
	case int64:
		return float64(typed)
	default:
		return 0
	}
}

func boolValue(value interface{}) bool {
	if out, ok := value.(bool); ok {
		return out
	}
	return false
}

func timeToString(value time.Time) string {
	if value.IsZero() {
		return ""
	}
	return value.UTC().Format(time.RFC3339Nano)
}

func timeFromString(value string) time.Time {
	if value == "" {
		return time.Time{}
	}
	out, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return time.Time{}
	}
	return out
}

func removeString(values []string, remove string) []string {
	out := values[:0]
	for _, value := range values {
		if value != remove {
			out = append(out, value)
		}
	}
	return out
}

// optionalInt reads an integer that may be absent.
func optionalInt(value any) *int {
	if value == nil {
		return nil
	}
	number := int(intValue(value))
	return &number
}
