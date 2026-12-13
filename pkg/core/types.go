package core

import (
	"errors"
	"time"
)

var ErrBindingNotFound = errors.New("binding not found")
var ErrBindingConflict = errors.New("binding changed; reload before updating")

type BindingPhase string

const (
	BindingPending   BindingPhase = "Pending"
	BindingRunning   BindingPhase = "Running"
	BindingSucceeded BindingPhase = "Succeeded"
	BindingDeleting  BindingPhase = "Deleting"
	BindingDeleted   BindingPhase = "Deleted"
	BindingFailed    BindingPhase = "Failed"
)

type WorkloadRequest struct {
	// Host allocation minima. Provider adapters translate supported fields;
	// these do not imply container cgroup limits.
	MemoryBytes           int64
	EphemeralStorageBytes int64
	CPUMilli              int64
	Image                 string
	Command               []string
	Args                  []string
	Env                   map[string]string
	EnvRefs               []EnvRef
	EnvFrom               []EnvFromRef
	GPUCount              int
	GPUType               string
	GPUMemory             string
	MaxPrice              string
	MarketType            string
	Provider              string
	RegionHint            string
	RestartPolicy         string
	ImagePullSecrets      []string
	RegistryAuth          *RegistryCredentials `json:"-"`
	Ports                 []Port
	ProviderHints         map[string]string
}

// RegistryCredentials holds resolved container registry credentials for a
// single provider create call. It is never persisted on CloudPodBinding status.
type RegistryCredentials struct {
	SecretName string
	Registry   string
	Username   string
	Password   string
}

type Port struct {
	Name          string
	ContainerPort int
	Protocol      string
}

// Endpoint is where one container port of a remote workload can be reached.
// Providers usually publish a container port on a different public port.
type Endpoint struct {
	ContainerPort int
	Protocol      string
	Host          string
	Port          int
}

type Placement struct {
	Provider string
	Region   string
	GPUType  string
}

type CostStatus struct {
	HourlyUSD  float64
	Source     string
	ObservedAt time.Time
}

const CostSourcePlacementEstimate = "placement.offer"

type Attempt struct {
	Provider        string
	Region          string
	Class           ErrorClass
	Reason          string
	Message         string
	Retryable       bool
	FallbackAllowed bool
	Timestamp       time.Time
}

type ConditionType string

const (
	ConditionTerminal        ConditionType = "Terminal"
	ConditionRemoteCleanedUp ConditionType = "RemoteCleanedUp"
	ConditionReady           ConditionType = "Ready"
	ConditionUnsupportedSpec ConditionType = "UnsupportedSpec"
	ConditionProviderError   ConditionType = "ProviderError"
	ConditionCapacity        ConditionType = "Capacity"
	ConditionAuth            ConditionType = "Auth"
	ConditionDeleteFailure   ConditionType = "DeleteFailure"
	ConditionRemoteDeleted   ConditionType = "RemoteDeleted"
	ConditionPreempted       ConditionType = "Preempted"
	ConditionRunnerCallback  ConditionType = "RunnerCallback"
)

const (
	ReasonPreempted     = "Preempted"
	ReasonRunnerTimeout = "RunnerTimeout"
)

type ConditionStatus string

const (
	ConditionTrue    ConditionStatus = "True"
	ConditionFalse   ConditionStatus = "False"
	ConditionUnknown ConditionStatus = "Unknown"
)

type BindingCondition struct {
	Type               ConditionType
	Status             ConditionStatus
	Reason             string
	Message            string
	LastTransitionTime time.Time
}

type RunnerPhase string

const (
	RunnerPhaseRunning   RunnerPhase = "Running"
	RunnerPhaseSucceeded RunnerPhase = "Succeeded"
	RunnerPhaseFailed    RunnerPhase = "Failed"
)

type RunnerStatus struct {
	Phase    RunnerPhase
	ExitCode int
	Reason   string
	Message  string
}

type Binding struct {
	// ResourceVersion identifies the snapshot used for an optimistic update.
	ResourceVersion string
	Namespace       string
	Name            string
	WorkloadUID     string
	Request         WorkloadRequest
	RemoteID        string
	Phase           BindingPhase
	Placement       Placement
	Cost            CostStatus
	Attempts        []Attempt
	Conditions      []BindingCondition
	Endpoints       []Endpoint
	// StartedAt is when the remote workload was first observed running.
	// It is set once and never reset on restarts.
	StartedAt time.Time
	// ContainerUptime is the container uptime the provider last reported.
	// RestartCount counts container restarts observed by the provider.
	ContainerUptime time.Duration
	RestartCount    int
	Deleting        bool
	LastError       string

	// ExitCode is the exit code the provider reported for the ended
	// container, or nil when unknown.
	ExitCode *int

	// NodeName is the virtual node whose controller created the binding.
	// Bindings created before it was recorded leave it empty.
	NodeName string
}

func IsPreempted(binding Binding) bool {
	condition := FindCondition(binding.Conditions, ConditionPreempted)
	return condition != nil && condition.Status == ConditionTrue
}

func FindCondition(conditions []BindingCondition, conditionType ConditionType) *BindingCondition {
	for index := range conditions {
		if conditions[index].Type == conditionType {
			return &conditions[index]
		}
	}
	return nil
}

func SetCondition(binding *Binding, condition BindingCondition) {
	if binding == nil {
		return
	}
	if condition.LastTransitionTime.IsZero() {
		condition.LastTransitionTime = time.Now().UTC()
	}
	for index := range binding.Conditions {
		if binding.Conditions[index].Type == condition.Type {
			if binding.Conditions[index].Status == condition.Status && !binding.Conditions[index].LastTransitionTime.IsZero() {
				condition.LastTransitionTime = binding.Conditions[index].LastTransitionTime
			}
			binding.Conditions[index] = condition
			return
		}
	}
	binding.Conditions = append(binding.Conditions, condition)
}
