package app

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/virtual-kubelet/virtual-kubelet/node"
	"github.com/virtual-kubelet/virtual-kubelet/node/nodeutil"
	corev1 "k8s.io/api/core/v1"
	kresource "k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/record"

	"github.com/aibrix/neocloud-node/pkg/core"
	"github.com/aibrix/neocloud-node/pkg/kube"
	lambdacloud "github.com/aibrix/neocloud-node/pkg/providers/lambda"
	"github.com/aibrix/neocloud-node/pkg/providers/runpod"
	"github.com/aibrix/neocloud-node/pkg/providers/vast"
	burstresource "github.com/aibrix/neocloud-node/pkg/resource"
	"github.com/aibrix/neocloud-node/pkg/runner"
	kstore "github.com/aibrix/neocloud-node/pkg/store/kubernetes"
	"github.com/aibrix/neocloud-node/pkg/vk"
)

const (
	DefaultNodeName = "neocloud-node"

	ProviderFake   = "fake"
	ProviderRunPod = "runpod"
	ProviderLambda = "lambda"
	ProviderVast   = "vast"

	BindingStoreMemory     = "memory"
	BindingStoreKubernetes = "kubernetes"

	NodeLabelProvider = "cloud.aibrix.ai/provider"
	NodeTaintKey      = "cloud.aibrix.ai/provider"
	NvidiaGPUResource = "nvidia.com/gpu"
)

type Options struct {
	ProviderSecretNamespace  string
	ProviderSecrets          map[string]providerSecretRef
	SecretPollInterval       time.Duration
	SecretRequestTimeout     time.Duration
	PodIP                    string
	KubeletAuthMode          string
	LambdaSSHUser            string
	LambdaSSHPrivateKeyFile  string
	LambdaSSHKnownHostsFile  string
	LogSnapshotIdle          time.Duration
	LogSnapshotMax           time.Duration
	AllowMissingCredentials  bool
	NodeName                 string
	ClusterID                string
	Provider                 string
	FallbackProviders        string
	BindingStore             string
	Kubeconfig               string
	ListenAddr               string
	KubeletAPIEnabled        bool
	TLSCertFile              string
	TLSKeyFile               string
	RunnerCallbackListenAddr string
	RunnerCallbackSecret     string
	RunnerBootstrapTimeout   time.Duration

	RunPodAPIKey  string
	RunPodBaseURL string
	// RunPodSSH* configure SSH exec into RunPod pods. The private key's public
	// half must be registered on the RunPod account (see --runpod-ssh-register-key).
	RunPodSSHUser           string
	RunPodSSHPrivateKeyFile string
	RunPodSSHKnownHostsFile string
	RunPodSSHRegisterKey    bool

	LambdaAPIKey        string
	LambdaBaseURL       string
	LambdaCallbackURL   string
	LambdaDefaultRegion string
	LambdaInstanceType  string
	LambdaSSHKeyNames   string

	VastAPIKey             string
	VastBaseURL            string
	VastV1BaseURL          string
	VastDiskGB             float64
	VastMinimumReliability float64
	VastOfferLimit         int
	VastCallbackURL        string

	RequireMaxPrice bool
	MaxGPUCount     int
	MaxPorts        int

	// FakeHourlyCost is the hourly price the fake provider reports, so cost
	// accounting can be developed without a real provider or cloud spend.
	FakeHourlyCost float64

	AdvertiseGPUCount         int
	AdvertisePodCapacity      int
	AdvertiseCPU              string
	AdvertiseMemory           string
	AdvertiseEphemeralStorage string

	OrphanSweeperInterval time.Duration
	OrphanSweeperDryRun   bool

	StatusSyncInterval   time.Duration
	TerminalCleanupDelay time.Duration
	CreateRetryWindow    time.Duration

	PlacementOffers          string
	PlacementOfferTTL        time.Duration
	PlacementRefreshInterval time.Duration
	PlacementSignalCooldown  time.Duration
}

func ParseOptions(args []string, getenv func(string) string) (Options, error) {
	return parseOptions(args, getenv, io.Discard)
}

func parseOptions(args []string, getenv func(string) string, helpOutput io.Writer) (Options, error) {
	if getenv == nil {
		getenv = func(string) string { return "" }
	}

	options := Options{
		ProviderSecretNamespace: envOr(getenv, "GPU_BURST_PROVIDER_SECRET_NAMESPACE", ""),
		SecretPollInterval:      durationEnv(getenv, "GPU_BURST_PROVIDER_SECRET_POLL_INTERVAL", 15*time.Second),
		SecretRequestTimeout:    durationEnv(getenv, "GPU_BURST_PROVIDER_SECRET_REQUEST_TIMEOUT", 5*time.Second),
		ProviderSecrets:         make(map[string]providerSecretRef),
		PodIP:                   envOr(getenv, "POD_IP", ""),
		KubeletAuthMode:         envOr(getenv, "GPU_BURST_KUBELET_AUTH_MODE", ""),
		LambdaSSHUser:           envOr(getenv, "GPU_BURST_LAMBDA_SSH_USER", "ubuntu"),
		LambdaSSHPrivateKeyFile: envOr(getenv, "GPU_BURST_LAMBDA_SSH_PRIVATE_KEY_FILE", ""),
		LambdaSSHKnownHostsFile: envOr(getenv, "GPU_BURST_LAMBDA_SSH_KNOWN_HOSTS_FILE", ""),
		LogSnapshotIdle:         durationEnv(getenv, "GPU_BURST_LOG_SNAPSHOT_IDLE", time.Second),
		LogSnapshotMax:          durationEnv(getenv, "GPU_BURST_LOG_SNAPSHOT_MAX", 30*time.Second),
		AllowMissingCredentials: boolEnv(getenv, "GPU_BURST_ALLOW_MISSING_CREDENTIALS", false),
		NodeName:                envOr(getenv, "GPU_BURST_NODE_NAME", DefaultNodeName),
		ClusterID:               envOr(getenv, "GPU_BURST_CLUSTER_ID", ""),
		Provider:                envOr(getenv, "GPU_BURST_PROVIDER", ProviderFake),
		FallbackProviders: envOr(getenv,
			"GPU_BURST_FALLBACK_PROVIDERS", ""),
		BindingStore: envOr(getenv, "GPU_BURST_BINDING_STORE", BindingStoreKubernetes),
		Kubeconfig:   envOr(getenv, "KUBECONFIG", ""),
		ListenAddr:   envOr(getenv, "GPU_BURST_LISTEN_ADDR", ":10250"),
		TLSCertFile:  envOr(getenv, "GPU_BURST_TLS_CERT_FILE", ""),
		TLSKeyFile:   envOr(getenv, "GPU_BURST_TLS_KEY_FILE", ""),
		RunnerCallbackListenAddr: envOr(getenv,
			"GPU_BURST_RUNNER_CALLBACK_ADDR", ""),
		RunnerCallbackSecret: envOr(getenv,
			"GPU_BURST_RUNNER_CALLBACK_SECRET", ""),
		RunnerBootstrapTimeout: durationEnv(getenv,
			"GPU_BURST_RUNNER_BOOTSTRAP_TIMEOUT", 0),

		RunPodAPIKey:            envOr(getenv, "RUNPOD_API_KEY", ""),
		RunPodBaseURL:           envOr(getenv, "GPU_BURST_RUNPOD_BASE_URL", ""),
		RunPodSSHUser:           envOr(getenv, "GPU_BURST_RUNPOD_SSH_USER", "root"),
		RunPodSSHPrivateKeyFile: envOr(getenv, "GPU_BURST_RUNPOD_SSH_PRIVATE_KEY_FILE", ""),
		RunPodSSHKnownHostsFile: envOr(getenv, "GPU_BURST_RUNPOD_SSH_KNOWN_HOSTS_FILE", ""),
		RunPodSSHRegisterKey:    boolEnv(getenv, "GPU_BURST_RUNPOD_SSH_REGISTER_KEY", false),

		LambdaAPIKey:        envOr(getenv, "LAMBDA_API_KEY", ""),
		LambdaBaseURL:       envOr(getenv, "GPU_BURST_LAMBDA_BASE_URL", ""),
		LambdaCallbackURL:   envOr(getenv, "GPU_BURST_LAMBDA_CALLBACK_URL", ""),
		LambdaDefaultRegion: envOr(getenv, "GPU_BURST_LAMBDA_REGION", ""),
		LambdaInstanceType:  envOr(getenv, "GPU_BURST_LAMBDA_INSTANCE_TYPE", ""),
		LambdaSSHKeyNames:   envOr(getenv, "GPU_BURST_LAMBDA_SSH_KEY_NAMES", ""),

		VastAPIKey:             envOr(getenv, "VAST_API_KEY", ""),
		VastBaseURL:            envOr(getenv, "GPU_BURST_VAST_BASE_URL", ""),
		VastV1BaseURL:          envOr(getenv, "GPU_BURST_VAST_V1_BASE_URL", ""),
		VastDiskGB:             floatEnv(getenv, "GPU_BURST_VAST_DISK_GB", 20),
		VastMinimumReliability: floatEnv(getenv, "GPU_BURST_VAST_MIN_RELIABILITY", 0.95),
		VastOfferLimit:         intEnv(getenv, "GPU_BURST_VAST_OFFER_LIMIT", 100),
		VastCallbackURL:        envOr(getenv, "GPU_BURST_VAST_CALLBACK_URL", ""),

		KubeletAPIEnabled: boolEnv(getenv, "GPU_BURST_ENABLE_KUBELET_API", false),
		RequireMaxPrice:   boolEnv(getenv, "GPU_BURST_REQUIRE_MAX_PRICE", false),
		AdvertiseGPUCount: intEnv(getenv, "GPU_BURST_ADVERTISE_GPU_COUNT", 100),
		AdvertisePodCapacity: intEnv(getenv,
			"GPU_BURST_ADVERTISE_POD_CAPACITY", 1000),
		AdvertiseCPU:              envOr(getenv, "GPU_BURST_ADVERTISE_CPU", "1000"),
		AdvertiseMemory:           envOr(getenv, "GPU_BURST_ADVERTISE_MEMORY", "1Ti"),
		AdvertiseEphemeralStorage: envOr(getenv, "GPU_BURST_ADVERTISE_EPHEMERAL_STORAGE", "0"),

		OrphanSweeperInterval: durationEnv(getenv, "GPU_BURST_ORPHAN_SWEEPER_INTERVAL", 0),
		OrphanSweeperDryRun:   boolEnv(getenv, "GPU_BURST_ORPHAN_SWEEPER_DRY_RUN", true),
		TerminalCleanupDelay:  durationEnv(getenv, "GPU_BURST_TERMINAL_CLEANUP_DELAY", 0),
		CreateRetryWindow:     durationEnv(getenv, "GPU_BURST_CREATE_RETRY_WINDOW", 30*time.Minute),
		StatusSyncInterval:    durationEnv(getenv, "GPU_BURST_STATUS_SYNC_INTERVAL", 15*time.Second),

		PlacementOffers:          envOr(getenv, "GPU_BURST_PLACEMENT_OFFERS", ""),
		PlacementOfferTTL:        durationEnv(getenv, "GPU_BURST_PLACEMENT_OFFER_TTL", 24*time.Hour),
		PlacementRefreshInterval: durationEnv(getenv, "GPU_BURST_PLACEMENT_REFRESH_INTERVAL", 0),
		PlacementSignalCooldown:  durationEnv(getenv, "GPU_BURST_PLACEMENT_SIGNAL_COOLDOWN", burstresource.DefaultFailureSignalCooldown),
	}

	for _, provider := range []string{ProviderRunPod, ProviderLambda, ProviderVast} {
		options.ProviderSecrets[provider] = providerSecretRef{Name: envOr(getenv, strings.ToUpper(provider)+"_API_KEY_SECRET_NAME", ""), Key: envOr(getenv, strings.ToUpper(provider)+"_API_KEY_SECRET_KEY", "apiKey")}
	}
	fs := flag.NewFlagSet("neocloud-node", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&options.ProviderSecretNamespace, "provider-secret-namespace", options.ProviderSecretNamespace, "namespace containing user-managed provider Secrets")
	fs.DurationVar(&options.SecretPollInterval, "provider-secret-poll-interval", options.SecretPollInterval, "interval between reads of configured provider Secrets")
	fs.DurationVar(&options.SecretRequestTimeout, "provider-secret-request-timeout", options.SecretRequestTimeout, "timeout per provider Secret GET")
	refNames, refKeys := make(map[string]*string), make(map[string]*string)
	for _, provider := range []string{ProviderRunPod, ProviderLambda, ProviderVast} {
		ref := options.ProviderSecrets[provider]
		refNames[provider] = fs.String(provider+"-api-key-secret-name", ref.Name, "existing Secret holding the provider API key")
		refKeys[provider] = fs.String(provider+"-api-key-secret-key", ref.Key, "provider API key entry in the Secret")
	}
	fs.StringVar(&options.PodIP, "pod-ip", options.PodIP, "controller Pod IP advertised for the kubelet API")
	fs.StringVar(&options.KubeletAuthMode, "kubelet-auth-mode", options.KubeletAuthMode, "explicit none for isolated development only")
	fs.StringVar(&options.LambdaSSHUser, "lambda-ssh-user", options.LambdaSSHUser, "SSH user for Lambda Docker logs")
	fs.StringVar(&options.LambdaSSHPrivateKeyFile, "lambda-ssh-private-key-file", options.LambdaSSHPrivateKeyFile, "SSH private-key file for Lambda Docker logs")
	fs.StringVar(&options.LambdaSSHKnownHostsFile, "lambda-ssh-known-hosts-file", options.LambdaSSHKnownHostsFile, "trusted SSH known_hosts file for Lambda Docker logs")
	fs.DurationVar(&options.LogSnapshotIdle, "log-snapshot-idle", options.LogSnapshotIdle, "RunPod one-shot replay idle gap")
	fs.DurationVar(&options.LogSnapshotMax, "log-snapshot-max", options.LogSnapshotMax, "RunPod one-shot replay maximum duration")
	fs.BoolVar(&options.AllowMissingCredentials, "allow-missing-credentials", options.AllowMissingCredentials, "start without provider credentials; disable GPU capacity while credentials are unavailable; Secret references refresh automatically")
	fs.StringVar(&options.NodeName, "node-name", options.NodeName, "virtual node name")
	fs.StringVar(&options.ClusterID, "cluster-id", options.ClusterID, "cluster identity embedded in remote resource names to scope orphan sweeping")
	fs.StringVar(&options.Provider, "provider", options.Provider, "provider adapter: fake, runpod, lambda or vast")
	fs.StringVar(&options.FallbackProviders, "fallback-providers", options.FallbackProviders, "comma-separated provider adapters to try after the primary provider fails with a fallback-safe error")
	fs.StringVar(&options.BindingStore, "binding-store", options.BindingStore, "binding store backend: kubernetes or memory")
	fs.StringVar(&options.Kubeconfig, "kubeconfig", options.Kubeconfig, "path to kubeconfig")
	fs.StringVar(&options.ListenAddr, "listen-addr", options.ListenAddr, "kubelet API listen address")
	fs.BoolVar(&options.KubeletAPIEnabled, "enable-kubelet-api", options.KubeletAPIEnabled, "serve kubelet-compatible pod routes")
	fs.StringVar(&options.TLSCertFile, "tls-cert-file", options.TLSCertFile, "TLS certificate file for kubelet API")
	fs.StringVar(&options.TLSKeyFile, "tls-key-file", options.TLSKeyFile, "TLS key file for kubelet API")
	fs.StringVar(&options.RunnerCallbackListenAddr, "runner-callback-addr", options.RunnerCallbackListenAddr, "plain HTTP listen address for VM runner status callbacks; empty disables it")
	fs.StringVar(&options.RunnerCallbackSecret, "runner-callback-secret", options.RunnerCallbackSecret, "shared HMAC secret required for VM runner status callbacks; empty permits unsigned callbacks")
	fs.DurationVar(&options.RunnerBootstrapTimeout, "runner-bootstrap-timeout", options.RunnerBootstrapTimeout, "fail a running binding if no VM runner callback arrives within this duration after startup; 0 disables timeout")
	fs.StringVar(&options.RunPodAPIKey, "runpod-api-key", options.RunPodAPIKey, "RunPod API key")
	fs.StringVar(&options.RunPodBaseURL, "runpod-base-url", options.RunPodBaseURL, "RunPod REST API base URL")
	fs.StringVar(&options.RunPodSSHUser, "runpod-ssh-user", options.RunPodSSHUser, "SSH user for direct RunPod pod exec connections")
	fs.StringVar(&options.RunPodSSHPrivateKeyFile, "runpod-ssh-private-key-file", options.RunPodSSHPrivateKeyFile, "SSH private-key file for interactive RunPod exec; its public key must be registered on the RunPod account")
	fs.StringVar(&options.RunPodSSHKnownHostsFile, "runpod-ssh-known-hosts-file", options.RunPodSSHKnownHostsFile, "trusted SSH known_hosts file for RunPod exec; empty accepts any host key")
	fs.BoolVar(&options.RunPodSSHRegisterKey, "runpod-ssh-register-key", options.RunPodSSHRegisterKey, "register the RunPod SSH public key on the account at startup; affects only pods created afterwards")
	fs.StringVar(&options.LambdaAPIKey, "lambda-api-key", options.LambdaAPIKey, "Lambda Cloud API key")
	fs.StringVar(&options.LambdaBaseURL, "lambda-base-url", options.LambdaBaseURL, "Lambda Cloud API base URL")
	fs.StringVar(&options.LambdaCallbackURL, "lambda-callback-url", options.LambdaCallbackURL, "runner callback URL for Lambda Cloud cloud-init")
	fs.StringVar(&options.LambdaDefaultRegion, "lambda-region", options.LambdaDefaultRegion, "default Lambda Cloud region")
	fs.StringVar(&options.LambdaInstanceType, "lambda-instance-type", options.LambdaInstanceType, "default Lambda Cloud instance type")
	fs.StringVar(&options.LambdaSSHKeyNames, "lambda-ssh-key-names", options.LambdaSSHKeyNames, "comma-separated default Lambda Cloud SSH key names")
	fs.StringVar(&options.VastAPIKey, "vast-api-key", options.VastAPIKey, "Vast.ai API key")
	fs.StringVar(&options.VastBaseURL, "vast-base-url", options.VastBaseURL, "Vast.ai v0 REST API base URL")
	fs.StringVar(&options.VastV1BaseURL, "vast-v1-base-url", options.VastV1BaseURL, "Vast.ai v1 REST API base URL")
	fs.Float64Var(&options.VastDiskGB, "vast-disk-gb", options.VastDiskGB, "default Vast.ai local disk size in GiB")
	fs.Float64Var(&options.VastMinimumReliability, "vast-min-reliability", options.VastMinimumReliability, "minimum Vast.ai host reliability greater than 0 and at most 1")
	fs.IntVar(&options.VastOfferLimit, "vast-offer-limit", options.VastOfferLimit, "maximum Vast.ai offers considered per search")
	fs.StringVar(&options.VastCallbackURL, "vast-callback-url", options.VastCallbackURL, "runner status callback URL injected into Vast.ai batch containers for exit-code reporting")
	fs.BoolVar(&options.RequireMaxPrice, "require-max-price", options.RequireMaxPrice, "reject pods without max price annotation")
	fs.IntVar(&options.MaxGPUCount, "max-gpu-count", intEnv(getenv, "GPU_BURST_MAX_GPU_COUNT", 0), "maximum GPUs per pod; 0 disables the guard")
	fs.IntVar(&options.MaxPorts, "max-ports", intEnv(getenv, "GPU_BURST_MAX_PORTS", 0), "maximum exposed container ports per pod; 0 disables the guard")
	fs.Float64Var(&options.FakeHourlyCost, "fake-hourly-cost", 0, "hourly price the fake provider reports for every remote; 0 reports no cost")
	fs.IntVar(&options.AdvertiseGPUCount, "advertise-gpu-count", options.AdvertiseGPUCount, "virtual node GPU capacity advertised to the scheduler")
	fs.IntVar(&options.AdvertisePodCapacity, "advertise-pod-capacity", options.AdvertisePodCapacity, "virtual node pod capacity advertised to the scheduler")
	fs.StringVar(&options.AdvertiseCPU, "advertise-cpu", options.AdvertiseCPU, "virtual node CPU capacity advertised to the scheduler")
	fs.StringVar(&options.AdvertiseMemory, "advertise-memory", options.AdvertiseMemory, "virtual node memory capacity advertised to the scheduler")
	fs.StringVar(&options.AdvertiseEphemeralStorage, "advertise-ephemeral-storage", options.AdvertiseEphemeralStorage, "virtual node ephemeral storage scheduling quota; not provider inventory")
	fs.DurationVar(&options.OrphanSweeperInterval, "orphan-sweeper-interval", options.OrphanSweeperInterval, "periodic orphan sweeper interval; 0 disables it")
	fs.BoolVar(&options.OrphanSweeperDryRun, "orphan-sweeper-dry-run", options.OrphanSweeperDryRun, "report orphaned provider resources without deleting them")
	fs.DurationVar(&options.TerminalCleanupDelay, "terminal-cleanup-delay", options.TerminalCleanupDelay, "delete remote resources after a terminal binding has aged this long; 0 disables cleanup")
	fs.DurationVar(&options.CreateRetryWindow, "create-retry-window", options.CreateRetryWindow, "keep a Pod Pending and retry its create while the provider has no capacity, up to this long; 0 fails it at once. Retries run on the status sync")
	fs.DurationVar(&options.StatusSyncInterval, "status-sync-interval", options.StatusSyncInterval, "periodic remote status sync interval; 0 disables it")
	fs.StringVar(&options.PlacementOffers, "placement-offers", options.PlacementOffers, "semicolon-separated bootstrap placement offers as key=value CSV records")
	fs.DurationVar(&options.PlacementOfferTTL, "placement-offer-ttl", options.PlacementOfferTTL, "TTL for bootstrap placement offers")
	fs.DurationVar(&options.PlacementRefreshInterval, "placement-refresh-interval", options.PlacementRefreshInterval, "periodic refresh interval for provider-observed placement offers; 0 disables it")
	fs.DurationVar(&options.PlacementSignalCooldown, "placement-signal-cooldown", options.PlacementSignalCooldown, "cooldown for recent provider attempts used by placement")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) && helpOutput != nil {
			redactSensitiveFlagDefaults(fs)
			fs.SetOutput(helpOutput)
			fs.Usage()
		}
		return Options{}, err
	}
	for _, provider := range []string{ProviderRunPod, ProviderLambda, ProviderVast} {
		options.ProviderSecrets[provider] = providerSecretRef{Name: strings.TrimSpace(*refNames[provider]), Key: strings.TrimSpace(*refKeys[provider])}
	}
	options.ClusterID = strings.TrimSpace(options.ClusterID)
	options.Provider = strings.ToLower(strings.TrimSpace(options.Provider))
	options.FallbackProviders = normalizeCSV(options.FallbackProviders)
	options.BindingStore = strings.ToLower(strings.TrimSpace(options.BindingStore))

	if err := validateOptions(options); err != nil {
		return Options{}, err
	}
	return options, nil
}

func redactSensitiveFlagDefaults(fs *flag.FlagSet) {
	sensitive := map[string]struct{}{
		"runpod-api-key":         {},
		"lambda-api-key":         {},
		"vast-api-key":           {},
		"runner-callback-secret": {},
	}
	fs.VisitAll(func(f *flag.Flag) {
		if _, ok := sensitive[f.Name]; ok && f.DefValue != "" {
			f.DefValue = "<redacted>"
		}
	})
}

func Run(ctx context.Context, args []string, getenv func(string) string) error {
	options, err := parseOptions(args, getenv, os.Stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}

	kubeClient, dynamicClient, err := clientsFromOptions(options)
	if err != nil {
		return err
	}
	node, err := NewNode(ctx, options, kubeClient, dynamicClient)
	if err != nil {
		return err
	}
	return node.Run(ctx)
}

func NewNode(ctx context.Context, options Options, kubeClient kubernetes.Interface, dynamicClient dynamic.Interface) (*nodeutil.Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if kubeClient == nil {
		return nil, errors.New("missing kubernetes client")
	}

	store, err := newBindingStore(options, dynamicClient)
	if err != nil {
		return nil, err
	}
	credentials := newSecretCredentials(options, kubeClient)
	credentials.refresh(ctx)
	adapter, err := credentials.adapter(options.Provider)
	if err != nil {
		return nil, err
	}
	fallbackAdapters := make(map[string]core.ProviderAdapter)
	fallbackOrder := commaSeparated(options.FallbackProviders)
	for _, name := range fallbackOrder {
		if name == options.Provider {
			continue
		}
		fallback, err := credentials.adapter(name)
		if err != nil {
			return nil, err
		}
		fallbackAdapters[name] = fallback
	}
	adapters := configuredProviderAdapters(options.Provider, adapter, fallbackAdapters)
	registerRunPodSSHKey(ctx, options, adapters)
	placementSetup, err := newPlacementPlannerSetup(options, fallbackOrder, adapters)
	if err != nil {
		return nil, err
	}
	if planner, ok := placementSetup.Planner.(burstresource.LifecycleCandidatePlanner); ok {
		planner.Catalog = credentialCatalog{catalog: planner.Catalog, credentials: credentials}
		placementSetup.Planner = planner
	}
	startCatalogRefresher(ctx, options, placementSetup.Refresher)
	if _, _, err := startRunnerCallbackServer(ctx, options.RunnerCallbackListenAddr, options.RunnerCallbackSecret, store); err != nil {
		return nil, err
	}

	providerConfig := newVKProviderConfig(ctx, options, kubeClient, store, adapter, fallbackAdapters, fallbackOrder, placementSetup.Planner)

	nodeOptions := []nodeutil.NodeOpt{
		nodeutil.WithClient(kubeClient),
		func(config *nodeutil.NodeConfig) error {
			config.HTTPListenAddr = options.ListenAddr
			config.SkipDownwardAPIResolution = true
			// kubelet's default streaming idle timeout is 4h; Virtual Kubelet's
			// 30s would drop idle interactive exec sessions.
			config.StreamIdleTimeout = 4 * time.Hour
			return configureNodeSpec(config, options)
		},
	}

	if options.KubeletAPIEnabled {
		tlsConfig, err := tlsConfig(options)
		if err != nil {
			return nil, err
		}
		mux := http.NewServeMux()
		log.Printf("neocloud-node kubelet API enabled: address=%s auth=none (isolated development only)", options.PodIP)
		nodeOptions = append(nodeOptions,
			nodeutil.AttachProviderRoutes(mux),
			func(config *nodeutil.NodeConfig) error {
				config.Handler = preserveLogTail(mux)
				config.TLSConfig = tlsConfig
				return nil
			},
		)
	}

	baseProviderFactory := vk.NewProviderFunc(providerConfig)
	providerFactory := baseProviderFactory
	var credentialNodeProvider *credentialNode
	if len(credentials.providers) > 0 {
		providerFactory = func(config nodeutil.ProviderConfig) (nodeutil.Provider, node.NodeProvider, error) {
			provider, _, err := baseProviderFactory(config)
			if err != nil {
				return nil, nil, err
			}
			credentialNodeProvider = newCredentialNode(config.Node, func() bool {
				if source := credentials.providers[options.Provider]; source != nil {
					return source.available()
				}
				return !missingCredential(options, options.Provider)
			})
			return provider, credentialNodeProvider, nil
		}
	}
	result, err := nodeutil.NewNode(options.NodeName, providerFactory, nodeOptions...)
	if err != nil {
		return nil, err
	}
	if credentialNodeProvider != nil {
		go credentials.run(ctx, credentialNodeProvider.publish)
	}
	startOrphanSweepers(ctx, store, adapters, options)
	return result, nil
}

func clientsFromOptions(options Options) (kubernetes.Interface, dynamic.Interface, error) {
	config, err := restConfig(options)
	if err != nil {
		return nil, nil, err
	}
	kubeClient, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, nil, fmt.Errorf("create kubernetes client: %w", err)
	}
	dynamicClient, err := dynamic.NewForConfig(config)
	if err != nil {
		return nil, nil, fmt.Errorf("create dynamic client: %w", err)
	}
	return kubeClient, dynamicClient, nil
}

func restConfig(options Options) (*rest.Config, error) {
	if options.Kubeconfig != "" {
		config, err := clientcmd.BuildConfigFromFlags("", options.Kubeconfig)
		if err != nil {
			return nil, fmt.Errorf("load kubeconfig %q: %w", options.Kubeconfig, err)
		}
		return config, nil
	}

	config, err := rest.InClusterConfig()
	if err == nil {
		return config, nil
	}
	config, kubeconfigErr := clientcmd.BuildConfigFromFlags("", "")
	if kubeconfigErr == nil {
		return config, nil
	}
	return nil, fmt.Errorf("load kubernetes config: in-cluster=%v kubeconfig=%v", err, kubeconfigErr)
}

func newBindingStore(options Options, dynamicClient dynamic.Interface) (core.BindingStore, error) {
	switch options.BindingStore {
	case BindingStoreMemory:
		return core.NewMemoryBindingStore(), nil
	case BindingStoreKubernetes:
		if dynamicClient == nil {
			return nil, errors.New("kubernetes binding store requires a dynamic client")
		}
		return kstore.NewBindingStore(dynamicClient), nil
	default:
		return nil, fmt.Errorf("unsupported binding store %q", options.BindingStore)
	}
}

func newProviderAdapter(options Options) (core.ProviderAdapter, error) {
	return providerAdapterFor(options, options.Provider)
}

func newFallbackProviderAdapters(options Options) (map[string]core.ProviderAdapter, []string, error) {
	fallbackOrder := commaSeparated(options.FallbackProviders)
	if len(fallbackOrder) == 0 {
		return nil, nil, nil
	}
	adapters := make(map[string]core.ProviderAdapter, len(fallbackOrder)+1)
	primary, err := providerAdapterFor(options, options.Provider)
	if err != nil {
		return nil, nil, err
	}
	adapters[options.Provider] = primary
	for _, provider := range fallbackOrder {
		if provider == options.Provider {
			continue
		}
		adapter, err := providerAdapterFor(options, provider)
		if err != nil {
			return nil, nil, err
		}
		adapters[provider] = adapter
	}
	return adapters, fallbackOrder, nil
}

func newCandidatePlanner(options Options, fallbackOrder []string) (core.CreateCandidatePlanner, error) {
	setup, err := newPlacementPlannerSetup(options, fallbackOrder, nil)
	if err != nil {
		return nil, err
	}
	return setup.Planner, nil
}

type placementPlannerSetup struct {
	Planner   core.CreateCandidatePlanner
	Refresher *burstresource.CatalogRefresher
}

func newPlacementPlannerSetup(options Options, fallbackOrder []string, adapters map[string]core.ProviderAdapter) (placementPlannerSetup, error) {
	offers, err := parsePlacementOffers(options.PlacementOffers)
	if err != nil {
		return placementPlannerSetup{}, err
	}

	var sources []burstresource.ProviderOfferSource
	if len(offers) > 0 || options.PlacementRefreshInterval > 0 {
		sources = placementOfferSources(options.Provider, fallbackOrder, adapters)
	}
	if len(offers) == 0 && len(sources) == 0 {
		return placementPlannerSetup{}, nil
	}

	catalog := burstresource.NewObservedCatalog(burstresource.ObservedCatalogOptions{
		DefaultTTL: options.PlacementOfferTTL,
	})
	now := time.Now().UTC()
	for _, offer := range offers {
		catalog.Record(burstresource.OfferObservation{
			Offer:      offer,
			ObservedAt: now,
			TTL:        options.PlacementOfferTTL,
			Source:     "bootstrap",
		})
	}

	setup := placementPlannerSetup{
		Planner: burstresource.LifecycleCandidatePlanner{
			Catalog: catalog,
			Policy: burstresource.Policy{
				ProviderOrder: placementProviderOrder(options.Provider, fallbackOrder),
			},
			SignalPolicy: burstresource.FailureSignalPolicy{
				Cooldown: options.PlacementSignalCooldown,
			},
		},
	}
	if len(sources) > 0 {
		refresher := burstresource.CatalogRefresher{
			Catalog: catalog,
			Sources: sources,
			TTL:     options.PlacementOfferTTL,
		}
		setup.Refresher = &refresher
	}
	return setup, nil
}

func newVKProviderConfig(
	ctx context.Context,
	options Options,
	kubeClient kubernetes.Interface,
	store core.BindingStore,
	primaryAdapter core.ProviderAdapter,
	fallbackAdapters map[string]core.ProviderAdapter,
	fallbackOrder []string,
	candidatePlanner core.CreateCandidatePlanner,
) vk.Config {
	adapters := configuredProviderAdapters(options.Provider, primaryAdapter, fallbackAdapters)
	providerConfig := vk.Config{
		LogReaders:             providerLogReaders(options.Provider, primaryAdapter, fallbackAdapters),
		Executors:              providerExecutors(options.Provider, primaryAdapter, fallbackAdapters),
		Store:                  store,
		Adapter:                primaryAdapter,
		FallbackAdapters:       adapters,
		FallbackOrder:          fallbackOrder,
		CandidatePlanner:       candidatePlanner,
		EnvSourceReader:        kube.NewEnvSourceReader(kubeClient.CoreV1()),
		LaunchGuard:            launchGuard(options),
		NodeName:               options.NodeName,
		ClusterID:              options.ClusterID,
		EventRecorder:          newEventRecorder(kubeClient, "neocloud-node/"+options.Provider),
		PodClient:              kubeClient.CoreV1(),
		ServiceClient:          kubeClient.CoreV1(),
		EndpointSliceClient:    kubeClient.DiscoveryV1(),
		StatusSyncContext:      ctx,
		StatusSyncInterval:     options.StatusSyncInterval,
		TerminalCleanupDelay:   options.TerminalCleanupDelay,
		RunnerBootstrapTimeout: options.RunnerBootstrapTimeout,
	}
	if options.StatusSyncInterval > 0 {
		// Retries run on the status sync; without it a Pod would wait forever.
		providerConfig.CreateRetryWindow = options.CreateRetryWindow
	}
	return providerConfig
}

func configuredProviderAdapters(primary string, primaryAdapter core.ProviderAdapter, fallbackAdapters map[string]core.ProviderAdapter) map[string]core.ProviderAdapter {
	adapters := make(map[string]core.ProviderAdapter, len(fallbackAdapters)+1)
	if primaryAdapter != nil {
		adapters[primary] = primaryAdapter
	}
	for provider, adapter := range fallbackAdapters {
		if provider == primary {
			continue
		}
		if adapter != nil {
			adapters[provider] = adapter
		}
	}
	return adapters
}

func placementProviderOrder(primary string, fallbackOrder []string) []string {
	providerOrder := []string{primary}
	seen := map[string]struct{}{primary: {}}
	for _, provider := range fallbackOrder {
		if _, ok := seen[provider]; ok {
			continue
		}
		providerOrder = append(providerOrder, provider)
		seen[provider] = struct{}{}
	}
	return providerOrder
}

func placementOfferSources(primary string, fallbackOrder []string, adapters map[string]core.ProviderAdapter) []burstresource.ProviderOfferSource {
	if len(adapters) == 0 {
		return nil
	}
	providerOrder := placementProviderOrder(primary, fallbackOrder)
	sources := make([]burstresource.ProviderOfferSource, 0, len(providerOrder))
	for _, provider := range providerOrder {
		adapter := adapters[provider]
		if adapter == nil {
			continue
		}
		if source, ok := adapter.(burstresource.ProviderOfferSource); ok {
			sources = append(sources, source)
			// Existing allocations are not stock for another create attempt.
			continue
		}
		lister, ok := adapter.(core.RemoteResourceLister)
		if !ok {
			continue
		}
		sources = append(sources, burstresource.RemoteResourceOfferSource{
			ProviderName: provider,
			Lister:       lister,
		})
	}
	return sources
}

func startCatalogRefresher(ctx context.Context, options Options, refresher *burstresource.CatalogRefresher) {
	if refresher == nil || options.PlacementRefreshInterval <= 0 {
		return
	}
	go runCatalogRefresher(ctx, options.PlacementRefreshInterval, *refresher)
}

func runCatalogRefresher(ctx context.Context, interval time.Duration, refresher burstresource.CatalogRefresher) {
	if interval <= 0 {
		return
	}
	report := refresher.Refresh(ctx)
	logCatalogRefreshReport(report)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			report := refresher.Refresh(ctx)
			logCatalogRefreshReport(report)
		}
	}
}

func logCatalogRefreshReport(report burstresource.CatalogRefreshReport) {
	if len(report.Errors) > 0 {
		log.Printf("neocloud-node placement catalog refresh completed: recorded=%d errors=%d firstError=%v",
			report.Recorded, len(report.Errors), report.Errors[0])
		return
	}
	log.Printf("neocloud-node placement catalog refresh completed: recorded=%d", report.Recorded)
}

func parsePlacementOffers(raw string) ([]burstresource.Offer, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	records := strings.Split(raw, ";")
	offers := make([]burstresource.Offer, 0, len(records))
	for _, record := range records {
		record = strings.TrimSpace(record)
		if record == "" {
			continue
		}
		offer, err := parsePlacementOffer(record)
		if err != nil {
			return nil, err
		}
		offers = append(offers, offer)
	}
	return offers, nil
}

func parsePlacementOffer(record string) (burstresource.Offer, error) {
	offer := burstresource.Offer{
		GPUCount:  1,
		Market:    burstresource.MarketOnDemand,
		Available: true,
	}
	for _, field := range strings.Split(record, ",") {
		field = strings.TrimSpace(field)
		if field == "" {
			continue
		}
		key, value, ok := strings.Cut(field, "=")
		if !ok {
			return burstresource.Offer{}, fmt.Errorf("invalid placement offer field %q", field)
		}
		key = strings.ToLower(strings.TrimSpace(key))
		value = strings.TrimSpace(value)
		switch key {
		case "id":
			offer.ID = value
		case "provider":
			offer.Provider = strings.ToLower(value)
		case "location", "region", "datacenter", "zone":
			offer.Location = value
		case "gpu", "gputype", "gpu_type", "accelerator":
			offer.GPUType = value
		case "gpumemory", "gpu_memory", "memory":
			offer.GPUMemory = value
		case "count", "gpucount", "gpu_count":
			count, err := strconv.Atoi(value)
			if err != nil || count <= 0 {
				return burstresource.Offer{}, fmt.Errorf("invalid placement offer gpu count %q", value)
			}
			offer.GPUCount = count
		case "market":
			offer.Market = burstresource.Market(strings.ToLower(value))
		case "price", "hourly", "hourlyprice", "hourly_price":
			price, err := strconv.ParseFloat(value, 64)
			if err != nil || price < 0 {
				return burstresource.Offer{}, fmt.Errorf("invalid placement offer price %q", value)
			}
			offer.HourlyPrice = price
		case "available":
			available, err := strconv.ParseBool(value)
			if err != nil {
				return burstresource.Offer{}, fmt.Errorf("invalid placement offer availability %q", value)
			}
			offer.Available = available
		case "capabilities":
			capabilities, err := parsePlacementCapabilities(value)
			if err != nil {
				return burstresource.Offer{}, err
			}
			offer.Capabilities = capabilities
		default:
			return burstresource.Offer{}, fmt.Errorf("unknown placement offer key %q", key)
		}
	}
	if strings.TrimSpace(offer.Provider) == "" {
		return burstresource.Offer{}, errors.New("placement offer provider is required")
	}
	if strings.TrimSpace(offer.GPUType) == "" {
		return burstresource.Offer{}, errors.New("placement offer gpu type is required")
	}
	return offer, nil
}

func parsePlacementCapabilities(raw string) (map[burstresource.Capability]bool, error) {
	capabilities := make(map[burstresource.Capability]bool)
	for _, part := range strings.Split(raw, "|") {
		value := strings.TrimSpace(part)
		if value == "" {
			continue
		}
		capability := burstresource.Capability(value)
		switch capability {
		case burstresource.CapabilityPorts,
			burstresource.CapabilityRegistryAuth,
			burstresource.CapabilityNetworkVolume,
			burstresource.CapabilityCloudInit,
			burstresource.CapabilityPublicIP:
			capabilities[capability] = true
		default:
			return nil, fmt.Errorf("unknown placement offer capability %q", value)
		}
	}
	if len(capabilities) == 0 {
		return nil, nil
	}
	return capabilities, nil
}

func providerAdapterFor(options Options, provider string) (core.ProviderAdapter, error) {
	if options.AllowMissingCredentials && missingCredential(options, provider) {
		log.Printf("neocloud-node provider %s is unconfigured: create the referenced Secret and restart the controller", provider)
		return unconfiguredProvider{provider: provider}, nil
	}
	switch provider {
	case ProviderFake:
		return core.NewFakeProvider(ProviderFake).WithHourlyCost(options.FakeHourlyCost), nil
	case ProviderRunPod:
		return runpod.NewClient(runpod.Config{
			LogSnapshotIdle:   options.LogSnapshotIdle,
			LogSnapshotMax:    options.LogSnapshotMax,
			APIKey:            options.RunPodAPIKey,
			BaseURL:           options.RunPodBaseURL,
			SSHUser:           options.RunPodSSHUser,
			SSHPrivateKeyFile: options.RunPodSSHPrivateKeyFile,
			SSHKnownHostsFile: options.RunPodSSHKnownHostsFile,
		}), nil
	case ProviderLambda:
		return lambdacloud.NewClient(lambdacloud.Config{
			SSHUser:             options.LambdaSSHUser,
			SSHPrivateKeyFile:   options.LambdaSSHPrivateKeyFile,
			SSHKnownHostsFile:   options.LambdaSSHKnownHostsFile,
			APIKey:              options.LambdaAPIKey,
			BaseURL:             options.LambdaBaseURL,
			CallbackURL:         options.LambdaCallbackURL,
			CallbackSecret:      options.RunnerCallbackSecret,
			DefaultRegion:       options.LambdaDefaultRegion,
			DefaultInstanceType: options.LambdaInstanceType,
			DefaultSSHKeyNames:  commaSeparated(options.LambdaSSHKeyNames),
		}), nil
	case ProviderVast:
		return vast.NewClient(vast.Config{
			APIKey:             options.VastAPIKey,
			BaseURL:            options.VastBaseURL,
			V1BaseURL:          options.VastV1BaseURL,
			DiskGB:             options.VastDiskGB,
			MinimumReliability: options.VastMinimumReliability,
			OfferLimit:         options.VastOfferLimit,
			CallbackURL:        options.VastCallbackURL,
			CallbackSecret:     options.RunnerCallbackSecret,
		}), nil
	default:
		return nil, fmt.Errorf("unsupported provider %q", provider)
	}
}

func launchGuard(options Options) *core.LaunchGuard {
	if !options.RequireMaxPrice && options.MaxGPUCount == 0 && options.MaxPorts == 0 {
		return nil
	}
	guard := core.NewLaunchGuard(core.LaunchPolicy{
		RequireMaxPrice: options.RequireMaxPrice,
		MaxGPUCount:     options.MaxGPUCount,
		MaxPorts:        options.MaxPorts,
	})
	return &guard
}

func newEventRecorder(kubeClient kubernetes.Interface, component string) record.EventRecorder {
	if kubeClient == nil {
		return nil
	}
	broadcaster := record.NewBroadcaster()
	broadcaster.StartRecordingToSink(&typedcorev1.EventSinkImpl{Interface: kubeClient.CoreV1().Events("")})
	return broadcaster.NewRecorder(scheme.Scheme, corev1.EventSource{Component: component})
}

func runnerStatusHandler(store core.BindingStore, callbackSecret string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			http.Error(w, "read runner status: "+err.Error(), http.StatusBadRequest)
			return
		}
		if err := verifyRunnerCallbackSignature(r, body, callbackSecret, time.Now()); err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		var report runner.StatusReport
		if err := json.NewDecoder(strings.NewReader(string(body))).Decode(&report); err != nil {
			http.Error(w, "decode runner status: "+err.Error(), http.StatusBadRequest)
			return
		}
		namespace, workloadUID, err := report.NamespaceAndUID()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		status, err := report.CoreStatus()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if _, err := core.RecordRunnerStatus(r.Context(), store, namespace, workloadUID, status); err != nil {
			if errors.Is(err, core.ErrBindingNotFound) {
				http.Error(w, err.Error(), http.StatusNotFound)
				return
			}
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
}

func verifyRunnerCallbackSignature(r *http.Request, body []byte, secret string, now time.Time) error {
	if strings.TrimSpace(secret) == "" {
		return nil
	}
	timestamp := strings.TrimSpace(r.Header.Get("X-NeoCloud-Runner-Timestamp"))
	signature := strings.TrimSpace(r.Header.Get("X-NeoCloud-Runner-Signature"))
	if timestamp == "" || signature == "" {
		return errors.New("missing runner callback signature")
	}
	seconds, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		return errors.New("invalid runner callback timestamp")
	}
	signedAt := time.Unix(seconds, 0)
	if now.Sub(signedAt) > 10*time.Minute || signedAt.Sub(now) > 10*time.Minute {
		return errors.New("stale runner callback timestamp")
	}
	expected := runnerCallbackSignature(secret, timestamp, body)
	if !hmac.Equal([]byte(signature), []byte(expected)) {
		return errors.New("invalid runner callback signature")
	}
	return nil
}

func runnerCallbackSignature(secret string, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(timestamp))
	_, _ = mac.Write([]byte("."))
	_, _ = mac.Write(body)
	return "v1=" + hex.EncodeToString(mac.Sum(nil))
}

func startRunnerCallbackServer(ctx context.Context, listenAddr string, callbackSecret string, store core.BindingStore) (string, func(context.Context) error, error) {
	if strings.TrimSpace(listenAddr) == "" {
		return "", func(context.Context) error { return nil }, nil
	}
	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return "", nil, fmt.Errorf("listen runner callback server: %w", err)
	}
	mux := http.NewServeMux()
	mux.Handle("/neocloud-node/v1/runner/status", runnerStatusHandler(store, callbackSecret))
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("neocloud-node runner callback server failed: addr=%s error=%v", listener.Addr().String(), err)
		}
	}()
	return listener.Addr().String(), server.Shutdown, nil
}

func startOrphanSweepers(ctx context.Context, store core.BindingStore, adapters map[string]core.ProviderAdapter, options Options) {
	if options.OrphanSweeperInterval <= 0 {
		return
	}
	for providerName, adapter := range adapters {
		cleaner, ok := adapter.(core.RemoteResourceCleaner)
		if !ok {
			log.Printf("neocloud-node orphan sweeper skipped: provider=%s remote resource listing unsupported", providerName)
			continue
		}
		go runOrphanSweeper(ctx, options.OrphanSweeperInterval, core.OrphanSweeper{
			Store:        store,
			ProviderName: providerName,
			Provider:     cleaner,
			DryRun:       options.OrphanSweeperDryRun,
			ClusterID:    options.ClusterID,
		})
	}
}

func runOrphanSweeper(ctx context.Context, interval time.Duration, sweeper core.OrphanSweeper) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			report, err := sweepOrphans(ctx, sweeper)
			if ctx.Err() == nil {
				logOrphanSweepReport(sweeper.ProviderName, report, sweeper.DryRun, err)
			}
		}
	}
}

func sweepOrphans(ctx context.Context, sweeper core.OrphanSweeper) (core.OrphanSweepReport, error) {
	if reloadable, ok := sweeper.Provider.(interface {
		orphanCleaner() (core.RemoteResourceCleaner, error)
	}); ok {
		cleaner, err := reloadable.orphanCleaner()
		if err != nil {
			return core.OrphanSweepReport{}, err
		}
		sweeper.Provider = cleaner
	}
	return sweeper.Sweep(ctx)
}

func logOrphanSweepReport(providerName string, report core.OrphanSweepReport, dryRun bool, err error) {
	outcome := "completed"
	if err != nil {
		outcome = "failed"
	}
	log.Printf("neocloud-node orphan sweeper %s: provider=%s dryRun=%t remote=%d activeBindings=%d deferred=%d foreign=%d missingClusterID=%d orphans=%d deleted=%d deleteErrors=%d error=%v",
		outcome,
		providerName,
		dryRun,
		report.ObservedRemoteResources,
		report.ActiveBindings,
		report.Deferred,
		len(report.Foreign),
		len(report.MissingClusterID),
		len(report.Orphans),
		len(report.Deleted),
		len(report.DeleteErrors),
		err)
}

func validateOptions(options Options) error {
	if options.SecretPollInterval <= 0 || options.SecretRequestTimeout <= 0 {
		return errors.New("provider Secret poll interval and request timeout must be positive")
	}
	for _, ref := range options.ProviderSecrets {
		if ref.Name != "" && (strings.TrimSpace(options.ProviderSecretNamespace) == "" || ref.Key == "") {
			return errors.New("provider Secret references require a namespace and nonempty key")
		}
	}
	if options.TerminalCleanupDelay < 0 {
		return errors.New("terminal cleanup delay cannot be negative")
	}
	if options.RunnerBootstrapTimeout < 0 {
		return errors.New("runner bootstrap timeout cannot be negative")
	}
	if options.CreateRetryWindow < 0 {
		return errors.New("create retry window cannot be negative")
	}
	if strings.TrimSpace(options.NodeName) == "" {
		return errors.New("node name is required")
	}
	if _, _, err := net.SplitHostPort(options.ListenAddr); err != nil {
		return fmt.Errorf("invalid listen address %q: %w", options.ListenAddr, err)
	}
	switch options.Provider {
	case ProviderFake:
	case ProviderRunPod:
		if !options.AllowMissingCredentials && missingCredential(options, "runpod") {
			return errors.New("runpod provider requires --runpod-api-key or RUNPOD_API_KEY")
		}
	case ProviderLambda:
		if !options.AllowMissingCredentials && missingCredential(options, "lambda") {
			return errors.New("lambda provider requires --lambda-api-key or LAMBDA_API_KEY")
		}
	case ProviderVast:
		if !options.AllowMissingCredentials && missingCredential(options, "vast") {
			return errors.New("vast provider requires --vast-api-key or VAST_API_KEY")
		}
	default:
		return fmt.Errorf("unsupported provider %q", options.Provider)
	}
	for _, provider := range commaSeparated(options.FallbackProviders) {
		if provider == options.Provider {
			continue
		}
		if err := validateProviderConfigured(options, provider); err != nil {
			return err
		}
	}
	switch options.BindingStore {
	case BindingStoreMemory, BindingStoreKubernetes:
	default:
		return fmt.Errorf("unsupported binding store %q", options.BindingStore)
	}
	if err := validateLogOptions(options); err != nil {
		return err
	}
	if options.AdvertiseGPUCount < 0 {
		return errors.New("advertise gpu count cannot be negative")
	}
	if options.AdvertisePodCapacity <= 0 {
		return errors.New("advertise pod capacity must be greater than zero")
	}
	if options.OrphanSweeperInterval < 0 {
		return errors.New("orphan sweeper interval cannot be negative")
	}
	if options.OrphanSweeperInterval > 0 && !options.OrphanSweeperDryRun && options.ClusterID == "" {
		return errors.New("cluster id is required when orphan sweeper deletion is enabled")
	}
	if math.IsNaN(options.FakeHourlyCost) || math.IsInf(options.FakeHourlyCost, 0) || options.FakeHourlyCost < 0 {
		return errors.New("fake hourly cost must be finite and non-negative")
	}
	if options.PlacementOfferTTL < 0 {
		return errors.New("placement offer ttl cannot be negative")
	}
	if options.PlacementRefreshInterval < 0 {
		return errors.New("placement refresh interval cannot be negative")
	}
	if options.PlacementSignalCooldown < 0 {
		return errors.New("placement signal cooldown cannot be negative")
	}
	if options.VastDiskGB <= 0 {
		return errors.New("vast disk size must be greater than zero")
	}
	if options.VastMinimumReliability <= 0 || options.VastMinimumReliability > 1 {
		return errors.New("vast minimum reliability must be greater than zero and at most one")
	}
	if options.VastOfferLimit <= 0 || options.VastOfferLimit > 1000 {
		return errors.New("vast offer limit must be between 1 and 1000")
	}
	return nil
}

func validateProviderConfigured(options Options, provider string) error {
	switch provider {
	case ProviderFake:
		return nil
	case ProviderRunPod:
		if !options.AllowMissingCredentials && missingCredential(options, "runpod") {
			return errors.New("runpod fallback provider requires --runpod-api-key or RUNPOD_API_KEY")
		}
		return nil
	case ProviderLambda:
		if !options.AllowMissingCredentials && missingCredential(options, "lambda") {
			return errors.New("lambda fallback provider requires --lambda-api-key or LAMBDA_API_KEY")
		}
		return nil
	case ProviderVast:
		if !options.AllowMissingCredentials && missingCredential(options, "vast") {
			return errors.New("vast fallback provider requires --vast-api-key or VAST_API_KEY")
		}
		return nil
	default:
		return fmt.Errorf("unsupported fallback provider %q", provider)
	}
}

func commaSeparated(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		value := strings.TrimSpace(part)
		if value != "" {
			out = append(out, value)
		}
	}
	return out
}

func normalizeCSV(raw string) string {
	return strings.Join(commaSeparated(strings.ToLower(raw)), ",")
}

func configureNodeSpec(config *nodeutil.NodeConfig, options Options) error {
	if options.KubeletAPIEnabled {
		host, port, err := net.SplitHostPort(options.ListenAddr)
		_ = host
		if err != nil {
			return err
		}
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 {
			return errors.New("invalid kubelet port")
		}
		config.NodeSpec.Status.Addresses = []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: options.PodIP}}
		config.NodeSpec.Status.DaemonEndpoints.KubeletEndpoint.Port = int32(n)
	}
	if config.NodeSpec.Labels == nil {
		config.NodeSpec.Labels = map[string]string{}
	}
	config.NodeSpec.Labels[NodeLabelProvider] = options.Provider

	config.NodeSpec.Spec.Taints = upsertProviderTaint(config.NodeSpec.Spec.Taints, options.Provider)

	cpu, err := kresource.ParseQuantity(options.AdvertiseCPU)
	if err != nil {
		return fmt.Errorf("invalid advertised CPU %q: %w", options.AdvertiseCPU, err)
	}
	memory, err := kresource.ParseQuantity(options.AdvertiseMemory)
	if err != nil {
		return fmt.Errorf("invalid advertised memory %q: %w", options.AdvertiseMemory, err)
	}
	gpuCount := options.AdvertiseGPUCount
	if options.AllowMissingCredentials && missingCredential(options, options.Provider) {
		gpuCount = 0
	}
	gpu := kresource.MustParse(strconv.Itoa(gpuCount))
	pods := kresource.MustParse(strconv.Itoa(options.AdvertisePodCapacity))

	capacity := corev1.ResourceList{
		corev1.ResourceCPU:                     cpu,
		corev1.ResourceMemory:                  memory,
		corev1.ResourcePods:                    pods,
		corev1.ResourceName(NvidiaGPUResource): gpu,
	}
	if options.AdvertiseEphemeralStorage != "" {
		disk, err := kresource.ParseQuantity(options.AdvertiseEphemeralStorage)
		if err != nil || disk.Sign() < 0 {
			return fmt.Errorf("invalid advertised ephemeral storage %q", options.AdvertiseEphemeralStorage)
		}
		capacity[corev1.ResourceEphemeralStorage] = disk
	}
	config.NodeSpec.Status.Capacity = capacity.DeepCopy()
	config.NodeSpec.Status.Allocatable = capacity.DeepCopy()
	return nil
}

func upsertProviderTaint(existing []corev1.Taint, provider string) []corev1.Taint {
	taint := corev1.Taint{
		Key:    NodeTaintKey,
		Value:  provider,
		Effect: corev1.TaintEffectNoSchedule,
	}
	for index := range existing {
		if existing[index].Key == NodeTaintKey {
			existing[index] = taint
			return existing
		}
	}
	return append(existing, taint)
}

func envOr(getenv func(string) string, key string, fallback string) string {
	if value := strings.TrimSpace(getenv(key)); value != "" {
		return value
	}
	return fallback
}

func boolEnv(getenv func(string) string, key string, fallback bool) bool {
	value := strings.TrimSpace(getenv(key))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return fallback
	}
	return parsed
}

func intEnv(getenv func(string) string, key string, fallback int) int {
	value := strings.TrimSpace(getenv(key))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return parsed
}

func floatEnv(getenv func(string) string, key string, fallback float64) float64 {
	value := strings.TrimSpace(getenv(key))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return fallback
	}
	return parsed
}

func durationEnv(getenv func(string) string, key string, fallback time.Duration) time.Duration {
	value := strings.TrimSpace(getenv(key))
	if value == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		return fallback
	}
	return parsed
}
