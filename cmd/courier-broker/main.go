// Command courier-broker is the trusted per-run broker (HARNESS.md §2-§4). It
// owns the run's forge and git credentials, serves the typed publication API
// to authenticated control over TLS, TokenReviews every control request
// against the live API, patches only the named run's harness-owned status on
// a separate trusted listener, and refuses to serve unless its projected
// provider registration provably matches the persisted publication policy.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	courier "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/broker"
	"github.com/misospace/courier/internal/forge"
	couriergit "github.com/misospace/courier/internal/git"
	couriergithub "github.com/misospace/courier/internal/github"
	"github.com/misospace/courier/internal/topology"
	corev1 "k8s.io/api/core/v1"
)

const kubeCACertPath = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"

func main() {
	if err := runArgs(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func runArgs(args []string) error {
	flags := flag.NewFlagSet("courier-broker", flag.ContinueOnError)
	var addr, statusAddr, certFile, keyFile, policyFile, scratchDir string
	flags.StringVar(&addr, "addr", brokerAPIAddrDefault, "TLS listener address for the typed API")
	flags.StringVar(&statusAddr, "status-addr", brokerStatusAddrDefault, "TLS listener address for the trusted status API")
	flags.StringVar(&certFile, "tls-cert", "", "per-run broker TLS certificate")
	flags.StringVar(&keyFile, "tls-key", "", "per-run broker TLS private key")
	flags.StringVar(&policyFile, "policy", "", "operator-resolved immutable run policy")
	flags.StringVar(&scratchDir, "scratch-dir", "", "private scratch directory for bundle import")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if addr == "" || statusAddr == "" || certFile == "" || keyFile == "" || policyFile == "" || scratchDir == "" {
		return errors.New("courier-broker requires address, status address, TLS certificate/key, run policy, and scratch directory")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	return run(ctx, runConfig{
		addr: addr, statusAddr: statusAddr, certFile: certFile, keyFile: keyFile,
		policyFile: policyFile, scratchDir: scratchDir,
	})
}

type runConfig struct {
	addr, statusAddr, certFile, keyFile, policyFile, scratchDir string
}

const (
	brokerAPIAddrDefault    = ":8443"
	brokerStatusAddrDefault = ":8444"
)

func run(ctx context.Context, config runConfig) error {
	env, err := loadEnv()
	if err != nil {
		return err
	}
	document, err := loadPolicyDocument(config.policyFile)
	if err != nil {
		return err
	}
	appMode, err := resolveCredentialMode(document, env)
	if err != nil {
		return err
	}
	if err := verifyProjection(env, document); err != nil {
		return err
	}

	apiConfig, err := apiClientConfig(env)
	if err != nil {
		return err
	}
	clientset, err := kubernetes.NewForConfig(apiConfig)
	if err != nil {
		return fmt.Errorf("courier-broker: build API client: %w", err)
	}
	scheme := runtimeScheme()
	liveClient, err := ctrlclient.New(apiConfig, ctrlclient.Options{Scheme: scheme})
	if err != nil {
		return fmt.Errorf("courier-broker: build live reader: %w", err)
	}

	// The run binding is adopted from the broker pod's own owner chain, never
	// from configuration or request state.
	run, err := liveReadRun(ctx, liveClient, env.namespace)
	if err != nil {
		return err
	}
	policy, err := broker.PolicyFromRun(run, document.Provider.Name, document.PublicationPolicy.BaseRepo)
	if err != nil {
		return fmt.Errorf("courier-broker: persisted policy binding failed: %w", err)
	}
	if err := policyMatches(policy, document.PublicationPolicy); err != nil {
		return err
	}

	var tokenSource couriergithub.InstallationTokenSource
	var readSource couriergithub.InstallationTokenSource
	if appMode {
		owner := repositoryOwner(policy.BaseRepo)
		installationTokenSource, sourceErr := broker.NewSecretInstallationTokenSource(liveClient, env.namespace,
			topology.CredentialsSecretName(run.Name), document.InstallationToken.SecretKey,
			owner, env.providerEndpt, time.Now)
		if sourceErr != nil {
			return fmt.Errorf("courier-broker: configure installation token source: %w", sourceErr)
		}
		// The broker's installation credential cannot authenticate the account
		// endpoint, so it names its publisher only through the document the
		// operator resolved it into. A broker that cannot name its publisher
		// fails closed at startup rather than publishing under an
		// unverifiable identity.
		if _, publisherErr := installationTokenSource.PublisherLogin(ctx); publisherErr != nil {
			return fmt.Errorf("courier-broker: resolve installation publisher: %w", publisherErr)
		}
		tokenSource = installationTokenSource
		readSource = installationTokenSource.ReadProfile()
	}
	pinnedRepositories := []string{policy.BaseRepo}
	if policy.WorkRepo != policy.BaseRepo {
		pinnedRepositories = append(pinnedRepositories, policy.WorkRepo)
	}
	wiring, err := assembleForge(ctx, env, document, appMode, tokenSource, readSource, pinnedRepositories, policy)
	if err != nil {
		return err
	}

	gitBroker, err := couriergit.NewBroker(ctx, config.scratchDir)
	if err != nil {
		return fmt.Errorf("courier-broker: private git repository unavailable: %w", err)
	}
	pusher, err := broker.NewGitPusher(ctx, broker.GitTransportConfig{
		Policy:      policy,
		Git:         gitBroker,
		Resolver:    newPinnedResolver(policy, document.Provider),
		Credentials: gitCredentialsForMode(appMode, tokenSource, pinnedRepositories, env),
	})
	if err != nil {
		return fmt.Errorf("courier-broker: git transport rejected the pinned policy: %w", err)
	}
	engine, err := broker.NewPolicyEngineWithSnapshotter(policy, wiring.publication, pusher, pusher)
	if err != nil {
		return fmt.Errorf("courier-broker: policy engine rejected the pinned policy: %w", err)
	}

	// The broker's own startup preflight: every credential-bound check runs
	// here, with the broker's credential, before it serves. A broker that
	// cannot write the pinned destinations is a capability-health failure,
	// not a degraded launch.
	if err := verifyCredentialBoundPolicy(ctx, wiring.publication, policy); err != nil {
		return err
	}

	authenticator, err := broker.NewAuthenticator(ctx, liveClient, clientset, env.namespace, env.podName, env.controlSA, env.controlSAUID)
	if err != nil {
		return fmt.Errorf("courier-broker: identity bootstrap failed: %w", err)
	}
	statusWriter, err := broker.NewStatusWriter(liveClient, liveClient, env.namespace, run.Name)
	if err != nil {
		return fmt.Errorf("courier-broker: status writer configuration failed: %w", err)
	}
	trustedStatus, err := broker.NewTrustedStatusHandler(authenticator, statusWriter, lastCommitValidator(wiring.publication, policy))
	if err != nil {
		return fmt.Errorf("courier-broker: trusted status handler rejected: %w", err)
	}
	server, err := broker.NewServer(broker.ServerConfig{
		Policy:        engine,
		Authenticator: authenticator,
		Importer:      gitBroker,
		Snapshot:      engine,
		ForgeReader:   wiring.reader,
		ScratchDir:    config.scratchDir,
		TLSCertFile:   config.certFile,
		TLSKeyFile:    config.keyFile,
		Capabilities: pinnedCapabilities{
			name:       document.Provider.Name,
			provider:   document.Provider.Type,
			endpoint:   document.Provider.Endpoint,
			git:        document.Provider.GitTemplate,
			operations: wiring.provider.Capabilities(),
		},
	})
	if err != nil {
		return fmt.Errorf("courier-broker: server rejected its configuration: %w", err)
	}

	errCh := make(chan error, 2)
	go func() {
		errCh <- server.ServeTLS(config.addr, config.certFile, config.keyFile)
	}()
	go func() {
		errCh <- serveTLSHandler(ctx, trustedStatus, config.statusAddr, config.certFile, config.keyFile)
	}()
	select {
	case <-ctx.Done():
		return nil
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("courier-broker: serve: %w", err)
	}
}

type brokerEnv struct {
	namespace      string
	podName        string
	controlSA      string
	controlSAUID   string
	providerName   string
	providerType   string
	providerEndpt  string
	providerGitTpl string
	forgeAPIToken  string
	gitUsername    string
	gitToken       string
	apiTokenFile   string
	// providerHTTPClient optionally replaces the forge client's transport, so
	// a fixture server can be trusted; nil keeps the default bounded client.
	providerHTTPClient *http.Client
}

// pinnedCapabilities is the immutable capability report captured at broker
// startup from the projected registration and the provider's own typed
// surface. It exposes configuration data only: names, endpoints, the closed
// capability vocabulary, and the already-redacted diagnostics. The git
// endpoint is the registration's own template, which carries no secret; the
// ready flag records that this process's startup preflight verified the
// credential-bound policy before serving.
type pinnedCapabilities struct {
	name       string
	provider   string
	endpoint   string
	git        string
	operations forge.Capabilities
}

func (p pinnedCapabilities) CapabilityReport() broker.CapabilityReport {
	report := broker.CapabilityReport{
		Provider: broker.ProviderReport{Name: p.name, Type: p.provider, Endpoint: p.endpoint},
		Git:      broker.GitReport{Endpoint: p.git, Ready: true},
	}
	for _, capability := range p.operations.List() {
		availability := p.operations.Available(capability)
		report.Operations = append(report.Operations, broker.OperationReport{
			Name:      string(capability),
			Available: availability.Available,
			Detail:    availability.Detail,
		})
	}
	return report
}

func loadEnv() (*brokerEnv, error) {
	out := &brokerEnv{
		namespace:      os.Getenv(topology.EnvPodNamespace),
		podName:        os.Getenv(topology.EnvBrokerPodName),
		controlSA:      os.Getenv(topology.EnvControlSA),
		controlSAUID:   os.Getenv(topology.EnvControlSAUID),
		providerName:   os.Getenv(topology.EnvProviderName),
		providerType:   os.Getenv(topology.EnvProviderType),
		providerEndpt:  os.Getenv(topology.EnvProviderEndpoint),
		providerGitTpl: os.Getenv(topology.EnvProviderGitEndp),
		forgeAPIToken:  os.Getenv(topology.EnvForgeAPIToken),
		gitUsername:    os.Getenv(topology.EnvGitUsername),
		gitToken:       os.Getenv(topology.EnvGitToken),
		apiTokenFile:   os.Getenv(topology.EnvAPITokenFile),
	}
	// The forge API and git token environment requirements are enforced in
	// resolveCredentialMode, not here: in installation-token mode those
	// variables must be absent, and the policy document decides the mode.
	missing := map[string]string{
		topology.EnvPodNamespace:     out.namespace,
		topology.EnvBrokerPodName:    out.podName,
		topology.EnvControlSA:        out.controlSA,
		topology.EnvControlSAUID:     out.controlSAUID,
		topology.EnvProviderName:     out.providerName,
		topology.EnvProviderType:     out.providerType,
		topology.EnvProviderEndpoint: out.providerEndpt,
		topology.EnvProviderGitEndp:  out.providerGitTpl,
		topology.EnvAPITokenFile:     out.apiTokenFile,
	}
	for name, value := range missing {
		if strings.TrimSpace(value) == "" {
			return nil, fmt.Errorf("courier-broker: environment %s is required", name)
		}
	}
	if out.gitUsername == "" {
		out.gitUsername = topology.DefaultGitUsername
	}
	return out, nil
}

func loadPolicyDocument(path string) (*topology.BrokerPolicyDocument, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("courier-broker: read policy file: %w", err)
	}
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.DisallowUnknownFields()
	var document topology.BrokerPolicyDocument
	if err := dec.Decode(&document); err != nil {
		return nil, fmt.Errorf("courier-broker: parse policy file: %w", err)
	}
	if document.PublicationPolicy == nil || document.Provider.Name == "" {
		return nil, errors.New("courier-broker: policy file is incomplete")
	}
	return &document, nil
}

// verifyProjection is the selection/enforcement coherence check: the
// broker's frozen projection must be byte-identical to the persisted policy's
// record of the registration, and the digest must recompute exactly.
func verifyProjection(env *brokerEnv, document *topology.BrokerPolicyDocument) error {
	provider := document.Provider
	if env.providerName != provider.Name || env.providerName != document.PublicationPolicy.ProviderConfigRef {
		return errors.New("courier-broker: projected provider name does not match the persisted policy")
	}
	if env.providerEndpt != provider.Endpoint || provider.Endpoint != document.PublicationPolicy.ProviderEndpoint {
		return errors.New("courier-broker: projected provider endpoint does not match the persisted policy")
	}
	if env.providerGitTpl != provider.GitTemplate || provider.GitTemplate == "" {
		return errors.New("courier-broker: projected git endpoint does not match the persisted policy")
	}
	projection := forge.Projection{
		Name:        provider.Name,
		Type:        env.providerType,
		Endpoint:    env.providerEndpt,
		GitTemplate: env.providerGitTpl,
		GitUsername: provider.GitUsername,
		Credentials: provider.Credentials,
	}
	digest := forge.ProjectionDigest(projection)
	if digest != provider.Digest || digest != document.PublicationPolicy.CredentialRefDigest {
		return errors.New("courier-broker: projection digest does not match the persisted policy")
	}
	return nil
}

func apiClientConfig(env *brokerEnv) (*rest.Config, error) {
	host := os.Getenv("KUBERNETES_SERVICE_HOST")
	port := os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return nil, errors.New("courier-broker: KUBERNETES_SERVICE_HOST/PORT are required")
	}
	if _, err := os.Stat(env.apiTokenFile); err != nil {
		return nil, fmt.Errorf("courier-broker: projected API token unavailable: %w", err)
	}
	return &rest.Config{
		Host:            "https://" + net.JoinHostPort(host, port),
		BearerTokenFile: env.apiTokenFile,
		TLSClientConfig: rest.TLSClientConfig{CAFile: kubeCACertPath},
	}, nil
}

// liveReadRun reads the run through the uncached client and follows the
// broker pod's owner chain to it, independently of the policy file.
func liveReadRun(ctx context.Context, reader ctrlclient.Reader, namespace string) (*courier.CoderRun, error) {
	pod := &corev1.Pod{}
	if err := reader.Get(ctx, ctrlclient.ObjectKey{Namespace: namespace, Name: os.Getenv(topology.EnvBrokerPodName)}, pod); err != nil {
		return nil, fmt.Errorf("courier-broker: read own pod: %w", err)
	}
	runName, runUID, ok := broker.ControllerRunOwner(pod)
	if !ok {
		return nil, errors.New("courier-broker: own pod has no unambiguous CoderRun controller owner")
	}
	run := &courier.CoderRun{}
	if err := reader.Get(ctx, ctrlclient.ObjectKey{Namespace: namespace, Name: runName}, run); err != nil {
		return nil, fmt.Errorf("courier-broker: read owner run: %w", err)
	}
	if run.UID != runUID {
		return nil, errors.New("courier-broker: owner run incarnation does not match the pod owner reference")
	}
	return run, nil
}

// runtimeScheme builds the scheme for the live API clients.
func runtimeScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(courier.AddToScheme(scheme))
	return scheme
}

func policyMatches(resolved broker.Policy, persisted *courier.PublicationPolicy) error {
	if resolved.BaseRepo != persisted.BaseRepo || resolved.BaseRef != persisted.BaseRef ||
		resolved.BaseOID != persisted.BaseOID || resolved.WorkRepo != persisted.WorkRepo ||
		resolved.WorkRef != persisted.WorkRef || resolved.WorkInitiallyAbsent != persisted.WorkInitiallyAbsent ||
		resolved.WorkAnchorOID != persisted.WorkOID || resolved.PRNumber != persisted.PRNumber ||
		resolved.HeadAnchorOID != persisted.HeadAnchorOID {
		return errors.New("courier-broker: live policy binding differs from the persisted policy")
	}
	// The pinned criterion set is part of the policy the binding verified by
	// digest; the document copy must carry the same pin.
	if resolved.Criteria.Digest != persisted.AcceptanceCriteriaDigest {
		return errors.New("courier-broker: live policy binding differs from the persisted criterion pin")
	}
	return nil
}

// forgeProvider is the provider facet set every broker forge client carries.
type forgeProvider = interface {
	forge.Provider
	forge.RepositoryPolicyProvider
	forge.PullRequestHeadLister
}

// forgeWiring is the assembled forge surface: the publication provider and
// adapter over the write-capable credential, and the model-facing reader.
type forgeWiring struct {
	provider    forgeProvider
	publication *broker.ForgeAdapter
	reader      broker.ForgeReader
}

// assembleForge resolves the pinned repositories and builds the publication
// adapter plus the model-facing reader. In App mode the reader is a separate
// adapter over a read-scoped credential profile and a read-only transport, so
// the /v1/forge/call vocabulary's reads-only guarantee has a credential-level
// barrier behind it: even a route-vocabulary regression cannot reach a
// write-capable token. Static mode has a single deployment credential for
// everything, so the reader is the publication adapter.
func assembleForge(ctx context.Context, env *brokerEnv, document *topology.BrokerPolicyDocument, appMode bool, tokenSource, readSource couriergithub.InstallationTokenSource, pinnedRepositories []string, policy broker.Policy) (forgeWiring, error) {
	provider, err := newProvider(env, document, appMode, tokenSource, pinnedRepositories, false)
	if err != nil {
		return forgeWiring{}, err
	}
	baseRepo, err := provider.ResolveRepository(ctx, policy.BaseRepo)
	if err != nil {
		return forgeWiring{}, fmt.Errorf("courier-broker: base repository resolution failed: %w", err)
	}
	workRepo, err := provider.ResolveRepository(ctx, policy.WorkRepo)
	if err != nil {
		return forgeWiring{}, fmt.Errorf("courier-broker: work repository resolution failed: %w", err)
	}
	publication, err := broker.NewForgeAdapter(policy, provider, provider, baseRepo, workRepo)
	if err != nil {
		return forgeWiring{}, fmt.Errorf("courier-broker: forge adapter rejected the pinned policy: %w", err)
	}
	reader := broker.ForgeReader(publication)
	if appMode {
		readProvider, err := newProvider(env, document, appMode, readSource, pinnedRepositories, true)
		if err != nil {
			return forgeWiring{}, err
		}
		readAdapter, err := broker.NewForgeAdapter(policy, readProvider, readProvider, baseRepo, workRepo)
		if err != nil {
			return forgeWiring{}, fmt.Errorf("courier-broker: read forge adapter rejected the pinned policy: %w", err)
		}
		reader = readAdapter
	}
	return forgeWiring{provider: provider, publication: publication, reader: reader}, nil
}

// newProvider binds an App-mode client to the selected token profile; readOnly
// also blocks write methods at the client and transport boundaries.
func newProvider(env *brokerEnv, document *topology.BrokerPolicyDocument, appMode bool, source couriergithub.InstallationTokenSource, pinnedRepositories []string, readOnly bool) (forgeProvider, error) {
	cfg := forge.ProviderConfig{Name: document.Provider.Name, Endpoint: env.providerEndpt}
	switch env.providerType {
	case "github":
		if appMode {
			owner := repositoryOwner(document.PublicationPolicy.BaseRepo)
			client, err := couriergithub.NewBrokerInstallationClient(couriergithub.BrokerInstallationAuth{
				Owner: owner, Repositories: pinnedRepositories, Endpoint: env.providerEndpt, ReadOnly: readOnly,
				HTTPClient: env.providerHTTPClient,
			}, source)
			if err != nil {
				return nil, fmt.Errorf("courier-broker: forge client rejected its configuration: %w", err)
			}
			return couriergithub.NewProvider(cfg, client), nil
		}
		// The verified projection's endpoint is the only forge destination:
		// build the credential-bearing client against it so a GitHub
		// Enterprise registration's traffic — and its resolved credential —
		// never reach the public API.
		client, err := couriergithub.NewClient(env.providerEndpt, env.forgeAPIToken)
		if err != nil {
			return nil, fmt.Errorf("courier-broker: forge client rejected its configuration: %w", err)
		}
		return couriergithub.NewProvider(cfg, client), nil
	default:
		// Unsupported providers fail closed rather than silently dropping a
		// check.
		return nil, fmt.Errorf("courier-broker: provider type %q has no registered implementation", env.providerType)
	}
}

func resolveCredentialMode(document *topology.BrokerPolicyDocument, env *brokerEnv) (bool, error) {
	appMode := document != nil && document.InstallationToken != nil
	staticPresent := env.forgeAPIToken != "" || env.gitToken != ""
	if appMode && staticPresent {
		return false, errors.New("courier-broker: static credential environment present in installation-token mode")
	}
	if !appMode {
		if env.forgeAPIToken == "" {
			return false, fmt.Errorf("courier-broker: environment %s is required", topology.EnvForgeAPIToken)
		}
		if env.gitToken == "" {
			return false, fmt.Errorf("courier-broker: environment %s is required", topology.EnvGitToken)
		}
		return false, nil
	}
	policy := document.PublicationPolicy
	if policy == nil {
		return false, errors.New("courier-broker: policy file is incomplete")
	}
	baseOwner := repositoryOwner(policy.BaseRepo)
	if baseOwner == "" || !strings.Contains(policy.WorkRepo, "/") || !strings.EqualFold(repositoryOwner(policy.WorkRepo), baseOwner) {
		return false, errors.New("courier-broker: installation token serves a single repository owner")
	}
	if document.InstallationToken.SecretKey == "" {
		return false, errors.New("courier-broker: installation token secret key is required")
	}
	return true, nil
}

func repositoryOwner(repository string) string {
	owner, _, ok := strings.Cut(repository, "/")
	if !ok || owner == "" {
		return ""
	}
	return owner
}

// gitCredentialsForMode binds the git credential provider to the mode the
// policy document selects. Installation mode serves the run's short-lived
// installation token only for the run's pinned base and work repositories —
// the snapshot fetch reads both, while the transport itself restricts the push
// destination to the work repository. Static mode serves the projected static
// credential, whose ACL the deployment owns.
func gitCredentialsForMode(appMode bool, source couriergithub.InstallationTokenSource, pinnedRepositories []string, env *brokerEnv) broker.GitCredentialProvider {
	if appMode {
		return broker.NewInstallationGitCredentials(source, pinnedRepositories)
	}
	return staticCredentials{username: env.gitUsername, token: env.gitToken}
}

// pinnedResolver derives every git endpoint from the projected registration
// and only for the policy's pinned repositories. Request- or model-supplied
// URLs are never endpoints.
type pinnedResolver struct {
	policy   broker.Policy
	template string
}

func newPinnedResolver(policy broker.Policy, provider forge.Projection) *pinnedResolver {
	return &pinnedResolver{policy: policy, template: provider.GitTemplate}
}

func (r *pinnedResolver) Endpoint(_ context.Context, identity string) (string, error) {
	if identity != r.policy.BaseRepo && identity != r.policy.WorkRepo {
		return "", fmt.Errorf("repository %q is not pinned by this run's policy", identity)
	}
	return strings.Replace(r.template, "%s", identity, 1), nil
}

type staticCredentials struct {
	username, token string
}

func (c staticCredentials) Credentials(context.Context, string) (broker.GitCredentials, error) {
	if c.token == "" {
		return broker.GitCredentials{}, errors.New("courier-broker: git credential is unavailable")
	}
	return broker.GitCredentials{Username: c.username, Token: c.token}, nil
}

// verifyCredentialBoundPolicy is the broker startup preflight: write access
// and effective protection under the broker's own credential, for the pinned
// destination in both repositories (once when identical).
func verifyCredentialBoundPolicy(ctx context.Context, adapter *broker.ForgeAdapter, policy broker.Policy) error {
	base, err := adapter.Repository(ctx, policy.BaseRepo, policy.BaseRef)
	if err != nil {
		return fmt.Errorf("courier-broker: base policy read failed: %w", err)
	}
	if !base.Exists {
		return fmt.Errorf("courier-broker: pinned base ref %q of %q does not exist", policy.BaseRef, policy.BaseRepo)
	}
	work, err := adapter.Repository(ctx, policy.WorkRepo, policy.WorkRef)
	if err != nil {
		return fmt.Errorf("courier-broker: work policy read failed: %w", err)
	}
	if work.Default {
		return fmt.Errorf("courier-broker: pinned work ref %q is the default ref of %q and is not a publication destination", policy.WorkRef, policy.WorkRepo)
	}
	if !work.ProtectionKnown || work.Protected {
		return fmt.Errorf("courier-broker: pinned work ref %q of %q is protected or its protection cannot be established", policy.WorkRef, policy.WorkRepo)
	}
	if !work.WriteKnown || !work.Writable {
		return fmt.Errorf("courier-broker: the configured credential cannot write %q; refusing to serve", policy.WorkRepo)
	}
	if policy.Mode == broker.ModeFixPR || policy.Mode == broker.ModeRebase {
		// The pinned PR must still exist with the pinned full head identity
		// before the broker serves.
		pr, err := adapter.PullRequest(ctx, policy.PRNumber)
		if err != nil {
			return fmt.Errorf("courier-broker: pinned pull request read failed: %w", err)
		}
		if pr.BaseRepo != policy.BaseRepo || pr.BaseRef != policy.BaseRef || pr.HeadRepo != policy.WorkRepo || pr.HeadRef != policy.WorkRef {
			return fmt.Errorf("courier-broker: live pull request identity no longer matches the pinned policy")
		}
	}
	return nil
}

// lastCommitValidator is the trusted status live-world validation: a
// lastCommit confirmation is accepted only while the live work ref still
// carries exactly that OID.
func lastCommitValidator(adapter *broker.ForgeAdapter, policy broker.Policy) broker.StatusValidator {
	return func(ctx context.Context, _ *courier.CoderRun, _ *corev1.Pod, patch broker.HarnessPatch) error {
		if patch.LastCommit == nil || *patch.LastCommit == "" {
			return nil
		}
		state, err := adapter.Repository(ctx, policy.WorkRepo, policy.WorkRef)
		if err != nil {
			// A provider read that failed without an answer is availability,
			// not a mismatch: the caller must retry it, not treat the OID as
			// unconfirmed.
			return &broker.StatusUnavailableError{Err: fmt.Errorf("live work ref read failed: %w", err)}
		}
		if !state.Exists || state.OID != *patch.LastCommit {
			return errors.New("lastCommit does not match the live work ref tip")
		}
		return nil
	}
}

// newStatusServer builds the trusted status listener's TLS server. It applies
// the broker's shared inbound HTTP bounds, so a client that completes the
// header read and then stalls — or that leaves an established connection idle
// — cannot pin its connection, goroutine, and file descriptor for the broker
// pod's entire lifetime.
func newStatusServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		TLSConfig:         &tls.Config{MinVersion: tls.VersionTLS13},
		ReadHeaderTimeout: broker.InboundReadHeaderTimeout,
		ReadTimeout:       broker.InboundReadTimeout,
		WriteTimeout:      broker.InboundWriteTimeout,
		IdleTimeout:       broker.InboundIdleTimeout,
	}
}

func serveTLSHandler(ctx context.Context, handler http.Handler, addr, certFile, keyFile string) error {
	server := newStatusServer(addr, handler)
	err := server.ListenAndServeTLS(certFile, keyFile)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
