package main

import (
	"context"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	validation "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/bootstrap"
	"github.com/misospace/courier/internal/cacheopts"
	"github.com/misospace/courier/internal/connector"
	"github.com/misospace/courier/internal/controller"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/extcap"
	"github.com/misospace/courier/internal/forge"
	couriergithub "github.com/misospace/courier/internal/github"
	"github.com/misospace/courier/internal/harness"
	courierlog "github.com/misospace/courier/internal/log"
	"github.com/misospace/courier/internal/operatorapi"
	"github.com/misospace/courier/internal/readapi"
	"github.com/misospace/courier/internal/skills"
	"github.com/misospace/courier/internal/source"
	"github.com/misospace/courier/internal/source/adhoc"
	"github.com/misospace/courier/internal/source/cron"
	"github.com/misospace/courier/internal/source/dispatch"
	"github.com/misospace/courier/internal/source/label"
	"github.com/misospace/courier/internal/source/manual"
	"github.com/misospace/courier/internal/status"
	"github.com/misospace/courier/internal/topology"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = setupLogger{Logger: ctrl.Log.WithName("setup")}
)

// setupLogger adds a warning level to the setup logger. The logr logger API
// has none, so a startup warning is recorded as an info line that names
// itself: the operator's log stream has to show that a rebase designation
// was not applied, without the operator failing to start over a drift it
// reports (#796).
type setupLogger struct {
	logr.Logger
}

// Warn records a startup warning. It is not an error: the operator keeps
// running, and the message names the drift the operator has to fix.
func (l setupLogger) Warn(msg string, keysAndValues ...any) {
	l.Info("warning: "+msg, keysAndValues...)
}

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(courierv1alpha1.AddToScheme(scheme))
}

// stringSliceValue appends each occurrence of a repeatable flag to a slice.
type stringSliceValue []string

func (v *stringSliceValue) String() string {
	return strings.Join(*v, ",")
}

func (v *stringSliceValue) Set(value string) error {
	*v = append(*v, value)
	return nil
}

func main() {
	var metricsAddr string
	var probeAddr string
	var enableLeaderElection bool
	var executorImage string
	var gitRemoteTemplate string
	var legacyGitGuardEgressCIDRs string
	var gitGuardForgeCIDRs string
	gitGuardKubernetesAPIIP := strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_HOST"))
	var gitCredentialSecret string
	var gitTokenKey string
	var githubCredentialSecret string
	var githubTokenKey string
	var observerCredentialSecret string
	var observerCredentialKey string
	var githubAppID int64
	var githubAppInstallationID int64
	var githubAppOwner string
	var githubAppPrivateKeySecret string
	var githubAppPrivateKeyName string
	var githubAppEndpoint string

	var workItemCommentCredentialSecret string
	var workItemCommentCredentialKey string
	var executorEnvironmentSecret string
	var gitAuthorName string
	var gitAuthorEmail string
	var gitCommitterName string
	var gitCommitterEmail string
	var opencodeAgent string
	var githubMCPURL string
	var context7MCPURL string
	var metricsMCPURL string
	var dispatchEnabled bool
	var dispatchPRFixExclusions bool
	var dispatchBaseURL string
	var dispatchAgentName string
	var dispatchQueueLane string
	var dispatchLane string
	var dispatchFallbackQueueLanes string
	var dispatchLaneBindings stringSliceValue
	var dispatchRebaseLanes stringSliceValue
	var dispatchRebaseExecutors stringSliceValue
	var dispatchRebaseCapables stringSliceValue
	var dispatchPollInterval time.Duration
	var dispatchHTTPTimeout time.Duration
	var cronSchedulesFile string
	var cronPollInterval time.Duration
	var evidenceIntakeKeySecret string
	var evidenceIntakeService string
	var evidenceIntakeBind string
	var contributeAdmissionBind string
	var contributeAdmissionKeySecret string
	var contributeAdmissionKey string
	var readAPIBind string
	var readAPITokenSecret string
	var readAPITokenKey string
	var operatorAPIBind string
	var operatorAPITokenSecret string
	var operatorAPITokenKey string
	var contributeReadKeySecret string
	var contributeReadKey string
	var doneRetention time.Duration
	var failedRetention time.Duration
	var needsHumanRetention time.Duration
	var provisioningCollisionGrace time.Duration
	var terminalAuditKeep int
	var secureMode bool
	var forgeProvidersFile string
	var prReviewerIdentity string
	var runNamespace string
	var ownedNamespaces stringSliceValue
	var trustedReviewers stringSliceValue
	var trustPRReviewerApprovals bool
	var trustPROwner string
	var trustPRRegistration string
	var leaderElectionID string
	var brokerTokenReviewClusterRole string
	var harnessImage string
	var controlImage string
	var laneRuntimeImage string
	var dependencyCacheService string
	var dependencyCachePort int
	var probeImage string
	var bootstrapLaneProfilesFile string
	var externalCapacityChecksFile string
	var skillBundlesFile string
	var modelGatewayURL string
	var modelGatewayKeySecret string
	var modelGatewayKeyName string
	var modelGatewayCIDR string
	var modelGatewayPort int
	var completionAdvisoryMode string
	var completionAdvisoryModel string
	var libdocsURL string
	var libdocsSource string
	var libdocsKeySecret string
	var libdocsKeyName string
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "The address the metric endpoint binds to.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false, "Enable leader election for controller manager.")
	defaults := executor.DefaultPodConfig()
	flag.StringVar(&executorImage, "executor-image", defaults.Image, "Coordinator image containing courier-executor, git, and opencode.")
	flag.StringVar(&gitRemoteTemplate, "git-remote-template", defaults.GitRemoteURL, "Git remote URL template containing one %s repository placeholder.")
	flag.StringVar(&gitGuardForgeCIDRs, "git-guard-forge-cidrs", "", "Optional comma-separated forge CIDRs for the per-run App-mode git guard. List only the forge CIDRs: the coordinator policy refuses these CIDRs while retaining other TCP 443 destinations, and the guard pod may reach only DNS, these CIDRs, and the Kubernetes API endpoint (admitted automatically for credential reads); non-443 egress stays refused. Empty omits the coordinator's forge-refusing egress policy; every App-mode run still receives the guard pod's ingress policy and the guard Service. Replaces --legacy-git-guard-egress-cidrs, whose value once listed every 443 destination a sidecar guard needed (forge, model provider, MCP servers, the Kubernetes API); carrying that list over would refuse the model provider, so the old flag is refused at startup.")
	flag.StringVar(&legacyGitGuardEgressCIDRs, "legacy-git-guard-egress-cidrs", "", "Deprecated and refused when set: the per-run guard pod (#919) inverted this flag's meaning, so a previously valid allowlist would deny the coordinator's own model provider. Use --git-guard-forge-cidrs with the forge CIDRs only.")
	flag.StringVar(&gitCredentialSecret, "git-credential-secret", "courier-github", "Secret containing username and token keys for private git access; empty disables git secret injection.")
	flag.StringVar(&gitTokenKey, "git-token-key", "", "Optional key in the git credential Secret; empty defaults to token.")
	flag.StringVar(&githubCredentialSecret, "github-credential-secret", "", "Optional Secret containing the GitHub API token; empty falls back to --git-credential-secret.")
	flag.StringVar(&githubTokenKey, "github-token-key", "", "Optional key in the GitHub API credential Secret; empty falls back to --git-token-key or token.")
	flag.StringVar(&observerCredentialSecret, "observer-credential-secret", "", "Optional Secret carrying the trusted operator's own forge credential; when set it wins over --github-credential-secret and --git-credential-secret for operator observation and is never injected into coordinator pods (#638).")
	flag.StringVar(&observerCredentialKey, "observer-credential-key", "", "Optional key in the observer credential Secret; requires --observer-credential-secret; empty falls back to --github-token-key, --git-token-key, or token.")
	flag.Int64Var(&githubAppID, "github-app-id", 0, "Optional GitHub App ID for trusted operator observation and admission reads.")
	flag.Int64Var(&githubAppInstallationID, "github-app-installation-id", 0, "Installation ID for --github-app-id.")
	flag.StringVar(&githubAppOwner, "github-app-owner", "", "GitHub account that owns repositories served by the configured installation; required with --github-app-id.")
	flag.StringVar(&githubAppPrivateKeySecret, "github-app-private-key-secret", "", "Operator-namespace Secret containing a GitHub App PEM private key; never passed to run pods.")
	flag.StringVar(&githubAppPrivateKeyName, "github-app-private-key-name", "private-key.pem", "Key in --github-app-private-key-secret containing the GitHub App PEM private key.")
	flag.StringVar(&githubAppEndpoint, "github-app-endpoint", "https://api.github.com/", "GitHub REST API endpoint used for App installation token exchange and operator observation.")
	flag.StringVar(&workItemCommentCredentialSecret, "work-item-comment-credential-secret", "", "Secret carrying the operator's own forge WRITE credential for operator-authored forge comments (work-item close announcements and bounded reviewer follow-up notices); must be configured explicitly — never falls back to the observer/read credential; empty disables the announcements and the reviewer follow-up channel entirely (#727/#1118).")
	flag.StringVar(&workItemCommentCredentialKey, "work-item-comment-credential-key", "", "Optional key in the work-item comment credential Secret; requires --work-item-comment-credential-secret.")
	flag.StringVar(&executorEnvironmentSecret, "executor-environment-secret", "", "Optional Secret exposed as coordinator environment variables for model/provider configuration.")
	flag.StringVar(&gitAuthorName, "git-author-name", defaults.Git.AuthorName, "Git author name rendered into operator-created coordinator pods; empty falls back to the explicit default. Separate from any forge authentication identity (#317).")
	flag.StringVar(&gitAuthorEmail, "git-author-email", defaults.Git.AuthorEmail, "Git author email rendered into operator-created coordinator pods; empty falls back to the explicit default. Forge attribution requires an account-associated email (#317).")
	flag.StringVar(&gitCommitterName, "git-committer-name", defaults.Git.CommitterName, "Git committer name rendered into operator-created coordinator pods; empty falls back to the explicit default (#317).")
	flag.StringVar(&gitCommitterEmail, "git-committer-email", defaults.Git.CommitterEmail, "Git committer email rendered into operator-created coordinator pods; empty falls back to the explicit default (#317).")
	flag.StringVar(&opencodeAgent, "opencode-agent", "", "Optional OpenCode agent name used for coordinator runs.")
	flag.StringVar(&githubMCPURL, "github-mcp-url", "", "Optional remote MCP endpoint for GitHub.")
	flag.StringVar(&context7MCPURL, "context7-mcp-url", "", "Optional remote MCP endpoint for Context7.")
	flag.StringVar(&metricsMCPURL, "metrics-mcp-url", "", "Optional remote MCP endpoint for metrics; absence is harmless.")
	flag.BoolVar(&secureMode, "secure-mode", false, "Route runs through the isolated control/broker/worker topology; legacy stays the default and remains explicitly insecure.")
	flag.StringVar(&forgeProvidersFile, "forge-providers-file", "", "Secure mode: provider registry file carrying references only.")
	flag.StringVar(&prReviewerIdentity, "pr-reviewer-identity", "", "Secure mode: forge login the pull-request reviewer posts its managed comment and review under; when set, a fix-pr launch reads that reviewer's machine-readable remediation handoff for the pinned head and feeds it to the coordinator as structured fix input (#755). Empty disables the read.")
	flag.StringVar(&runNamespace, "run-namespace", "", "Secure mode: the namespace dedicated to run workloads.")
	flag.Var(&ownedNamespaces, "owned-namespace", "Repeatable run namespace this deployment owns (#632); a run outside the owned set is a strict no-op. Empty keeps the single-controller default: secure mode owns --run-namespace, legacy mode owns every namespace.")
	flag.Var(&trustedReviewers, "trusted-reviewer", "Repeatable opt-in trusted reviewer for no-change review settlement (#1117); shaped owner/repo=login, naming a forge identity whose current-head approvals may settle a declared no-change fix-pr attempt for exactly that repository. The policy never accepts a trusted reviewer's approval of its own pull request, and the human-association default is unchanged for repositories the policy does not name. Empty disables the policy.")
	flag.BoolVar(&trustPRReviewerApprovals, "trust-pr-reviewer-approvals", false, "When true and --pr-reviewer-identity is set, that reviewer identity is trusted for no-change review settlement across every repository owned by --trust-pr-reviewer-owner and served by --trust-pr-reviewer-registration, not only the repositories --trusted-reviewer names (#1180). Enabling it requires --pr-reviewer-identity, --trust-pr-reviewer-owner, and --trust-pr-reviewer-registration; startup fails closed when any is missing, malformed, or names no registration that can serve the owner scope. The default false keeps the repository-scoped behavior unchanged.")
	flag.StringVar(&trustPROwner, "trust-pr-reviewer-owner", "", "Required with --trust-pr-reviewer-approvals=true: the exact repository owner (organization or user) whose repositories the trusted --pr-reviewer-identity may settle no-change reviews for (#1180). One exact identity — never a pattern or suffix — so approvals in a lookalike or unrelated owner never settle. Startup fails closed when --trust-pr-reviewer-approvals is true and this is empty or malformed.")
	flag.StringVar(&trustPRRegistration, "trust-pr-reviewer-registration", "", "Required with --trust-pr-reviewer-approvals=true: the name of the forge provider registration in --forge-providers-file whose endpoint the configured --pr-reviewer-identity is authenticated on (#1180); a deployment that loaded no registry must set legacy, the registration its own single forge endpoint is served under. The global posture settles only for repositories that registration serves, so a same-login account on another endpoint — a different account — never settles under the owner scope. Startup fails closed when --trust-pr-reviewer-approvals is true and this is empty, malformed, or names no registration that can serve the owner scope.")
	flag.StringVar(&leaderElectionID, "leader-election-id", defaultLeaderElectionID, "Lease name for leader election. Two releases sharing an operator namespace need distinct IDs; separate operator namespaces do not (#632).")
	flag.StringVar(&brokerTokenReviewClusterRole, "broker-tokenreview-cluster-role", defaultBrokerTokenReviewClusterRole, "Name of the chart-provided ClusterRole granting broker TokenReview creation; a side-by-side release renders a distinct name so the fixed cluster-scoped name never collides (#632).")
	flag.StringVar(&harnessImage, "harness-image", defaultsHarnessImage, "Secure mode: image carrying courier-control, courier-worker, and courier-broker.")
	flag.StringVar(&controlImage, "control-image", "", "Secure mode: image for the control pod. The rebase preflight's bounded Go build check needs the toolchain in the control runtime, so the chart passes its shipped Go-capable harness image; empty falls back to the harness image.")
	flag.StringVar(&laneRuntimeImage, "lane-runtime-image", "", "Secure mode: default worker image for lanes that declare no runtimeImage. The chart passes its shipped lane runtime (the harness-go toolchain base) tracked to the chart's version; empty preserves the legacy fallback to the harness image (#717).")
	flag.StringVar(&dependencyCacheService, "dependency-cache-service", "", "Secure mode: namespace/name of the approved read-only dependency cache Service; empty means no cache is pinned for the workers or for the control pod's bounded build check.")
	flag.IntVar(&dependencyCachePort, "dependency-cache-port", 0, "Secure mode: cache port override; empty uses the Service's first port.")
	flag.StringVar(&probeImage, "probe-image", defaultsProbeImage, "Secure mode: image for disposable network-probe pods.")
	flag.StringVar(&bootstrapLaneProfilesFile, "bootstrap-lane-profiles-file", "", "Path to a YAML file of deployment-managed bootstrap LaneProfiles; empty disables bootstrap lane management.")
	flag.StringVar(&externalCapacityChecksFile, "external-capacity-checks-file", "", "Path to a YAML file of external provider capacity checks keyed by capacity identity; each check names a provider, that provider's observation fields (model, query, endpoint, freshness bounds, thresholds), and a credential Secret key reference. Empty disables external-capacity-aware lane admission (#981, #982, #985).")
	flag.StringVar(&skillBundlesFile, "skill-bundles-file", "", "Path to YAML file of deployment-approved skill bundles registered at startup; empty disables skill bundle registration.")
	flag.StringVar(&modelGatewayURL, "model-gateway-url", "", "Secure mode: OpenAI-compatible model gateway API root (for example http://litellm:4000/v1); empty means the native harness fails closed on the model-bindings capability.")
	flag.StringVar(&modelGatewayKeySecret, "model-gateway-key-secret", "", "Secure mode: namespace/name of the deployment's model-gateway key Secret; copied per run into trusted control only.")
	flag.StringVar(&modelGatewayKeyName, "model-gateway-key-name", "key", "Secure mode: key within the model-gateway key Secret.")
	flag.StringVar(&modelGatewayCIDR, "model-gateway-cidr", "", "Secure mode: CIDR of the model gateway for control egress policy; empty means no gateway egress slot.")
	flag.IntVar(&modelGatewayPort, "model-gateway-port", 0, "Secure mode: model gateway port for control egress policy.")
	flag.StringVar(&completionAdvisoryMode, "completion-advisory-mode", "off", "Secure mode: advisory independent completion check (#935) for prematurely stopped native coordinators: off (default, disabled baseline), observe (run the bounded decision-model check and record telemetry only), or act (also automate the single bounded continuation a continue verdict permits). observe and act require --completion-advisory-model and --model-gateway-url.")
	flag.StringVar(&completionAdvisoryModel, "completion-advisory-model", "", "Secure mode: model identifier the deployment's model gateway serves the completion-advisory judge under (#935); required when --completion-advisory-mode is observe or act, and never a lane role.")
	flag.StringVar(&libdocsURL, "libdocs-url", "", "Secure mode: fixed Context7 REST API root (for example https://context7.com/api/v2) for the trusted library-documentation tool (#1255); empty disables the tool.")
	flag.StringVar(&libdocsSource, "libdocs-source", "", "Secure mode: display name for the library-documentation source (#1255); empty defaults to Context7.")
	flag.StringVar(&libdocsKeySecret, "libdocs-key-secret", "", "Secure mode: namespace/name of the deployment's library-documentation API-key Secret (#1255); copied per run into trusted control only.")
	flag.StringVar(&libdocsKeyName, "libdocs-key-name", "key", "Secure mode: key within the library-documentation API-key Secret (#1255).")
	var rebaseModelAssist bool
	var rebaseModelGatewayURL string
	var rebaseModelGatewayKeySecret string
	var rebaseModelGatewayKeyName string
	var rebaseModelAssistMaxFileBytes int
	var rebaseModelAssistMaxDiffBytes int
	flag.BoolVar(&rebaseModelAssist, "rebase-model-assist", false, "Enable the model-assisted conflict resolution capability in rebase-run coordinator pods, additionally authorized per run by Dispatch's rebaseModel grant; requires --rebase-model-gateway-url.")
	flag.StringVar(&rebaseModelGatewayURL, "rebase-model-gateway-url", "", "OpenAI-compatible model gateway API root the rebase assist resolves conflicts through; required when --rebase-model-assist is enabled.")
	flag.StringVar(&rebaseModelGatewayKeySecret, "rebase-model-gateway-key-secret", "", "Bare name of a Secret in each run namespace holding the model-gateway API key, injected into rebase pods only when --rebase-model-assist is enabled; empty means an unauthenticated gateway.")
	flag.StringVar(&rebaseModelGatewayKeyName, "rebase-model-gateway-key-name", "key", "Key within the model-gateway API key Secret.")
	flag.IntVar(&rebaseModelAssistMaxFileBytes, "rebase-model-assist-max-file-bytes", 0, "Prompt bound in bytes for one conflicted file included in a model-assisted rebase prompt (#1095); 0 keeps the built-in default. A conflicted file over the bound is never sent truncated: the conflict routes to a full-context worker instead. A bound past the engine's fixed 4 MiB conflict-content bound cannot widen the assist path.")
	flag.IntVar(&rebaseModelAssistMaxDiffBytes, "rebase-model-assist-max-diff-bytes", 0, "Prompt bound in bytes for one side's diff included in a model-assisted rebase prompt (#1095); 0 keeps the built-in default.")
	flag.BoolVar(&dispatchEnabled, "dispatch-enabled", false, "Enable Dispatch source discovery.")
	// Deprecated no-op kept registered so an existing deployment still passing the flag parses instead of exiting at startup.
	flag.BoolVar(&dispatchPRFixExclusions, "dispatch-pr-fix-exclusions", false, "Deprecated and ignored: Dispatch PR-fix wire exclusions are retired (#1169); discovery encodes no exclusions, so the option has no effect.")
	flag.StringVar(&dispatchBaseURL, "dispatch-base-url", "", "Dispatch base URL.")
	flag.StringVar(&dispatchAgentName, "dispatch-agent-name", "", "Dispatch agent name.")
	flag.StringVar(&dispatchQueueLane, "dispatch-queue-lane", "", "Dispatch queue lane sent to next-task.")
	flag.StringVar(&dispatchLane, "dispatch-lane", "", "LaneProfile assigned to discovered Dispatch work.")
	flag.StringVar(&dispatchFallbackQueueLanes, "dispatch-fallback-queue-lanes", "", "Comma-separated Dispatch queue lanes polled after --dispatch-queue-lane; empty means none. Cannot be combined with --dispatch-lane-binding.")
	flag.Var(&dispatchLaneBindings, "dispatch-lane-binding", "Repeatable Dispatch binding <queueLane>:<laneProfile>[:<agentName>[:<fallbackQueueLane>[,<fallbackQueueLane>...]]]; one discovery runner per binding.")
	flag.Var(&dispatchRebaseLanes, "dispatch-rebase-lane", "Deprecated alias for --dispatch-rebase-executor: repeatable queue-lane name whose Dispatch binding requests the versioned rebase capability contract (#715). The lane must resolve to exactly one configured binding; prefer naming the rebase executor agent identity directly.")
	flag.Var(&dispatchRebaseExecutors, "dispatch-rebase-executor", "Repeatable Dispatch agent identity of the binding that is the rebase executor; the named binding declares the versioned rebase-only intake contract (#796). A rebase executor accepts REBASE work only on an affirmative, version-matched capability response and declines everything else.")
	flag.Var(&dispatchRebaseCapables, "dispatch-rebase-capable", "Repeatable Dispatch agent identity of a binding that may execute mechanical rebase work on its own queue lane (#886); the named binding declares the rebase-executor capability without the rebase-only work scope, so it is offered REBASE handouts claimed by agents on its own queue lane and keeps its ordinary work.")
	flag.DurationVar(&dispatchPollInterval, "dispatch-poll-interval", 30*time.Second, "Dispatch discovery poll interval.")
	flag.DurationVar(&dispatchHTTPTimeout, "dispatch-http-timeout", 30*time.Second, "Dispatch HTTP request timeout.")
	var labelSourceEnabled bool
	var labelSourceRepos string
	var labelSourceTriggerLabel string
	var labelSourceFixLabel string
	var labelSourceLane string
	var labelSourcePollInterval time.Duration
	flag.BoolVar(&labelSourceEnabled, "label-source-enabled", false, "Enable the forge label source discovery (#16).")
	flag.StringVar(&labelSourceRepos, "label-source-repos", "", "Comma-separated owner/repo list the label source discovers work in; required when --label-source-enabled.")
	flag.StringVar(&labelSourceTriggerLabel, "label-source-trigger-label", label.DefaultTriggerLabel, "Issue label that offers a resolve-issue run.")
	flag.StringVar(&labelSourceFixLabel, "label-source-fix-label", label.DefaultFixLabel, "Pull-request label that offers a fix-pr run.")
	flag.StringVar(&labelSourceLane, "label-source-lane", "", "LaneProfile assigned to discovered label-source work; required when --label-source-enabled.")
	flag.DurationVar(&labelSourcePollInterval, "label-source-poll-interval", 30*time.Second, "Label source discovery poll interval.")
	flag.StringVar(&cronSchedulesFile, "cron-schedules-file", "", "Path to a YAML file of scheduled jobs materialized as CoderRuns; empty disables the cron source.")
	flag.DurationVar(&cronPollInterval, "cron-poll-interval", 30*time.Second, "Cron discovery poll interval.")
	flag.StringVar(&evidenceIntakeKeySecret, "evidence-intake-key-secret", "", "Name of the Secret in the operator namespace holding the evidence intake HMAC key under the \"key\" entry; empty with no --evidence-intake-service disables evidence wiring.")
	flag.StringVar(&evidenceIntakeService, "evidence-intake-service", "", "URL coordinator pods POST failure evidence to; required with --evidence-intake-key-secret.")
	flag.StringVar(&evidenceIntakeBind, "evidence-intake-bind", "", "Address the operator's own evidence-intake server binds to in-process (for example :8082); the chart derives the matching --evidence-intake-service URL. Empty leaves the operator-side intake off, and a non-empty value requires --evidence-intake-key-secret.")
	flag.StringVar(&contributeAdmissionBind, "contribute-admission-bind", "", "Address the operator's own contribution-admission API binds to in-process (for example :8083); frontends POST ad-hoc contributions to it (#708). Empty leaves the API off, and a non-empty value requires --contribute-admission-key-secret.")
	flag.StringVar(&contributeAdmissionKeySecret, "contribute-admission-key-secret", "", "Name of the Secret in the operator namespace holding the contribution-admission API bearer token; required with --contribute-admission-bind.")
	flag.StringVar(&contributeAdmissionKey, "contribute-admission-key", "token", "Key within the contribution-admission key Secret.")
	flag.StringVar(&readAPIBind, "readapi-bind", "", "Address the operator's own read-only HTTP API binds to in-process (for example :8084); it serves namespace-scoped projections of CoderRun and LaneProfile state behind a bearer token. Empty leaves the API off, and a non-empty value requires --readapi-token-secret.")
	flag.StringVar(&readAPITokenSecret, "readapi-token-secret", "", "Name of the Secret in the operator namespace holding the read API bearer token; required with --readapi-bind.")
	flag.StringVar(&readAPITokenKey, "readapi-token-key", "token", "Key within the read API token Secret.")
	flag.StringVar(&operatorAPIBind, "operator-api-bind", "", "Address the operator's own semantic-action API binds to in-process (for example :8085); it serves authenticated POST /v1/runs/{name}/retry and POST /v1/runs/{name}/soft-stop that record the existing retry and soft-stop annotation ingress for one named CoderRun (#827). Empty leaves the API off, and a non-empty value requires --operator-api-token-secret.")
	flag.StringVar(&operatorAPITokenSecret, "operator-api-token-secret", "", "Name of the Secret in the operator namespace holding the operator action API bearer token; required with --operator-api-bind.")
	flag.StringVar(&operatorAPITokenKey, "operator-api-token-key", "token", "Key within the operator action API token Secret.")
	flag.StringVar(&contributeReadKeySecret, "contribute-read-key-secret", "", "Name of the Secret in the operator namespace holding the contribution status-read bearer token (#819). The same admission listener answers GET /v1/contributions/<run> with it; the admission token never authenticates a read. Empty leaves status reads off.")
	flag.StringVar(&contributeReadKey, "contribute-read-key", "token", "Key within the contribution read key Secret.")
	flag.DurationVar(&doneRetention, "done-retention", 5*time.Minute, "How long a resolved Done CoderRun is kept before the retention reaper deletes it.")
	flag.DurationVar(&failedRetention, "failed-retention", 168*time.Hour, "How long a Failed CoderRun is kept, once its lifecycle report has settled, before the retention reaper deletes it.")
	flag.DurationVar(&needsHumanRetention, "needs-human-retention", 168*time.Hour, "How long a NeedsHuman CoderRun is kept, once its lifecycle report has settled, before the retention reaper deletes it.")
	flag.DurationVar(&provisioningCollisionGrace, "provisioning-collision-grace", 6*time.Hour, "How long a run-owned coordinator pod may stay Terminating while blocking a run's slot before the run escalates to NeedsHuman.")
	flag.IntVar(&terminalAuditKeep, "terminal-audit-keep", 5, "Number of most recent terminal CoderRuns per repository the retention reaper always retains, even past their retention window.")
	opts := zap.Options{Development: true}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	if dispatchPRFixExclusions {
		setupLog.Warn("--dispatch-pr-fix-exclusions is deprecated and ignored: Dispatch PR-fix wire exclusions are retired (#1169); the connector reports the discovery-exclusions capability unsupported and discovery encodes no exclusions, so the option has no effect")
	}

	// The pre-start credential Secret reads below use the manager's API
	// reader. An API server that accepts the connection but never answers
	// would otherwise wedge startup forever with no log line, so both reads
	// share one deadline (in the same spirit as --dispatch-http-timeout).
	// A timeout fails closed like every other setup path; it adds no retry.
	startupCtx, cancelStartup := context.WithTimeout(context.Background(), startupReadTimeout)
	defer cancelStartup()

	// The ownership boundary (#632) must be settled before the manager is
	// built: it decides which namespaces the informers watch and which the
	// reconciler acts on.
	operatorNamespace := strings.TrimSpace(os.Getenv("POD_NAMESPACE"))
	ownedRunNamespaces, watchedNamespaces, err := resolveOwnership(ownershipInput{
		owned:            ownedNamespaces,
		secureMode:       secureMode,
		runNamespace:     runNamespace,
		podNamespace:     operatorNamespace,
		discoveryEnabled: dispatchEnabled || labelSourceEnabled || strings.TrimSpace(cronSchedulesFile) != "",
	})
	if err != nil {
		setupLog.Error(err, "unable to configure the deployment-ownership boundary")
		os.Exit(1)
	}
	if len(ownedRunNamespaces) > 0 {
		setupLog.Info("deployment ownership boundary configured",
			"ownedNamespaces", strings.Join(ownedRunNamespaces, ","),
			"watchedNamespaces", strings.Join(watchedNamespaces, ","))
	}

	// The trusted reviewer policy (#1117) fails closed at startup on a
	// malformed specification rather than half-apply; no specification keeps
	// the human-only default. Its log line carries only repository and login
	// identities, never a credential. The global posture (#1180) extends this
	// policy once the forge registry is loaded, below.
	trustedReviewerPolicy, err := controller.NewTrustedReviewerPolicy(trustedReviewers)
	if err != nil {
		setupLog.Error(err, "unable to configure the trusted reviewer policy")
		os.Exit(1)
	}
	if trustedReviewerPolicy != nil {
		setupLog.Info("trusted reviewer policy configured", "reviewers", strings.Join(trustedReviewerPolicy.Specs(), ","))
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Cache:                  cacheopts.Options(watchedNamespaces),
		Client:                 client.Options{Cache: &client.CacheOptions{DisableFor: cacheopts.UncachedReadObjects()}},
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       leaderElectionID,
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	// The bootstrap seam is configured before the lane collector: the
	// collector's operator-namespace seed pages are filtered to the profiles
	// this deployment's bootstrap provider manages (#837), so a shared
	// operator namespace never leaks a neighbor's bootstrap lanes into this
	// release's metrics.
	bootstrapProfilesFile := strings.TrimSpace(bootstrapLaneProfilesFile)
	var managedLanes func(ctx context.Context) (map[string]bool, error)
	if bootstrapProfilesFile != "" {
		podNamespace := strings.TrimSpace(os.Getenv("POD_NAMESPACE"))
		if podNamespace == "" {
			setupLog.Error(fmt.Errorf("POD_NAMESPACE is empty"), "unable to configure bootstrap LaneProfiles")
			os.Exit(1)
		}
		provider := &bootstrap.FileProvider{Path: bootstrapProfilesFile}
		profiles, err := bootstrap.LoadFile(bootstrapProfilesFile)
		if err != nil {
			setupLog.Error(err, "unable to load bootstrap LaneProfiles")
			os.Exit(1)
		}
		managedLanes = bootstrapManagedLanes(provider)
		if err := mgr.Add(&bootstrap.Reconciler{
			Client:    mgr.GetClient(),
			Namespace: podNamespace,
			Provider:  provider,
		}); err != nil {
			setupLog.Error(err, "unable to add bootstrap LaneProfile reconciler")
			os.Exit(1)
		}
		setupLog.Info("bootstrap LaneProfiles configured", "profiles", len(profiles), "namespace", podNamespace)
	}

	// Per-lane capacity and suspension gauges are read from the live cluster
	// at scrape time, so they need only the manager's client. Run counts are
	// scoped to the owned run namespaces so a side-by-side release never
	// reports another deployment's lanes (#632); with no boundary they stay
	// cluster-wide. The LaneProfile seed scope adds the operator namespace
	// when the bootstrap seam is configured: the bootstrap reconciler writes
	// managed profiles there, and a boundary that keeps it out of the owned
	// run namespaces would otherwise report those configured lanes as
	// absent (#837). The extra namespace can be shared between side-by-side
	// releases, so it is filtered to this release's managed bootstrap lanes.
	crmetrics.Registry.MustRegister(controller.NewLaneCollectorManaged(
		mgr.GetClient(),
		ownedRunNamespaces,
		laneProfileMetricNamespaces(ownedRunNamespaces, operatorNamespace, managedLanes != nil),
		managedLanes,
	))
	// The oldest retained terminal-run age and the terminal-run backlog
	// (held runs and the unsettled lifecycle-report queue they wait on) are
	// likewise read from the live cluster at scrape time, so the retention
	// reaper's observability half needs only the manager's client. One
	// scoped CoderRun list per scrape feeds both halves, so the paired
	// signals describe one snapshot and the retained set is copied once
	// (#854).
	crmetrics.Registry.MustRegister(controller.NewTerminalCollector(mgr.GetClient(), ownedRunNamespaces...))

	// Deployment-approved skill bundles register once at trusted setup from
	// a deployment-mounted file; nothing run- or model-controlled ever
	// registers a bundle. The registry feeds the secure launch path only:
	// secure admission resolves a lane's selection against it and pins the
	// per-run identities (#658). Nil means the deployment registers no
	// bundles, so any lane selecting skills fails closed; the legacy
	// launcher needs no registry — it rejects skill selections outright.
	var skillRegistry *skills.Registry
	skillBundlesFile = strings.TrimSpace(skillBundlesFile)
	if skillBundlesFile != "" {
		registry, err := skills.Load(skillBundlesFile)
		if err != nil {
			setupLog.Error(err, "unable load skill bundles")
			os.Exit(1)
		}
		// The registered source is the mount path the run's pods use, so a
		// source that could not be mounted — a duplicate path, or a path the
		// operator's own pods own — fails startup explicitly instead of
		// failing every run that selects the bundle.
		if err := validateSkillBundleRegistration(registry); err != nil {
			setupLog.Error(err, "unable register skill bundles")
			os.Exit(1)
		}
		skillRegistry = registry
		setupLog.Info("skill bundles registered", "bundles", len(registry.Names()))
		for _, bundle := range registry.Bundles() {
			setupLog.Info("skill bundle registered", "name", bundle.Name, "digest", bundle.Digest, "files", bundle.Files, "bytes", bundle.Bytes)
		}
	}

	// External capacity observation (#981): when checks are configured, one
	// Registry polls each provider on its interval, gates source discovery,
	// Pending admission, and CI-repair reacquisition on a fail-closed
	// posture, and feeds the metrics collector and read API. The credential
	// Secret references are resolved per fetch through the direct API reader
	// in the operator namespace, so a rotated key takes effect without a
	// restart; the token value never enters a log line.
	externalCapacityChecksFile = strings.TrimSpace(externalCapacityChecksFile)
	var extcapRegistry *extcap.Registry
	if externalCapacityChecksFile != "" {
		data, err := os.ReadFile(externalCapacityChecksFile)
		if err != nil {
			setupLog.Error(err, "unable to read external capacity checks file")
			os.Exit(1)
		}
		checks, err := extcap.ParseChecks(data)
		if err != nil {
			setupLog.Error(err, "unable to parse external capacity checks file")
			os.Exit(1)
		}
		if operatorNamespace == "" {
			setupLog.Error(fmt.Errorf("POD_NAMESPACE is empty"), "unable to configure external capacity checks")
			os.Exit(1)
		}
		lookupToken := func(ctx context.Context, secretName, secretKey string) (string, error) {
			return loadBearerToken(ctx, mgr.GetAPIReader(), operatorNamespace, secretName, secretKey, "external capacity")
		}
		registry, err := extcap.New(checks, extcap.Options{LookupToken: lookupToken})
		if err != nil {
			setupLog.Error(err, "unable to configure external capacity checks")
			os.Exit(1)
		}
		if err := mgr.Add(registry); err != nil {
			setupLog.Error(err, "unable to add external capacity registry")
			os.Exit(1)
		}
		extcapRegistry = registry
		crmetrics.Registry.MustRegister(extcap.NewCollector(registry))
		setupLog.Info("external capacity checks configured", "checks", len(checks), "namespace", operatorNamespace)
	}
	// Only a non-nil registry reaches the gate interfaces: a typed-nil
	// pointer in a non-nil interface would panic the fail-closed check
	// instead of admitting everything.
	var capacityGate extcap.CapacityPosturer
	if extcapRegistry != nil {
		capacityGate = extcapRegistry
	}

	podConfig := executor.DefaultPodConfig()
	podConfig.Image = executorImage
	podConfig.GitRemoteURL = gitRemoteTemplate
	podConfig.GitCredentialSecret = gitCredentialSecret
	podConfig.GitTokenKey = gitTokenKey
	podConfig.GitHubCredentialSecret = githubCredentialSecret
	podConfig.GitHubTokenKey = githubTokenKey
	podConfig.EnvironmentSecret = executorEnvironmentSecret
	podConfig.Git = executor.GitIdentity{
		AuthorName:     gitAuthorName,
		AuthorEmail:    gitAuthorEmail,
		CommitterName:  gitCommitterName,
		CommitterEmail: gitCommitterEmail,
	}
	// Fail fast on a malformed deployment identity at startup rather than at
	// the first launch; Build validates the identity again on every pod.
	if err := podConfig.Git.Validate(); err != nil {
		setupLog.Error(err, "unable to configure executor git identity")
		os.Exit(1)
	}
	podConfig.OpenCode.Agent = opencodeAgent
	podConfig.GitHubMCPURL = githubMCPURL
	podConfig.Context7MCPURL = context7MCPURL
	podConfig.MetricsMCPURL = metricsMCPURL
	podConfig.RebaseModelAssist = rebaseModelAssist
	podConfig.RebaseAssistMaxFileBytes = rebaseModelAssistMaxFileBytes
	podConfig.RebaseAssistMaxDiffBytes = rebaseModelAssistMaxDiffBytes
	podConfig.ModelGatewayURL = rebaseModelGatewayURL
	podConfig.ModelGatewayKeySecret = rebaseModelGatewayKeySecret
	podConfig.ModelGatewayKeyName = rebaseModelGatewayKeyName
	// Fail fast on a rebase assist enabled without its transport rather than
	// at the first rebase run: enabled-but-unconfigured must never silently
	// publish under different rules than the deployment asked for (#732).
	if err := validateRebaseModelAssistFlags(rebaseModelAssist, rebaseModelGatewayURL, rebaseModelAssistMaxFileBytes, rebaseModelAssistMaxDiffBytes); err != nil {
		setupLog.Error(err, "unable to configure rebase model assist")
		os.Exit(1)
	}
	// Fail fast on a completion advisory configured without its decision
	// model, its transport, or secure mode rather than at the first
	// premature stop: the check runs only in the native harness's control
	// pod, and a half-configured binding must never silently run or be
	// silently ignored (#935).
	if err := validateCompletionAdvisoryFlags(completionAdvisoryMode, completionAdvisoryModel, modelGatewayURL, secureMode); err != nil {
		setupLog.Error(err, "unable to configure completion advisory")
		os.Exit(1)
	}
	launcher := &controller.CoordinatorLauncher{
		Client:    mgr.GetClient(),
		APIReader: mgr.GetAPIReader(),
		Scheme:    mgr.GetScheme(),
		Pod:       podConfig,
	}
	if err := launcher.Validate(); err != nil {
		setupLog.Error(err, "unable to configure coordinator launcher")
		os.Exit(1)
	}

	evidenceSecretSet := strings.TrimSpace(evidenceIntakeKeySecret) != ""
	evidenceBindSet := strings.TrimSpace(evidenceIntakeBind) != ""
	admissionSecretSet := strings.TrimSpace(contributeAdmissionKeySecret) != ""
	admissionBindSet := strings.TrimSpace(contributeAdmissionBind) != ""
	if err := validateEvidenceFlags(evidenceIntakeKeySecret, evidenceIntakeService, evidenceIntakeBind); err != nil {
		setupLog.Error(err, "unable to configure evidence intake")
		os.Exit(1)
	}
	var evidenceIntake *controller.EvidenceIntake
	if evidenceSecretSet {
		if err := executor.ValidateEvidenceURL(evidenceIntakeService); err != nil {
			setupLog.Error(err, "unable to configure evidence capture")
			os.Exit(1)
		}
		podNamespace := strings.TrimSpace(os.Getenv("POD_NAMESPACE"))
		key, err := loadEvidenceKey(startupCtx, mgr.GetAPIReader(), podNamespace, evidenceIntakeKeySecret)
		if err != nil {
			setupLog.Error(err, "unable to configure evidence capture")
			os.Exit(1)
		}
		launcher.EvidenceURL = strings.TrimSpace(evidenceIntakeService)
		launcher.EvidenceKey = key
		evidenceIntake = &controller.EvidenceIntake{
			Client:          mgr.GetClient(),
			APIReader:       mgr.GetAPIReader(),
			Scheme:          mgr.GetScheme(),
			Key:             key,
			Pod:             podConfig,
			Bind:            strings.TrimSpace(evidenceIntakeBind),
			OwnedNamespaces: ownedRunNamespaces,
		}
		if evidenceBindSet {
			setupLog.Info("evidence intake server enabled", "bind", strings.TrimSpace(evidenceIntakeBind), "service", strings.TrimSpace(evidenceIntakeService))
		} else {
			setupLog.Info("evidence capture wiring configured", "namespace", podNamespace, "secret", strings.TrimSpace(evidenceIntakeKeySecret))
			// Legal but inert: the URL still reaches coordinator pods while no
			// listener answers, so every capture would spend its delivery
			// attempts on nothing. Say so plainly at startup.
			setupLog.Info("evidence intake listener disabled: --evidence-intake-bind is empty, coordinator capture POSTs will be refused", "service", strings.TrimSpace(evidenceIntakeService))
		}
	}

	// The contribution-admission API (#708) is the operator's own in-process
	// HTTP frontend over the ad-hoc source adapter: non-kubectl frontends
	// submit contributions through the same admission path courierctl uses.
	// The listener takes no leader election and runs on every replica; the
	// adapter's create-or-resume idempotency, not the listener, absorbs
	// duplicate submissions. A bearer-token Secret without a bind address is
	// legal but inert: no listener answers, so every submission would be
	// refused — say so plainly at startup, like the evidence intake does.
	if err := validateContributeAdmissionFlags(contributeAdmissionBind, contributeAdmissionKeySecret); err != nil {
		setupLog.Error(err, "unable to configure contribution admission")
		os.Exit(1)
	}
	if err := validateContributeReadFlags(contributeAdmissionKeySecret, contributeAdmissionKey, contributeReadKeySecret, contributeReadKey); err != nil {
		setupLog.Error(err, "unable to configure contribution status reads")
		os.Exit(1)
	}
	if admissionSecretSet && !admissionBindSet {
		setupLog.Info("contribution admission listener disabled: --contribute-admission-bind is empty, admission POSTs will be refused", "secret", strings.TrimSpace(contributeAdmissionKeySecret))
	}
	if readSecretSet := strings.TrimSpace(contributeReadKeySecret) != ""; readSecretSet && !admissionBindSet {
		// The read credential rides the admission listener (#819): with no
		// bind there is no listener for it to ride, so say plainly that the
		// configured read Secret serves nothing.
		setupLog.Info("contribution status reads disabled: --contribute-admission-bind is empty, GET /v1/contributions/<run> will not be served", "secret", strings.TrimSpace(contributeReadKeySecret))
	}
	if admissionBind := strings.TrimSpace(contributeAdmissionBind); admissionBind != "" {
		podNamespace := strings.TrimSpace(os.Getenv("POD_NAMESPACE"))
		if podNamespace == "" {
			setupLog.Error(fmt.Errorf("POD_NAMESPACE is empty"), "unable to configure contribution admission")
			os.Exit(1)
		}
		token, err := loadAdmissionToken(startupCtx, mgr.GetAPIReader(), podNamespace, "contribution admission", contributeAdmissionKeySecret, contributeAdmissionKey)
		if err != nil {
			setupLog.Error(err, "unable to configure contribution admission")
			os.Exit(1)
		}
		// The status read (#819) rides the same listener under its own
		// credential: a frontend given only the read token can poll
		// lifecycle state and can never admit. An unset read Secret
		// leaves the read surface off — GET answers the route miss.
		adapter := adhoc.New(mgr.GetClient(), mgr.GetAPIReader())
		var readToken string
		if readSecret := strings.TrimSpace(contributeReadKeySecret); readSecret != "" {
			readToken, err = loadAdmissionToken(startupCtx, mgr.GetAPIReader(), podNamespace, "contribution read", readSecret, contributeReadKey)
			if err != nil {
				setupLog.Error(err, "unable to configure contribution status reads")
				os.Exit(1)
			}
			if err := validateContributeReadTokens(token, readToken); err != nil {
				setupLog.Error(err, "unable to configure contribution status reads")
				os.Exit(1)
			}
		}
		server, err := adhoc.NewAdmissionServer(contributeServerConfig(adapter, token, admissionBind, podNamespace, ownedRunNamespaces, readToken))
		if err != nil {
			setupLog.Error(err, "unable to configure contribution admission")
			os.Exit(1)
		}
		if err := mgr.Add(server); err != nil {
			setupLog.Error(err, "unable to add contribution admission server")
			os.Exit(1)
		}
		setupLog.Info("contribution admission API enabled", "bind", admissionBind, "secret", strings.TrimSpace(contributeAdmissionKeySecret))
		if readSecret := strings.TrimSpace(contributeReadKeySecret); readSecret != "" {
			setupLog.Info("contribution status reads enabled", "secret", readSecret)
		} else {
			setupLog.Info("contribution status reads disabled: --contribute-read-key-secret is empty, GET /v1/contributions/<run> will not be served")
		}
	}

	// The source-adapter registry is the inventory of configured source
	// names the read API serves. It is declared here and built below with
	// the adapters: the listener closes over this variable and reads the
	// registry per request, after startup has registered every configured
	// adapter.
	var sources *controller.SourceRegistry

	// The read-only HTTP API is the operator's own in-process projection of
	// CoderRun and LaneProfile state for non-kubectl consumers: redacted,
	// namespace-scoped, GET-only, and bearer-token authenticated. It is
	// disabled by default; an empty --readapi-bind wires nothing. It serves
	// one namespace — the operator's own namespace when the deployment's
	// ownership boundary owns it, the first owned run namespace otherwise —
	// and takes no leader election, like the other listeners.
	if readBind := strings.TrimSpace(readAPIBind); readBind != "" {
		if operatorNamespace == "" {
			setupLog.Error(fmt.Errorf("POD_NAMESPACE is empty"), "unable to configure the read API")
			os.Exit(1)
		}
		servedNamespace, err := readAPINamespace(ownedRunNamespaces, operatorNamespace)
		if err != nil {
			setupLog.Error(err, "unable to configure the read API")
			os.Exit(1)
		}
		if strings.TrimSpace(readAPITokenSecret) == "" {
			err := fmt.Errorf("--readapi-token-secret is required with --readapi-bind")
			setupLog.Error(err, "unable to configure the read API")
			os.Exit(1)
		}
		// The bearer token Secret lives in the release namespace the chart
		// documents, which is the operator's own namespace — never the
		// namespace whose runs are served. A boundary-configured
		// deployment otherwise fails startup on a Secret that does exist.
		token, err := loadBearerToken(startupCtx, mgr.GetAPIReader(), operatorNamespace, readAPITokenSecret, readAPITokenKey, "read API")
		if err != nil {
			setupLog.Error(err, "unable to configure the read API")
			os.Exit(1)
		}
		// The read API's reader is the direct API reader, never the
		// informer-backed client: its bounded page walks and live-read
		// contract are only real if the Limit and continuation go to the
		// API server.
		server, err := readapi.NewServer(readapi.ServerConfig{
			Reader:    mgr.GetAPIReader(),
			Token:     token,
			Bind:      readBind,
			Namespace: servedNamespace,
			KnownSources: func() []string {
				return sources.ConfiguredSourceNames()
			},
			DoneRetention:       doneRetention,
			FailedRetention:     failedRetention,
			NeedsHumanRetention: needsHumanRetention,
			ExternalCapacity:    externalCapacityProjection(extcapRegistry),
		})
		if err != nil {
			setupLog.Error(err, "unable to configure the read API")
			os.Exit(1)
		}
		if err := mgr.Add(server); err != nil {
			setupLog.Error(err, "unable to add the read API server")
			os.Exit(1)
		}
		setupLog.Info("read API enabled", "bind", readBind, "namespace", servedNamespace)
	}

	// Semantic operator actions (#827): authenticated POST endpoints that record
	// the existing retry and soft-stop annotation ingress for one named CoderRun.
	// Like the read API this is an in-process listener on the manager, so it runs
	// under the operator's own ServiceAccount and writes only the annotation the
	// kubectl path would set — never a generic patch/delete surface, and no new
	// model-visible cluster credential. The controller stays the sole translator.
	if bind := strings.TrimSpace(operatorAPIBind); bind != "" {
		if operatorNamespace == "" {
			setupLog.Error(fmt.Errorf("POD_NAMESPACE is empty"), "unable to configure the operator action API")
			os.Exit(1)
		}
		servedNamespace, err := readAPINamespace(ownedRunNamespaces, operatorNamespace)
		if err != nil {
			setupLog.Error(err, "unable to configure the operator action API")
			os.Exit(1)
		}
		if strings.TrimSpace(operatorAPITokenSecret) == "" {
			setupLog.Error(fmt.Errorf("--operator-api-token-secret is required with --operator-api-bind"), "unable to configure the operator action API")
			os.Exit(1)
		}
		token, err := loadBearerToken(startupCtx, mgr.GetAPIReader(), operatorNamespace, operatorAPITokenSecret, operatorAPITokenKey, "operator action API")
		if err != nil {
			setupLog.Error(err, "unable to configure the operator action API")
			os.Exit(1)
		}
		server, err := operatorapi.New(operatorapi.Config{
			Client:           mgr.GetClient(),
			Reader:           mgr.GetAPIReader(),
			Token:            token,
			Bind:             bind,
			DefaultNamespace: servedNamespace,
			OwnedNamespaces:  ownedRunNamespaces,
			Logger:           mgr.GetLogger(),
		})
		if err != nil {
			setupLog.Error(err, "unable to configure the operator action API")
			os.Exit(1)
		}
		if err := mgr.Add(server); err != nil {
			setupLog.Error(err, "unable to add the operator action API server")
			os.Exit(1)
		}
		setupLog.Info("operator action API enabled", "bind", bind, "namespace", servedNamespace)
	} else if strings.TrimSpace(operatorAPITokenSecret) != "" {
		setupLog.Info("operator action API disabled: --operator-api-bind is empty, action POSTs will be refused", "secret", strings.TrimSpace(operatorAPITokenSecret))
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	// The provider registry is the source of truth for where forge reads go.
	// Load it once before the observer so the operator's own observation reads
	// route through the same settled registrations as secure admission (#377);
	// a malformed registry fails startup, not a run. Outside secure mode there
	// is no registry and the observer keeps its GitHub.com default client.
	var forgeRegistry *forge.Registry
	if secureMode && strings.TrimSpace(forgeProvidersFile) != "" {
		forgeRegistry, err = loadForgeRegistry(forgeProvidersFile)
		if err != nil {
			setupLog.Error(err, "unable to load forge provider registry")
			os.Exit(1)
		}
	}

	// The global trust posture (#1180) extends the deployment's configured
	// reviewer identity to every repository under one exact owner for
	// no-change review settlement, reached only through the one forge
	// registration the operator binds it to. A forge login names one account
	// per endpoint, so the posture fails closed at startup unless the reviewer
	// identity, the owner scope, and the registration binding are all present
	// and the binding can serve the owner scope: a deployment that loaded a
	// registry names one of its registrations, and a registry-less deployment
	// names the legacy registration its own single endpoint is served under.
	// Its log line carries only the owner, login, and registration identities,
	// never a credential.
	if trustPRReviewerApprovals {
		identity := strings.TrimSpace(prReviewerIdentity)
		if identity == "" {
			setupLog.Error(fmt.Errorf("--pr-reviewer-identity is empty"), "unable to configure global trusted reviewer: --trust-pr-reviewer-approvals requires a reviewer identity")
			os.Exit(1)
		}
		owner := strings.TrimSpace(trustPROwner)
		if owner == "" {
			setupLog.Error(fmt.Errorf("--trust-pr-reviewer-owner is empty"), "unable to configure global trusted reviewer: --trust-pr-reviewer-approvals requires an owner scope")
			os.Exit(1)
		}
		registration := strings.TrimSpace(trustPRRegistration)
		if registration == "" {
			setupLog.Error(fmt.Errorf("--trust-pr-reviewer-registration is empty"), "unable to configure global trusted reviewer: --trust-pr-reviewer-approvals requires the registration the reviewer identity is authenticated on")
			os.Exit(1)
		}
		if err := resolveGlobalTrustBinding(forgeRegistry, owner, registration); err != nil {
			setupLog.Error(err, "unable to configure global trusted reviewer")
			os.Exit(1)
		}
		extended, err := trustedReviewerPolicy.WithGlobalTrust(owner, identity, registration)
		if err != nil {
			setupLog.Error(err, "unable to configure global trusted reviewer")
			os.Exit(1)
		}
		trustedReviewerPolicy = extended
		setupLog.Info("global trusted reviewer configured", "owner", owner, "reviewer", identity, "registration", registration)
	}

	// The operator's own forge read identity is settled once: the
	// observer-only seam wins over the legacy flags, so a secure deployment
	// can bind one Secret to one upstream credential without that Secret
	// being the legacy pod-injection Secret (#638).
	operatorCredentialSecret, operatorCredentialKey, err := resolveOperatorForgeCredential(
		observerCredentialSecret, observerCredentialKey,
		githubCredentialSecret, githubTokenKey,
		gitCredentialSecret, gitTokenKey)
	if err != nil {
		setupLog.Error(err, "unable to configure the operator forge credential")
		os.Exit(1)
	}
	appAuth, err := loadGitHubAppAuth(startupCtx, mgr.GetAPIReader(), os.Getenv("POD_NAMESPACE"), githubAppID, githubAppInstallationID, githubAppOwner, githubAppPrivateKeySecret, githubAppPrivateKeyName, githubAppEndpoint)
	if err != nil {
		setupLog.Error(err, "unable to configure GitHub App authentication")
		os.Exit(1)
	}
	var appClient *couriergithub.Client
	var installationTokenMinter controller.InstallationTokenMinter
	if appAuth != nil {
		if err := validateGitHubAppSecretIsolation(*appAuth, observerCredentialSecret, githubCredentialSecret, gitCredentialSecret, executorEnvironmentSecret, modelGatewayKeySecret, workItemCommentCredentialSecret, evidenceIntakeKeySecret, contributeAdmissionKeySecret, contributeReadKeySecret, forgeRegistry, os.Getenv("POD_NAMESPACE")); err != nil {
			setupLog.Error(err, "unable to configure GitHub App authentication")
			os.Exit(1)
		}
		appClient, err = couriergithub.NewInstallationClient(*appAuth)
		if err != nil {
			setupLog.Error(err, "unable to configure GitHub App authentication")
			os.Exit(1)
		}
		installationTokenMinter, err = couriergithub.NewInstallationTokenMinter(*appAuth)
		if err != nil {
			setupLog.Error(err, "unable to configure GitHub App broker credentials")
			os.Exit(1)
		}
		setupLog.Info("GitHub App broker credentials enabled", "owner", appAuth.Owner, "installationID", appAuth.InstallationID)
	}
	// The work-item close announcement posts through the operator's own
	// forge WRITE identity (#727): it is a separately configured credential,
	// never a reuse of the observer's read identity, and it is built by its
	// own call with no fallback chain. An empty Secret leaves the whole
	// announcement disabled: nothing posts and nothing is ever claimed. The
	// call is made before the read-observer variable below, which shadows the
	// constructor name for the rest of main.
	if err := resolveWorkItemCommentCredential(workItemCommentCredentialSecret, workItemCommentCredentialKey); err != nil {
		setupLog.Error(err, "unable to configure the work-item comment identity")
		os.Exit(1)
	}
	// The work-item comment identity never classifies review state, so it
	// carries no trusted reviewer policy.
	commentObserver, err := githubObserver(startupCtx, mgr.GetAPIReader(), os.Getenv("POD_NAMESPACE"), workItemCommentCredentialSecret, workItemCommentCredentialKey, forgeRegistry, nil)
	if err != nil {
		setupLog.Error(err, "unable to configure the work-item comment identity")
		os.Exit(1)
	}
	if observerDisabled(commentObserver) {
		setupLog.Info("work-item close announcements and reviewer follow-up disabled; no --work-item-comment-credential-secret configured")
	}

	var worldObserver controller.WorldObserver
	if appAuth != nil {
		setupLog.Info("GitHub App read identity enabled", "owner", appAuth.Owner, "appID", appAuth.AppID, "installationID", appAuth.InstallationID)
		worldObserver = couriergithub.Observer{Client: appClient, Registrations: forgeRegistry, TrustedReviewers: trustedReviewerPolicy}
	} else {
		worldObserver, err = githubObserver(startupCtx, mgr.GetAPIReader(), os.Getenv("POD_NAMESPACE"), operatorCredentialSecret, operatorCredentialKey, forgeRegistry, trustedReviewerPolicy)
	}
	if err != nil {
		setupLog.Error(err, "unable to configure GitHub observer")
		os.Exit(1)
	}
	if observerDisabled(worldObserver) {
		setupLog.Info("GitHub observer disabled; no API credential Secret configured")
	}
	// The legacy coordinator launcher pins a fix-pr run's coordinator pod to
	// the pinned pull request's live target ref, which it resolves through
	// the same identity-checked forge capability the reconciler resolves the
	// run's head through. Without that resolver a fix-pr run's launch fails
	// closed instead of guessing a base.
	launcher.PRHeadResolver = existingPRHeadResolver(worldObserver)
	// Structured run events go to stdout as JSON lines alongside
	// controller-runtime's ordinary operational logs; the deployment's log
	// collection stack is the transport. Verbosity is per run: the
	// reconciler marks each event with the run's own spec.debug flag
	// (Event.Verbose), so one shared emitter never turns one run's debug
	// setting into another run's noise.
	runEvents := courierlog.NewEmitter(os.Stdout, courierlog.ParseLevel(os.Getenv("COURIER_LOG_LEVEL")))

	// Connector diagnostics (docs/connector-diagnostics.md) share the run
	// event emitter for their log half and the manager's metric registry for
	// their metric half. The envelope is generic: core wires it, but the
	// signal vocabularies and capability declarations belong to each adapter.
	diagnostics := connector.NewEmitter(crmetrics.Registry, connector.NewEventLogSink(runEvents))

	// Discovery metrics are process-wide and registered once; each source
	// adapter emits into them nil-safely via the shared instance.
	discoveryMetrics := source.NewDiscoveryMetrics(crmetrics.Registry)

	sources = controller.NewSourceRegistry(map[string]source.Adapter{
		"manual": manual.New(diagnostics),
		"adhoc":  adhoc.New(mgr.GetClient(), mgr.GetAPIReader()),
	})
	// A contribute run's objective is its source's own context, so each launch
	// path resolves the owning adapter through this registry rather than
	// decoding the context itself (#624). The registry is shared by pointer, so
	// adapters registered below are visible to every consumer.
	launcher.Sources = sources
	if !dispatchEnabled && (len(dispatchRebaseLanes) > 0 || len(dispatchRebaseExecutors) > 0 || len(dispatchRebaseCapables) > 0) {
		// A rebase designation without Dispatch discovery configures
		// nothing: no binding exists, so the rebase-only intake contract
		// would never be declared and REBASE work would never reach the
		// rebase lane. The operator named a rebase executor or a
		// rebase-capable binding, so the manager stops here instead of
		// starting with a designation it cannot apply (#796, #886).
		setupLog.Error(fmt.Errorf("dispatch: a rebase designation is declared but Dispatch discovery is disabled"), "unable to configure Dispatch source", "rebaseLanes", dispatchRebaseLanes.String(), "rebaseExecutors", dispatchRebaseExecutors.String(), "rebaseCapables", dispatchRebaseCapables.String())
		os.Exit(1)
	}
	if dispatchEnabled {
		if strings.TrimSpace(dispatchBaseURL) == "" || strings.TrimSpace(dispatchAgentName) == "" {
			setupLog.Error(fmt.Errorf("dispatch requires base URL and agent name"), "unable to configure Dispatch source")
			os.Exit(1)
		}
		bindings, err := resolveDispatchBindingsWithFallbacks(dispatchAgentName, dispatchQueueLane, dispatchLane, dispatchFallbackQueueLanes, dispatchLaneBindings)
		if err != nil {
			setupLog.Error(err, "unable to configure Dispatch source")
			os.Exit(1)
		}
		if len(bindings) == 0 {
			setupLog.Error(fmt.Errorf("dispatch requires base URL, agent name, and at least one queue-lane/LaneProfile binding"), "unable to configure Dispatch source")
			os.Exit(1)
		}
		// The rebase designation is settled before any Dispatch client
		// exists: an ambiguous or stale designation must fail startup while
		// nothing has polled yet, not after a lane silently armed the wrong
		// binding (#796).
		rebaseExecutors, err := resolveRebaseExecutors(bindings, dispatchRebaseLanes, dispatchRebaseExecutors)
		if err != nil {
			setupLog.Error(err, "unable to configure Dispatch source")
			os.Exit(1)
		}
		rebaseCapables, err := resolveRebaseCapables(bindings, dispatchRebaseCapables)
		if err != nil {
			setupLog.Error(err, "unable to configure Dispatch source")
			os.Exit(1)
		}
		// A dedicated rebase executor polls its own queue lane and nothing
		// else: a fallback queue lane would hand it ordinary work from
		// another lane, so the isolation is settled before any client polls.
		if err := validateRebaseFallbackIsolation(bindings, rebaseExecutors); err != nil {
			setupLog.Error(err, "unable to configure Dispatch source")
			os.Exit(1)
		}
		// One designation per binding: a rebase-only executor declines
		// ordinary work, so an agent also declared rebase-capable would be
		// armed to keep its ordinary lane while the rebase-only scope
		// declines it (#886).
		if err := validateRebaseDesignations(rebaseExecutors, rebaseCapables); err != nil {
			setupLog.Error(err, "unable to configure Dispatch source")
			os.Exit(1)
		}
		for _, binding := range bindings {
			if declaresRebaseCapability(rebaseExecutors, binding.agentName) || declaresRebaseCapable(rebaseCapables, binding.agentName) {
				continue
			}
			// Inverse drift: a binding that reads like a rebase executor
			// but was not declared as one declines every REBASE handout,
			// which reads as a rebase lane that idles (#796).
			if !looksLikeRebaseExecutor(binding.queueLane, binding.agentName, binding.laneProfile) {
				continue
			}
			setupLog.Warn("Dispatch binding looks like a rebase executor but is not declared as one; REBASE work offered to this binding will be declined", "queueLane", binding.queueLane, "laneProfile", binding.laneProfile, "agentName", binding.agentName)
		}
		namespace := strings.TrimSpace(os.Getenv("POD_NAMESPACE"))
		if namespace == "" {
			setupLog.Error(fmt.Errorf("POD_NAMESPACE is empty"), "unable to configure Dispatch source")
			os.Exit(1)
		}
		token := strings.TrimSpace(os.Getenv("DISPATCH_AGENT_TOKEN"))
		if token == "" {
			setupLog.Error(fmt.Errorf("DISPATCH_AGENT_TOKEN is empty"), "unable to configure Dispatch source")
			os.Exit(1)
		}
		checker, err := dispatchPRStateChecker(worldObserver)
		if err != nil {
			setupLog.Error(err, "unable to configure Dispatch source: GitHub pull request state lookup is unavailable")
			os.Exit(1)
		}
		// The resolved binding map is the only ownership authority for PR
		// repair (#761): a followup-pr handout is accepted only when its
		// original claimant is bound here to the queue lanes the receiving
		// binding polls. Claimant identities outside it are not Courier-owned
		// work, even when their Dispatch lane matches.
		ownershipQueues := dispatchOwnershipQueues(bindings)
		// The bare adapter remains registered for lifecycle compatibility with
		// retained runs created before source-agent routing was introduced,
		// and it serves every run in a single-binding deployment. It is the
		// same Dispatch agent as the binding that owns that identity, so it
		// carries that binding's queue lanes and the same ownership authority:
		// a bare agent that is not itself a configured binding has no lane and
		// authorizes no PR repair at all.
		legacyQueues := dispatchBindingQueues(ownershipQueues, strings.TrimSpace(dispatchAgentName))
		legacyLane := ""
		var legacyFallbacks []string
		if len(legacyQueues) > 0 {
			legacyLane = legacyQueues[0]
			legacyFallbacks = legacyQueues[1:]
		}
		legacyClient, err := dispatch.NewClientWithLanes(dispatchBaseURL, strings.TrimSpace(dispatchAgentName), legacyLane, legacyFallbacks, token, dispatchHTTPTimeout)
		if err != nil {
			setupLog.Error(err, "unable to configure legacy Dispatch client")
			os.Exit(1)
		}
		legacyClient.WithPullRequestStateChecker(checker)
		legacyClient.WithOwnershipQueues(ownershipQueues)
		// The bare connector polls the same Dispatch agent as the binding
		// that owns that identity, so a rebase executor must carry the
		// rebase-only scope on both clients: an agent that polls once with
		// the scope and once without it takes ordinary work on the unscoped
		// poll, which is exactly the failure the rebase lane exists to
		// prevent (#796).
		if declaresRebaseCapability(rebaseExecutors, dispatchAgentName) {
			legacyClient.WithRebaseCapability(true)
			setupLog.Info("Dispatch bare connector requests the rebase capability contract", "agentName", strings.TrimSpace(dispatchAgentName))
		}
		if declaresRebaseCapable(rebaseCapables, dispatchAgentName) {
			legacyClient.WithRebaseCapable(true)
			setupLog.Info("Dispatch bare connector declares the rebase-executor capability without the rebase-only work scope", "agentName", strings.TrimSpace(dispatchAgentName))
		}
		sources.Register("dispatch", dispatch.New(legacyClient, dispatch.WithConnectorDiagnostics(diagnostics)))
		for _, binding := range bindings {
			bindingClient, err := dispatch.NewClientWithLanes(dispatchBaseURL, binding.agentName, binding.queueLane, binding.fallbackQueueLanes, token, dispatchHTTPTimeout)
			if err != nil {
				setupLog.Error(err, "unable to configure Dispatch client", "queueLane", binding.queueLane, "laneProfile", binding.laneProfile, "agentName", binding.agentName)
				os.Exit(1)
			}
			bindingClient.WithPullRequestStateChecker(checker)
			bindingClient.WithOwnershipQueues(ownershipQueues)
			// A rebase executor is an explicit per-binding operator choice
			// (#715): the binding sends the versioned rebase capability
			// request and fail-closes on every negotiation refusal. Every
			// other binding negotiates nothing, which is what keeps ordinary
			// lanes operational with Dispatch deployments that predate the
			// contract. The designation is resolved to agent identities
			// before any client exists, so a stale or ambiguous lane cannot
			// arm the wrong binding here (#796).
			if declaresRebaseCapability(rebaseExecutors, binding.agentName) {
				bindingClient.WithRebaseCapability(true)
				setupLog.Info("Dispatch binding requests the rebase capability contract", "queueLane", binding.queueLane, "laneProfile", binding.laneProfile, "agentName", binding.agentName)
			}
			if declaresRebaseCapable(rebaseCapables, binding.agentName) {
				bindingClient.WithRebaseCapable(true)
				setupLog.Info("Dispatch binding declares the rebase-executor capability without the rebase-only work scope", "queueLane", binding.queueLane, "laneProfile", binding.laneProfile, "agentName", binding.agentName)
			}
			opts := []dispatch.Option{dispatch.WithConnectorDiagnostics(diagnostics)}
			if binding.sourceAgent != "" {
				// Each configured adapter reports under its own bounded
				// identity so independent connectors never share metric
				// series.
				opts = append(opts, dispatch.WithConnectorName("dispatch:"+binding.sourceAgent))
			}
			adapter := dispatch.New(bindingClient, opts...)
			if binding.sourceAgent != "" {
				sources.Register("dispatch:"+binding.sourceAgent, adapter)
			}
			runner := source.NewRunner(mgr.GetClient(), adapter, source.RunnerConfig{
				Source:       "dispatch",
				SourceAgent:  binding.sourceAgent,
				QueueLane:    binding.queueLane,
				LaneProfile:  binding.laneProfile,
				Namespace:    namespace,
				PollInterval: dispatchPollInterval,
			})
			runner.Metrics = discoveryMetrics
			runner.ExternalCapacity = capacityGate
			if err := mgr.Add(runner); err != nil {
				setupLog.Error(err, "unable to add Dispatch discovery runner", "queueLane", binding.queueLane)
				os.Exit(1)
			}
			setupLog.Info("registered Dispatch binding", "queueLane", binding.queueLane, "laneProfile", binding.laneProfile, "agentName", binding.agentName, "fallbackQueueLanes", strings.Join(binding.fallbackQueueLanes, ","))
		}
	}

	if labelSourceEnabled {
		namespace := strings.TrimSpace(os.Getenv("POD_NAMESPACE"))
		if namespace == "" {
			setupLog.Error(fmt.Errorf("POD_NAMESPACE is empty"), "unable to configure label source")
			os.Exit(1)
		}
		if strings.TrimSpace(labelSourceLane) == "" {
			setupLog.Error(fmt.Errorf("label source requires a LaneProfile binding"), "unable to configure label source")
			os.Exit(1)
		}
		repos := make([]string, 0, 1)
		for _, repo := range strings.Split(labelSourceRepos, ",") {
			if repo = strings.TrimSpace(repo); repo != "" {
				repos = append(repos, repo)
			}
		}
		if len(repos) == 0 {
			setupLog.Error(fmt.Errorf("label source requires --label-source-repos"), "unable to configure label source")
			os.Exit(1)
		}
		// The label source shares the operator's own forge read/write
		// identity: every discovery read and settlement write routes through
		// the forge.Provider capability seam, never a forge-specific CLI.
		token, err := loadGitHubToken(startupCtx, mgr.GetAPIReader(), namespace, operatorCredentialSecret, operatorCredentialKey)
		if err != nil {
			setupLog.Error(err, "unable to configure label source")
			os.Exit(1)
		}
		if token == "" {
			setupLog.Error(fmt.Errorf("label source requires an operator forge credential Secret (--observer-credential-secret, --github-credential-secret, or --git-credential-secret)"), "unable to configure label source")
			os.Exit(1)
		}
		githubClient, err := couriergithub.New(token)
		if err != nil {
			setupLog.Error(err, "unable to configure label source")
			os.Exit(1)
		}
		provider := couriergithub.NewProvider(forge.ProviderConfig{Name: "github"}, githubClient)
		adapter, err := label.New(provider, label.Config{
			Repos:        repos,
			TriggerLabel: labelSourceTriggerLabel,
			FixLabel:     labelSourceFixLabel,
			Lane:         labelSourceLane,
		}, diagnostics)
		if err != nil {
			setupLog.Error(err, "unable to configure label source")
			os.Exit(1)
		}
		sources.Register("github-label", adapter)
		runner := source.NewRunner(mgr.GetClient(), adapter, source.RunnerConfig{
			Source:       "github-label",
			LaneProfile:  labelSourceLane,
			Namespace:    namespace,
			PollInterval: labelSourcePollInterval,
		})
		runner.Metrics = discoveryMetrics
		runner.ExternalCapacity = capacityGate
		if err := mgr.Add(runner); err != nil {
			setupLog.Error(err, "unable to add label source discovery runner")
			os.Exit(1)
		}
		setupLog.Info("registered label source", "repos", strings.Join(repos, ","), "laneProfile", labelSourceLane)
	}

	if strings.TrimSpace(cronSchedulesFile) != "" {
		namespace := strings.TrimSpace(os.Getenv("POD_NAMESPACE"))
		if namespace == "" {
			setupLog.Error(fmt.Errorf("POD_NAMESPACE is empty"), "unable to configure Cron source")
			os.Exit(1)
		}
		data, err := os.ReadFile(cronSchedulesFile)
		if err != nil {
			setupLog.Error(err, "unable to read cron schedules file")
			os.Exit(1)
		}
		schedules, err := cron.Parse(data)
		if err != nil {
			setupLog.Error(err, "unable to parse cron schedules file", "path", cronSchedulesFile)
			os.Exit(1)
		}
		// One adapter and one discovery runner per distinct LaneProfile: the
		// runner assigns its own configured lane to everything it
		// materializes. Every adapter reports under "cron:<lane>" and every
		// runner carries that lane as SourceAgent, so the reconciler's
		// registry lookup (run.Spec.Source + ":" + run.Spec.SourceAgent)
		// resolves the same adapter for lifecycle calls — and the mapping is
		// stable when lanes are added or removed, unlike a bare-"cron" name
		// that would strand retained runs materialized under a different
		// shape.
		lanes := cronLaneGroups(schedules)
		for _, lane := range lanes {
			connectorLabel := "cron:" + lane.lane
			if len(connectorLabel) > cron.MaxConnectorNameLength {
				setupLog.Error(fmt.Errorf("cron connector label %q exceeds %d characters", connectorLabel, cron.MaxConnectorNameLength), "unable to configure Cron source", "lane", lane.lane)
				os.Exit(1)
			}
			adapter := cron.New(lane.schedules, diagnostics, cron.WithConnectorName(connectorLabel))
			sources.Register(connectorLabel, adapter)
			runner := source.NewRunner(mgr.GetClient(), adapter, source.RunnerConfig{
				Source:       "cron",
				SourceAgent:  lane.lane,
				LaneProfile:  lane.lane,
				Namespace:    namespace,
				PollInterval: cronPollInterval,
			})
			runner.Metrics = discoveryMetrics
			runner.ExternalCapacity = capacityGate
			if err := mgr.Add(runner); err != nil {
				setupLog.Error(err, "unable to add Cron discovery runner", "lane", lane.lane)
				os.Exit(1)
			}
			setupLog.Info("registered Cron schedule lane", "lane", lane.lane, "jobs", len(lane.schedules))
		}
	}

	reconciler := &controller.CoderRunReconciler{
		Client:                     mgr.GetClient(),
		Scheme:                     mgr.GetScheme(),
		APIReader:                  mgr.GetAPIReader(),
		Launch:                     launcher.Launch,
		GitGuardTeardown:           launcher.TeardownLegacyGitGuard,
		Sources:                    sources,
		StatusWriter:               status.KubePatchWriter{Client: mgr.GetClient()},
		Observer:                   worldObserver,
		PullRequests:               pullRequestReader(worldObserver),
		PRFeedback:                 prFeedbackResolver(worldObserver),
		ReviewerFollowUp:           reviewerFollowUpPoster(commentObserver),
		WorkItemComments:           workItemCommenter(commentObserver),
		WorkItemLinks:              workItemLinker(commentObserver),
		Events:                     runEvents,
		Evidence:                   evidenceIntake,
		PRHeadResolver:             existingPRHeadResolver(worldObserver),
		BranchHeadResolver:         existingBranchHeadResolver(worldObserver),
		DoneRetention:              doneRetention,
		FailedRetention:            failedRetention,
		NeedsHumanRetention:        needsHumanRetention,
		ProvisioningCollisionGrace: provisioningCollisionGrace,
		TerminalAuditKeep:          terminalAuditKeep,
		OwnedNamespaces:            ownedRunNamespaces,
		ExternalCapacity:           capacityGate,
	}
	if secureMode {
		secure, err := buildSecureControl(secureConfig{
			providersFile:            forgeProvidersFile,
			registry:                 forgeRegistry,
			runNamespace:             runNamespace,
			harnessImage:             harnessImage,
			controlImage:             controlImage,
			laneRuntimeImage:         laneRuntimeImage,
			probeImage:               probeImage,
			cacheService:             dependencyCacheService,
			cachePort:                dependencyCachePort,
			gatewayURL:               modelGatewayURL,
			gatewayKeySecret:         modelGatewayKeySecret,
			gatewayKeyName:           modelGatewayKeyName,
			gatewayCIDR:              modelGatewayCIDR,
			gatewayPort:              modelGatewayPort,
			completionAdvisoryMode:   completionAdvisoryMode,
			completionAdvisoryModel:  completionAdvisoryModel,
			libdocsURL:               libdocsURL,
			libdocsSource:            libdocsSource,
			libdocsKeySecret:         libdocsKeySecret,
			libdocsKeyName:           libdocsKeyName,
			observer:                 worldObserver,
			installationTokenMinter:  installationTokenMinter,
			observerSecret:           observerCredentialSecret,
			reviewerIdentity:         prReviewerIdentity,
			rebaseModelAssist:        rebaseModelAssist,
			rebaseAssistMaxFileBytes: rebaseModelAssistMaxFileBytes,
			rebaseAssistMaxDiffBytes: rebaseModelAssistMaxDiffBytes,
			legacyGitSecret:          gitCredentialSecret,
			legacyAPISecret:          githubCredentialSecret,
			executorEnvSecret:        executorEnvironmentSecret,
			operatorNS:               os.Getenv("POD_NAMESPACE"),
			restConfig:               mgr.GetConfig(),
			tokenReviewRole:          brokerTokenReviewClusterRole,
			skillRegistry:            skillRegistry,
		})
		if err != nil {
			setupLog.Error(err, "unable to configure secure mode")
			os.Exit(1)
		}
		secure.Client = mgr.GetClient()
		secure.Patcher = reconciler
		secure.MaxRestarts = reconciler.MaxRestarts
		secure.APIReader = mgr.GetAPIReader()
		secure.Sources = sources
		reconciler.Secure = secure
	}
	if legacyGitGuardEgressCIDRs != "" {
		// The fail-closed migration (#919): this flag's value once listed every
		// 443 destination a sidecar guard needed, and the per-run guard pod
		// inverted that meaning into a forge refusal. Accepting an old value
		// here would deny the coordinator's own model provider on upgrade, so
		// the deployment refuses to start until the operator migrates to
		// --git-guard-forge-cidrs with the forge CIDRs alone.
		setupLog.Error(fmt.Errorf("--legacy-git-guard-egress-cidrs is no longer accepted: with the per-run git guard its value would refuse, not admit, the listed destinations from the coordinator pod. Set --git-guard-forge-cidrs to the forge CIDRs only; do not carry over the old list, which also covered the model-provider endpoint, MCP servers, and the Kubernetes API"), "unable to configure git guard")
		os.Exit(1)
	}
	if gitGuardForgeCIDRs != "" {
		if secureMode {
			setupLog.Error(fmt.Errorf("--git-guard-forge-cidrs applies to the legacy coordinator path; secure mode renders its own per-run policies"), "unable to configure git guard")
			os.Exit(1)
		}
		if installationTokenMinter == nil {
			setupLog.Error(fmt.Errorf("--git-guard-forge-cidrs requires --github-app-id, --github-app-installation-id, --github-app-owner, and --github-app-private-key-secret: the policy only makes sense for pods that carry the git egress guard"), "unable to configure git guard")
			os.Exit(1)
		}
		parsed, err := parseGitGuardCIDRFlag(gitGuardForgeCIDRs)
		if err != nil {
			setupLog.Error(err, "unable to configure git guard")
			os.Exit(1)
		}
		// The guard pod reads the run's credentials document through the
		// Kubernetes API, so both rendered policies need that endpoint as an
		// ipBlock peer. The operator pod's own injected service environment
		// is the deployment's API endpoint; a deployment running outside a
		// cluster (or with a non-IP endpoint) cannot render the boundary and
		// fails here, at configuration time, rather than terminalizing runs
		// one launch at a time.
		if net.ParseIP(gitGuardKubernetesAPIIP) == nil {
			setupLog.Error(fmt.Errorf("--git-guard-forge-cidrs requires the operator's in-cluster Kubernetes API endpoint IP (KUBERNETES_SERVICE_HOST); got %q", gitGuardKubernetesAPIIP), "unable to configure git guard")
			os.Exit(1)
		}
		launcher.GitGuardEgressCIDRs = parsed
		launcher.GitGuardKubernetesAPIIP = gitGuardKubernetesAPIIP
	}
	if !secureMode && installationTokenMinter != nil {
		// Legacy App-mode git credentials (#871): the GitHub App minter on a
		// non-secure deployment switches every launched legacy coordinator to
		// installation-token git transport, and the same launcher drives the
		// steady-state rotation from the reconciler's settle. Secure-mode
		// wiring above is untouched; a deployment without the minter keeps
		// the static credential path byte-identically.
		launcher.InstallationGit = &controller.InstallationGitOptions{Minter: installationTokenMinter}
		reconciler.LegacyGitCredentials = launcher
		setupLog.Info("GitHub App legacy coordinator git credentials enabled", "owner", appAuth.Owner)
	}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "CoderRun")
		os.Exit(1)
	}

	// The operator's own intake server runs in-process on every replica (it
	// takes no leader election): it persists the evidence a coordinator
	// POSTs, and the same intake drives the reconciler's evidence lifecycle.
	if evidenceBindSet {
		if err := mgr.Add(evidenceIntake); err != nil {
			setupLog.Error(err, "unable to add evidence intake server")
			os.Exit(1)
		}
	}

	setupLog.Info("starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}

func existingPRHeadResolver(observer controller.WorldObserver) controller.ExistingPRHeadResolver {
	if observer == nil {
		return nil
	}
	resolver, _ := observer.(controller.ExistingPRHeadResolver)
	return resolver
}

func existingBranchHeadResolver(observer controller.WorldObserver) controller.BranchHeadResolver {
	if observer == nil {
		return nil
	}
	resolver, _ := observer.(controller.BranchHeadResolver)
	return resolver
}

// pullRequestReader gives the reconciler's slow post-review observation the
// forge capability it reads through: the exact pull-request read of the
// configured provider, built on the operator's own read credential. The core
// never receives a forge-specific client or CLI — only the forge.Provider
// seam and its capability diagnostics. The GitHub observer routes each read
// through the endpoint of the registration serving the pull request's
// repository (#377), so the reader is the observer itself.
func pullRequestReader(observer controller.WorldObserver) controller.PullRequestReader {
	githubObserver, ok := observer.(couriergithub.Observer)
	if !ok || githubObserver.Client == nil {
		return nil
	}
	return githubObserver
}

// prFeedbackResolver gives the reconciler the forge capability its
// no-change settlement reads through (#1025): the registry-selected
// provider's review listing for the pull request's repository, built on
// the operator's own read credential. The core never receives a
// forge-specific client or CLI — only the resolver seam and the
// capability it drives.
func prFeedbackResolver(observer controller.WorldObserver) controller.PRFeedbackResolver {
	githubObserver, ok := observer.(couriergithub.Observer)
	if !ok || githubObserver.Client == nil {
		return nil
	}
	return githubObserver
}

// workItemCommenter gives the reconciler its best-effort source-issue comment
// delivery for an already-done run's evidence-gated close. The observer it
// receives is the explicitly configured work-item comment identity, built from
// its own credential Secret: it never falls back to the read observer's
// credential, and a deployment without it is nil here, so it posts nothing
// and never claims an announcement (#727). Each comment routes through the
// identity's repository-selected forge provider — the same endpoint routing a
// pull-request read uses — so an enterprise registration's comment never
// leaves for the public API. The core never receives a forge-specific client:
// only the WorkItemCommenter seam and the forge capability it drives.
func workItemCommenter(observer controller.WorldObserver) controller.WorkItemCommenter {
	githubObserver, ok := observer.(couriergithub.Observer)
	if !ok || githubObserver.Client == nil {
		return nil
	}
	return alreadyDoneCommenter{observer: githubObserver}
}

// reviewerFollowUpPoster gives the reconciler the optional reviewer follow-up
// write seam (#1118): the explicitly configured forge comment identity's
// repository-selected provider, checked for the comment capability at the
// seam. A deployment without the write identity has no follow-up channel, so
// this returns nil and the answered no-change round fails closed to the
// operator park like every other unsettled reading.
func reviewerFollowUpPoster(observer controller.WorldObserver) controller.ReviewerFollowUpPoster {
	githubObserver, ok := observer.(couriergithub.Observer)
	if !ok || githubObserver.Client == nil {
		return nil
	}
	return reviewerFollowUpCommenter{observer: githubObserver}
}

// reviewerFollowUpCommenter posts a declared no-change run's one bounded
// reviewer follow-up notice (#1118) through the explicitly configured comment
// identity's repository-selected forge provider. The write is attempted only
// when the resolved provider explicitly offers the comment capability, so the
// capability is checked at the seam rather than assumed.
type reviewerFollowUpCommenter struct {
	observer couriergithub.Observer
}

var _ controller.ReviewerFollowUpPoster = reviewerFollowUpCommenter{}

// FollowUpPublisher reports the forge login the follow-up identity's own
// credential authenticates as for the repository, resolved through the same
// provider that posts the notice (#1206). The settlement reads it back as the
// trusted origin of the run's follow-up comment; a provider that cannot answer
// leaves the identity unestablished, and no comment is exempted.
func (c reviewerFollowUpCommenter) FollowUpPublisher(ctx context.Context, repo string) (string, error) {
	if repo == "" {
		return "", fmt.Errorf("reviewer follow-up: run has no repository")
	}
	provider, err := c.observer.ProviderForRepository(repo)
	if err != nil {
		return "", fmt.Errorf("reviewer follow-up: %w", err)
	}
	return provider.AuthenticatedPublisher(ctx)
}

func (c reviewerFollowUpCommenter) PostReviewerFollowUp(ctx context.Context, repo string, number int, body string) error {
	if repo == "" {
		return fmt.Errorf("reviewer follow-up: run has no repository")
	}
	if number <= 0 {
		return fmt.Errorf("reviewer follow-up: invalid pull request number %d", number)
	}
	provider, err := c.observer.ProviderForRepository(repo)
	if err != nil {
		return fmt.Errorf("reviewer follow-up: %w", err)
	}
	if !provider.Capabilities().Available(forge.CapabilityComment).Available {
		return fmt.Errorf("reviewer follow-up: provider for %s does not offer the comment capability", repo)
	}
	_, err = provider.CommentPullRequest(ctx, forge.PullRequestRef{Repo: repo, Number: number}, body)
	return err
}

// workItemLinker gives the reconciler the forge-web link renderer the
// announcement carries, driven by the same explicitly configured comment
// identity as the commenter above. It returns the observer as the
// WorkItemLinker seam when it implements it (the GitHub observer does,
// routed to the endpoint serving each repository), and nil otherwise, so a
// deployment without the comment identity renders plain text, never a
// half-built link (#727).
func workItemLinker(observer controller.WorldObserver) controller.WorkItemLinker {
	linker, ok := observer.(controller.WorkItemLinker)
	if !ok {
		return nil
	}
	githubObserver, ok := observer.(couriergithub.Observer)
	if !ok || githubObserver.Client == nil {
		return nil
	}
	return linker
}

// alreadyDoneCommenter posts an already-done run's close notification to its
// source work item through the explicitly configured comment identity's
// repository-selected forge provider. It implements the reconciler's
// best-effort WorkItemCommenter seam; the write is attempted only when the
// resolved provider explicitly offers the comment-work-item capability, so
// the capability is checked at the seam rather than assumed.
type alreadyDoneCommenter struct {
	observer couriergithub.Observer
}

var _ controller.WorkItemCommenter = alreadyDoneCommenter{}

func (c alreadyDoneCommenter) CommentWorkItem(ctx context.Context, run *courierv1alpha1.CoderRun, body string) error {
	repo := run.Spec.Repo
	if repo == "" {
		return fmt.Errorf("already-done comment: run has no repository")
	}
	provider, err := c.observer.ProviderForRepository(repo)
	if err != nil {
		return err
	}
	if !provider.Capabilities().Available(forge.CapabilityCommentWorkItem).Available {
		return fmt.Errorf("already-done comment: provider for %s does not offer the comment-work-item capability", repo)
	}
	ref := forge.WorkItemRef{Repo: repo, ID: strconv.Itoa(run.Spec.Ref)}
	_, err = provider.CommentWorkItem(ctx, ref, body)
	return err
}

// validateRebaseModelAssistFlags fails fast on a rebase assist enabled
// without its transport: enabled-but-unconfigured must never quietly
// publish under different rules than the deployment asked for (#732). It
// also refuses a negative prompt bound (#1095): a bound is either the
// built-in default (zero) or a positive number of bytes.
func validateRebaseModelAssistFlags(enabled bool, gatewayURL string, maxFileBytes, maxDiffBytes int) error {
	if enabled && strings.TrimSpace(gatewayURL) == "" {
		return fmt.Errorf("--rebase-model-assist is enabled but --rebase-model-gateway-url is not set")
	}
	if maxFileBytes < 0 {
		return fmt.Errorf("--rebase-model-assist-max-file-bytes must not be negative, got %d", maxFileBytes)
	}
	if maxDiffBytes < 0 {
		return fmt.Errorf("--rebase-model-assist-max-diff-bytes must not be negative, got %d", maxDiffBytes)
	}
	return nil
}

// validateCompletionAdvisoryFlags fails fast on an advisory independent
// completion check configured without its decision model, its transport, or
// secure mode (#935): the harness parses the same declaration fail-closed at
// construction, so a contradictory pair, an unknown mode, or a mode without
// a model stops startup instead of parking runs later.
func validateCompletionAdvisoryFlags(mode, model, gatewayURL string, secureMode bool) error {
	config, err := harness.ParseCompletionAdvisoryConfig(mode, model)
	if err != nil {
		return err
	}
	if config.Mode == harness.CompletionAdvisoryOff {
		return nil
	}
	if !secureMode {
		return fmt.Errorf("--completion-advisory-mode %q requires --secure-mode: the check runs in the native harness's control pod only", config.Mode)
	}
	if strings.TrimSpace(gatewayURL) == "" {
		return fmt.Errorf("--completion-advisory-mode %q requires --model-gateway-url: the judge rides the deployment's model gateway", config.Mode)
	}
	return nil
}

// parseGitGuardCIDRFlag splits the comma-separated --git-guard-forge-cidrs
// value into its CIDRs. Every entry is
// canonicalized through its parsed network, so an operator spelling that
// carries host bits ("140.82.112.9/20") cannot render a policy spec that
// disagrees with its canonical form on a relaunch.
func parseGitGuardCIDRFlag(value string) ([]string, error) {
	var cidrs []string
	for _, raw := range strings.Split(value, ",") {
		entry := strings.TrimSpace(raw)
		_, parsed, err := net.ParseCIDR(entry)
		if err != nil {
			return nil, fmt.Errorf("invalid --git-guard-forge-cidrs entry %q: %w", raw, err)
		}
		cidrs = append(cidrs, parsed.String())
	}
	return cidrs, nil
}

// validateEvidenceFlags reports a clear error when the evidence intake flags
// are inconsistent. The key Secret and the service URL come as a pair (one is
// useless without the other), and the operator's own intake listener (bind)
// cannot run without the HMAC key Secret it authenticates with. All three
// empty means evidence wiring is disabled, which is valid.
func validateEvidenceFlags(keySecret, service, bind string) error {
	secretSet := strings.TrimSpace(keySecret) != ""
	serviceSet := strings.TrimSpace(service) != ""
	bindSet := strings.TrimSpace(bind) != ""
	if secretSet != serviceSet {
		return fmt.Errorf("evidence intake requires both --evidence-intake-key-secret and --evidence-intake-service")
	}
	if bindSet && !secretSet {
		return fmt.Errorf("--evidence-intake-bind requires --evidence-intake-key-secret")
	}
	return nil
}

// validateContributeAdmissionFlags reports a clear error when the
// contribution-admission flags are inconsistent (#708). The listener is the
// only consumer of the bearer-token Secret, so an empty --contribute-admission-bind
// leaves the whole API off: a bind without its key Secret would start a
// listener that authenticates nothing, and that is a startup error rather
// than a runtime surprise. A Secret without a bind is legal but inert.
func validateContributeAdmissionFlags(bind, keySecret string) error {
	bindSet := strings.TrimSpace(bind) != ""
	secretSet := strings.TrimSpace(keySecret) != ""
	if bindSet && !secretSet {
		return fmt.Errorf("--contribute-admission-bind requires --contribute-admission-key-secret")
	}
	return nil
}

// readAPINamespace resolves the namespace the read API serves. The
// operator's own namespace is the one it can describe completely: the
// operator materializes its own runs there — discovery sources and the
// contribution admission both place runs there — and bootstrap-managed
// LaneProfiles live there, so the lane view and the run view agree with
// the operator's own view of that namespace. When the deployment's
// ownership boundary owns it, that namespace is served; a boundary that
// excludes it leaves the operator with no runs of its own there, so the
// first owned namespace is served instead.
func readAPINamespace(owned []string, operatorNamespace string) (string, error) {
	operatorNamespace = strings.TrimSpace(operatorNamespace)
	if operatorNamespace == "" {
		return "", fmt.Errorf("POD_NAMESPACE is empty")
	}
	for _, namespace := range owned {
		if strings.TrimSpace(namespace) == operatorNamespace {
			return operatorNamespace, nil
		}
	}
	if len(owned) > 0 {
		return strings.TrimSpace(owned[0]), nil
	}
	return operatorNamespace, nil
}

// validateContributeReadFlags reports the one read-credential wiring
// mistake that voids the read/write split silently (#819): naming the
// exact same Secret and key as the admission credential, which hands the
// admission bearer status-read authority while looking like two
// credentials. Flag validation cannot see Secret values, so a byte-level
// check runs once both tokens are loaded (validateContributeReadTokens).
func validateContributeReadFlags(admissionSecret, admissionKey, readSecret, readKey string) error {
	if strings.TrimSpace(readSecret) == "" {
		return nil
	}
	if strings.TrimSpace(readSecret) == strings.TrimSpace(admissionSecret) &&
		strings.TrimSpace(readKey) == strings.TrimSpace(admissionKey) {
		return fmt.Errorf("--contribute-read-key-secret with --contribute-read-key must not name the same Secret entry as --contribute-admission-key-secret with --contribute-admission-key; one shared bearer is one credential, and it would authenticate both reads and admissions")
	}
	return nil
}

// validateContributeReadTokens rejects equal credential values at startup
// (#819): name-distinct Secrets — or two keys in one Secret — holding the
// same bearer bytes hand the read token write admission authority, the
// same split the name check above exists to keep.
func validateContributeReadTokens(admissionToken, readToken string) error {
	if readToken != "" && readToken == admissionToken {
		return fmt.Errorf("the contribution read credential is byte-identical to the admission token; one shared bearer is one credential, and it would authenticate both reads and admissions")
	}
	return nil
}

// contributeServerConfig wires the admission listener's server config
// (#708, #819). The status reader rides only with its own credential:
// NewAdmissionServer rejects a reader without a read token, so an
// admission-only deployment — a configured admission Secret and no read
// Secret — would crash at startup if the reader were passed
// unconditionally.
func contributeServerConfig(adapter adhoc.Adapter, token, bind, defaultNamespace string, ownedNamespaces []string, readToken string) adhoc.AdmissionServerConfig {
	config := adhoc.AdmissionServerConfig{
		Admitter:         adapter,
		Token:            token,
		Bind:             bind,
		DefaultNamespace: defaultNamespace,
		OwnedNamespaces:  ownedNamespaces,
		ReadToken:        readToken,
	}
	if readToken != "" {
		config.Status = adapter
	}
	return config
}

// dispatchBinding pairs one Dispatch queue lane with one Courier LaneProfile.
// agentName is the per-binding Dispatch identity. It defaults to the global
// --dispatch-agent-name in single-binding shorthand and is auto-derived per
// binding as <global>-<queueLane> in the list form, so distinct bindings do
// not share an agent identity in Dispatch and the lease-exclusion check
// (`findLeasedIssueIds(agentName).where.agentName != agentName`) actually
// excludes a worker's own in-flight work from its sibling pollers.
// fallbackQueueLanes are the queue lanes the binding polls after its own
// queue lane, in the configured order, under the same LaneProfile.
type dispatchBinding struct {
	queueLane          string
	laneProfile        string
	agentName          string
	sourceAgent        string
	fallbackQueueLanes []string
}

// dispatchOwnershipBindings maps each configured binding's Dispatch agent
// name to its configured Dispatch queue lane: the ownership authority every
// binding client consults before accepting a PR-repair handout (#761).
func dispatchOwnershipBindings(bindings []dispatchBinding) map[string]string {
	ownershipBindings := make(map[string]string, len(bindings))
	for _, binding := range bindings {
		ownershipBindings[binding.agentName] = binding.queueLane
	}
	return ownershipBindings
}

// dispatchOwnershipQueues maps each configured binding's Dispatch agent name
// to the queue lanes that agent owns: its own queue lane first, then its
// fallback queue lanes in the configured order. Ownership authorizes a
// handout only from one of those lanes, so a claimant that polls several
// lanes owns every one of them (#761).
func dispatchOwnershipQueues(bindings []dispatchBinding) map[string][]string {
	ownershipQueues := make(map[string][]string, len(bindings))
	for _, binding := range bindings {
		queues := make([]string, 0, 1+len(binding.fallbackQueueLanes))
		queues = append(queues, binding.queueLane)
		queues = append(queues, binding.fallbackQueueLanes...)
		ownershipQueues[binding.agentName] = queues
	}
	return ownershipQueues
}

// dispatchBindingLane resolves the configured Dispatch queue lane bound to one
// Dispatch agent name, or the empty string when that agent is not itself a
// configured binding (#761). The bare adapter uses it to carry the lane of the
// binding that owns its Dispatch identity; an agent that owns no binding has
// no lane and authorizes no PR repair.
func dispatchBindingLane(ownershipBindings map[string]string, agentName string) string {
	return ownershipBindings[strings.TrimSpace(agentName)]
}

// dispatchBindingQueues resolves the configured Dispatch queue lanes bound to
// one Dispatch agent name: its own queue lane first, then its fallback queue
// lanes. The bare adapter carries the same lanes as the binding that owns its
// identity, so work a fallback queue handed out stays this connector's work;
// an agent that owns no binding has no queue lane at all.
func dispatchBindingQueues(ownershipQueues map[string][]string, agentName string) []string {
	return ownershipQueues[strings.TrimSpace(agentName)]
}

// resolveDispatchBindings normalizes the single-binding shorthand and repeated
// bindings. Multiple bindings retain the historical <base>-<queue> default;
// an explicit third segment lets deployments choose a stable agent identity.
// A one-binding repeated form leaves SourceAgent empty, preserving the legacy
// bare source identity just like the shorthand.
func resolveDispatchBindings(baseAgentName, queueLane, laneProfile string, repeated []string) ([]dispatchBinding, error) {
	return resolveDispatchBindingsWithFallbacks(baseAgentName, queueLane, laneProfile, "", repeated)
}

// resolveDispatchBindingsWithFallbacks normalizes the single-binding shorthand
// and repeated bindings together with the fallback queue lanes a binding polls
// after its own queue lane. The shorthand fallback list is the comma-separated
// value of --dispatch-fallback-queue-lanes; a repeated binding carries its
// fallbacks in a fourth colon-separated segment. The two forms are mutually
// exclusive: one binding configuration has one reading.
func resolveDispatchBindingsWithFallbacks(baseAgentName, queueLane, laneProfile, fallbackQueueLanes string, repeated []string) ([]dispatchBinding, error) {
	shorthandSet := queueLane != "" || laneProfile != ""
	if len(repeated) > 0 && shorthandSet {
		return nil, fmt.Errorf("dispatch: --dispatch-queue-lane/--dispatch-lane cannot be combined with --dispatch-lane-binding")
	}
	fallbacks, err := parseDispatchFallbackQueueLanes(fallbackQueueLanes)
	if err != nil {
		return nil, fmt.Errorf("dispatch: invalid --dispatch-fallback-queue-lanes %q: %w", fallbackQueueLanes, err)
	}
	if len(fallbacks) > 0 && len(repeated) > 0 {
		return nil, fmt.Errorf("dispatch: --dispatch-fallback-queue-lanes cannot be combined with --dispatch-lane-binding")
	}
	if len(fallbacks) > 0 && !shorthandSet {
		return nil, fmt.Errorf("dispatch: --dispatch-fallback-queue-lanes requires both --dispatch-queue-lane and --dispatch-lane")
	}
	bindings := make([]dispatchBinding, 0, 1+len(repeated))
	derive := len(repeated) > 1
	if shorthandSet {
		if strings.TrimSpace(queueLane) == "" || strings.TrimSpace(laneProfile) == "" {
			return nil, fmt.Errorf("dispatch: both --dispatch-queue-lane and --dispatch-lane are required for a single binding")
		}
		binding := dispatchBinding{queueLane: strings.TrimSpace(queueLane), laneProfile: strings.TrimSpace(laneProfile), agentName: strings.TrimSpace(baseAgentName)}
		normalized, err := dispatch.ValidateFallbackQueueLanes(binding.queueLane, fallbacks)
		if err != nil {
			return nil, fmt.Errorf("dispatch: invalid fallback queue lanes for queue lane %q: %w", binding.queueLane, err)
		}
		binding.fallbackQueueLanes = normalized
		bindings = append(bindings, binding)
	}
	seenAgents := make(map[string]struct{}, len(repeated)+len(bindings))
	for _, binding := range bindings {
		seenAgents[binding.agentName] = struct{}{}
	}
	for _, value := range repeated {
		parts := strings.Split(value, ":")
		if len(parts) > 4 {
			return nil, fmt.Errorf("dispatch: invalid lane binding %q: want %s", value, dispatchLaneBindingFallbackSyntax)
		}
		if len(parts) < 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" || (len(parts) >= 3 && strings.TrimSpace(parts[2]) == "") {
			syntax := dispatchLaneBindingSyntax
			if len(parts) == 4 {
				syntax = dispatchLaneBindingFallbackSyntax
			}
			return nil, fmt.Errorf("dispatch: invalid lane binding %q: want %s", value, syntax)
		}
		binding := dispatchBinding{queueLane: strings.TrimSpace(parts[0]), laneProfile: strings.TrimSpace(parts[1])}
		if len(parts) >= 3 {
			binding.agentName = strings.TrimSpace(parts[2])
			binding.sourceAgent = binding.agentName
		} else if derive {
			binding.agentName = strings.TrimSpace(baseAgentName) + "-" + binding.queueLane
			binding.sourceAgent = binding.agentName
		} else {
			binding.agentName = strings.TrimSpace(baseAgentName)
		}
		if len(parts) == 4 {
			if strings.TrimSpace(parts[3]) == "" {
				return nil, fmt.Errorf("dispatch: invalid lane binding %q: the fallback queue lane list must name at least one queue lane", value)
			}
			parsed, err := parseDispatchFallbackQueueLanes(parts[3])
			if err != nil {
				return nil, fmt.Errorf("dispatch: invalid lane binding %q: %w", value, err)
			}
			normalized, err := dispatch.ValidateFallbackQueueLanes(binding.queueLane, parsed)
			if err != nil {
				return nil, fmt.Errorf("dispatch: invalid fallback queue lanes for lane binding %q: %w", value, err)
			}
			binding.fallbackQueueLanes = normalized
		}
		if !validDispatchAgentName(binding.agentName) {
			return nil, fmt.Errorf("dispatch: invalid agent name %q: use letters, digits, dot, underscore, or hyphen", binding.agentName)
		}
		// The composed connector identity "dispatch:<agent>" must fit the
		// adapter's bounded connector label, otherwise startup would panic
		// inside dispatch.New instead of failing fast with a setup error.
		if len("dispatch:"+binding.agentName) > dispatch.MaxConnectorNameLength {
			return nil, fmt.Errorf("dispatch: agent name %q exceeds %d characters", binding.agentName, dispatch.MaxConnectorNameLength-len("dispatch:"))
		}
		if _, ok := seenAgents[binding.agentName]; ok {
			return nil, fmt.Errorf("dispatch: duplicate agent identity %q", binding.agentName)
		}
		seenAgents[binding.agentName] = struct{}{}
		bindings = append(bindings, binding)
	}
	return bindings, nil
}

// The two lane-binding syntaxes: the historical one, and the extended one
// whose fourth segment names the fallback queue lanes the binding polls after
// its own queue lane.
const (
	dispatchLaneBindingSyntax         = "<queueLane>:<laneProfile>[:<agentName>]"
	dispatchLaneBindingFallbackSyntax = "<queueLane>:<laneProfile>[:<agentName>[:<fallbackQueueLane>[,<fallbackQueueLane>...]]]"
)

// parseDispatchFallbackQueueLanes parses a comma-separated list of fallback
// queue lanes. Every entry is trimmed, and a blank entry is rejected: it
// would name a queue lane that does not exist.
func parseDispatchFallbackQueueLanes(value string) ([]string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil, nil
	}
	parts := strings.Split(value, ",")
	lanes := make([]string, 0, len(parts))
	for _, part := range parts {
		lane := strings.TrimSpace(part)
		if lane == "" {
			return nil, errors.New("a fallback queue lane must not be blank")
		}
		lanes = append(lanes, lane)
	}
	return lanes, nil
}

// validateRebaseFallbackIsolation rejects a fallback queue lane on a binding
// that is a dedicated rebase executor. That executor polls its own queue lane
// and nothing else: the rebase-only intake contract is declared for the lane
// it polls, so a fallback lane would hand it ordinary work from another lane
// and break the isolation the rebase lane exists for. A rebase-capable
// binding keeps its fallbacks: it declares the capability without the
// rebase-only work scope, so it still serves ordinary work.
func validateRebaseFallbackIsolation(bindings []dispatchBinding, rebaseExecutors map[string]bool) error {
	for _, binding := range bindings {
		if len(binding.fallbackQueueLanes) == 0 {
			continue
		}
		if rebaseExecutors[binding.agentName] {
			return fmt.Errorf("dispatch: binding %q is a dedicated rebase executor and cannot poll fallback queue lanes (%s); rebase polling stays on its own queue lane", binding.agentName, strings.Join(binding.fallbackQueueLanes, ", "))
		}
	}
	return nil
}

func validDispatchAgentName(name string) bool {
	if name == "" {
		return false
	}
	for _, r := range name {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '.' || r == '_' || r == '-') {
			return false
		}
	}
	return true
}

// resolveRebaseExecutors settles which configured Dispatch bindings are the
// rebase executors (#796). The designation must resolve to exactly one
// binding, because the two failure modes are silent and opposite: a stale
// name that matches nothing leaves the rebase-only intake contract
// undeclared, so the rebase lane executes ordinary issue work, while an
// ambiguous name arms every binding that shares it, so Dispatch refuses
// ordinary work for the whole queue lane. Startup fails on both rather than
// guessing which the deployment meant.
//
// --dispatch-rebase-lane names the queue lane of the binding and stays as a
// deprecated alias; --dispatch-rebase-executor names the binding's Dispatch
// agent identity directly and is the only form that stays unambiguous when
// one queue lane carries several bindings. The two forms cannot be combined:
// one designation must have one reading.
func resolveRebaseExecutors(bindings []dispatchBinding, lanes, executors []string) (map[string]bool, error) {
	if len(lanes) > 0 && len(executors) > 0 {
		return nil, fmt.Errorf("dispatch: --dispatch-rebase-lane and --dispatch-rebase-executor cannot be combined; name every rebase executor agent with --dispatch-rebase-executor")
	}
	resolved := make(map[string]bool, len(lanes)+len(executors))
	for _, lane := range lanes {
		value := strings.TrimSpace(lane)
		matched := make([]dispatchBinding, 0, 1)
		for _, binding := range bindings {
			if binding.queueLane == value {
				matched = append(matched, binding)
			}
		}
		switch len(matched) {
		case 0:
			return nil, fmt.Errorf("dispatch: --dispatch-rebase-lane %q matches no configured binding; the rebase-only intake contract is not declared and REBASE work runs as ordinary work", value)
		case 1:
			resolved[matched[0].agentName] = true
		default:
			return nil, fmt.Errorf("dispatch: --dispatch-rebase-lane %q matches %d configured bindings (%s); every one of them would declare the rebase-only intake contract, so Dispatch refuses ordinary work for the whole queue lane; name the rebase executor agents with --dispatch-rebase-executor", value, len(matched), dispatchBindingAgentNames(matched))
		}
	}
	for _, executor := range executors {
		value := strings.TrimSpace(executor)
		matched := make([]dispatchBinding, 0, 1)
		for _, binding := range bindings {
			if binding.agentName == value {
				matched = append(matched, binding)
			}
		}
		switch len(matched) {
		case 0:
			return nil, fmt.Errorf("dispatch: --dispatch-rebase-executor %q matches no configured binding agent; the rebase-only intake contract is not declared and REBASE work runs as ordinary work", value)
		case 1:
			resolved[matched[0].agentName] = true
		default:
			// resolveDispatchBindings already rejects duplicate agent
			// identities, so the configured bindings can never reach this
			// branch; it keeps the resolution honest for any caller that
			// assembles bindings of its own.
			return nil, fmt.Errorf("dispatch: --dispatch-rebase-executor %q matches %d configured bindings (%s); the rebase executor must name exactly one agent identity", value, len(matched), dispatchBindingAgentNames(matched))
		}
	}
	return resolved, nil
}

// declaresRebaseCapability reports whether the Dispatch agent identity must
// declare the rebase-only intake contract (#796). The bare connector and the
// binding that owns its identity poll the same agent, so both read this one
// answer: an agent that is a rebase executor must never poll once with the
// scope and once without it.
func declaresRebaseCapability(executors map[string]bool, agentName string) bool {
	return executors[strings.TrimSpace(agentName)]
}

// resolveRebaseCapables settles which configured Dispatch bindings declare
// the rebase-executor capability without the rebase-only work scope (#886).
// The designation must resolve to exactly one binding, for the same silent
// failure shape as resolveRebaseExecutors: a stale name that matches nothing
// leaves the capability undeclared, so REBASE work claimed on the binding's
// lane stays undiscovered, while an ambiguous name arms every binding that
// shares it. Startup fails on both rather than guessing which the deployment
// meant.
func resolveRebaseCapables(bindings []dispatchBinding, capables []string) (map[string]bool, error) {
	resolved := make(map[string]bool, len(capables))
	for _, capable := range capables {
		value := strings.TrimSpace(capable)
		matched := make([]dispatchBinding, 0, 1)
		for _, binding := range bindings {
			if binding.agentName == value {
				matched = append(matched, binding)
			}
		}
		switch len(matched) {
		case 0:
			return nil, fmt.Errorf("dispatch: --dispatch-rebase-capable %q matches no configured binding agent; the binding never declares the rebase-executor capability and REBASE work claimed on its lane stays undiscovered", value)
		case 1:
			resolved[matched[0].agentName] = true
		default:
			// resolveDispatchBindings already rejects duplicate agent
			// identities, so the configured bindings can never reach this
			// branch; it keeps the resolution honest for any caller that
			// assembles bindings of its own.
			return nil, fmt.Errorf("dispatch: --dispatch-rebase-capable %q matches %d configured bindings (%s); a rebase-capable binding must name exactly one agent identity", value, len(matched), dispatchBindingAgentNames(matched))
		}
	}
	return resolved, nil
}

// validateRebaseDesignations rejects an agent identity declared both as a
// rebase-only executor and as rebase-capable (#886). The executor's
// rebase-only work scope declines ordinary work while the capable
// declaration arms the same identity to keep its ordinary lane, so which
// declaration wins would silently decide whether the lane strands its own
// fix work. Startup fails on the conflict instead of guessing.
func validateRebaseDesignations(rebaseExecutors, rebaseCapables map[string]bool) error {
	for agent := range rebaseCapables {
		if rebaseExecutors[agent] {
			return fmt.Errorf("dispatch: agent %q is declared both --dispatch-rebase-executor and --dispatch-rebase-capable; a rebase-only executor cannot also serve ordinary work", agent)
		}
	}
	return nil
}

// declaresRebaseCapable reports whether the Dispatch agent identity must
// declare the rebase-executor capability without the rebase-only work scope
// (#886). The bare connector and the binding that owns its identity poll the
// same agent, so both read this one answer: an agent that is rebase-capable
// must declare the capability on both polls.
func declaresRebaseCapable(capables map[string]bool, agentName string) bool {
	return capables[strings.TrimSpace(agentName)]
}

// dispatchBindingAgentNames renders the agent identities of the given
// bindings as a comma-separated list, for the startup errors that have to
// name every binding a designation would have armed.
func dispatchBindingAgentNames(bindings []dispatchBinding) string {
	names := make([]string, 0, len(bindings))
	for _, binding := range bindings {
		names = append(names, binding.agentName)
	}
	return strings.Join(names, ", ")
}

// looksLikeRebaseExecutor reports whether any of the given names reads like
// the identity of a rebase executor (#796). It is a drift heuristic, not a
// decision: a binding that looks like a rebase executor but was not declared
// as one silently declines every REBASE handout, which reads as a rebase
// lane that idles. Startup warns about the drift instead of arming a binding
// the operator never designated.
func looksLikeRebaseExecutor(names ...string) bool {
	for _, name := range names {
		for _, segment := range strings.FieldsFunc(name, func(r rune) bool {
			return r == '-' || r == '.' || r == '_' || r == ' '
		}) {
			if strings.EqualFold(segment, "rebase") {
				return true
			}
		}
	}
	return false
}

// ownershipInput carries the startup configuration the deployment-ownership
// boundary is settled from (#632).
type ownershipInput struct {
	owned            []string
	secureMode       bool
	runNamespace     string
	podNamespace     string
	discoveryEnabled bool
}

// resolveOwnership settles the deployment-ownership boundary (#632) into the
// namespaces the reconciler acts on and the namespaces the manager may
// watch. An explicit --owned-namespace list is authoritative. Otherwise a
// secure-mode controller owns exactly its run namespace, and a legacy
// controller with no list owns every namespace — the backward-compatible
// single-controller default. The startup surface must agree with the
// boundary: secure mode's runs live in --run-namespace, and discovery
// materializes CoderRuns in the operator namespace, so a boundary that
// excludes either would strand every run that source can ever produce.
// The watched set adds the operator namespace, where bootstrap LaneProfiles
// and discovery state live even when runs do not.
func resolveOwnership(input ownershipInput) (owned []string, watched []string, err error) {
	seen := map[string]bool{}
	for _, namespace := range input.owned {
		namespace = strings.TrimSpace(namespace)
		if msgs := validation.IsDNS1123Label(namespace); len(msgs) > 0 {
			return nil, nil, fmt.Errorf("--owned-namespace %q is not a valid namespace name: %s", namespace, strings.Join(msgs, "; "))
		}
		if seen[namespace] {
			continue
		}
		seen[namespace] = true
		owned = append(owned, namespace)
	}
	if input.secureMode {
		runNamespace := strings.TrimSpace(input.runNamespace)
		if runNamespace == "" {
			return nil, nil, fmt.Errorf("secure mode requires --run-namespace")
		}
		if len(owned) == 0 {
			owned = []string{runNamespace}
		} else if !seen[runNamespace] {
			return nil, nil, fmt.Errorf("secure mode: --run-namespace %q must be among the --owned-namespace values; a secure controller never reconciles runs outside its run namespace, so an ownership boundary that excludes it would admit nothing", runNamespace)
		}
	}
	if input.discoveryEnabled && len(owned) > 0 {
		if input.podNamespace == "" || !containsNamespace(owned, input.podNamespace) {
			return nil, nil, fmt.Errorf("discovery sources materialize CoderRuns in the operator namespace %q, which the ownership boundary %q does not own; deploy the operator inside an owned namespace or drop the boundary", input.podNamespace, strings.Join(owned, ","))
		}
	}
	if len(owned) > 0 {
		watched = append(watched, owned...)
		if input.podNamespace != "" && !containsNamespace(watched, input.podNamespace) {
			watched = append(watched, input.podNamespace)
		}
	}
	return owned, watched, nil
}

func containsNamespace(namespaces []string, namespace string) bool {
	for _, candidate := range namespaces {
		if candidate == namespace {
			return true
		}
	}
	return false
}

// laneProfileMetricNamespaces settles the LaneProfile scope of the lane
// metrics: the owned run namespaces, plus the operator namespace when the
// bootstrap seam is configured (#837). The bootstrap reconciler writes every
// managed LaneProfile to POD_NAMESPACE, so a lane it manages must be reported
// even when the ownership boundary keeps the operator namespace out of the
// owned run namespaces. A name shared across the consulted namespaces is
// deduped by the collector; an already-owned operator namespace is not
// duplicated, and an empty operator namespace adds nothing — the bootstrap
// setup fails closed on it separately. An empty ownership boundary stays
// unscoped: the cluster-wide list already sees the operator namespace.
func laneProfileMetricNamespaces(owned []string, operatorNamespace string, bootstrapEnabled bool) []string {
	if !bootstrapEnabled || len(owned) == 0 {
		return owned
	}
	namespace := strings.TrimSpace(operatorNamespace)
	if namespace == "" || containsNamespace(owned, namespace) {
		return owned
	}
	return append(append([]string{}, owned...), namespace)
}

// bootstrapManagedLanes adapts the bootstrap provider into the live
// lane-name filter the lane metrics apply to a shared operator namespace
// (#837): only the profiles this release's provider actually manages seed
// the gauges, so a side-by-side release sharing POD_NAMESPACE never
// advertises a neighbor's bootstrap lanes. The provider re-reads the config
// file on every call, so a rotated ConfigMap keeps the filter in step with
// the reconciler's next pass.
func bootstrapManagedLanes(provider *bootstrap.FileProvider) func(ctx context.Context) (map[string]bool, error) {
	return func(ctx context.Context) (map[string]bool, error) {
		profiles, err := provider.Profiles(ctx)
		if err != nil {
			return nil, err
		}
		names := make(map[string]bool, len(profiles))
		for i := range profiles {
			names[profiles[i].Name] = true
		}
		return names, nil
	}
}

// cronLane pairs one LaneProfile with the schedules targeting it.
type cronLane struct {
	lane      string
	schedules []cron.Schedule
}

// cronLaneGroups buckets validated schedules by lane, preserving a
// deterministic first-appearance order so startup registration is stable.
func cronLaneGroups(schedules []cron.Schedule) []cronLane {
	var groups []cronLane
	index := make(map[string]int)
	for _, schedule := range schedules {
		if at, ok := index[schedule.Lane]; ok {
			groups[at].schedules = append(groups[at].schedules, schedule)
			continue
		}
		index[schedule.Lane] = len(groups)
		groups = append(groups, cronLane{lane: schedule.Lane, schedules: []cron.Schedule{schedule}})
	}
	return groups
}

func dispatchPRStateChecker(observer controller.WorldObserver) (dispatch.PullRequestStateChecker, error) {
	githubObserver, ok := observer.(couriergithub.Observer)
	if !ok || githubObserver.Client == nil {
		return nil, dispatch.ErrPRStateCheckerNeeded
	}
	return dispatch.PullRequestStateCheckerFunc(func(ctx context.Context, repo string, number int) (dispatch.PullRequestState, error) {
		parts := strings.Split(repo, "/")
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return dispatch.PullRequestState{}, fmt.Errorf("invalid repository %q", repo)
		}
		// Resolve the destination per repository through the loaded registry,
		// so a Dispatch-tracked pull request on an Enterprise registration is
		// read from that registration's host, never the GitHub.com default (#377).
		client, err := githubObserver.ClientForRepository(repo)
		if err != nil {
			return dispatch.PullRequestState{}, err
		}
		pull, err := client.GetPullRequest(ctx, parts[0], parts[1], number)
		if err != nil {
			return dispatch.PullRequestState{}, err
		}
		return dispatch.PullRequestState{State: pull.State, Merged: strings.TrimSpace(pull.MergedAt) != ""}, nil
	}), nil
}

// observerDisabled reports whether no usable observer was wired: a nil
// interface, a typed-nil pointer, or a clientless github.Observer. A plain
// == nil comparison alone would miss the typed nil inside a non-nil
// interface. The check only gates the startup log; the converter helpers
// below decide usability per capability.
func observerDisabled(observer controller.WorldObserver) bool {
	switch value := observer.(type) {
	case nil:
		return true
	case couriergithub.Observer:
		return value.Client == nil
	default:
		rv := reflect.ValueOf(observer)
		return rv.Kind() == reflect.Ptr && rv.IsNil()
	}
}

// githubObserver builds the operator's own forge read identity. The registry
// (nil outside secure mode) is carried onto the observer so every observation
// read — post-review PR state, existing-PR head resolution, Dispatch PR state,
// and merge observation — resolves its destination through the registration
// serving the repository rather than the GitHub.com default (#377). The
// trusted reviewer policy (nil keeps the human-only default) is carried for
// the no-change review settlement reading (#1117). The credential pair is the
// one settled by resolveOperatorForgeCredential.
func githubObserver(ctx context.Context, reader client.Reader, namespace, credentialSecret, credentialKey string, registry *forge.Registry, trustedReviewers *controller.TrustedReviewerPolicy) (controller.WorldObserver, error) {
	token, err := loadGitHubToken(ctx, reader, namespace, credentialSecret, credentialKey)
	if err != nil {
		return nil, err
	}
	if token == "" {
		return nil, nil
	}
	githubClient, err := couriergithub.New(token)
	if err != nil {
		return nil, err
	}
	return couriergithub.Observer{Client: githubClient, Registrations: registry, TrustedReviewers: trustedReviewers}, nil
}

// resolveOperatorForgeCredential settles the Secret name and key the trusted
// operator reads its own forge credential from. The observer-only seam wins
// over the legacy flags; the legacy pair-fallback chain
// (--github-credential-secret then --git-credential-secret, and the matching
// token-key chain) is unchanged. The seam is atomic: a key without a seam
// Secret would silently re-key a legacy Secret, so it is rejected. The seam
// is never carried onto executor.PodConfig, so a Secret named only there is
// structurally absent from legacy and model-controlled pod injection (#638).
func resolveOperatorForgeCredential(observerSecret, observerKey, githubSecret, githubKey, gitSecret, gitKey string) (secret, key string, err error) {
	if strings.TrimSpace(observerKey) != "" && strings.TrimSpace(observerSecret) == "" {
		return "", "", fmt.Errorf("--observer-credential-key requires --observer-credential-secret")
	}
	secret = strings.TrimSpace(observerSecret)
	if secret == "" {
		secret = strings.TrimSpace(githubSecret)
	}
	if secret == "" {
		secret = strings.TrimSpace(gitSecret)
	}
	key = strings.TrimSpace(observerKey)
	if key == "" {
		key = strings.TrimSpace(githubKey)
	}
	if key == "" {
		key = strings.TrimSpace(gitKey)
	}
	return secret, key, nil
}

// resolveWorkItemCommentCredential validates the explicitly configured
// work-item comment credential pair (#727). Unlike the read credential, this
// identity has no fallback chain: the pair is exactly the two flags, empty
// disables the announcement, and a key without its Secret would silently
// re-key some other Secret, so it is a startup error rather than a runtime
// surprise.
func resolveWorkItemCommentCredential(secret, key string) error {
	if strings.TrimSpace(key) != "" && strings.TrimSpace(secret) == "" {
		return fmt.Errorf("--work-item-comment-credential-key requires --work-item-comment-credential-secret")
	}
	return nil
}

// loadGitHubToken reads the resolved operator forge credential from the named
// Secret. An empty Secret name means the deployment configured no credential
// at all: the helper returns an empty token with no error, so callers that
// can run without the credential treat it as disabled while callers that
// cannot fail fast on the empty token. The fallback chain that settles which
// Secret and key to read lives in resolveOperatorForgeCredential.
func validateGitHubAppSecretIsolation(auth couriergithub.InstallationAuth, observerSecret, githubSecret, gitSecret, executorEnvSecret, gatewaySecret, workItemSecret, evidenceSecret, admissionSecret, readSecret string, registry *forge.Registry, operatorNamespace string) error {
	appSecret := strings.TrimSpace(auth.PrivateKeySecret)
	for _, exposed := range []struct{ name, flag string }{
		{observerSecret, "--observer-credential-secret"},
		{githubSecret, "--github-credential-secret"},
		{gitSecret, "--git-credential-secret"},
		{executorEnvSecret, "--executor-environment-secret"},
		{gatewaySecret, "--model-gateway-key-secret"},
		{workItemSecret, "--work-item-comment-credential-secret"},
		{evidenceSecret, "--evidence-intake-key-secret"},
		{admissionSecret, "--contribute-admission-key-secret"},
		{readSecret, "--contribute-read-key-secret"},
	} {
		if appSecret != "" && appSecret == strings.TrimSpace(exposed.name) {
			return fmt.Errorf("GitHub App private-key Secret %q must not also be used by %s", appSecret, exposed.flag)
		}
	}
	for _, registration := range registry.Registrations() {
		for purpose, ref := range registration.Credentials {
			if strings.TrimSpace(ref.SecretName) == appSecret {
				return fmt.Errorf("GitHub App private-key Secret %q must not be referenced by provider %q credential purpose %q in operator namespace %q", appSecret, registration.Name, purpose, operatorNamespace)
			}
		}
	}
	return nil
}

func loadGitHubAppAuth(ctx context.Context, reader client.Reader, namespace string, appID, installationID int64, owner, secretName, secretKey, endpoint string) (*couriergithub.InstallationAuth, error) {
	secretName = strings.TrimSpace(secretName)
	owner = strings.TrimSpace(owner)
	configured := appID != 0 || installationID != 0 || owner != "" || secretName != ""
	if !configured {
		return nil, nil
	}
	if appID <= 0 || installationID <= 0 || owner == "" || secretName == "" {
		return nil, fmt.Errorf("GitHub App authentication requires --github-app-id, --github-app-installation-id, --github-app-owner, and --github-app-private-key-secret")
	}
	namespace = strings.TrimSpace(namespace)
	if namespace == "" {
		return nil, fmt.Errorf("POD_NAMESPACE is required when GitHub App authentication is configured")
	}
	secretKey = strings.TrimSpace(secretKey)
	if secretKey == "" {
		secretKey = "private-key.pem"
	}
	var secret corev1.Secret
	if err := reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: secretName}, &secret); err != nil {
		return nil, fmt.Errorf("read GitHub App private-key Secret %s/%s: %w", namespace, secretName, err)
	}
	block, _ := pem.Decode(secret.Data[secretKey])
	if block == nil {
		return nil, fmt.Errorf("GitHub App private-key Secret %s/%s has no valid PEM key", namespace, secretName)
	}
	key, err := x509.ParsePKCS1PrivateKey(block.Bytes)
	if err != nil {
		parsed, parseErr := x509.ParsePKCS8PrivateKey(block.Bytes)
		if parseErr != nil {
			return nil, fmt.Errorf("GitHub App private-key Secret %s/%s has an invalid RSA key", namespace, secretName)
		}
		var ok bool
		key, ok = parsed.(*rsa.PrivateKey)
		if !ok {
			return nil, fmt.Errorf("GitHub App private-key Secret %s/%s must contain an RSA key", namespace, secretName)
		}
	}
	return &couriergithub.InstallationAuth{AppID: appID, InstallationID: installationID, Owner: owner, PrivateKey: key, PrivateKeySecret: secretName, Endpoint: endpoint, Logger: setupLogger{Logger: ctrl.Log.WithName("github-app")}}, nil
}

func loadGitHubToken(ctx context.Context, reader client.Reader, namespace, secretName, secretKey string) (string, error) {
	secretName = strings.TrimSpace(secretName)
	if secretName == "" {
		return "", nil
	}
	namespace = strings.TrimSpace(namespace)
	if namespace == "" {
		return "", fmt.Errorf("POD_NAMESPACE is required when a GitHub credential Secret is configured")
	}
	secretKey = strings.TrimSpace(secretKey)
	if secretKey == "" {
		secretKey = "token"
	}
	var secret corev1.Secret
	if err := reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: secretName}, &secret); err != nil {
		if apierrors.IsNotFound(err) {
			return "", fmt.Errorf("GitHub credential Secret %s/%s: %w", namespace, secretName, err)
		}
		return "", fmt.Errorf("read GitHub credential Secret %s/%s: %w", namespace, secretName, err)
	}
	token, ok := secret.Data[secretKey]
	if !ok || strings.TrimSpace(string(token)) == "" {
		return "", fmt.Errorf("GitHub credential Secret %s/%s has no non-empty %q key", namespace, secretName, secretKey)
	}
	return string(token), nil
}

// loadEvidenceKey reads the evidence intake HMAC key from the named Secret in
// the operator namespace. It fails closed: the intake and the launcher must
// agree on one key, so a missing or empty key is a startup error rather than a
// run that can never persist evidence. The key value never appears in any
// error.
func loadEvidenceKey(ctx context.Context, reader client.Reader, namespace, name string) ([]byte, error) {
	secretName := strings.TrimSpace(name)
	if secretName == "" {
		return nil, fmt.Errorf("evidence intake key Secret name is required")
	}
	namespace = strings.TrimSpace(namespace)
	if namespace == "" {
		return nil, fmt.Errorf("POD_NAMESPACE is required when an evidence intake key Secret is configured")
	}
	var secret corev1.Secret
	if err := reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: secretName}, &secret); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("evidence intake key Secret %s/%s not found: %w", namespace, secretName, err)
		}
		return nil, fmt.Errorf("read evidence intake key Secret %s/%s: %w", namespace, secretName, err)
	}
	key, ok := secret.Data["key"]
	if !ok || strings.TrimSpace(string(key)) == "" {
		return nil, fmt.Errorf("evidence intake key Secret %s/%s has no non-empty %q entry", namespace, secretName, "key")
	}
	return key, nil
}

// loadAdmissionToken reads one contribution-API bearer token from the
// named Secret in the operator namespace (#708, read token #819). label
// names which credential is being loaded so a startup error points at the
// flag the operator actually set.
func loadAdmissionToken(ctx context.Context, reader client.Reader, namespace, label, secretName, secretKey string) (string, error) {
	return loadBearerToken(ctx, reader, namespace, secretName, secretKey, label)
}

// loadBearerToken reads a listener's bearer token from the named Secret in
// the operator namespace. It fails closed like loadEvidenceKey: the listener
// must agree with the deployment on one token, so a missing or empty key is
// a startup error rather than an API that authenticates nothing. The token
// value never appears in any error.
// externalCapacityProjection projects one capacity identity's live posture
// for the read API. A nil registry returns a nil function, so lanes project
// as unrestricted; an identity with no check projects nil.
func externalCapacityProjection(registry *extcap.Registry) func(string) *readapi.ExternalCapacityHealth {
	if registry == nil {
		return nil
	}
	return func(capacityID string) *readapi.ExternalCapacityHealth {
		posture, ok := registry.Posture(capacityID)
		if !ok {
			return nil
		}
		view := &readapi.ExternalCapacityHealth{State: string(posture.State), Reason: posture.Reason}
		if posture.State != extcap.StateUnknown {
			percent := posture.RemainingPercent
			view.RemainingPercent = &percent
		}
		if !posture.ObservedAt.IsZero() {
			observed := metav1.NewTime(posture.ObservedAt)
			view.ObservedAt = &observed
		}
		if !posture.BlockedSince.IsZero() {
			since := metav1.NewTime(posture.BlockedSince)
			view.BlockedSince = &since
		}
		return view
	}
}

func loadBearerToken(ctx context.Context, reader client.Reader, namespace, secretName, secretKey, purpose string) (string, error) {
	secretName = strings.TrimSpace(secretName)
	if secretName == "" {
		return "", fmt.Errorf("%s key Secret name is required", purpose)
	}
	secretKey = strings.TrimSpace(secretKey)
	if secretKey == "" {
		secretKey = "token"
	}
	namespace = strings.TrimSpace(namespace)
	if namespace == "" {
		return "", fmt.Errorf("POD_NAMESPACE is required when a %s key Secret is configured", purpose)
	}
	var secret corev1.Secret
	if err := reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: secretName}, &secret); err != nil {
		if apierrors.IsNotFound(err) {
			return "", fmt.Errorf("%s key Secret %s/%s not found: %w", purpose, namespace, secretName, err)
		}
		return "", fmt.Errorf("read %s key Secret %s/%s: %w", purpose, namespace, secretName, err)
	}
	token, ok := secret.Data[secretKey]
	if !ok || strings.TrimSpace(string(token)) == "" {
		return "", fmt.Errorf("%s key Secret %s/%s has no non-empty %q entry", purpose, namespace, secretName, secretKey)
	}
	return string(token), nil
}

// secureConfig carries the parsed secure-mode flags into buildSecureControl.
type secureConfig struct {
	providersFile    string
	registry         *forge.Registry
	runNamespace     string
	harnessImage     string
	controlImage     string
	laneRuntimeImage string
	probeImage       string
	cacheService     string
	cachePort        int
	gatewayURL       string
	gatewayKeySecret string
	gatewayKeyName   string
	gatewayCIDR      string
	gatewayPort      int
	// completionAdvisoryMode and completionAdvisoryModel carry the
	// deployment's advisory independent completion check (#935): the mode
	// and the decision model rendered into every control pod the
	// deployment launches.
	completionAdvisoryMode  string
	completionAdvisoryModel string
	// libdocsURL, libdocsSource, libdocsKeySecret, and libdocsKeyName
	// carry the deployment's trusted library-documentation adapter
	// (#1255) into every control pod; an empty URL disables it.
	libdocsURL              string
	libdocsSource           string
	libdocsKeySecret        string
	libdocsKeyName          string
	observer                controller.WorldObserver
	installationTokenMinter controller.InstallationTokenMinter
	observerSecret          string
	// reviewerIdentity is the forge login the pull-request reviewer posts
	// under; see --pr-reviewer-identity and SecureConfig.ReviewerIdentity
	// (#755).
	reviewerIdentity         string
	rebaseModelAssist        bool
	rebaseAssistMaxFileBytes int
	rebaseAssistMaxDiffBytes int
	legacyGitSecret          string
	legacyAPISecret          string
	executorEnvSecret        string
	operatorNS               string
	restConfig               *rest.Config
	tokenReviewRole          string
	// skillRegistry is the loaded deployment skill bundle registry, nil when
	// no bundles are registered; the secure control then fails closed on any
	// lane selecting skills (#658).
	skillRegistry *skills.Registry
}

const (
	defaultsHarnessImage = "ghcr.io/misospace/courier-harness:latest"
	// defaultLeaderElectionID is the historical lease name. A second release
	// sharing the operator namespace configures a distinct ID; separate
	// operator namespaces already isolate the lease (#632).
	defaultLeaderElectionID = "courier.misospace.dev"
	// defaultBrokerTokenReviewClusterRole is the historical chart-rendered
	// ClusterRole name a side-by-side release overrides to avoid the fixed
	// cluster-scoped collision (#632).
	defaultBrokerTokenReviewClusterRole = topology.TokenReviewClusterRole
	// defaultsProbeImage pins the network-probe image by digest. The probe
	// decides whether a node passes preflight, so a republished tag must not
	// change the code that decides it. The chart's secure.probeImage must
	// carry the same reference; cmd/main_test.go fails the build when the
	// two drift apart or either loses its digest.
	defaultsProbeImage = "busybox:1.38@sha256:850f8d5ddea5167d5818f023fbbf809d9dcffc9d3c844e597e26b27b401ab7d5"
	// startupReadTimeout bounds the pre-start credential Secret reads so a
	// stalled API server surfaces as a setup error instead of a silent hang.
	startupReadTimeout = 30 * time.Second
)

// loadForgeRegistry reads and validates the deployment's provider registry
// file. The registry is loaded once in main so the same settled configuration
// routes both secure admission and the operator's own observation reads (#377).
func loadForgeRegistry(path string) (*forge.Registry, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read forge providers file: %w", err)
	}
	return forge.Load(data, "github")
}

// resolveGlobalTrustBinding validates that the registration the global trust
// posture (#1180) binds to can serve the owner scope, so startup never accepts
// a binding whose intended approvals cannot settle. A deployment that loaded a
// forge provider registry must name one of its registrations, and that
// registration's serves patterns must be able to reach the owner. A
// registry-less deployment — the legacy topology, whose single forge endpoint
// is the observer client's own destination — has no registry to name, so it
// must bind to the legacy registration that endpoint is served under; the
// owner scope still filters the repositories the posture reaches.
func resolveGlobalTrustBinding(registry *forge.Registry, owner, registration string) error {
	if registry == nil {
		if registration != forge.LegacyRegistration {
			return fmt.Errorf("--trust-pr-reviewer-registration is %q: no forge provider registry is loaded, so the global posture can bind only to %q, the registration the deployment's own forge endpoint is served under; enable secure mode with --forge-providers-file to bind to a registry registration", registration, forge.LegacyRegistration)
		}
		return nil
	}
	var bound *forge.Registration
	registrations := registry.Registrations()
	for i := range registrations {
		if registrations[i].Name == registration {
			bound = &registrations[i]
			break
		}
	}
	if bound == nil {
		return fmt.Errorf("registration %q is not in the forge provider registry", registration)
	}
	if !bound.ServesOwner(owner) {
		return fmt.Errorf("registration %q serves no repository under owner %q: the binding cannot reach the owner scope", registration, owner)
	}
	return nil
}

// validateSkillBundleRegistration rejects a registry whose bundles could not
// be mounted into a run's pods. A bundle's registered source is the absolute
// path its content is mounted at inside the run's control and worker pods, so
// the registration has to be mountable before any run selects it: two bundles
// at one path would mount twice, and a bundle at a path the operator's own
// pods own would shadow that volume.
func validateSkillBundleRegistration(registry *skills.Registry) error {
	bundles := registry.Bundles()
	sources := make([]topology.SkillSource, 0, len(bundles))
	for _, bundle := range bundles {
		sources = append(sources, topology.SkillSource{Name: bundle.Name, Source: bundle.Source})
	}
	return topology.ValidateSkillSources(sources)
}

// buildSecureControl validates the provider registry (preloaded by main, or
// loaded from the providers file for callers that wire it directly), rejects
// registrations that reference a credential exposed to coordinator pods
// through any pod-injection flag — the legacy credential Secrets or the
// executor environment Secret (the §9 taint rule, enforced where the
// deployment configuration is knowable), keeps the observer-only credential
// seam structurally separate from every pod-exposed Secret (#638), and
// assembles the secure control.
func buildSecureControl(config secureConfig) (*controller.SecureControl, error) {
	if config.registry == nil && strings.TrimSpace(config.providersFile) == "" {
		return nil, fmt.Errorf("secure mode requires --forge-providers-file")
	}
	if strings.TrimSpace(config.runNamespace) == "" {
		return nil, fmt.Errorf("secure mode requires --run-namespace")
	}
	registry := config.registry
	if registry == nil {
		var err error
		registry, err = loadForgeRegistry(config.providersFile)
		if err != nil {
			return nil, err
		}
	}
	tainted := map[string]string{}
	for _, exposed := range []struct{ secret, flag string }{
		{strings.TrimSpace(config.legacyGitSecret), "--git-credential-secret"},
		{strings.TrimSpace(config.legacyAPISecret), "--github-credential-secret"},
		{strings.TrimSpace(config.executorEnvSecret), "--executor-environment-secret"},
	} {
		if exposed.secret != "" {
			if _, ok := tainted[exposed.secret]; !ok {
				tainted[exposed.secret] = exposed.flag
			}
		}
	}
	for _, registration := range registry.Registrations() {
		for purpose, ref := range registration.Credentials {
			if exposure, ok := tainted[strings.TrimSpace(ref.SecretName)]; ok {
				return nil, fmt.Errorf(
					"provider %q credential purpose %q references Secret %q, which is exposed to coordinator pods through %s: a credential exposed to any model-controlled pod is tainted and must not back a secure registration",
					registration.Name, purpose, ref.SecretName, exposure)
			}
		}
	}
	observerSecret := strings.TrimSpace(config.observerSecret)
	if exposure, ok := tainted[observerSecret]; observerSecret != "" && ok {
		return nil, fmt.Errorf(
			"observer credential Secret %q is also exposed to coordinator pods through %s: the observer seam must name a Secret no legacy or model-controlled pod injects, so a deployment that shares one must drop that injection for it",
			observerSecret, exposure)
	}
	observer, ok := config.observer.(couriergithub.Observer)
	if !ok || observer.Client == nil {
		return nil, fmt.Errorf("secure mode requires an operator forge credential for admission-time provider reads: configure --observer-credential-secret, --github-app-id with --github-app-installation-id and --github-app-private-key-secret, or a legacy credential Secret")
	}
	if config.restConfig == nil {
		return nil, fmt.Errorf("secure mode requires an API server connection for access reviews")
	}
	if config.rebaseModelAssist && strings.TrimSpace(config.gatewayURL) == "" {
		return nil, fmt.Errorf("--rebase-model-assist in secure mode requires --model-gateway-url: the control pod's model gateway is the assist transport")
	}
	clientset, err := kubernetes.NewForConfig(config.restConfig)
	if err != nil {
		return nil, fmt.Errorf("build access-review client: %w", err)
	}
	harnessImage := strings.TrimSpace(config.harnessImage)
	if harnessImage == "" {
		harnessImage = defaultsHarnessImage
	}
	// Empty is preserved, never defaulted here: the control pod falls back to
	// the harness image at render time, and a binary-level default would make
	// that fallback unreachable (#1184).
	controlImage := strings.TrimSpace(config.controlImage)
	// Empty is preserved, never defaulted here: the legacy fallback to the
	// harness image is laneLaunchSpec's decision at resolution time, and a
	// binary-level default would make that fallback unreachable (#721).
	laneRuntimeImage := strings.TrimSpace(config.laneRuntimeImage)
	probeImage := strings.TrimSpace(config.probeImage)
	if probeImage == "" {
		probeImage = defaultsProbeImage
	}
	return &controller.SecureControl{
		Config: controller.SecureConfig{
			RunNamespace:             strings.TrimSpace(config.runNamespace),
			Registry:                 registry,
			HarnessImage:             harnessImage,
			ControlImage:             controlImage,
			LaneRuntimeImage:         laneRuntimeImage,
			ProbeImage:               probeImage,
			CacheService:             strings.TrimSpace(config.cacheService),
			CachePort:                int32(config.cachePort),
			GatewayCIDR:              strings.TrimSpace(config.gatewayCIDR),
			GatewayPort:              int32(config.gatewayPort),
			GatewayURL:               strings.TrimSpace(config.gatewayURL),
			GatewayKeySecret:         strings.TrimSpace(config.gatewayKeySecret),
			GatewayKeyName:           strings.TrimSpace(config.gatewayKeyName),
			CompletionAdvisoryMode:   strings.TrimSpace(config.completionAdvisoryMode),
			CompletionAdvisoryModel:  strings.TrimSpace(config.completionAdvisoryModel),
			LibDocsURL:               strings.TrimSpace(config.libdocsURL),
			LibDocsSource:            strings.TrimSpace(config.libdocsSource),
			LibDocsKeySecret:         strings.TrimSpace(config.libdocsKeySecret),
			LibDocsKeyName:           strings.TrimSpace(config.libdocsKeyName),
			TokenReviewClusterRole:   strings.TrimSpace(config.tokenReviewRole),
			Skills:                   config.skillRegistry,
			ReviewerIdentity:         strings.TrimSpace(config.reviewerIdentity),
			RebaseModelAssist:        config.rebaseModelAssist,
			RebaseAssistMaxFileBytes: config.rebaseAssistMaxFileBytes,
			RebaseAssistMaxDiffBytes: config.rebaseAssistMaxDiffBytes,
			InstallationTokenMinter:  config.installationTokenMinter,
			LiveProbes:               true,
			Kubernetes:               clientset,
			OperatorNamespace:        strings.TrimSpace(config.operatorNS),
			Providers: func(ctx context.Context, registration *forge.Registration) (controller.AdmissionProvider, error) {
				// Admission reads use the operator's own read identity. The
				// registration's credential reference is never resolved here.
				// Each registration's endpoint decides the destination: the
				// client is rebuilt against it rather than reused from the
				// observer's GitHub.com default, so a GitHub Enterprise
				// registration's admission reads never leave for the public
				// API.
				client, err := observer.Client.WithBaseURL(registration.Endpoint)
				if err != nil {
					return controller.AdmissionProvider{}, fmt.Errorf("provider %q endpoint %q is not usable: %w", registration.Name, registration.Endpoint, err)
				}
				provider := couriergithub.NewProvider(
					forge.ProviderConfig{Name: registration.Name, Endpoint: registration.Endpoint},
					client)
				return controller.AdmissionProvider{Provider: provider, Policy: provider, HeadLister: provider}, nil
			},
		},
		// The reviewer's remediation handoff (#755) is read through the same
		// registry-routed forge observer every other operator-side PR read
		// uses; an empty ReviewerIdentity keeps this read dark.
		ReviewHandoffs: observer,
	}, nil
}
