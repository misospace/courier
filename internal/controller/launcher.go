package controller

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/broker"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/forge"
	"github.com/misospace/courier/internal/topology"
)

var (
	ErrLauncherClientRequired = errors.New("coordinator launcher: client is required")
	// ErrLauncherAPIReaderRequired is returned by Validate when the uncached
	// API reader is unwired: the collision verification is a liveness check
	// that gates PhaseRunning, so production use must fail fast at startup
	// rather than silently falling back to cached state.
	ErrLauncherAPIReaderRequired = errors.New("coordinator launcher: APIReader is required so the collision verification reads the API server directly and never falls back to cached state")
	// ErrEvidenceConfiguration is returned when evidence intake is
	// half-configured: the URL and the HMAC key must be set together, so a
	// partial setup fails closed instead of minting tokens the intake cannot
	// verify.
	ErrEvidenceConfiguration = errors.New("coordinator launcher: evidence intake requires both a service URL and an HMAC key")
	// ErrEvidenceRunUIDRequired is returned when evidence is configured but
	// the run has no UID: the run UID is part of the token's binding, and an
	// empty UID mints a token the intake can never verify from its live read
	// of the run.
	ErrEvidenceRunUIDRequired = errors.New("coordinator launcher: evidence tokens require the run UID")
	// ErrProvisioningInFlight is returned when Launch could not establish a
	// live, run-owned coordinator pod at the slot name. Three shapes fit
	// here, and each one means "stay Claimed, do not record Running":
	//
	//   - The create collided with a pod that is being torn down
	//     (DeletionTimestamp != nil). The slot is held by a pod whose
	//     disappearance is in flight.
	//   - The follow-up read of the existing pod failed (NotFound, a
	//     transient API error, or a Forbidden). The slot's live state
	//     could not be verified; recording Running would re-introduce the
	//     false-running transition #217 exists to prevent.
	//   - The follow-up read returned a pod not owned by this run's UID
	//     (no controller Courier OwnerReference bound to the run's UID).
	//     A pod sitting at the deterministic name but tied to another
	//     run incarnation — or to no run at all — must not be silently
	//     adopted as "idempotently live."
	//
	// The follow-up read goes through the uncached API reader, not the
	// informer cache: a cached pod predating a deletion timestamp the API
	// server already carries must not resolve the collision to success.
	//
	// The reconciler treats this as "stay Claimed, requeue", the same
	// shape as the secure topology's in-flight signal; the pod's delete
	// event normally wakes the next reconcile, with a bounded requeue as
	// the backstop. Only a follow-up read that returns a run-owned pod
	// not being torn down resolves the collision to a successful,
	// idempotent Launch; a completed-but-not-yet-deleted owned pod also
	// resolves it, and the observation path terminalizes it with a single
	// charge as before.
	ErrProvisioningInFlight = errors.New("coordinator launcher: provisioning in flight; slot could not be verified as a live run-owned pod")
)

// ErrGuardTeardownPending reports a terminal run's guard teardown that has
// requested the guard pod's deletion but has not yet observed its absence:
// the caller must requeue and retry, because an accepted delete is not a
// termination and the guard pod can still serve until the object is gone.
var ErrGuardTeardownPending = errors.New("legacy git guard teardown is unfinished: the guard pod is still present")

// ProvisioningCollisionError reports that Launch collided with a run-owned
// coordinator pod whose deletion is already in flight (DeletionTimestamp
// set) and which has not gone away. It satisfies errors.Is against
// ErrProvisioningInFlight so existing handling is unchanged.
type ProvisioningCollisionError struct {
	// PodName is the deterministic slot name of the blocking pod.
	PodName string
	// PodUID is the UID of the blocking pod.
	PodUID string
	// Since is the blocking pod's DeletionTimestamp.Time: how long the pod
	// has been terminating.
	Since time.Time
}

func (e *ProvisioningCollisionError) Error() string {
	return fmt.Sprintf("coordinator launcher: run-owned pod %s (uid %s) has been terminating since %s; the slot stays held until its deletion completes",
		e.PodName, e.PodUID, e.Since.UTC().Format(time.RFC3339))
}

func (e *ProvisioningCollisionError) Is(target error) bool { return target == ErrProvisioningInFlight }

// CoordinatorLauncher creates the ephemeral coordinator Pod for an admitted
// run. The runtime configuration is deployment-specific; the default is the
// temporary headless OpenCode shim.
type CoordinatorLauncher struct {
	Client client.Client
	// APIReader reads the API server directly, bypassing the informer
	// cache. The AlreadyExists collision verification is a liveness check
	// that gates PhaseRunning, so it must see the API server's current
	// state: a cached pod predating a deletion timestamp would resolve a
	// terminating slot to a successful launch, the exact false-running
	// transition #217 exists to prevent. Validate rejects a nil reader at
	// production startup; when nil the collision read falls back to the
	// cached client, which serves only direct-construction tests.
	APIReader client.Reader
	Scheme    *runtime.Scheme
	Pod       executor.PodConfig
	Executor  executor.Executor
	// Sources resolves the adapter owning a run by its persisted source name.
	// A contribute-mode run's objective lives in that source's own context, so
	// the launch asks the owning adapter to translate it into the source-neutral
	// goal input rather than decoding source-owned context here (#624). Nil
	// means no contribute run can launch, which its launch fails closed.
	Sources *SourceRegistry
	// PRHeadResolver resolves the pinned pull request's live identity
	// through the configured forge capability. A fix-pr run's coordinator
	// pod is pinned to the pull request's live target ref resolved here —
	// the launch's own pull-request read, never a forge-specific CLI. This
	// launcher runs where secure control is not wired, and secure admission
	// is the only writer of a persisted publication policy, so the launch
	// path has no base it could project from persisted state: the launch
	// reads the request itself and pins the base the request targets now.
	// Nil means no forge read is possible at all, and a fix-pr run then
	// fails its launch closed rather than guessing a base.
	PRHeadResolver ExistingPRHeadResolver
	// EvidenceURL is the intake endpoint handed to coordinator pods for
	// failure-evidence capture. Empty leaves capture disabled.
	EvidenceURL string
	// EvidenceKey is the HMAC key that signs the per-incarnation token
	// minted in Launch.
	EvidenceKey []byte
	// InstallationGit, when set, switches every launched legacy coordinator
	// pod to GitHub App installation-token git credentials (#871, enforced
	// by #902): the launch mints the run's repository-scoped tokens into its
	// credentials Secret, provisions the run-scoped identity allowed exactly
	// one named-Secret get (consumed by the pod's git egress guard, never by
	// the model container), and hands the pod builder the App-mode git
	// contract. Nil keeps static deployments byte-identical: no mint, no
	// Secret, no identity, and the static COURIER_GIT_* pair exactly as
	// before.
	InstallationGit *InstallationGitOptions
	// GitGuardEgressCIDRs enables the per-run git-guard egress policy for
	// legacy App-mode runs (#919): the guard pod may reach these
	// operator-provided forge CIDRs, while the coordinator policy explicitly
	// refuses them and preserves other TCP 443 destinations. The API endpoint
	// is admitted separately for credential reads; non-443 coordinator egress
	// remains refused. Nil leaves static and secure launches unchanged.
	GitGuardEgressCIDRs     []string
	GitGuardKubernetesAPIIP string
}

// baseUnverifiedReason marks the permanent launch rejection of a fix-pr run
// whose base could not be verified: the launcher has no pull-request
// resolver, the resolution failed, or the resolved pull request names no
// base ref. The class is about the unresolved base, not about any stored
// publication policy field's state, so it never borrows the PolicyCorrupt
// class.
const baseUnverifiedReason = "BaseUnverified"

// Validate fails fast when the launcher is wired for production without an
// uncached API reader, mirroring the reconciler's SetupWithManager guard:
// a future wiring path that forgets the injection must not quietly
// re-introduce the cached-view false-running risk #217 removed.
// Direct-construction tests that omit the reader keep working through
// Launch's runtime fallback; production wiring calls this at startup
// instead.
func (l *CoordinatorLauncher) Validate() error {
	if l == nil || l.APIReader == nil {
		return ErrLauncherAPIReaderRequired
	}
	return nil
}

// Launch implements LaunchFunc. The run is already Claimed when this method
// is called, so a transient failed create is returned to the reconciler, which
// releases the claim back to Pending. A permanent, actionable deployment
// failure — a rendered pod spec the API server rejects outright, with the
// coordinator slot proven empty — returns a *SecureNeedsHumanError instead,
// and the reconciler terminalizes the run from that class on this path.
// Phase transitions are the reconciler's to write through the status contract;
// the launcher only creates the pod.
func (l *CoordinatorLauncher) Launch(ctx context.Context, run *courierv1alpha1.CoderRun) error {
	if l == nil || l.Client == nil {
		return ErrLauncherClientRequired
	}
	if run == nil {
		return executor.ErrNilRun
	}
	// The intake URL is trimmed once so surrounding whitespace from a flag
	// value never reaches the pod: url.Parse rejects a leading space, so an
	// untrimmed value would dead-end capture with no operator-side signal.
	intakeURL := strings.TrimSpace(l.EvidenceURL)
	// A URL without a key (or a key without a URL) would hand the intake a
	// token it cannot route, so a half-configured launcher fails closed
	// before any API read.
	if (intakeURL != "" || l.EvidenceKey != nil) && (intakeURL == "" || len(l.EvidenceKey) == 0) {
		return ErrEvidenceConfiguration
	}
	// A malformed intake URL would only surface when the run's evidence is
	// POSTed, so reject it before any cluster read or pod creation.
	if intakeURL != "" {
		if err := executor.ValidateEvidenceURL(intakeURL); err != nil {
			return err
		}
	}
	var lane courierv1alpha1.LaneProfile
	if err := l.Client.Get(ctx, client.ObjectKey{Namespace: run.Namespace, Name: run.Spec.Lane}, &lane); err != nil {
		return err
	}
	// Permanent lane misconfiguration: sizing that could never launch fails
	// the run NeedsHuman before the coordinator pod is built or created.
	if err := lane.Spec.ValidateResources(); err != nil {
		return secureNeedsHuman(laneConfigReason, "lane profile %q: %v", lane.Name, err)
	}
	// A lane selecting skills requires the secure path, which resolves and
	// pins them against the deployment registry (#658); the legacy
	// coordinator has no registry seam, so honoring the selection here would
	// silently launch skillless work. Fail closed as a permanent lane
	// misconfiguration rather than running without what the lane asked for.
	if len(lane.Spec.Skills) > 0 {
		return secureNeedsHuman(laneConfigReason, "lane %q selects skills (%s); legacy mode cannot honor a skill selection — skills require secure mode", lane.Name, strings.Join(lane.Spec.Skills, ", "))
	}
	// The nonce is minted here, per build, because the pod UID does not
	// exist until the API server assigns it after create: the intake needs a
	// per-incarnation secret before the pod exists, so it cannot be derived
	// from the pod itself.
	podConfig := l.Pod
	if intakeURL != "" || l.EvidenceKey != nil {
		// The run UID is part of the token's binding; an empty UID mints a
		// token the intake can never verify, so reject it before minting.
		if run.UID == "" {
			return ErrEvidenceRunUIDRequired
		}
		nonce, err := executor.NewEvidenceNonce()
		if err != nil {
			return err
		}
		podConfig.EvidenceURL = intakeURL
		podConfig.EvidenceToken = executor.EvidenceToken(l.EvidenceKey, run.Namespace, run.Name, string(run.UID), nonce)
		podConfig.EvidenceNonce = hex.EncodeToString(nonce)
	}
	criteria, err := criteriaEnvelope(run)
	if err != nil {
		return err
	}
	podConfig.Criteria = criteria
	// A contribute run's objective is not in the spec: it is the admitted
	// context its own source wrote. The launch resolves that context through the
	// owning adapter and hands the source-neutral input to the pod builder, so
	// the coordinator goal is rendered from what was admitted and a relaunch
	// renders the identical goal (#624). Core never decodes source context, and
	// a run whose context cannot be decoded terminalizes before any pod is
	// rendered rather than launching with no objective.
	contribution, err := launchContribution(l.Sources, run)
	if err != nil {
		return err
	}
	podConfig.Contribution = contribution
	// Model-assisted rebase resolution is authorized per hand-out by the
	// source's grant, never by deployment configuration alone (#924).
	if podConfig.RebaseModelAssist && run.Spec.Mode == courierv1alpha1.ModeRebase {
		podConfig.RebaseModelAssist = launchRebaseModelGrant(l.Sources, run)
	}
	// A fix-pr run's coordinator pod must carry the pinned pull request's
	// live target ref, never the deployment default: the run repairs a
	// request that was opened against that base, and a stacked or fork
	// request names a base the default does not. The ref is resolved here
	// through the same identity-checked forge capability the controller
	// wires for admissions — never a forge-specific CLI. This read is the
	// launch's own, not a projection of persisted state: this launcher
	// runs where secure control is absent, and secure admission — the only
	// writer of a persisted publication policy, including its base —
	// serves the secure launch path, so nothing on this launch path names
	// the request's base; the controller's head resolution persists only
	// the run's head branch, repository, and commit. The launch-time read
	// is deliberate rather than incidental even so: the executor's startup
	// guard fails closed on any mismatch, so a base observed earlier would
	// terminalize a request that merely moved base instead of following it
	// to the base it targets now. A resolve-issue run keeps the
	// deployment default.
	// A rebase run is pinned to the same live base: its whole contract is a
	// replay onto the pull request's own target ref (#715), so an unpinned
	// default base would rebase against a branch the request never named.
	if run.Spec.Mode == courierv1alpha1.ModeFixPR || run.Spec.Mode == courierv1alpha1.ModeRebase {
		base, err := l.resolveFixPRBase(ctx, run)
		if err != nil {
			return err
		}
		podConfig.BaseBranch = base
	}
	// App-mode git credentials for legacy guard pods (#871, #919): the mint
	// identity is proven and the run's installation-token document is on the
	// API server before either pod is rendered, so git cannot start against a
	// credential its launch refused to mint. Identity and ownership refusals
	// are permanent; mint and write failures stay ordinary retryable errors.
	if l.InstallationGit != nil {
		if l.InstallationGit.Minter == nil {
			return secureNeedsHuman("InstallationTokenOwner",
				"legacy App-mode git credentials are configured without an installation-token minter")
		}
		installBase, installWork, installOwner, installConfig, err := l.legacyGitInstallationIdentity(run)
		if err != nil {
			return err
		}
		if err := l.ensureLegacyInstallationTokenCredential(ctx, run, installBase, installWork, installOwner, installConfig); err != nil {
			return err
		}
		podConfig.InstallationGit = installConfig
	}
	builder := executor.NewPodBuilder(podConfig)
	builder.Executor = l.Executor
	pod, err := builder.Build(run, &lane)
	if err != nil {
		return err
	}

	// The isolated legacy observer's run-scoped identity — ServiceAccount,
	// Role, RoleBinding — is provisioned and ownership-verified BEFORE the
	// coordinator pod can begin execution (#327 single-writer guarantee).
	// The API server resolves the ServiceAccount at create time, so a
	// foreign same-named identity must never be admitted under, and Role or
	// RoleBinding provisioning must never fail only after a live writer
	// already exists. The same ensure is idempotent: retries and collision
	// adoption re-verify existing run-owned resources instead of adopting
	// anything unowned.
	if pod.Annotations[executor.ObserverContractAnnotation] == executor.ObserverContractVersion {
		// The run-scoped identity must be on the pod before it is created;
		// setting it afterwards would not persist, and the observer would
		// run as the namespace default SA with no access to its own pod.
		pod.Spec.ServiceAccountName = legacyObserverResourceName(run.Name)
		if err := l.ensureLegacyObserverResources(ctx, run, pod); err != nil {
			return l.provisioningFailure(ctx, pod, err)
		}
	}
	// An App-mode pod's credential-read identity — its ServiceAccount when
	// the observer is not already the pod identity, plus the Role granting
	// exactly one get on the run's credentials Secret and its RoleBinding —
	// is provisioned and ownership-verified before the coordinator can begin
	// execution, on the same ensure-or-refuse contract as the observer's.
	if podConfig.InstallationGit != nil {
		if err := l.ensureLegacyGitCredentialsResources(ctx, run, pod); err != nil {
			return l.provisioningFailure(ctx, pod, err)
		}
	}
	// The per-run git guard (#919) is provisioned for every App-mode launch:
	// the guard Pod and its Service replace the #902 sidecar as the credential
	// boundary, so they must exist before the coordinator pod — the same
	// no-moment argument #908 recorded for its policy — and both survive
	// coordinator relaunches, garbage-collected with the run. The two network
	// policies render only when the deployment opted in with CIDRs, and the
	// coordinator policy is provisioned first so no coordinator container can
	// run while a direct forge path is still open. A deployment that
	// configured CIDRs against a non-App-mode run still fails closed before
	// any pod exists: a policy set that does not match the credential
	// boundary would be a silent half-enforcement.
	if podConfig.InstallationGit != nil {
		if len(l.GitGuardEgressCIDRs) > 0 {
			if strings.TrimSpace(l.GitGuardKubernetesAPIIP) == "" || parseGitGuardAPIIP(l.GitGuardKubernetesAPIIP) == nil {
				return secureNeedsHuman("GitGuardPolicyAPI", "legacy git-guard egress requires a valid Kubernetes API endpoint IP")
			}
			if err := l.ensureGitGuardEgressPolicy(ctx, run); err != nil {
				return l.provisioningFailure(ctx, pod, err)
			}
		}
		if err := l.ensureGitGuardPodPolicy(ctx, run); err != nil {
			return l.provisioningFailure(ctx, pod, err)
		}
		if err := l.ensureGitGuardService(ctx, run); err != nil {
			return l.provisioningFailure(ctx, pod, err)
		}
		podConfig.GitGuardServiceAccountName = legacyGitCredentialsResourceName(run.Name)
		guard, err := executor.BuildGitGuardPod(run, &lane, podConfig)
		if err != nil {
			return err
		}
		if err := l.ensureGitGuardPod(ctx, run, guard); err != nil {
			if apierrors.IsInvalid(err) {
				if !l.slotEmpty(ctx, pod) {
					return ErrProvisioningInFlight
				}
				return secureNeedsHuman("GitGuardPodAdmission", "the API server rejected the git-guard pod %s: %v", guard.Name, err)
			}
			// Claim-safety is judged against the coordinator slot, never the
			// guard pod: a guard-ensure failure left the coordinator slot
			// untouched, so a permanent guard refusal (a foreign same-named
			// pod) must still surface as its NeedsHuman class instead of
			// wedging the claim against a guard pod that will never be
			// adopted.
			return l.provisioningFailure(ctx, pod, err)
		}
		if err := l.requireGitGuardRunning(ctx, run, guard.Name); err != nil {
			return err
		}
	} else if len(l.GitGuardEgressCIDRs) > 0 {
		return secureNeedsHuman("GitGuardPolicyApp", "legacy git-guard egress CIDRs require an App-mode coordinator pod")
	}
	err = l.Client.Create(ctx, pod)
	if err == nil {
		return nil
	}
	if !apierrors.IsAlreadyExists(err) {
		if apierrors.IsInvalid(err) {
			// The rendered spec itself is refused, and requeueing cannot
			// change it: the lane configures something the API server
			// rejects outright. The class is conditional on the slot, because
			// validation runs before the API server's existence check: a slot
			// an earlier attempt of this still-Claimed run already filled
			// answers Invalid rather than AlreadyExists, and a live writer
			// may occupy it. Terminalizing there would take the run out from
			// under that writer — a NeedsHuman run is no longer observed —
			// so the permanent class applies only to a slot proven empty.
			// A Forbidden or quota denial stays an ordinary error — a quota
			// or an RBAC grant can be raised later, so a requeue is the right
			// answer there.
			if !l.slotEmpty(ctx, pod) {
				return ErrProvisioningInFlight
			}
			return secureNeedsHuman("PodAdmission",
				"the API server rejected the coordinator pod %s: %v", pod.Name, err)
		}
		// A failed create is normally claim-safe, but an ambiguous failure
		// (a timeout after the API server persisted the pod, or a pod left
		// at the deterministic name by an earlier attempt of this still-
		// Claimed run) must not release the source claim while a writer may
		// occupy the slot.
		return l.provisioningFailure(ctx, pod, err)
	}
	// The create collided with an existing pod. Three shapes are possible
	// and each one must surface as "stay Claimed, do not record Running":
	//
	//   - The follow-up Get fails (NotFound, transient, Forbidden). The
	//     slot's live state is unverified; treating that as success would
	//     re-introduce the false-running transition #217 exists to
	//     prevent, because the reconciler would then write Running over a
	//     slot we have no proof is occupied by a live coordinator.
	//   - The existing pod carries DeletionTimestamp: the slot is being
	//     torn down and the next reconcile could terminalize a freshly
	//     relaunched run as Failed off the dying pod's own termination,
	//     or charge a second infrastructure loss if the pod vanishes
	//     before the wedge path observes it. When the dying pod is
	//     run-owned the error is the typed ProvisioningCollisionError —
	//     still matching ErrProvisioningInFlight, so the stay-Claimed
	//     shape is unchanged — carrying the pod identity and deletion
	//     timestamp so the reconciler can bound how long a stuck
	//     deletion may hold the slot (#560).
	//   - The existing pod is not owned by this run's UID (no controller
	//     OwnerReference whose UID is the run's). The deterministic slot
	//     name can collide with stale or unrelated state — including a
	//     live coordinator left by a deleted-and-recreated CoderRun of
	//     the same name — and silently adopting such a pod as
	//     "idempotently live" would bind the run to an arbitrary
	//     coordinator.
	//
	// A run-owned existing pod not being torn down is the only case that
	// resolves the collision to a successful, no-second-charge Launch: the
	// resource boundary was already idempotent and resumeClaimed will
	// finish the admission in its next pass.
	var existing corev1.Pod
	getErr := l.collisionReader().Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: pod.Name}, &existing)
	switch {
	case getErr != nil:
		// Could not verify the slot's live state (NotFound is the
		// common race: the pod was deleted between the Create and the
		// follow-up Get; transient API errors fall here too). Stay
		// Claimed and let the bounded requeue / pod watch resolve it.
		return ErrProvisioningInFlight
	case existing.DeletionTimestamp != nil && podOwnedByRunUID(&existing, run.UID):
		// A run-owned pod whose deletion is in flight still holds the
		// deterministic slot. The stay-Claimed shape is unchanged, but the
		// typed error lets the reconciler bound the wait (#560).
		return &ProvisioningCollisionError{
			PodName: existing.Name,
			PodUID:  string(existing.UID),
			Since:   existing.DeletionTimestamp.Time,
		}
	case existing.DeletionTimestamp != nil:
		return ErrProvisioningInFlight
	case !podOwnedByRunUID(&existing, run.UID):
		return ErrProvisioningInFlight
	}
	// The observer resources were ensured and verified above, before the
	// create that produced this collision; the adopted run-owned slot is
	// fully provisioned.
	return nil
}

// resolveFixPRBase resolves the live target ref of the pull request the run
// was admitted against, through the configured forge capability. The
// resolution fails the launch closed whenever the base stays unverified: a
// missing resolver, a failed resolution, and a resolved pull request that
// names no base ref all mean the run's base is unknown, and an unknown base
// must never become the deployment default — a coordinator launched against
// the default would repair the pull request under a base it does not name.
// A transient availability failure is the one exception: the read never
// completed, so it proves nothing about the base and the run is retried
// rather than terminalized (#455).
func (l *CoordinatorLauncher) resolveFixPRBase(ctx context.Context, run *courierv1alpha1.CoderRun) (string, error) {
	if l.PRHeadResolver == nil {
		return "", secureNeedsHuman(baseUnverifiedReason,
			"no pull-request resolver is wired, so the base of pull request #%d of %s/%s cannot be verified; the launcher refuses to launch with a substituted default branch",
			run.Spec.Ref, run.Namespace, run.Name)
	}
	head, err := l.PRHeadResolver.ResolveHead(ctx, run)
	if err != nil {
		if forge.IsTransientAvailability(err) {
			// The read never completed, so the base was never observed:
			// the reconciler releases the claim and retries, and the run
			// is never launched against an unverified base (#455).
			return "", err
		}
		return "", secureNeedsHuman(baseUnverifiedReason,
			"the base of pull request #%d of %s/%s could not be resolved: %v; the launcher refuses to launch with a substituted default branch",
			run.Spec.Ref, run.Namespace, run.Name, err)
	}
	base := strings.TrimSpace(head.BaseRef)
	if base == "" {
		return "", secureNeedsHuman(baseUnverifiedReason,
			"pull request #%d of %s/%s names no base ref; the launcher refuses to launch with a substituted default branch",
			run.Spec.Ref, run.Namespace, run.Name)
	}
	return base, nil
}

// provisioningFailure classifies a launch failure that happened while the
// coordinator slot's state is in question. Releasing the source claim
// resets the run to Pending and lets another capacity be handed the work —
// safe only while the slot is proven empty. If a pod exists at the slot
// (or its absence cannot be proven through the uncached reader), a writer
// may be live, so the failure surfaces as ErrProvisioningInFlight and the
// run stays Claimed instead of racing a live coordinator for ownership.
func (l *CoordinatorLauncher) provisioningFailure(ctx context.Context, pod *corev1.Pod, cause error) error {
	if l.slotEmpty(ctx, pod) {
		return cause
	}
	return ErrProvisioningInFlight
}

// slotEmpty reports whether the coordinator slot is proven empty through the
// uncached reader. A pod sitting at the name, and an absence the read cannot
// establish at all, both count as occupied: a writer may be live, so the
// caller must not release the claim or terminalize the run.
func (l *CoordinatorLauncher) slotEmpty(ctx context.Context, pod *corev1.Pod) bool {
	var existing corev1.Pod
	err := l.collisionReader().Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: pod.Name}, &existing)
	return apierrors.IsNotFound(err)
}

// collisionReader returns the reader the AlreadyExists collision
// verification goes through, preferring the injected uncached API reader and
// falling back to the cached client. Validate rejects a nil API reader at
// production startup, so the fallback serves only direct-construction tests;
// the liveness decision that gates PhaseRunning never runs against cached
// state in production.
func (l *CoordinatorLauncher) collisionReader() client.Reader {
	if l.APIReader != nil {
		return l.APIReader
	}
	return l.Client
}

// ensureGitGuardEgressPolicy provisions the run's opt-in git-guard egress
// policy before the coordinator pod exists. A create is the normal path. On
// an AlreadyExists collision the existing policy is verified against the run:
// a policy this run does not own is refused — a same-named foreign policy
// must never be adopted or overwritten, because that would enforce an egress
// boundary the deployment did not configure; an owned policy whose spec
// equals the rendered one is accepted as idempotently live; and an owned
// policy whose spec drifted is converged in place to the rendered spec,
// mirroring the secure path's policy convergence, so a rendering change
// reaches runs provisioned before it and no requeue loop wedges the launch.
func parseGitGuardAPIIP(value string) *net.IPNet {
	ip := net.ParseIP(strings.TrimSpace(value))
	if ip == nil {
		return nil
	}
	if v4 := ip.To4(); v4 != nil {
		return &net.IPNet{IP: v4, Mask: net.CIDRMask(32, 32)}
	}
	return &net.IPNet{IP: ip, Mask: net.CIDRMask(128, 128)}
}

func (l *CoordinatorLauncher) ensureGitGuardPodPolicy(ctx context.Context, run *courierv1alpha1.CoderRun) error {
	cidrs, err := topology.ParseGitGuardCIDRs(l.GitGuardEgressCIDRs)
	if err != nil {
		return secureNeedsHuman("GitGuardPolicyCIDRs", "legacy git-guard egress policy CIDRs are invalid: %v", err)
	}
	return l.ensureGitGuardPolicyObject(ctx, run, topology.GitGuardPodNetworkPolicy(run, cidrs, parseGitGuardAPIIP(l.GitGuardKubernetesAPIIP)))
}

func (l *CoordinatorLauncher) ensureGitGuardPolicyObject(ctx context.Context, run *courierv1alpha1.CoderRun, desired *networkingv1.NetworkPolicy) error {
	if desired == nil {
		return secureNeedsHuman("GitGuardPolicyCIDRs", "legacy git-guard egress policy requires CIDRs and a valid Kubernetes API IP")
	}
	if err := l.Client.Create(ctx, desired); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return err
		}
		actual := &networkingv1.NetworkPolicy{}
		if err := l.collisionReader().Get(ctx, client.ObjectKeyFromObject(desired), actual); err != nil {
			return err
		}
		if !resourceOwnedByUID(actual, run.UID) {
			return secureNeedsHuman("GitGuardPolicyOwnership", "NetworkPolicy %q is not owned by this run", desired.Name)
		}
		if !apiequality.Semantic.DeepEqual(desired.Spec, actual.Spec) {
			updated := actual.DeepCopy()
			updated.Spec = *desired.Spec.DeepCopy()
			if err := l.Client.Update(ctx, updated); err != nil {
				return err
			}
		}
	}
	return nil
}

func (l *CoordinatorLauncher) ensureGitGuardEgressPolicy(ctx context.Context, run *courierv1alpha1.CoderRun) error {
	if len(l.GitGuardEgressCIDRs) == 0 {
		return secureNeedsHuman("GitGuardPolicyCIDRs", "legacy git-guard egress policy requires at least one CIDR")
	}
	cidrs, err := topology.ParseGitGuardCIDRs(l.GitGuardEgressCIDRs)
	if err != nil {
		return secureNeedsHuman("GitGuardPolicyCIDRs", "legacy git-guard egress policy CIDRs are invalid: %v", err)
	}
	apiIP := parseGitGuardAPIIP(l.GitGuardKubernetesAPIIP)
	if apiIP == nil {
		return secureNeedsHuman("GitGuardPolicyAPI", "legacy git-guard egress requires a valid Kubernetes API endpoint IP")
	}
	desired := topology.GitGuardEgressPolicy(run, cidrs, apiIP)
	return l.ensureGitGuardPolicyObject(ctx, run, desired)
}

func (l *CoordinatorLauncher) ensureLegacyObserverResources(ctx context.Context, run *courierv1alpha1.CoderRun, pod *corev1.Pod) error {
	name := legacyObserverResourceName(run.Name)
	if err := l.ensureObserverObject(ctx, run.UID, l.observerServiceAccount(run)); err != nil {
		return err
	}
	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Namespace: run.Namespace, Name: name, OwnerReferences: l.observerOwner(run)}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"pods"}, ResourceNames: []string{pod.Name}, Verbs: []string{"get"}}}}
	if err := l.ensureObserverObject(ctx, run.UID, role); err != nil {
		return err
	}
	return l.ensureObserverObject(ctx, run.UID, &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Namespace: run.Namespace, Name: name, OwnerReferences: l.observerOwner(run)}, RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name}, Subjects: []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: name, Namespace: run.Namespace}}})
}

func (l *CoordinatorLauncher) observerOwner(run *courierv1alpha1.CoderRun) []metav1.OwnerReference {
	return []metav1.OwnerReference{{APIVersion: courierv1alpha1.GroupVersion.String(), Kind: "CoderRun", Name: run.Name, UID: run.UID, Controller: boolPtr(true), BlockOwnerDeletion: boolPtr(true)}}
}

func (l *CoordinatorLauncher) observerServiceAccount(run *courierv1alpha1.CoderRun) *corev1.ServiceAccount {
	return &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: run.Namespace, Name: legacyObserverResourceName(run.Name), OwnerReferences: l.observerOwner(run)}, AutomountServiceAccountToken: boolPtr(false)}
}

func (l *CoordinatorLauncher) ensureObserverObject(ctx context.Context, runUID types.UID, desired client.Object) error {
	if err := l.Client.Create(ctx, desired); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return err
		}
		// A same-named leftover from a deleted run must never be adopted:
		// garbage collection will remove it, and until then the launch
		// stays unverified.
		return l.verifyObserverResource(ctx, desired, runUID)
	}
	return nil
}

func (l *CoordinatorLauncher) verifyObserverResource(ctx context.Context, desired client.Object, runUID types.UID) error {
	key := client.ObjectKeyFromObject(desired)
	actual := desired.DeepCopyObject().(client.Object)
	// Ownership is judged through the uncached reader, like the pod-slot
	// gate: Create already hit the API server, so a cached Get could verify
	// a deleted-and-replaced same-named resource against a stale owned view
	// and admit the pod under a live foreign identity.
	if err := l.collisionReader().Get(ctx, key, actual); err != nil {
		return err
	}
	if !resourceOwnedByUID(actual, runUID) {
		return fmt.Errorf("legacy observer resource %s is not owned by run UID %q", key.Name, runUID)
	}
	switch want := desired.(type) {
	case *corev1.ServiceAccount:
		got := actual.(*corev1.ServiceAccount)
		if !reflect.DeepEqual(want.AutomountServiceAccountToken, got.AutomountServiceAccountToken) {
			return fmt.Errorf("legacy observer service account %s has unexpected spec", key.Name)
		}
	case *rbacv1.Role:
		if !reflect.DeepEqual(want.Rules, actual.(*rbacv1.Role).Rules) {
			return fmt.Errorf("legacy observer role %s has unexpected rules", key.Name)
		}
	case *rbacv1.RoleBinding:
		got := actual.(*rbacv1.RoleBinding)
		if !reflect.DeepEqual(want.RoleRef, got.RoleRef) || !reflect.DeepEqual(want.Subjects, got.Subjects) {
			return fmt.Errorf("legacy observer role binding %s has unexpected spec", key.Name)
		}
	}
	return nil
}

func resourceOwnedByUID(obj metav1.Object, uid types.UID) bool {
	for _, ref := range obj.GetOwnerReferences() {
		if ref.UID == uid && ref.Kind == "CoderRun" && ref.Controller != nil && *ref.Controller {
			return true
		}
	}
	return false
}

func legacyObserverResourceName(runName string) string {
	return "courier-observer-" + executor.RunLabelValue(runName)
}

// criteriaEnvelope renders the trusted COURIER_CRITERIA envelope for one run
// from its persisted publication policy (#280): the pinned criterion set —
// re-verified by digest like every other policy field — serialized in the
// broker criterion-set shape. Empty means no set was pinned (fix-pr runs,
// policies admitted before the criterion contract, runs without a persisted
// policy). A corrupt pin fails closed: a run whose envelope cannot be
// trusted never launches with one.
func criteriaEnvelope(run *courierv1alpha1.CoderRun) (string, error) {
	policy := run.Status.PublicationPolicy
	if policy == nil {
		return "", nil
	}
	set, pinned, err := broker.CriterionSetFromPolicy(policy)
	if err != nil {
		return "", fmt.Errorf("launcher: pinned acceptance criteria are corrupt: %w", err)
	}
	if !pinned {
		return "", nil
	}
	encoded, err := json.Marshal(set)
	if err != nil {
		return "", fmt.Errorf("launcher: encode pinned acceptance criteria: %w", err)
	}
	return string(encoded), nil
}
