package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	courier "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/forge"
	"github.com/misospace/courier/internal/reviewhandoff"
	"github.com/misospace/courier/internal/topology"
)

// Requeue delay while waiting for probe pods or terminating topology pods.
const secureRequeueDelay = 2 * time.Second

const installationTokenRefreshLead = 25 * time.Minute

// installationTokenBrokerMargin mirrors the broker's own expiry margin: a
// minted token must outlive the refresh lead plus this margin, or the broker
// would refuse the very credential the operator just wrote.
const installationTokenBrokerMargin = 2 * time.Minute

// GitHub applies an installation token's permissions to every repository the
// token names, so the operator mints one token per pinned repository with
// only the permissions the run's broker needs against that repository. The
// base repository carries the publication surfaces (issue and pull-request
// writes) and the reads that gate them; no contents write, because Courier's
// git policy never pushes to the base. The work repository carries what a git
// fetch and push need plus administration read, which the broker's startup
// preflight requires to establish the work ref's effective protection before
// it serves a push; no issue or pull-request write, because publication
// mutations belong to the base. No merge permission is requested on either.
// The forge-read profile is the separate, read-only mint the model-facing
// /v1/forge/call path is served through: exactly the read surface that
// vocabulary needs — issues for work items and conversation comments, pull
// requests for pull-request, review, and comment reads, checks for CI reads,
// and metadata read, which GitHub requires on every token — plus contents
// read per the forge-read scoping in #894, and never a write scope, so a
// regression in the route vocabulary cannot reach a write-capable credential.
var (
	baseRepoInstallationTokenPermissions = map[string]string{
		"administration": "read",
		"checks":         "read",
		"contents":       "read",
		"issues":         "write",
		"metadata":       "read",
		"pull_requests":  "write",
		"statuses":       "read",
	}
	workRepoInstallationTokenPermissions = map[string]string{
		"administration": "read",
		"contents":       "write",
		"metadata":       "read",
	}
	forgeReadInstallationTokenPermissions = map[string]string{
		"checks":        "read",
		"contents":      "read",
		"issues":        "read",
		"metadata":      "read",
		"pull_requests": "read",
	}
)

// brokerVerdictGrace bounds how long a young control pod is spared the
// broken-topology fence after its broker dies (#680). The broker's death is
// precisely the condition the control's startup capability gate converts into
// a needs-human termination handoff, so a control still inside this window
// may be seconds from recording that verdict; deferring the fence lets a
// deterministic environment failure terminalize in one round instead of
// consuming the crashloop ceiling. The supervisor stays alive for the whole
// window, so no untrusted worker or credentialed broker outlives it, and a
// control that never concludes falls back to the normal fenceAndRelaunch at
// grace expiry.
const brokerVerdictGrace = 90 * time.Second

// +kubebuilder:rbac:groups="",resources=secrets,verbs=create;delete;get;list;update
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=create;delete;get;list
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=create;delete;get;list
// +kubebuilder:rbac:groups="",resources=services,verbs=create;delete;get;list;update
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list
// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=create;delete;get;list;update
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=roles,verbs=create;delete;get;list
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=rolebindings,verbs=create;delete;get;list;update
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=clusterrolebindings,verbs=create;delete;get;list
// +kubebuilder:rbac:groups=authorization.k8s.io,resources=subjectaccessreviews,verbs=create
// +kubebuilder:rbac:groups=authorization.k8s.io,resources=selfsubjectaccessreviews,verbs=create

// LaunchSecure provisions or reconciles one run's secure topology and drives
// it toward a fully running control pod. It is idempotent and resumes from
// live object state, so a crash mid-provisioning is repaired by the next
// reconcile. A returned requeue means provisioning is still in flight; the
// run stays Claimed until the topology is complete.
func (s *SecureControl) LaunchSecure(ctx context.Context, run *courier.CoderRun) (ctrl.Result, error) {
	policy, err := VerifyPersistedPolicy(run)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !run.DeletionTimestamp.IsZero() {
		// A deleting run never starts a replacement.
		return ctrl.Result{}, nil
	}

	relaunch := s.topologyPodsExist(ctx, run)

	// The deployment's own facts are proven before anything is created: a
	// missing operator grant or a run namespace without the restricted Pod
	// Security label is a misconfiguration the operator must fix, and the
	// verdict that says so is what lets the caller bound the retry. Creating
	// the topology first would surface the same misconfiguration as a raw
	// Forbidden from a create — an ordinary error, retried as fast as the API
	// server allowed, which is the churn #644 requires to stop.
	if err := s.checkDeploymentPreconditions(ctx, run); err != nil {
		return ctrl.Result{}, err
	}

	if err := s.provisionStatic(ctx, run, policy); err != nil {
		return ctrl.Result{}, err
	}
	if err := s.ensureFinalizer(ctx, run); err != nil {
		return ctrl.Result{}, err
	}
	// The sizing and worker image are resolved once for the lane-sized pods
	// this pass renders: the preflight proof and the control, worker, and
	// broker pods created below carry the same values, so a concurrent lane
	// update cannot make the admitted spec differ from the created one. Probe
	// pods carry their own fixed sizing on both paths.
	spec, err := s.laneLaunchSpec(ctx, run)
	if err != nil {
		return ctrl.Result{}, err
	}
	if err := s.preflight(ctx, run, policy, relaunch, spec.resources, spec.workerImage); err != nil {
		return ctrl.Result{}, err
	}

	// Broker: ensure Service and pod. A failed broker is replaced in two
	// passes — Service and pod removed first, both recreated only once the
	// old pod is confirmed gone.
	brokerPod, err := s.pod(ctx, run, topology.ComponentBroker)
	if err != nil {
		return ctrl.Result{}, err
	}
	if brokerPod != nil {
		if brokerPod.DeletionTimestamp != nil {
			return ctrl.Result{RequeueAfter: secureRequeueDelay}, nil
		}
		if brokerPod.Status.Phase == corev1.PodFailed {
			if err := s.Client.Delete(ctx, brokerPod); client.IgnoreNotFound(err) != nil {
				return ctrl.Result{}, err
			}
			service := topology.BrokerService(run)
			if err := s.Client.Delete(ctx, service); client.IgnoreNotFound(err) != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: secureRequeueDelay}, nil
		}
	} else {
		if err := s.ensureObject(ctx, topology.BrokerService(run)); err != nil {
			return ctrl.Result{}, err
		}
		registration, err := s.selectedRegistration(run)
		if err != nil {
			return ctrl.Result{}, err
		}
		controlSA, err := s.serviceAccount(ctx, run, topology.ControlSAName(run.Name))
		if err != nil {
			return ctrl.Result{}, err
		}
		var pod *corev1.Pod
		if s.Config.InstallationTokenMinter != nil {
			pod, err = topology.BrokerPodWithInstallationToken(run, s.Config.HarnessImage, registration.Projection(), string(controlSA.UID), spec.resources)
		} else {
			pod, err = topology.BrokerPod(run, s.Config.HarnessImage, registration.Projection(), string(controlSA.UID), spec.resources)
		}
		if err != nil {
			return ctrl.Result{}, err
		}
		if err := s.Client.Create(ctx, pod); err != nil && !apierrors.IsAlreadyExists(err) {
			return ctrl.Result{}, fmt.Errorf("secure topology: create broker pod: %w", err)
		}
	}

	// Worker and control are provisioned as one incarnation round. The worker
	// carries the round's incarnation identifier and public key; control
	// carries the worker's live pod UID. Replacing either side rotates the
	// signing key and re-provisions both, so envelopes signed by a previous
	// incarnation are rejected by construction (§3).
	workerPod, err := s.pod(ctx, run, topology.ComponentWorker)
	if err != nil {
		return ctrl.Result{}, err
	}
	if workerPod != nil && workerPod.DeletionTimestamp != nil {
		return ctrl.Result{RequeueAfter: secureRequeueDelay}, nil
	}
	controlPod, err := s.pod(ctx, run, topology.ComponentCoordinator)
	if err != nil {
		return ctrl.Result{}, err
	}
	if controlPod != nil && controlPod.DeletionTimestamp != nil {
		return ctrl.Result{RequeueAfter: secureRequeueDelay}, nil
	}
	workerCreated := false
	var (
		skillMounts           []topology.SkillMount
		skillBundlesConfigMap string
	)
	if workerPod == nil {
		if controlPod != nil {
			// A control pod without its paired worker is a broken round:
			// fence control so both are recreated together.
			if err := s.Client.Delete(ctx, controlPod); client.IgnoreNotFound(err) != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: secureRequeueDelay}, nil
		}
		if err := s.rotateSigningKey(ctx, run); err != nil {
			return ctrl.Result{}, err
		}
		// The pinned skill bundles are materialized into per-run ConfigMaps
		// before either pod is created: the control and the worker both
		// mount the content, so the ConfigMaps must exist before the first
		// pod of the round starts. A pin that cannot be materialized fails
		// the launch — a pod without the full pinned content is never
		// brought up.
		skillMounts, skillBundlesConfigMap, err = s.materializeRunSkills(ctx, run)
		if err != nil {
			return ctrl.Result{}, err
		}
		incarnation, err := mintIncarnation()
		if err != nil {
			return ctrl.Result{}, err
		}
		publicKey, err := s.signingPublicKey(ctx, run)
		if err != nil {
			return ctrl.Result{}, err
		}
		cache, err := s.cachePin(ctx)
		if err != nil {
			return ctrl.Result{}, err
		}
		workerPod, err = topology.WorkerPod(run, spec.workerImage, incarnation, publicKey, cache, spec.resources, skillMounts)
		if err != nil {
			return ctrl.Result{}, err
		}
		if err := s.Client.Create(ctx, workerPod); err != nil && !apierrors.IsAlreadyExists(err) {
			return ctrl.Result{}, fmt.Errorf("secure topology: create worker pod: %w", err)
		}
		// Re-read for the server-assigned UID.
		if err := s.Client.Get(ctx, types.NamespacedName{Namespace: workerPod.Namespace, Name: workerPod.Name}, workerPod); err != nil {
			return ctrl.Result{}, err
		}
		workerCreated = true
	}
	if controlPod == nil {
		if !workerCreated {
			// The surviving worker belongs to a previous control incarnation.
			// Replacing control rotates the key and re-provisions the round;
			// Fence tears down the surviving worker and the credentialed
			// broker so the next LaunchSecure pass lands a clean round
			// instead of reusing stale material.
			if err := s.Fence(ctx, run); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: secureRequeueDelay}, nil
		}
		controlSA, err := s.serviceAccount(ctx, run, topology.ControlSAName(run.Name))
		if err != nil {
			return ctrl.Result{}, err
		}
		incarnation := workerEnvValue(workerPod, topology.EnvControlPodUID)
		if incarnation == "" {
			// The freshly minted worker was provisioned without the
			// incarnation binding the control pod would replay; fence the
			// surviving round and requeue so a new worker lands from
			// scratch on the next LaunchSecure pass.
			if err := s.Fence(ctx, run); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: secureRequeueDelay}, nil
		}
		invocation, err := s.controlInvocation(ctx, run)
		if err != nil {
			return ctrl.Result{}, err
		}
		gateway, err := s.gatewayConfig(ctx, run)
		if err != nil {
			return ctrl.Result{}, err
		}
		libDocsPerRunSecret, libDocsKeyName, err := s.libDocsKeyConfig(ctx, run)
		if err != nil {
			return ctrl.Result{}, err
		}
		// The control pod's bounded Go build check resolves modules through
		// the same pinned dependency cache the worker carries; an unmaterializable
		// pin fails the launch rather than rendering a control pod whose check
		// would fail closed on every Go module.
		cache, err := s.cachePin(ctx)
		if err != nil {
			return ctrl.Result{}, err
		}
		pod, err := topology.ControlPod(run, topology.ControlInputs{
			Image:                 s.controlImage(),
			Run:                   invocation,
			GatewayURL:            gateway.url,
			GatewayKeyMounted:     gateway.keyMounted,
			ControlSAUID:          string(controlSA.UID),
			WorkerPodUID:          string(workerPod.UID),
			ControlIncarnationUID: incarnation,
			WorkerURL:             "http://" + topology.WorkerServiceDNS(run.Namespace, run.Name) + ":" + fmt.Sprint(topology.WorkerPort),
			BrokerURL:             "https://" + topology.BrokerServiceDNS(run.Namespace, run.Name) + ":8443",
			BrokerStatusURL:       "https://" + topology.BrokerServiceDNS(run.Namespace, run.Name) + ":8444",
			Resources:             spec.resources,
			Skills:                skillMounts,
			SkillBundlesConfigMap: skillBundlesConfigMap,
			Cache:                 cache,
			// The deployment's advisory independent completion check
			// (#935): rendered only when the deployment configured it;
			// the zero pair is the disabled baseline.
			CompletionAdvisoryMode:  s.Config.CompletionAdvisoryMode,
			CompletionAdvisoryModel: s.Config.CompletionAdvisoryModel,
			// The trusted library-documentation adapter (#1255):
			// rendered only when the deployment configured an endpoint;
			// the zero set is the disabled baseline.
			LibDocsURL:       s.Config.LibDocsURL,
			LibDocsSource:    s.Config.LibDocsSource,
			LibDocsKeySecret: libDocsPerRunSecret,
			LibDocsKeyName:   libDocsKeyName,
		})
		if err != nil {
			return ctrl.Result{}, err
		}
		if err := s.Client.Create(ctx, pod); err != nil && !apierrors.IsAlreadyExists(err) {
			return ctrl.Result{}, fmt.Errorf("secure topology: create control pod: %w", err)
		}
	}
	return ctrl.Result{}, nil
}

// EnsureInstallationToken refreshes the run's installation-token Secret when
// its current document is missing or inside the refresh window. The
// steady-state observer calls it between launches; LaunchSecure reaches the
// same ensure through provisionStatic. Errors requeue through the caller's
// normal error backoff: an unrefreshable token fails the broker's affected
// operations closed once it expires, never onto a static credential.
func (s *SecureControl) EnsureInstallationToken(ctx context.Context, run *courier.CoderRun) error {
	return s.ensureInstallationTokenCredential(ctx, run)
}

// InstallationTokenRequeueDelay returns how long the reconciler should wait
// before the pass that refreshes the tokens: the moment the earliest current
// document entry enters its refresh window, or the churn delay when no usable
// document exists yet. This is expiry-driven rotation, not a run timeout.
func (s *SecureControl) InstallationTokenRequeueDelay(ctx context.Context, run *courier.CoderRun) time.Duration {
	secret := &corev1.Secret{}
	if err := s.reader().Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: topology.CredentialsSecretName(run.Name)}, secret); err != nil {
		return secureRequeueDelay
	}
	var document topology.InstallationTokenDocument
	if err := json.Unmarshal(secret.Data[topology.CredKeyInstallationToken], &document); err != nil ||
		document.Version != topology.InstallationTokenDocumentVersion || len(document.Entries) == 0 {
		return secureRequeueDelay
	}
	delay := time.Duration(0)
	for _, entry := range document.Entries {
		for _, expiry := range []time.Time{entry.ExpiresAt, entry.ReadExpiresAt} {
			if expiry.IsZero() {
				continue
			}
			entryDelay := expiry.Add(-installationTokenRefreshLead).Sub(s.now())
			if entryDelay <= 0 {
				return secureRequeueDelay
			}
			if delay == 0 || entryDelay < delay {
				delay = entryDelay
			}
		}
	}
	if delay == 0 {
		return secureRequeueDelay
	}
	return delay
}

// controlInvocation assembles the run context the control pod carries: the
// same executor.Invocation a process executor would receive, built from the
// immutable spec, the current status, and the lane's roles and framing. The
// trusted criterion envelope (#280) travels with it exactly as the legacy
// executor receives it: the identical pinned set, operator-authored.
//
// A contribute-mode run carries its admitted objective in its source's own
// context rather than the spec, so the run's owning adapter translates it into
// the source-neutral input the goal renderer needs (#624). That decode is pure
// durable state, so it is resolved before any API read and a run whose context
// cannot be decoded terminalizes instead of launching a coordinator with no
// objective.
func (s *SecureControl) controlInvocation(ctx context.Context, run *courier.CoderRun) (executor.Invocation, error) {
	contribution, err := launchContribution(s.Sources, run)
	if err != nil {
		return executor.Invocation{}, err
	}
	lane := &courier.LaneProfile{}
	if err := s.Client.Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: run.Spec.Lane}, lane); err != nil {
		return executor.Invocation{}, fmt.Errorf("secure topology: read lane profile %q: %w", run.Spec.Lane, err)
	}
	// The mechanical-only rebase goal rendered here is contingent on the
	// secure topology not running the rebase engine: the control pod never
	// invokes the mechanical resolver, so the narrower contract stays true
	// for what it launches. If secure mode gains rebase support, this call
	// must become assist-aware — the executor pod builder is the
	// assist-aware path today.
	//
	// A fix-pr run launched with a configured reviewer identity first reads
	// that reviewer's machine-readable remediation handoff for the head the
	// run is pinned to (#755). The read goes through the configured forge
	// capability; the payload arrives only after the resolver has matched the
	// forge-reported author and the reviewed head and validated the published
	// contract. No handoff — unset identity, no resolver, no reviewed handoff
	// for this head, or a failed read — degrades to the goal the run rendered
	// before the handoff existed: structured fix input is an improvement on
	// the coordinator's own feedback inspection, never a launch precondition.
	reviewHandoff := ""
	if run.Spec.Mode == courier.ModeFixPR && strings.TrimSpace(s.Config.ReviewerIdentity) != "" && s.ReviewHandoffs != nil {
		policy, err := VerifyPersistedPolicy(run)
		if err != nil {
			return executor.Invocation{}, err
		}
		head := strings.TrimSpace(run.Status.HeadSHA)
		if head == "" {
			head = strings.TrimSpace(policy.HeadAnchorOID)
		}
		if head != "" {
			handoff, found, err := s.ReviewHandoffs.ReviewHandoff(ctx, run.Spec.Repo, run.Spec.Ref, s.Config.ReviewerIdentity, head)
			switch {
			case err != nil:
				// A body the reviewer itself published that fails the
				// published contract is a real defect at the reviewer, not
				// a quiet absence: record it at default verbosity. A failed
				// read is ordinary infrastructure noise and stays verbose.
				if reviewhandoff.IsValidationFailure(err) {
					log.FromContext(ctx).Info("reviewer handoff body failed validation; launching without structured fix input",
						"repo", run.Spec.Repo, "pr", run.Spec.Ref, "error", err.Error())
				} else {
					log.FromContext(ctx).V(1).Info("review handoff read failed; launching without structured fix input",
						"repo", run.Spec.Repo, "pr", run.Spec.Ref, "error", err.Error())
				}
			case found:
				reviewHandoff = handoff
			}
		}
	}
	invocation, err := executor.NewInvocationWithReviewHandoff(run, lane, topology.ControlWorkspacePath, contribution, reviewHandoff)
	if err != nil {
		return executor.Invocation{}, err
	}
	if run.Spec.Mode == courier.ModeRebase || run.Spec.Mode == courier.ModeFixPR {
		// The broker policy pins the provider-canonical repository identity,
		// so the pre-flight and its forge reads use that same spelling.
		if policy := run.Status.PublicationPolicy; policy != nil && strings.TrimSpace(policy.BaseRepo) != "" {
			invocation.Repo = policy.BaseRepo
		}
		invocation.RebaseModelAssist = s.Config.RebaseModelAssist && launchRebaseModelGrant(s.Sources, run)
		invocation.RebaseAssistMaxFileBytes = s.Config.RebaseAssistMaxFileBytes
		invocation.RebaseAssistMaxDiffBytes = s.Config.RebaseAssistMaxDiffBytes
	}
	criteria, err := criteriaEnvelope(run)
	if err != nil {
		return executor.Invocation{}, err
	}
	invocation.Criteria = criteria
	// The pinned skill envelope travels from the run's persisted status,
	// never the live lane (#658): the pin resolved at admission is
	// authoritative, and a lane edit must never reshape what a running or
	// relaunched control was admitted to load. A nil or empty pin set leaves
	// the envelope empty, so absence stays meaningful to the reconstruction
	// boundary.
	if len(run.Status.SkillPins) > 0 {
		encoded, err := json.Marshal(run.Status.SkillPins)
		if err != nil {
			return executor.Invocation{}, fmt.Errorf("secure topology: encode skill pins: %w", err)
		}
		invocation.Skills = string(encoded)
		// The bundle config the pins resolve against (#659) rides the same
		// condition: the deployment mounts the registered bundles.yaml into
		// the run's pods at the documented path, and a run without pins
		// requires no mount. The loader fails closed pre-model when the
		// mount is missing or its content has drifted.
		invocation.SkillBundlesFile = executor.SkillBundlesConfigPath
	}
	return invocation, nil
}

// controlImage resolves the image the control pod renders: the deployment's
// control image when set, otherwise the harness image. The rebase pre-flight's
// bounded Go build check needs the toolchain in the control runtime, so a
// deployment points ControlImage at a Go-capable image.
func (s *SecureControl) controlImage() string {
	if image := strings.TrimSpace(s.Config.ControlImage); image != "" {
		return image
	}
	return s.Config.HarnessImage
}

// laneLaunchSpec is the lane-resolved execution environment one launch pass
// renders: the pod sizing and the worker image.
type laneLaunchSpec struct {
	resources corev1.ResourceRequirements
	// workerImage is the operator-approved execution-environment seam: the
	// lane's RuntimeImage when set, the deployment's lane runtime image
	// otherwise, and the deployment harness image when neither exists. It
	// selects the WORKER image only — the broker always renders the
	// deployment HarnessImage, and the control pod renders ControlImage (the
	// harness image when unset), because they carry Courier's trusted
	// binaries and fixed trust contracts, while the worker is the untrusted
	// execution environment the lane sizes. A selected image must carry
	// /usr/local/bin/courier-worker; the published harness-go image is the
	// shipped contract that layers the harness binaries onto the Go
	// toolchain base.
	workerImage string
}

// laneLaunchSpec reads the run's lane and resolves the sizing and worker
// image every lane-sized pod of this pass carries. Read once per pass and
// reused across the round's renders and the preflight proof.
func (s *SecureControl) laneLaunchSpec(ctx context.Context, run *courier.CoderRun) (laneLaunchSpec, error) {
	lane := &courier.LaneProfile{}
	if err := s.Client.Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: run.Spec.Lane}, lane); err != nil {
		return laneLaunchSpec{}, fmt.Errorf("secure topology: read lane profile %q: %w", run.Spec.Lane, err)
	}
	// A lane whose CPU/memory sizing could never launch — negative or zero
	// quantities — is a permanent configuration error the lane's author must
	// fix: fail here, before any pod is rendered or created, rather than
	// mid-provisioning on a spec the API server rejects.
	if err := lane.Spec.ValidateResources(); err != nil {
		return laneLaunchSpec{}, secureNeedsHuman(laneConfigReason, "lane profile %q: %v", lane.Name, err)
	}
	// The resolution chain is explicit and versionless by default: the lane's
	// own full-string override wins; otherwise the deployment's lane runtime
	// image — the chart ships the harness-go toolchain base at the chart's
	// version, so a chart bump moves every defaulting lane's worker with it
	// (#717) and no deployment has to hand-pin a lane image version; and the
	// deployment harness image remains the last fallback for deployments
	// that configure neither.
	image := strings.TrimSpace(lane.Spec.RuntimeImage)
	if image == "" {
		image = strings.TrimSpace(s.Config.LaneRuntimeImage)
	}
	if image == "" {
		image = s.Config.HarnessImage
	}
	return laneLaunchSpec{resources: lane.Spec.EffectiveResources(), workerImage: image}, nil
}

type gatewayConfig struct {
	url        string
	keyMounted bool
}

// gatewayConfig resolves the deployment-level model-gateway configuration
// for one run's control pod. The URL is configuration; the key travels as a
// per-run Secret copy the operator creates from the deployment's key Secret,
// touching the value only to copy it between Secrets.
func (s *SecureControl) gatewayConfig(ctx context.Context, run *courier.CoderRun) (gatewayConfig, error) {
	out := gatewayConfig{url: s.Config.GatewayURL}
	if out.url == "" {
		return out, nil
	}
	if strings.TrimSpace(s.Config.GatewayKeySecret) != "" {
		if err := s.ensureGatewayKeyCopy(ctx, run); err != nil {
			return out, err
		}
		out.keyMounted = true
	}
	return out, nil
}

// ensureGatewayKeyCopy copies the deployment's model-gateway key into the
// per-run Secret only trusted control mounts. Values move between Secrets
// and are never logged or exposed.
func (s *SecureControl) ensureGatewayKeyCopy(ctx context.Context, run *courier.CoderRun) error {
	existing := &corev1.Secret{}
	err := s.reader().Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: topology.GatewaySecretName(run.Name)}, existing)
	if err == nil {
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("secure topology: read gateway key copy: %w", err)
	}
	parts := strings.SplitN(s.Config.GatewayKeySecret, "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return fmt.Errorf("secure topology: --model-gateway-key-secret must be namespace/name, got %q", s.Config.GatewayKeySecret)
	}
	keyName := s.Config.GatewayKeyName
	if keyName == "" {
		keyName = "key"
	}
	source := &corev1.Secret{}
	if err := s.reader().Get(ctx, types.NamespacedName{Namespace: parts[0], Name: parts[1]}, source); err != nil {
		return fmt.Errorf("secure topology: read gateway key Secret %s: %w", s.Config.GatewayKeySecret, err)
	}
	value, ok := source.Data[keyName]
	if !ok || len(value) == 0 {
		return fmt.Errorf("gateway key Secret %s has no %q key", s.Config.GatewayKeySecret, keyName)
	}
	secret, err := topology.GatewaySecret(run, value)
	if err != nil {
		return err
	}
	if err := s.Client.Create(ctx, secret); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("secure topology: create gateway key copy: %w", err)
	}
	return nil
}

// libDocsKeyConfig resolves the deployment's library-documentation API
// key (#1255) for one run: it copies the key into a per-run Secret only
// trusted control mounts and returns that Secret's name and the key's
// name. An unconfigured URL or key Secret resolves nothing.
func (s *SecureControl) libDocsKeyConfig(ctx context.Context, run *courier.CoderRun) (secretName, keyName string, err error) {
	if strings.TrimSpace(s.Config.LibDocsURL) == "" || strings.TrimSpace(s.Config.LibDocsKeySecret) == "" {
		return "", "", nil
	}
	keyName = strings.TrimSpace(s.Config.LibDocsKeyName)
	if keyName == "" {
		keyName = "key"
	}
	existing := &corev1.Secret{}
	if err := s.reader().Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: topology.LibDocsSecretName(run.Name)}, existing); err == nil {
		return topology.LibDocsSecretName(run.Name), keyName, nil
	} else if !apierrors.IsNotFound(err) {
		return "", "", fmt.Errorf("secure topology: read libdocs key copy: %w", err)
	}
	parts := strings.SplitN(s.Config.LibDocsKeySecret, "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", fmt.Errorf("secure topology: --libdocs-key-secret must be namespace/name, got %q", s.Config.LibDocsKeySecret)
	}
	source := &corev1.Secret{}
	if err := s.reader().Get(ctx, types.NamespacedName{Namespace: parts[0], Name: parts[1]}, source); err != nil {
		return "", "", fmt.Errorf("secure topology: read libdocs key Secret %s: %w", s.Config.LibDocsKeySecret, err)
	}
	value, ok := source.Data[keyName]
	if !ok || len(value) == 0 {
		return "", "", fmt.Errorf("libdocs key Secret %s has no %q key", s.Config.LibDocsKeySecret, keyName)
	}
	secret, err := topology.LibDocsSecret(run, value, keyName)
	if err != nil {
		return "", "", err
	}
	if err := s.Client.Create(ctx, secret); err != nil && !apierrors.IsAlreadyExists(err) {
		return "", "", fmt.Errorf("secure topology: create libdocs key copy: %w", err)
	}
	return topology.LibDocsSecretName(run.Name), keyName, nil
}

// ObserveTopology applies the secure topology's operator-owned observation:
// a terminated control fences its worker; a dead worker or broker is
// infrastructure failure that fences the round and counts against the
// crashloop ceiling. The returned handled value reports whether the caller
// must stop further observation.
func (s *SecureControl) ObserveTopology(ctx context.Context, run *courier.CoderRun, pods []corev1.Pod) (ctrl.Result, bool, error) {
	if !run.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, false, nil
	}
	var control, worker, broker *corev1.Pod
	for i := range pods {
		if pods[i].Labels[topology.LabelProbe] == "true" {
			continue
		}
		switch pods[i].Labels["courier.misospace.dev/component"] {
		case topology.ComponentCoordinator:
			control = &pods[i]
		case topology.ComponentWorker:
			worker = &pods[i]
		case topology.ComponentBroker:
			broker = &pods[i]
		}
	}
	if control == nil {
		// No control pod: provisioning is still in flight (the launch path
		// reconciles it) or the control is missing, which the disappearance
		// backstop confirms against the API server. Either way the launch
		// and liveness paths own the decision, not this observation.
		return ctrl.Result{}, false, nil
	}
	if controlTerminated(control) {
		// The control incarnation is over: fence its worker so no untrusted
		// executor outlives its supervisor, and take the broker's ingress and
		// pod down with it — the broker holds the run's copied credentials and
		// a terminal run is never relaunched; an AwaitingReview, HandedOff, or
		// BlockedExternal run is never reaped either. Run-only material is
		// removed by the ordered finalizer when the CoderRun is deleted. The
		// caller proceeds to the exit-code mapping, which decides the run's
		// phase. The worker
		// or broker may already be gone in the same observation (the guard
		// above requires only the control pod) — an absent pod needs no
		// fencing, which keeps this branch nil-safe.
		if worker != nil && worker.DeletionTimestamp == nil {
			if err := s.Client.Delete(ctx, worker); client.IgnoreNotFound(err) != nil {
				return ctrl.Result{}, true, err
			}
		}
		if err := s.Client.Delete(ctx, topology.BrokerService(run)); client.IgnoreNotFound(err) != nil {
			return ctrl.Result{}, true, err
		}
		if broker != nil && broker.DeletionTimestamp == nil {
			if err := s.Client.Delete(ctx, broker); client.IgnoreNotFound(err) != nil {
				return ctrl.Result{}, true, err
			}
		}
		return ctrl.Result{}, false, nil
	}
	if control.DeletionTimestamp != nil {
		return ctrl.Result{}, false, nil
	}
	// With a live control, a worker or broker that is gone or being removed
	// is infrastructure loss the operator owns (§6): the worker death ends
	// the run's operations, the control cannot work without its worker or
	// publish without its broker, and recovery happens independently of any
	// heartbeat. The round is fenced and relaunched against the crashloop
	// ceiling exactly like a broken pod. This is only reachable after
	// provisioning: ObserveTopology runs for Running runs, and the phase
	// reaches Running only after the launch path has created all three pods,
	// so a missing component here is a post-launch vanishing, not a window
	// the launch path is still filling.
	// The broker-verdict grace (#680): a broken broker while the control is
	// young may be the very condition the control's startup capability gate
	// is converting into a needs-human termination handoff — the broker
	// cannot reach the API server, and that is the verdict the gate reports.
	// Deferring the fence a bounded window lets that verdict land so a
	// deterministic environment failure terminalizes in one round instead of
	// consuming the crashloop ceiling; the supervisor (control) stays alive
	// for the whole window, so the invariant that no untrusted worker or
	// credentialed broker outlives its supervisor holds, and a control that
	// never concludes resumes the normal fenceAndRelaunch at grace expiry. A
	// simultaneous worker loss is plain infrastructure failure and fences
	// immediately, and a control with no recorded coordinator start fails
	// closed toward the fence.
	if control.DeletionTimestamp == nil &&
		worker != nil && worker.DeletionTimestamp == nil &&
		broker != nil && broker.DeletionTimestamp == nil &&
		!topologyBroken(worker) && topologyBroken(broker) &&
		controlWithinBrokerVerdictGrace(control, s.now()) {
		return ctrl.Result{RequeueAfter: secureRequeueDelay}, true, nil
	}
	if worker == nil || broker == nil || worker.DeletionTimestamp != nil || broker.DeletionTimestamp != nil {
		return s.fenceAndRelaunch(ctx, run)
	}
	if topologyBroken(worker) || topologyBroken(broker) {
		return s.fenceAndRelaunch(ctx, run)
	}
	return ctrl.Result{}, false, nil
}

// controlTerminated reports whether the control pod's coordinator container
// has exited.
func controlTerminated(control *corev1.Pod) bool {
	for _, cs := range control.Status.ContainerStatuses {
		if cs.Name == topology.ControlContainerName && cs.State.Terminated != nil {
			return true
		}
	}
	return false
}

// topologyBroken reports a pod that has definitively failed.
func topologyBroken(pod *corev1.Pod) bool {
	if pod.DeletionTimestamp != nil {
		return false // terminating pods are not re-deleted; deletion is in flight
	}
	return pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded
}

// controlWithinBrokerVerdictGrace reports whether the control pod's
// coordinator container is running with a recorded start young enough that
// its startup capability gate may still be converging on the broker-verdict
// termination handoff (#680). A control with no running coordinator container
// or a zero start time fails closed: it is treated as past the grace and
// fences immediately.
func controlWithinBrokerVerdictGrace(control *corev1.Pod, now time.Time) bool {
	for _, cs := range control.Status.ContainerStatuses {
		if cs.Name != topology.ControlContainerName || cs.State.Running == nil {
			continue
		}
		started := cs.State.Running.StartedAt.Time
		if started.IsZero() {
			return false
		}
		return now.Sub(started) < brokerVerdictGrace
	}
	return false
}

// fenceAndRelaunch deletes the run's topology pods and returns the run to
// Claimed for relaunch, honoring the crashloop ceiling exactly like liveness.
// The charge itself is the reconciler's chargeRelaunch; what stays this path's
// own is the ceiling hand-off, which records SecurePreflightFailed rather than
// the reconciler's terminal diagnostic (#223).
//
// Both judgements are destructive, so both are made against the API server's
// own view, never the informer cache (§6): the ceiling is charged against the
// world's counter, and the control pod is deleted as the live object it is. A
// failed live read, a run incarnation that changed under this reconcile, and a
// delete that conflicts with a replacement are all re-observations, never
// charges — the same discipline checkLiveness applies before it reaps.
func (s *SecureControl) fenceAndRelaunch(ctx context.Context, run *courier.CoderRun) (ctrl.Result, bool, error) {
	var fresh courier.CoderRun
	if err := s.reader().Get(ctx, client.ObjectKeyFromObject(run), &fresh); err != nil {
		// A failed live read is not evidence of a loss and not evidence of
		// health; defer rather than charge a cached status.
		return ctrl.Result{RequeueAfter: secureRequeueDelay}, true, nil
	}
	if fresh.UID != run.UID || fresh.Status.Phase != courier.PhaseRunning || !fresh.DeletionTimestamp.IsZero() {
		// The world moved on — a new run incarnation, a phase this path no
		// longer owns, or a deleting run, which never relaunches — so the
		// decision is void and the reconcile re-observes. Handled, because
		// continuing would map the run's exit codes against a world this
		// reconcile no longer owns. No fence is owed here: whatever moved
		// the run out of Running tore the round down on its own reconcile
		// (a terminated control fences its worker and broker, and both
		// ceiling hand-offs fence before they terminalize or charge), and a
		// fence deferred past this one would never run (#215).
		return ctrl.Result{RequeueAfter: secureRequeueDelay}, true, nil
	}
	run = &fresh
	// Fence leaves the control pod in place (see its doc); relaunch needs
	// every component torn down so the next LaunchSecure pass produces a
	// fresh round with a freshly minted signing key.
	controlPod, err := s.podLive(ctx, run, topology.ComponentCoordinator)
	if err != nil {
		return ctrl.Result{}, true, err
	}
	// A live control pod that has already terminated with a validated
	// termination handoff is the run's verdict evidence (#680): the cached
	// pod list this reconcile observed still showed the control running, but
	// the world has moved on. Deleting it would destroy the exit-code
	// mapping's record — the very needs-human verdict the broken broker
	// produced — and charge a crashloop round for a death that needs no
	// relaunch. Preserve the pod, fence the round, and requeue so the next
	// pass maps the handoff and terminalizes the run.
	if controlPod != nil && coordinatorHandoffValid(controlPod) {
		if err := s.Fence(ctx, run); err != nil {
			return ctrl.Result{}, true, err
		}
		return ctrl.Result{RequeueAfter: secureRequeueDelay}, true, nil
	}
	atCeiling := run.Status.Restarts >= crashloopCeiling(s.MaxRestarts)
	// A control object that reports no outcome — terminal phase, no recorded
	// coordinator termination — is inert: it can never tell the reconciler
	// what the run's model did, so the only thing left of it is the evidence.
	// An unrecoverable control object at the ceiling is that evidence and is
	// preserved, not deleted, exactly as the wedge path and the disappearance
	// backstop do (#106). Below the ceiling it is deleted so the deterministic
	// pod name is free for the replacement round.
	//
	// A still-recoverable control object is never preserved, at the ceiling or
	// below: no replacement needs its name withheld, and it records a live
	// round rather than a cause.
	//
	// The nil case is a live read that no longer shows the control pod — it
	// vanished between ObserveTopology's observation and this re-read — so
	// nothing is deleted and nothing is preserved. coordinatorPodUnrecoverable
	// dereferences its argument, hence the guard here rather than at the call.
	inert := controlPod != nil && coordinatorPodUnrecoverable(controlPod)
	deleted := false
	if controlPod != nil && !(atCeiling && inert) {
		if err := s.deleteObservedPod(ctx, controlPod); err != nil {
			if apierrors.IsConflict(err) {
				// The control pod changed between the live read and the
				// delete, so the decision was made on a world that no longer
				// exists: re-observe instead of deleting a replacement by
				// name or charging a loss that did not happen.
				return ctrl.Result{RequeueAfter: secureRequeueDelay}, true, nil
			}
			return ctrl.Result{}, true, err
		}
		deleted = true
	}
	// A delete is not a disappearance: below the ceiling the delete is
	// re-confirmed against the API server before the relaunch is charged,
	// so a finalizer-held control object defers the charge instead of
	// charging a no-op delete for one physical loss. The deferral happens
	// BEFORE the fence, exactly as checkLiveness defers before fencing: the
	// round stays standing, and the disappearance backstop takes both the
	// fence and the deferred charge once the name is provably free. A failed
	// live read is not evidence the name is free and defers too. At the
	// ceiling there is no charge to defer and the hand-off terminalizes in
	// this reconcile.
	//
	// The re-confirmation guards the inert object only, which is exactly the
	// object the disappearance backstop deletes and defers on: a finalizer can
	// hold such an object indefinitely, and it carries no exit the reconciler
	// could mistake for a run outcome. A recoverable control object is not
	// deferred, because a deferred charge leaves the run Running while the
	// pod is torn down — and the next reconcile's exit-code mapping would
	// read the teardown's exit code and terminalize the run instead of
	// relaunching it. That object is charged in place, the run leaves Running
	// immediately, and the launch path re-observes the deterministic name
	// until it is free. (#223)
	if deleted && !atCeiling && inert {
		present, err := coordinatorObjectPresentLive(ctx, s.reader(), run)
		if err != nil || present {
			return ctrl.Result{RequeueAfter: secureRequeueDelay}, true, nil
		}
	}
	if err := s.Fence(ctx, run); err != nil {
		return ctrl.Result{}, true, err
	}
	if atCeiling {
		// The terminal hand-off disarms the control request itself.
		result, err := s.transitionNeedsHuman(ctx, run, "secure topology failed repeatedly and reached the crashloop ceiling")
		return result, true, err
	}
	before := run.DeepCopy()
	chargeRelaunch(run, s.now())
	if err := s.Patcher.patchStatusObserved(ctx, before, run); err != nil {
		return ctrl.Result{}, true, err
	}
	return ctrl.Result{RequeueAfter: secureRequeueDelay}, true, nil
}

// Fence tears the worker and the credentialed broker of the round down:
// the worker pod is deleted, the broker's ingress Service is deleted
// before the broker pod (HARNESS.md §3), and the broker pod is deleted.
// The control pod is intentionally left in place — at the ceiling the
// inert coordinator object is the only record of the cause the
// `NeedsHuman` hand-off keeps (#106), and below the ceiling the relaunch's
// `LaunchSecure` reproduces a fresh control from the persisted policy.
// Callers that are about to re-provision a fresh control pod must delete
// it themselves before invoking Fence (matching `ObserveTopology`'s
// control-terminated branch, which fences the worker and the broker but
// leaves the control pod as the run's last record). It is idempotent: a
// missing or already-deleting object is a no-op.
//
// This is the primitive the operator reaches for whenever the run's
// supervisor is gone or terminal — including the control-loss backstop
// (#215), where the detection reconcile must not leave the untrusted
// executor and the credentialed broker alive just because a later relaunch
// reconcile may never run. A terminal run is never relaunched, and an
// AwaitingReview, HandedOff, or BlockedExternal run is never reaped, so a fence deferred past
// the detection reconcile never runs at all.
func (s *SecureControl) Fence(ctx context.Context, run *courier.CoderRun) error {
	workerPod, err := s.pod(ctx, run, topology.ComponentWorker)
	if err != nil {
		return err
	}
	if workerPod != nil {
		if err := s.Client.Delete(ctx, workerPod); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	// Disable broker ingress before the broker pod: the Service stops
	// routing before the pod stops serving, mirroring the ordering in
	// Revoke and in ObserveTopology's control-terminated branch.
	if err := s.Client.Delete(ctx, topology.BrokerService(run)); client.IgnoreNotFound(err) != nil {
		return err
	}
	brokerPod, err := s.pod(ctx, run, topology.ComponentBroker)
	if err != nil {
		return err
	}
	if brokerPod != nil {
		if err := s.Client.Delete(ctx, brokerPod); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	return nil
}

// Revoke performs the ordered, idempotent revocation sequence for a deleting
// run (HARNESS.md §3): stop worker and control, disable broker ingress and
// delete the broker, then remove run-only keys, RBAC, services, and
// policies. It returns done=true when every object is gone and the finalizer
// may be removed. Each step treats an already-removed object as done, so a
// rerun after a partial failure resumes from live state and never
// re-provisions a grant.
func (s *SecureControl) Revoke(ctx context.Context, run *courier.CoderRun) (bool, error) {
	for _, component := range []string{topology.ComponentCoordinator, topology.ComponentWorker} {
		pod, err := s.pod(ctx, run, component)
		if err != nil {
			return false, err
		}
		if pod == nil {
			continue
		}
		if pod.DeletionTimestamp == nil {
			if err := s.Client.Delete(ctx, pod); client.IgnoreNotFound(err) != nil {
				return false, err
			}
		}
		return false, nil
	}
	brokerPod, err := s.pod(ctx, run, topology.ComponentBroker)
	if err != nil {
		return false, err
	}
	// Disable broker ingress first: the Service stops routing before the pod
	// stops serving and before any run-only material is removed. The Service
	// is deleted on every pass until it is confirmed gone, whether or not the
	// broker pod survives — a partial pass must never report done with broker
	// ingress still routed.
	service := &corev1.Service{}
	err = s.reader().Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: topology.BrokerServiceName(run.Name)}, service)
	serviceDeleted := false
	switch {
	case err == nil:
		if err := s.Client.Delete(ctx, topology.BrokerService(run)); client.IgnoreNotFound(err) != nil {
			return false, err
		}
		serviceDeleted = true
	case apierrors.IsNotFound(err):
		// Already gone: ingress is disabled.
	default:
		return false, err
	}
	if brokerPod != nil {
		if brokerPod.DeletionTimestamp == nil {
			if err := s.Client.Delete(ctx, brokerPod); client.IgnoreNotFound(err) != nil {
				return false, err
			}
		}
		return false, nil
	}
	if serviceDeleted {
		// Ingress is disabled but its removal is not yet confirmed; the next
		// pass resumes from live object state before run-only material is
		// removed.
		return false, nil
	}

	runName := run.Name
	namespace := run.Namespace
	objects := []client.Object{
		secretObject(namespace, topology.BrokerTLSSecretName(runName)),
		secretObject(namespace, topology.SigningSecretName(runName)),
		secretObject(namespace, topology.PolicySecretName(runName)),
		secretObject(namespace, topology.CredentialsSecretName(runName)),
		secretObject(namespace, topology.GatewaySecretName(runName)),
		secretObject(namespace, topology.LibDocsSecretName(runName)),
		// The materialized skill material is per-run content: the config
		// the control pod resolved its pins against, and one content
		// ConfigMap per pinned bundle. The bundle names come from the
		// run's persisted pins, which are the run's own record of what it
		// pinned, so the teardown removes exactly what was created.
		configMapObject(namespace, topology.SkillBundlesConfigMapName(runName)),
		topology.WorkerService(run),
		saObject(namespace, topology.ControlSAName(runName)),
		saObject(namespace, topology.BrokerSAName(runName)),
		saObject(namespace, topology.WorkerSAName(runName)),
		brokerRoleForRun(s, run),
		topology.BrokerRoleBinding(run),
		topology.BrokerTokenReviewBinding(run, s.tokenReviewClusterRole()),
	}
	for _, pin := range run.Status.SkillPins {
		objects = append(objects, configMapObject(namespace, topology.SkillContentConfigMapName(runName, pin.Name)))
	}
	for _, object := range objects {
		if err := s.Client.Delete(ctx, object); client.IgnoreNotFound(err) != nil {
			return false, err
		}
	}
	for _, policy := range topology.NetworkPolicies(run, nil, nil, nil) {
		if err := s.Client.Delete(ctx, policy); client.IgnoreNotFound(err) != nil {
			return false, err
		}
	}
	return true, nil
}

// RemoveFinalizer strips the secure-topology finalizer once revocation is
// complete.
func (s *SecureControl) RemoveFinalizer(ctx context.Context, run *courier.CoderRun) error {
	if !controllerutil.ContainsFinalizer(run, topology.FinalizerName) {
		return nil
	}
	base := run.DeepCopy()
	controllerutil.RemoveFinalizer(run, topology.FinalizerName)
	return s.Client.Patch(ctx, run, client.MergeFrom(base))
}

func (s *SecureControl) ensureFinalizer(ctx context.Context, run *courier.CoderRun) error {
	if controllerutil.ContainsFinalizer(run, topology.FinalizerName) {
		return nil
	}
	base := run.DeepCopy()
	controllerutil.AddFinalizer(run, topology.FinalizerName)
	return s.Client.Patch(ctx, run, client.MergeFrom(base))
}

// provisionStatic creates every non-workload object of the topology. Each
// create tolerates AlreadyExists. The NetworkPolicies are the one exception:
// each converges to its rendered spec on every pass (#712), so a rendering
// change reaches runs provisioned before it. The convergence replaces the
// live spec with the rendered one rather than merging, so a replacement round
// cannot weaken a provisioned boundary, and the update happens in place, so
// no moment passes in which a pod has no policy at all. Every other object
// here is never mutated.
func (s *SecureControl) provisionStatic(ctx context.Context, run *courier.CoderRun, policy *courier.PublicationPolicy) error {
	for _, sa := range topology.ServiceAccounts(run) {
		if err := s.ensureObject(ctx, sa); err != nil {
			return err
		}
	}
	if err := s.ensureObject(ctx, brokerRoleForRun(s, run)); err != nil {
		return err
	}
	if err := s.ensureObject(ctx, topology.BrokerRoleBinding(run)); err != nil {
		return err
	}
	if err := s.ensureObject(ctx, topology.BrokerTokenReviewBinding(run, s.tokenReviewClusterRole())); err != nil {
		return err
	}
	for _, policy := range topology.NetworkPolicies(run, s.cachePointer(ctx), s.gatewayPointer(), s.libdocsPointer(ctx)) {
		if err := s.ensureNetworkPolicy(ctx, policy); err != nil {
			return err
		}
	}
	if err := s.ensureBrokerTLS(ctx, run); err != nil {
		return err
	}
	if err := s.ensureCredentialsCopy(ctx, run); err != nil {
		return err
	}
	if err := s.ensurePolicySecret(ctx, run, policy); err != nil {
		return err
	}
	if err := s.ensureObject(ctx, topology.BrokerService(run)); err != nil {
		return err
	}
	if err := s.ensureObject(ctx, topology.WorkerService(run)); err != nil {
		return err
	}
	return nil
}

func (s *SecureControl) cachePointer(ctx context.Context) *topology.CachePin {
	pin, err := s.cachePin(ctx)
	if err != nil {
		return nil
	}
	return pin
}

func (s *SecureControl) gatewayPointer() *topology.GatewayPin {
	if s.Config.GatewayCIDR == "" || s.Config.GatewayPort == 0 {
		return nil
	}
	return &topology.GatewayPin{CIDR: s.Config.GatewayCIDR, Port: s.Config.GatewayPort}
}

// libdocsPointer pins the configured libdocs endpoint to one IP literal and
// port for the control egress policy, resolved on every provision pass so a
// moved endpoint converges like the cache pin. Resolution failure fails
// closed: no libdocs egress, and lookups report unavailable.
func (s *SecureControl) libdocsPointer(ctx context.Context) *topology.LibDocsPin {
	raw := strings.TrimSpace(s.Config.LibDocsURL)
	if raw == "" {
		return nil
	}
	parsed, err := url.Parse(raw)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Hostname() == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.ForceQuery {
		return nil
	}
	port := int32(443)
	if parsed.Scheme == "http" {
		port = 80
	}
	if parsed.Port() != "" {
		n, err := strconv.Atoi(parsed.Port())
		if err != nil || n < 1 || n > 65535 {
			return nil
		}
		port = int32(n)
	}
	host := parsed.Hostname()
	if ip := net.ParseIP(host); ip != nil {
		return &topology.LibDocsPin{IPs: []string{ip.String()}, Port: port}
	}
	resolveCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	addrs, err := net.DefaultResolver.LookupIPAddr(resolveCtx, host)
	if err != nil || len(addrs) == 0 {
		return nil
	}
	seen := map[string]bool{}
	var ips []string
	for _, addr := range addrs {
		if !seen[addr.IP.String()] {
			seen[addr.IP.String()] = true
			ips = append(ips, addr.IP.String())
		}
	}
	return &topology.LibDocsPin{IPs: ips, Port: port}
}

func (s *SecureControl) ensureBrokerTLS(ctx context.Context, run *courier.CoderRun) error {
	existing := &corev1.Secret{}
	err := s.reader().Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: topology.BrokerTLSSecretName(run.Name)}, existing)
	if err == nil {
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("secure topology: read broker TLS secret: %w", err)
	}
	dnsNames := []string{
		topology.BrokerServiceDNS(run.Namespace, run.Name),
		topology.BrokerServiceName(run.Name) + "." + run.Namespace + ".svc",
		topology.BrokerServiceName(run.Name),
	}
	tls, err := topology.GenerateBrokerTLS(dnsNames)
	if err != nil {
		return err
	}
	secret, err := topology.BrokerTLSSecret(run, tls)
	if err != nil {
		return err
	}
	if err := s.Client.Create(ctx, secret); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("secure topology: create broker TLS secret: %w", err)
	}
	return nil
}

// ensureCredentialsCopy resolves the selected registration's credential
// references from the deployment's Secrets and copies the referenced values
// into the per-run Secret the broker pod reads. The operator touches the
// values only to copy them between Secrets and never logs or exposes them.
func (s *SecureControl) ensureCredentialsCopy(ctx context.Context, run *courier.CoderRun) error {
	if s.Config.InstallationTokenMinter != nil {
		return s.ensureInstallationTokenCredential(ctx, run)
	}
	key := types.NamespacedName{Namespace: run.Namespace, Name: topology.CredentialsSecretName(run.Name)}
	existing := &corev1.Secret{}
	err := s.reader().Get(ctx, key, existing)
	missing := apierrors.IsNotFound(err)
	if err != nil && !missing {
		return fmt.Errorf("secure topology: read credential copy: %w", err)
	}
	if !missing {
		// The deterministic name proves nothing: a Secret is only trusted once
		// proven controlled by this exact run incarnation. A foreign or
		// stale-owner object is never served as this run's credential, and it
		// is never created over or overwritten, so a name collision cannot turn
		// into a credential write to an object the run does not own.
		if !metav1.IsControlledBy(existing, run) {
			return secureNeedsHuman("StaticCredentialOwnership",
				"the credentials Secret %q is not controlled by this run; refusing to trust its static credential copy", key.Name)
		}
		return nil
	}
	registration, err := s.selectedRegistration(run)
	if err != nil {
		return err
	}
	copyData, err := s.copyCredentials(ctx, registration)
	if err != nil {
		return err
	}
	secret, err := topology.CredentialsSecret(run, copyData.forgeAPIToken, copyData.gitUsername, copyData.gitToken)
	if err != nil {
		return err
	}
	if err := s.Client.Create(ctx, secret); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("secure topology: create credential copy: %w", err)
		}
		// The create race is settled only once the winner is proven controlled
		// by this run: a foreign winner fails closed rather than being trusted
		// on the strength of the deterministic name.
		winner := &corev1.Secret{}
		if err := s.reader().Get(ctx, key, winner); err != nil {
			return fmt.Errorf("secure topology: read credential copy winner: %w", err)
		}
		if !metav1.IsControlledBy(winner, run) {
			return secureNeedsHuman("StaticCredentialOwnership",
				"the credentials Secret %q created under this run's name is not controlled by this run; refusing to trust it", key.Name)
		}
	}
	return nil
}

func (s *SecureControl) ensureInstallationTokenCredential(ctx context.Context, run *courier.CoderRun) error {
	policy, err := VerifyPersistedPolicy(run)
	if err != nil {
		return err
	}
	registration, err := s.selectedRegistration(run)
	if err != nil {
		return err
	}
	baseOwner, _, baseOK := splitOwnerName(policy.BaseRepo)
	workOwner, _, workOK := splitOwnerName(policy.WorkRepo)
	if !baseOK || !workOK || !strings.EqualFold(baseOwner, workOwner) {
		return secureNeedsHuman("InstallationTokenOwner", "GitHub App installation token requires base and work repositories with the same owner")
	}
	// The mint identity itself must serve the pinned owner and endpoint, not
	// just the token's later consumers: a token minted for one installation or
	// host and presented to another is a misconfiguration, and it is
	// permanent for this run rather than retryable.
	if minterOwner, minterEndpoint := s.Config.InstallationTokenMinter.Identity(); !strings.EqualFold(minterOwner, baseOwner) {
		return secureNeedsHuman("InstallationTokenOwner", "GitHub App installation identity %q does not own repository owner %q", minterOwner, baseOwner)
	} else if !installationEndpointMatches(minterEndpoint, registration.Endpoint) {
		return secureNeedsHuman("InstallationTokenEndpoint", "GitHub App identity endpoint %q differs from the registration endpoint %q", minterEndpoint, registration.Endpoint)
	}

	key := types.NamespacedName{Namespace: run.Namespace, Name: topology.CredentialsSecretName(run.Name)}
	existing := &corev1.Secret{}
	err = s.reader().Get(ctx, key, existing)
	missing := apierrors.IsNotFound(err)
	if err != nil && !missing {
		return fmt.Errorf("secure topology: read installation-token credentials: %w", err)
	}
	now := s.now()
	if err == nil {
		// A deterministic name is only trusted once proven controlled by this
		// exact run incarnation: a foreign or stale-owner object is never read
		// for its credential and never overwritten, so a name collision cannot
		// turn into a credential write to an object the run does not own.
		if !metav1.IsControlledBy(existing, run) {
			return secureNeedsHuman("InstallationTokenOwnership",
				"the credentials Secret %q is not controlled by this run; refusing to read or overwrite its installation token", key.Name)
		}
		if installationDocumentFresh(existing.Data[topology.CredKeyInstallationToken], policy, baseOwner, registration.Endpoint, now) {
			return nil
		}
	}

	// One write-capable mint and one read-scoped mint per pinned repository.
	// A same-repository run (work == base) merges the publication permissions
	// for its write mint; the read mint remains a separate, read-only profile.
	type credentialCapability struct {
		repository  string
		permissions map[string]string
	}
	capabilities := []credentialCapability{{repository: policy.BaseRepo, permissions: cloneInstallationTokenPermissions(baseRepoInstallationTokenPermissions)}}
	if !strings.EqualFold(policy.WorkRepo, policy.BaseRepo) {
		capabilities = append(capabilities, credentialCapability{repository: policy.WorkRepo, permissions: cloneInstallationTokenPermissions(workRepoInstallationTokenPermissions)})
	} else {
		for permission, level := range workRepoInstallationTokenPermissions {
			if level == "write" || capabilities[0].permissions[permission] == "" {
				capabilities[0].permissions[permission] = level
			}
		}
	}
	entries := make([]topology.InstallationTokenEntry, 0, len(capabilities))
	for _, capability := range capabilities {
		token, expiresAt, err := s.Config.InstallationTokenMinter.Mint(ctx, []string{capability.repository}, capability.permissions)
		if err != nil {
			return fmt.Errorf("secure topology: mint installation token for %s: %w", capability.repository, err)
		}
		// A credential that cannot outlive the refresh window turns every pass
		// into a mint: reject it rather than write a token the broker will
		// refuse, and let the retry backoff pace the next attempt.
		if token == "" || !expiresAt.After(now.Add(installationTokenRefreshLead+installationTokenBrokerMargin)) {
			return fmt.Errorf("secure topology: installation token mint for %s returned a credential shorter than the refresh window", capability.repository)
		}
		// The model-facing forge-read path gets its own token, minted with
		// only read permissions, so a regression in the /v1/forge/call route
		// vocabulary still cannot reach a write-capable credential.
		readToken, readExpiresAt, err := s.Config.InstallationTokenMinter.Mint(ctx, []string{capability.repository}, cloneInstallationTokenPermissions(forgeReadInstallationTokenPermissions))
		if err != nil {
			return fmt.Errorf("secure topology: mint installation read token for %s: %w", capability.repository, err)
		}
		if readToken == "" || !readExpiresAt.After(now.Add(installationTokenRefreshLead+installationTokenBrokerMargin)) {
			return fmt.Errorf("secure topology: installation read token mint for %s returned a credential shorter than the refresh window", capability.repository)
		}
		entries = append(entries, topology.InstallationTokenEntry{Repository: capability.repository, Token: token, ExpiresAt: expiresAt, ReadToken: readToken, ReadExpiresAt: readExpiresAt})
	}
	// The broker's installation token cannot authenticate the account
	// endpoint, so it cannot name its own identity: the operator resolves
	// the App's bot login from the installation record and hands it over in
	// the document. A run whose publisher cannot be named does not launch.
	publisher, err := s.Config.InstallationTokenMinter.PublisherLogin(ctx)
	if err != nil {
		return fmt.Errorf("secure topology: resolve installation publisher: %w", err)
	}
	document := topology.InstallationTokenDocument{
		Version:   topology.InstallationTokenDocumentVersion,
		Owner:     baseOwner,
		Endpoint:  registration.Endpoint,
		Publisher: publisher,
		Entries:   entries,
	}
	secret, err := topology.InstallationTokenCredentials(run, document)
	if err != nil {
		return fmt.Errorf("secure topology: render installation-token credentials: %w", err)
	}
	// A superseded installation token stays valid on GitHub until its own
	// expiry, and the run held it while the previous document was live, so it
	// must remain recoverable for the evidence intake's re-scan. The intake is
	// the only reader of this key.
	if !missing {
		if superseded := installationSupersededEntries(existing.Data, entries, now); len(superseded) > 0 {
			raw, err := json.Marshal(superseded)
			if err != nil {
				return fmt.Errorf("secure topology: render superseded entries: %w", err)
			}
			secret.Data[topology.CredKeyInstallationTokenSuperseded] = raw
		}
	}
	if missing {
		if err := s.Client.Create(ctx, secret); err != nil {
			if !apierrors.IsAlreadyExists(err) {
				return fmt.Errorf("secure topology: create installation-token credentials: %w", err)
			}
			// The create race is only settled once the winner is proven to be
			// this run's own object carrying a document for this run's
			// identity: a foreign winner fails closed, and a winner whose
			// document still needs attention is refreshed by the next pass.
			winner := &corev1.Secret{}
			if err := s.reader().Get(ctx, key, winner); err != nil {
				return fmt.Errorf("secure topology: read installation-token credentials winner: %w", err)
			}
			if !metav1.IsControlledBy(winner, run) {
				return secureNeedsHuman("InstallationTokenOwnership",
					"the credentials Secret %q created under this run's name is not controlled by this run; refusing to trust it", key.Name)
			}
			var winnerDocument topology.InstallationTokenDocument
			if err := json.Unmarshal(winner.Data[topology.CredKeyInstallationToken], &winnerDocument); err != nil ||
				winnerDocument.Version != topology.InstallationTokenDocumentVersion ||
				!strings.EqualFold(winnerDocument.Owner, baseOwner) ||
				!installationEndpointMatches(winnerDocument.Endpoint, registration.Endpoint) {
				return errors.New("secure topology: installation-token credentials winner carries a document for a different identity")
			}
			if !installationDocumentCoversRepositories(winnerDocument, policy) {
				return errors.New("secure topology: installation-token credentials winner carries an unusable credential profile")
			}
			return nil
		}
		return nil
	}
	// Ownership is proven above, so the update replaces the credential whole
	// and converges the owner references to the rendered object rather than
	// preserving anything a previous writer left behind.
	existing.Data = secret.Data
	existing.OwnerReferences = secret.OwnerReferences
	if err := s.Client.Update(ctx, existing); err != nil {
		return fmt.Errorf("secure topology: update installation-token credentials: %w", err)
	}
	return nil
}

// installationDocumentFresh reports that the stored document is the supported
// version bound to this run's owner, endpoint, and pinned repositories, that
// every entry carries a read profile distinct from its write token, that every
// credential outlives the refresh window, and that the document names the
// publisher the broker needs. Owner and endpoint are re-checked on the fast
// path so a document that drifted away from the run's identity is refreshed
// rather than served.
func installationDocumentFresh(raw []byte, policy *courier.PublicationPolicy, owner, endpoint string, now time.Time) bool {
	var document topology.InstallationTokenDocument
	if err := json.Unmarshal(raw, &document); err != nil {
		return false
	}
	if document.Version != topology.InstallationTokenDocumentVersion ||
		!strings.EqualFold(document.Owner, owner) || !installationEndpointMatches(document.Endpoint, endpoint) ||
		strings.TrimSpace(document.Publisher) == "" {
		return false
	}
	for _, repository := range []string{policy.BaseRepo, policy.WorkRepo} {
		entry, ok := document.Entry(repository)
		if !ok || entry.Token == "" || !entry.ExpiresAt.After(now.Add(installationTokenRefreshLead)) ||
			entry.ReadToken == "" || entry.ReadToken == entry.Token || !entry.ReadExpiresAt.After(now.Add(installationTokenRefreshLead)) {
			return false
		}
	}
	return true
}

// installationDocumentCoversRepositories reports that the document carries a
// non-empty entry for every pinned repository, with a read profile distinct
// from its write token, and names the publisher the broker needs, ignoring
// expiry. The create race uses it so a winner owned by this run but missing a
// pinned repository or carrying an aliased read profile is refused rather than
// trusted until some later pass happens to notice.
func installationDocumentCoversRepositories(document topology.InstallationTokenDocument, policy *courier.PublicationPolicy) bool {
	if strings.TrimSpace(document.Publisher) == "" {
		return false
	}
	for _, repository := range []string{policy.BaseRepo, policy.WorkRepo} {
		entry, ok := document.Entry(repository)
		if !ok || entry.Token == "" || entry.ReadToken == "" || entry.ReadToken == entry.Token {
			return false
		}
	}
	return true
}

func cloneInstallationTokenPermissions(permissions map[string]string) map[string]string {
	clone := make(map[string]string, len(permissions)+2)
	for permission, level := range permissions {
		clone[permission] = level
	}
	return clone
}

func brokerRoleForRun(s *SecureControl, run *courier.CoderRun) *rbacv1.Role {
	if s.Config.InstallationTokenMinter != nil {
		return topology.BrokerRoleWithInstallationToken(run)
	}
	return topology.BrokerRole(run)
}

// installationEndpointMatches compares two API endpoints the way the forge
// clients do: same HTTPS origin and endpoint path, trailing slash and host
// case ignored, no userinfo, query, or fragment on either side.
func installationEndpointMatches(actual, expected string) bool {
	actualURL, actualErr := url.Parse(actual)
	expectedURL, expectedErr := url.Parse(expected)
	if actualErr != nil || expectedErr != nil || actualURL.Scheme != "https" || expectedURL.Scheme != "https" ||
		actualURL.Host == "" || expectedURL.Host == "" || actualURL.User != nil || expectedURL.User != nil ||
		actualURL.RawQuery != "" || expectedURL.RawQuery != "" || actualURL.Fragment != "" || expectedURL.Fragment != "" ||
		actualURL.Opaque != "" || expectedURL.Opaque != "" {
		return false
	}
	return strings.EqualFold(actualURL.Host, expectedURL.Host) && strings.TrimSuffix(actualURL.Path, "/") == strings.TrimSuffix(expectedURL.Path, "/")
}

type credentialCopy struct {
	forgeAPIToken string
	gitUsername   string
	gitToken      string
}

func (s *SecureControl) copyCredentials(ctx context.Context, registration *forge.Registration) (credentialCopy, error) {
	out := credentialCopy{gitUsername: registration.GitUsername}
	if out.gitUsername == "" {
		out.gitUsername = topology.DefaultGitUsername
	}
	read := func(purpose string) (string, error) {
		ref, ok := registration.CredentialRef(purpose)
		if !ok {
			return "", fmt.Errorf("registration %q carries no %s credential reference", registration.Name, purpose)
		}
		secret := &corev1.Secret{}
		key := types.NamespacedName{Namespace: s.Config.OperatorNamespace, Name: ref.SecretName}
		if err := s.reader().Get(ctx, key, secret); err != nil {
			return "", fmt.Errorf("read credential Secret %s for provider %q: %w", ref.SecretName, registration.Name, err)
		}
		value, ok := secret.Data[ref.Key]
		if !ok || len(value) == 0 {
			return "", fmt.Errorf("credential Secret %s has no %q key", ref.SecretName, ref.Key)
		}
		return string(value), nil
	}
	var err error
	if out.forgeAPIToken, err = read(forge.PurposeForgeAPI); err != nil {
		return out, err
	}
	if out.gitToken, err = read(forge.PurposeGit); err != nil {
		return out, err
	}
	return out, nil
}

func (s *SecureControl) ensurePolicySecret(ctx context.Context, run *courier.CoderRun, policy *courier.PublicationPolicy) error {
	registration, err := s.selectedRegistration(run)
	if err != nil {
		return err
	}
	document := topology.BrokerPolicyDocument{PublicationPolicy: policy, Provider: registration.Projection()}
	if s.Config.InstallationTokenMinter != nil {
		document.InstallationToken = &topology.InstallationTokenSecretRef{SecretKey: topology.CredKeyInstallationToken}
	}
	rendered, err := topology.PolicySecret(run, document)
	if err != nil {
		return err
	}
	existing := &corev1.Secret{}
	err = s.reader().Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: rendered.Name}, existing)
	if err == nil {
		if string(existing.Data["policy.json"]) != string(rendered.Data["policy.json"]) {
			return secureNeedsHuman("PolicyConflict",
				"the persisted broker policy secret does not match the resolved policy; refusing to serve a mutated policy")
		}
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("secure topology: read policy secret: %w", err)
	}
	if err := s.Client.Create(ctx, rendered); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("secure topology: create policy secret: %w", err)
	}
	return nil
}

// rotateSigningKey replaces the per-control-incarnation signing key. It runs
// only when a new worker (and therefore a new control incarnation) is being
// provisioned.
func (s *SecureControl) rotateSigningKey(ctx context.Context, run *courier.CoderRun) error {
	old := &corev1.Secret{}
	old.Name = topology.SigningSecretName(run.Name)
	old.Namespace = run.Namespace
	if err := s.Client.Delete(ctx, old); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("secure topology: delete stale signing key: %w", err)
	}
	public, private, err := mintSigningKey()
	if err != nil {
		return err
	}
	secret, err := topology.SigningSecret(run, private)
	if err != nil {
		return err
	}
	if err := s.Client.Create(ctx, secret); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("secure topology: create signing key: %w", err)
	}
	_ = public
	return nil
}

func (s *SecureControl) signingPublicKey(ctx context.Context, run *courier.CoderRun) ([]byte, error) {
	secret := &corev1.Secret{}
	if err := s.reader().Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: topology.SigningSecretName(run.Name)}, secret); err != nil {
		return nil, fmt.Errorf("secure topology: read signing key: %w", err)
	}
	raw, ok := secret.Data["signing.key"]
	if !ok || len(raw) != 64 {
		return nil, errors.New("secure topology: signing key is unusable")
	}
	return raw[32:], nil
}

// selectedRegistration re-selects the registration the persisted policy pins.
// The digest comparison guarantees selection and enforcement stay the same
// record across restarts and replacements.
func (s *SecureControl) selectedRegistration(run *courier.CoderRun) (*forge.Registration, error) {
	policy, err := VerifyPersistedPolicy(run)
	if err != nil {
		return nil, err
	}
	registration, err := s.Config.Registry.Select(run.Spec.Repo)
	if err != nil {
		return nil, secureNeedsHuman("ProviderSelection", "provider selection failed: %v", err)
	}
	if registration.Name != policy.ProviderConfigRef {
		return nil, secureNeedsHuman("ProviderSelection",
			"selected registration %q does not match the persisted policy's provider %q",
			registration.Name, policy.ProviderConfigRef)
	}
	projection := registration.Projection()
	if projection.Digest != policy.CredentialRefDigest {
		return nil, secureNeedsHuman("ProviderSelection",
			"registration %q projection digest does not match the persisted policy; the registry changed since admission",
			registration.Name)
	}
	return registration, nil
}

func (s *SecureControl) ensureObject(ctx context.Context, object client.Object) error {
	if err := s.Client.Create(ctx, object); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("secure topology: create %T %s: %w", object, object.GetName(), err)
	}
	return nil
}

// ensureNetworkPolicy reconciles one rendered policy against the live object
// (#712). Create-only provisioning left a policy frozen at the rendering that
// was current when the run was provisioned, so a rendering change — the
// control policy's ingress repair in #711, a moved dependency-cache pin —
// reached only newly provisioned runs. A missing policy is created; an
// existing one whose spec differs from the rendered spec is updated in place,
// so no moment passes in which the run's pods have no policy at all. The
// update writes the rendered spec whole — the operator never merges the live
// policy into the rendered one — so convergence cannot weaken a provisioned
// boundary, and an unchanged spec is left untouched, so an idempotent pass
// issues no write. Convergence covers the spec alone: the object's own labels
// are not part of what the policy enforces, so a label-scheme rendering change
// still reaches only newly provisioned runs. The live read goes through the
// uncached reader:
// NetworkPolicy is a point-read kind the chart grants no watch, so a cached
// read would lazily start an informer the RBAC cannot sustain.
func (s *SecureControl) ensureNetworkPolicy(ctx context.Context, rendered *networkingv1.NetworkPolicy) error {
	live := &networkingv1.NetworkPolicy{}
	err := s.reader().Get(ctx, client.ObjectKeyFromObject(rendered), live)
	if apierrors.IsNotFound(err) {
		if err := s.Client.Create(ctx, rendered); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("secure topology: create network policy %s: %w", rendered.Name, err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("secure topology: read network policy %s: %w", rendered.Name, err)
	}
	if apiequality.Semantic.DeepEqual(rendered.Spec, live.Spec) {
		return nil
	}
	updated := live.DeepCopy()
	updated.Spec = *rendered.Spec.DeepCopy()
	if err := s.Client.Update(ctx, updated); err != nil {
		return fmt.Errorf("secure topology: update network policy %s: %w", rendered.Name, err)
	}
	return nil
}

// pod returns the run's cached pod for one component, or nil when absent.
func (s *SecureControl) pod(ctx context.Context, run *courier.CoderRun, component string) (*corev1.Pod, error) {
	return podOfComponent(ctx, s.Client, run, component)
}

// podLive returns the run's pod for one component as the API server itself
// shows it, or nil when absent. Only the destructive relaunch path reads the
// control pod this way (§6): the delete that follows is a decision about one
// specific object, and a cache that has not caught up must never be its
// witness. Reads that only shape provisioning keep using the cached pod.
func (s *SecureControl) podLive(ctx context.Context, run *courier.CoderRun, component string) (*corev1.Pod, error) {
	return podOfComponent(ctx, s.reader(), run, component)
}

// podOfComponent finds one run-owned pod for a component through the given
// reader. Preflight probe pods carry the component label of the workload whose
// NetworkPolicy they exercise (worker or broker) and are excluded by the
// probe label.
func podOfComponent(ctx context.Context, reader client.Reader, run *courier.CoderRun, component string) (*corev1.Pod, error) {
	var pods corev1.PodList
	if err := reader.List(ctx, &pods, client.InNamespace(run.Namespace)); err != nil {
		return nil, err
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Labels[topology.LabelProbe] == "true" {
			continue
		}
		if pod.Labels[topology.LabelRun] == topology.RunLabelValue(run.Name) && pod.Labels["courier.misospace.dev/component"] == component {
			return pod, nil
		}
	}
	return nil, nil
}

// deleteObservedPod deletes the pod exactly as it was observed, carrying the
// observed UID as a precondition (§6): a control pod replaced between the live
// read and the delete conflicts instead of being deleted by name.
func (s *SecureControl) deleteObservedPod(ctx context.Context, pod *corev1.Pod) error {
	return client.IgnoreNotFound(s.Client.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}))
}

func (s *SecureControl) topologyPodsExist(ctx context.Context, run *courier.CoderRun) bool {
	for _, component := range []string{topology.ComponentCoordinator, topology.ComponentWorker, topology.ComponentBroker} {
		pod, err := s.pod(ctx, run, component)
		if err == nil && pod != nil {
			return true
		}
	}
	return false
}

func (s *SecureControl) serviceAccount(ctx context.Context, run *courier.CoderRun, name string) (*corev1.ServiceAccount, error) {
	sa := &corev1.ServiceAccount{}
	if err := s.reader().Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: name}, sa); err != nil {
		return nil, fmt.Errorf("secure topology: read service account %s: %w", name, err)
	}
	return sa, nil
}

// workerEnvValue reads one env value from the pod's single container. Used
// only for values the operator itself provisioned (the incarnation binding).
func workerEnvValue(pod *corev1.Pod, name string) string {
	if pod == nil {
		return ""
	}
	for _, env := range pod.Spec.Containers[0].Env {
		if env.Name == name {
			return env.Value
		}
	}
	return ""
}

// transitionNeedsHuman records the SecurePreflightFailed condition and
// terminalizes the run NeedsHuman. It lives on SecureControl but writes
// through the reconciler's own status path, so it is defined in
// coderun_controller.go's package with a narrow writer interface.
type statusPatcher interface {
	patchStatus(ctx context.Context, before, after *courier.CoderRun) error
	patchStatusFenced(ctx context.Context, before, after *courier.CoderRun) error
	patchStatusObserved(ctx context.Context, before, after *courier.CoderRun) error
	transitionTerminal(ctx context.Context, run *courier.CoderRun, phase courier.Phase, pr string, intent terminalLifecycleIntent, telemetry *courier.RunTelemetry) (ctrl.Result, error)
	emitPhaseTransition(run *courier.CoderRun, phase courier.Phase, detail map[string]any)
}

func (s *SecureControl) transitionNeedsHuman(ctx context.Context, run *courier.CoderRun, detail string) (ctrl.Result, error) {
	if s.Patcher == nil {
		return ctrl.Result{}, errors.New("secure topology: no reconciler wired for terminalization")
	}
	patcher := s.Patcher
	// A secure failure hand-off is not an escalation (#930): a record still
	// on the status belongs to a coordinator whose exit was never observed —
	// this topology failure supersedes it. Drop it on its own write before
	// the terminal transition, so the durable status never claims a lane
	// transfer that never happened.
	if run.Status.Escalation != nil {
		stale := run.DeepCopy()
		run.Status.Escalation = nil
		if err := patcher.patchStatusFenced(ctx, stale, run); err != nil {
			return ctrl.Result{}, err
		}
	}
	condition := metav1.Condition{
		Type:               "SecurePreflightFailed",
		Status:             metav1.ConditionTrue,
		ObservedGeneration: run.Generation,
		LastTransitionTime: metav1.NewTime(s.now().UTC()),
		Reason:             "TopologyFailed",
		Message:            detail,
	}
	replaced := false
	for i := range run.Status.Conditions {
		if run.Status.Conditions[i].Type == "SecurePreflightFailed" {
			run.Status.Conditions[i] = condition
			replaced = true
			break
		}
	}
	if !replaced {
		run.Status.Conditions = append(run.Status.Conditions, condition)
	}
	return patcher.transitionTerminal(ctx, run, courier.PhaseNeedsHuman, "", terminalLifecycleIntent{error: detail}, nil)
}

func secretObject(namespace, name string) *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}}
}

func configMapObject(namespace, name string) *corev1.ConfigMap {
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}}
}

func saObject(namespace, name string) *corev1.ServiceAccount {
	return &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}}
}
