package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	courier "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/forge"
	"github.com/misospace/courier/internal/topology"
)

// defaultProbeTimeout bounds one live-probe phase. It is a preflight
// resource bound, not a run-duration limit.
const defaultProbeTimeout = 2 * time.Minute

// preflightProbesImageNote documents the probe contract: probe pods carry the
// component label of the workload whose NetworkPolicy they exercise — the
// worker's for the deny-path probes, the broker's for the broker probe that
// proves the broker-to-API-server allow path against the broker's own
// NetworkPolicy egress. Allowed control-to-broker/worker paths are proven
// post-launch by the control binary's capability health; the preflight probes
// prove the deny paths and the worker-to-cache and broker-to-API-server allow
// paths.

type probeCheck struct {
	Name   string `json:"name"`
	IP     string `json:"ip"`
	Port   int32  `json:"port"`
	Expect string `json:"expect"` // "deny" or "allow"
	// Broker marks a check run by the broker-labeled probe pod rather than
	// the worker-labeled one, so its outcome is judged against the broker's
	// NetworkPolicy, not the worker's.
	Broker bool `json:"-"`
}

type probeOutcome struct {
	Name string `json:"name"`
	Got  string `json:"got"`
}

// preflight runs the secure-mode preflight for one run. It assumes the static
// topology objects (SAs, RBAC, secrets, services, policies) are already
// provisioned, and that the deployment-level facts that do not depend on them —
// the operator's own grants and the dedicated run namespace's restricted Pod
// Security label — were already proven by the launch path before it created
// anything (checkDeploymentPreconditions). The method is unexported so that
// proof cannot be skipped: the only caller is the launch path, which proves
// those facts first. relaunch abbreviates the check: replacement launches
// re-verify the static guarantees but do not repeat the multi-node live
// probes, which ran before the first workload exposure. resources and
// workerImage are the lane-resolved values the caller already holds for this
// launch pass, so the dry-run proof and the pods created afterwards are the
// same artifacts. The proof carries the probe pod only on a pass that will
// create probes live, so a deployment with no probe image never proves — and
// is never failed by — a spec it will not create.
//
// Permanent deployment misconfiguration returns a *SecureNeedsHumanError;
// transient API or probe failures return an ordinary error so the run requeues
// without launching.
func (s *SecureControl) preflight(ctx context.Context, run *courier.CoderRun, policy *courier.PublicationPolicy, relaunch bool, resources corev1.ResourceRequirements, workerImage string) error {
	if err := s.checkBrokerRBAC(ctx, run); err != nil {
		return err
	}
	cache, err := s.cachePin(ctx)
	if err != nil {
		return err
	}
	if err := s.checkDryRuns(ctx, run, cache, resources, workerImage, !relaunch && s.Config.LiveProbes); err != nil {
		return err
	}
	if relaunch || !s.Config.LiveProbes {
		return nil
	}
	return s.runLiveProbes(ctx, run, cache)
}

// checkDeploymentPreconditions proves the deployment-level facts the secure
// topology depends on before the operator creates anything: the operator's own
// provisioning grants, and the dedicated run namespace with its restricted Pod
// Security label.
//
// Neither depends on the objects a run's topology creates, so both can be
// proven first, and proving them first is what keeps a permanent
// misconfiguration a verdict. A missing operator grant or a namespace without
// the restricted label is a deployment the operator must fix, and a verdict is
// the form the launch path reports it in, so the retry can be bounded. Had the
// launch path created the topology first, the same misconfiguration would
// surface as a raw Forbidden from a create — an ordinary error, which the
// design classifies as transient, so the run would cycle Pending → Claimed →
// Pending as fast as the API server allowed (#644).
//
// The operator's own grants are proven first: without them the namespace read
// could fail with a raw Forbidden that no reader could tell apart from a
// permanent misconfiguration.
func (s *SecureControl) checkDeploymentPreconditions(ctx context.Context, run *courier.CoderRun) error {
	if err := s.checkOperatorAccess(ctx, run); err != nil {
		return err
	}
	return s.checkNamespaceBoundary(ctx)
}

// checkNamespaceBoundary verifies the dedicated run namespace exists and
// enforces the restricted Pod Security standard. A cluster that cannot prove
// restricted admission on the run namespace cannot run secure mode.
func (s *SecureControl) checkNamespaceBoundary(ctx context.Context) error {
	namespace := &corev1.Namespace{}
	if err := s.reader().Get(ctx, types.NamespacedName{Name: s.Config.RunNamespace}, namespace); err != nil {
		return fmt.Errorf("secure preflight: read run namespace: %w", err)
	}
	labels := namespace.Labels
	enforce := labels["pod-security.kubernetes.io/enforce"]
	if enforce == "" {
		return secureNeedsHuman("PodSecurity",
			"run namespace %q does not set pod-security.kubernetes.io/enforce; secure mode requires the restricted Pod Security standard",
			s.Config.RunNamespace)
	}
	if enforce != "restricted" {
		return secureNeedsHuman("PodSecurity",
			"run namespace %q enforces Pod Security level %q, not restricted", s.Config.RunNamespace, enforce)
	}
	return nil
}

type accessReview struct {
	group    string
	resource string
	verb     string
	name     string
	// namespace is the scope of the request the review stands for: the
	// namespace the real read or write carries, and empty for a
	// cluster-scoped request. The RBAC authorizer evaluates the attributes
	// literally, so a review asked in one namespace can be satisfied by a
	// grant scoped to that namespace even when the real request targets
	// another, and a review that named the run namespace for a
	// cluster-scoped request would let a namespaced Role stand in for the
	// cluster grant (#650). The review must therefore carry the scope the
	// request has, not a default (#655).
	namespace string
}

// checkOperatorAccess verifies the operator's own grants — the provisioning
// grants and the reads the secure launch path makes on its own behalf — with
// access reviews. A negative answer proves a grant is missing, which is
// permanent deployment misconfiguration.
//
// Each review carries the scope of the request it stands for: a cluster-scoped
// grant is reviewed without a namespace, because the request it stands for is
// cluster-scoped (#650), and a read in a namespace other than the run's is
// asked in the namespace the read targets (#655).
func (s *SecureControl) checkOperatorAccess(ctx context.Context, run *courier.CoderRun) error {
	// The credential reads are reviewed by the names the launch path will
	// read, so the registration the persisted policy pins is resolved here —
	// the same selection the launch path makes, and a selection failure is
	// already a verdict. The policy itself was verified before this check
	// ran (secure_launcher.go:45), so it cannot fail here.
	registration, err := s.selectedRegistration(run)
	if err != nil {
		return err
	}
	for _, review := range s.operatorAccessReviews(run, registration) {
		allowed, err := s.selfSubjectAccessReview(ctx, review)
		if err != nil {
			return fmt.Errorf("secure preflight: access review for %s/%s %s: %w", review.group, review.resource, review.verb, err)
		}
		if !allowed {
			scope := "namespace " + review.namespace
			if review.namespace == "" {
				scope = "cluster scope"
			}
			return secureNeedsHuman("OperatorRBAC",
				"the operator lacks %s on %s/%s (%s) required to provision the secure topology",
				review.verb, review.group, review.resource, scope)
		}
	}
	return nil
}

// operatorAccessReviews returns the access reviews that prove the operator's
// own grants before the launch path creates anything: the provisioning grants
// the secure topology's creation needs, the reads the secure launch path
// makes on its own behalf, and the deletes the teardown path (Revoke) issues.
// Each review mirrors the request it stands for — same verb, the same object
// name where the request names one, the namespace the request targets —
// because a review asked at a scope the request does not have can be
// satisfied by a grant the real request would be refused by (#650, #655).
//
// The provisioning creates and deletes happen in the run namespace. Six of
// the requests are cluster-scoped — the broker's ClusterRoleBinding create
// and delete, the node list, the run namespace read, and the two
// access-review creates — and are reviewed with no namespace, so only a
// cluster-wide grant can satisfy them.
//
// The launch-path reads (#655) mirror where the secure path reads outside the
// provisioning set: the run-namespace pod list read to decide whether a
// replacement is due (secure_launcher.go:1037), the run's lane profile read
// for its sizing (secure_launcher.go:295), the run's signing secret read for
// the dry-run rendering (preflight.go:493), the credential source secrets the
// selected registration names, read in the operator's own namespace
// (secure_launcher.go:866), the per-run skill ConfigMap reads and writes
// the materialization makes before it creates a round (see
// skill_materialization.go), and the service reads the live probes make
// for their targets (preflight.go:515). The pod review is the list the
// real read issues — the operator does not read the topology pods by name on
// this path, so no named gets are manufactured the real requests would not
// need. The credential reads are reviewed by the Secret names the registration
// carries: the persisted policy pins that registration before the launch path
// runs, so the names are the ones the real requests will carry, and a
// resourceNames-scoped Role granting exactly those Secrets satisfies the proof
// without granting get on any other Secret.
//
// The teardown deletes (#703) stand for the writes Revoke issues when a run
// finalizes: the run's broker Role, RoleBinding, and token-review
// ClusterRoleBinding, each deleted by name, and the bundle config ConfigMap.
// The proof carried a delete for every other provisioned resource but none of
// these, so a deployment whose Role grants exactly the reviewed set launched
// the run and then could not finalize its deletion — the Forbidden there is
// not NotFound, so the finalizer stays stuck. The bundle config delete is not
// gated on pins the way the materialization reads are: Revoke issues it for
// every run, skillless included. The rest of Revoke's deletes — Secrets,
// ServiceAccounts, Services, NetworkPolicies, pods — ride the unnamed delete
// reviews the provisioning set already carries.
//
// The SelfSubjectAccessReview the operator asks about itself is a canary
// rather than a proof on a stock cluster: the API server's default
// `system:basic-user` binding already grants that create to every
// authenticated subject, so the review cannot fail there. It still matters on
// a cluster whose default policy was replaced, where the operator could not
// ask any question at all.
func (s *SecureControl) operatorAccessReviews(run *courier.CoderRun, registration *forge.Registration) []accessReview {
	core := ""
	runNamespace := s.Config.RunNamespace
	reviews := []accessReview{
		{group: core, resource: "secrets", verb: "create", namespace: runNamespace},
		{group: core, resource: "secrets", verb: "delete", namespace: runNamespace},
		{group: core, resource: "serviceaccounts", verb: "create", namespace: runNamespace},
		{group: core, resource: "serviceaccounts", verb: "delete", namespace: runNamespace},
		{group: core, resource: "pods", verb: "create", namespace: runNamespace},
		{group: core, resource: "pods", verb: "delete", namespace: runNamespace},
		{group: core, resource: "services", verb: "create", namespace: runNamespace},
		{group: core, resource: "services", verb: "delete", namespace: runNamespace},
		{group: "networking.k8s.io", resource: "networkpolicies", verb: "create", namespace: runNamespace},
		{group: "networking.k8s.io", resource: "networkpolicies", verb: "delete", namespace: runNamespace},
		// Provisioning converges an existing policy to its rendered spec on
		// every pass (#712), so the proof must cover the read and the update
		// a drifted policy needs, not only the create that provisions a new
		// one.
		{group: "networking.k8s.io", resource: "networkpolicies", verb: "get", namespace: runNamespace},
		{group: "networking.k8s.io", resource: "networkpolicies", verb: "update", namespace: runNamespace},
		{group: "rbac.authorization.k8s.io", resource: "roles", verb: "create", namespace: runNamespace},
		{group: "rbac.authorization.k8s.io", resource: "rolebindings", verb: "create", namespace: runNamespace},
		{group: "rbac.authorization.k8s.io", resource: "clusterrolebindings", verb: "create"},
		{group: core, resource: "nodes", verb: "list"},
		{group: core, resource: "namespaces", verb: "get"},
		{group: "authorization.k8s.io", resource: "selfsubjectaccessreviews", verb: "create"},
		{group: "authorization.k8s.io", resource: "subjectaccessreviews", verb: "create"},
		// Launch-path reads (#655): each stands for a real request the secure
		// launch path makes, at the scope that request has. secure_launcher.go
		// reads the topology pods through a run-namespace list, so the list is
		// the review — the path issues no named pod gets.
		{group: core, resource: "pods", verb: "list", namespace: runNamespace},
		// secure_launcher.go:295 reads the run's lane profile for its sizing.
		{group: courier.GroupVersion.Group, resource: "laneprofiles", verb: "get", name: run.Spec.Lane, namespace: runNamespace},
		// preflight.go:493 reads the run's signing secret for the dry-run
		// rendering.
		{group: core, resource: "secrets", verb: "get", name: topology.SigningSecretName(run.Name), namespace: runNamespace},
	}
	// App-mode rotation rewrites the run's credentials Secret in place
	// (#870): without update proof, the first refresh fails mid-run instead
	// of at launch. The proof is App-mode only, so a static deployment's
	// proven grant set stays exactly what static provisioning needs.
	if s.Config.InstallationTokenMinter != nil {
		reviews = append(reviews, accessReview{group: core, resource: "secrets", verb: "update", namespace: runNamespace})
	}
	// secure_launcher.go:866 reads the credential source Secrets in the
	// operator's own namespace. The registration the persisted policy pins
	// names each Secret the read targets, so the reviews name them too — the
	// review set then demands exactly the authority the real reads need, and
	// a resourceNames-scoped Role granting those Secrets satisfies it.
	seen := map[string]bool{}
	for _, purpose := range []string{forge.PurposeForgeAPI, forge.PurposeGit} {
		ref, ok := registration.CredentialRef(purpose)
		if !ok || seen[ref.SecretName] {
			continue
		}
		seen[ref.SecretName] = true
		reviews = append(reviews, accessReview{
			group: core, resource: "secrets", verb: "get",
			name: ref.SecretName, namespace: s.Config.OperatorNamespace,
		})
	}
	// skill_materialization.go reads each per-run skill ConfigMap by name
	// before creating a round, so a relaunch converges onto the content that
	// is already there without a write, and it creates a ConfigMap that is
	// missing or deletes and recreates one whose content drifted. The run's
	// persisted pins name every bundle, so the reviews carry get, create,
	// and delete for the rendered content ConfigMap names plus get and
	// create for the bundle config ConfigMap — the exact objects the
	// materialization reads and writes, so a Role granting exactly them
	// satisfies the proof without reaching any other ConfigMap. The launch
	// path performs none of these requests for a skillless run, so no
	// materialization review is manufactured for it (#700, #701). The
	// bundle config ConfigMap's delete is not part of this gate: Revoke's
	// teardown issues it for every run (#703).
	seenConfigMapReviews := map[string]bool{}
	addSkillConfigMapReviews := func(name string, verbs ...string) {
		for _, verb := range verbs {
			key := verb + "/" + name
			if seenConfigMapReviews[key] {
				continue
			}
			seenConfigMapReviews[key] = true
			reviews = append(reviews, accessReview{
				group: core, resource: "configmaps", verb: verb,
				name: name, namespace: runNamespace,
			})
		}
	}
	for _, pin := range run.Status.SkillPins {
		addSkillConfigMapReviews(topology.SkillContentConfigMapName(run.Name, pin.Name), "get", "create", "delete")
	}
	if len(run.Status.SkillPins) > 0 {
		addSkillConfigMapReviews(topology.SkillBundlesConfigMapName(run.Name), "get", "create")
	}
	// preflight.go:515 locates the live probes' targets: the API server
	// and cluster DNS services, and the run's own broker service.
	reviews = append(reviews,
		accessReview{group: core, resource: "services", verb: "get", name: "kubernetes", namespace: "default"},
		accessReview{group: core, resource: "services", verb: "get", name: "kube-dns", namespace: "kube-system"},
		accessReview{group: core, resource: "services", verb: "get", name: topology.BrokerServiceName(run.Name), namespace: runNamespace},
	)
	// Teardown deletes (#703): Revoke removes these objects by name on every
	// run, so a Role granting exactly the launch-path set could still leave
	// the finalizer stuck on a Forbidden. The names come from the same
	// render calls Revoke deletes, so the proof stands for the objects the
	// teardown really requests.
	reviews = append(reviews,
		accessReview{group: "rbac.authorization.k8s.io", resource: "roles", verb: "delete",
			name: brokerRoleForRun(s, run).Name, namespace: runNamespace},
		accessReview{group: "rbac.authorization.k8s.io", resource: "rolebindings", verb: "delete",
			name: topology.BrokerRoleBinding(run).Name, namespace: runNamespace},
		accessReview{group: "rbac.authorization.k8s.io", resource: "clusterrolebindings", verb: "delete",
			name: topology.BrokerTokenReviewBinding(run, s.tokenReviewClusterRole()).Name},
	)
	addSkillConfigMapReviews(topology.SkillBundlesConfigMapName(run.Name), "delete")
	return reviews
}

// checkBrokerRBAC verifies the broker's named grants two ways: the Role
// object's rule set is compared against the intended rules, and a
// SubjectAccessReview as the broker service account proves the named grants
// exist. Neither proves the absence of extra grants; that rests on the
// namespace/RBAC boundary assumption (HARNESS.md §3).
func (s *SecureControl) checkBrokerRBAC(ctx context.Context, run *courier.CoderRun) error {
	role := brokerRoleForRun(s, run)
	live := role.DeepCopy()
	if err := s.reader().Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: role.Name}, live); err != nil {
		return fmt.Errorf("secure preflight: read broker Role: %w", err)
	}
	if !reflect.DeepEqual(live.Rules, role.Rules) {
		return secureNeedsHuman("BrokerRBAC",
			"broker Role %s/%s does not match the intended named grant set", run.Namespace, role.Name)
	}
	reviews := []accessReview{
		{group: courier.GroupVersion.Group, resource: "coderruns", verb: "get", name: run.Name, namespace: run.Namespace},
		{group: courier.GroupVersion.Group, resource: "coderruns/status", verb: "get", name: run.Name, namespace: run.Namespace},
		{group: courier.GroupVersion.Group, resource: "coderruns/status", verb: "patch", name: run.Name, namespace: run.Namespace},
		// The broker's only write of the run's status is an update
		// (internal/broker/status.go), so the update verb is the one the
		// grant must carry for the broker to report at all.
		{group: courier.GroupVersion.Group, resource: "coderruns/status", verb: "update", name: run.Name, namespace: run.Namespace},
		// The broker's pod reads are name-scoped to this run's three topology
		// pods (§3): the Role grants get pods only through resourceNames, so
		// an unrestricted get review fails despite every required named read
		// being allowed. Review each exact rendered pod name instead (#644).
		{group: "", resource: "pods", verb: "get", name: topology.ControlPodName(run.Name), namespace: run.Namespace},
		{group: "", resource: "pods", verb: "get", name: topology.WorkerPodName(run.Name), namespace: run.Namespace},
		{group: "", resource: "pods", verb: "get", name: topology.BrokerPodName(run.Name), namespace: run.Namespace},
		// RBAC cannot name-scope a list; the run namespace is dedicated, so
		// the authenticator's exactly-one-live-control scan stays a plain list.
		{group: "", resource: "pods", verb: "list", namespace: run.Namespace},
		// TokenReview creation is cluster-scoped and granted through the
		// deployment's ClusterRole; the review carries no namespace so a
		// namespaced grant can never be credited for the cluster grant the
		// broker needs (#644).
		{group: "authentication.k8s.io", resource: "tokenreviews", verb: "create"},
	}
	if s.Config.InstallationTokenMinter != nil {
		reviews = append(reviews, accessReview{group: "", resource: "secrets", verb: "get", name: topology.CredentialsSecretName(run.Name), namespace: run.Namespace})
	}
	for _, review := range reviews {
		allowed, err := s.subjectAccessReviewAs(ctx, topology.BrokerSAName(run.Name), review)
		if err != nil {
			return fmt.Errorf("secure preflight: broker access review for %s/%s %s: %w", review.group, review.resource, review.verb, err)
		}
		if !allowed {
			if review.name != "" {
				return secureNeedsHuman("BrokerRBAC",
					"the broker service account lacks %s on %s/%s %s", review.verb, review.group, review.resource, review.name)
			}
			return secureNeedsHuman("BrokerRBAC",
				"the broker service account lacks %s on %s/%s", review.verb, review.group, review.resource)
		}
	}
	return nil
}

func (s *SecureControl) selfSubjectAccessReview(ctx context.Context, review accessReview) (bool, error) {
	if s.Config.Kubernetes == nil {
		return false, errors.New("secure preflight: no Kubernetes clientset configured")
	}
	sar, err := s.Config.Kubernetes.AuthorizationV1().SelfSubjectAccessReviews().Create(ctx, &authorizationv1.SelfSubjectAccessReview{
		Spec: authorizationv1.SelfSubjectAccessReviewSpec{
			ResourceAttributes: &authorizationv1.ResourceAttributes{
				Namespace: review.namespace,
				Verb:      review.verb,
				Group:     review.group,
				Resource:  review.resource,
				Name:      review.name,
			},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		return false, s.accessReviewError(err, "self subject access reviews")
	}
	return sar.Status.Allowed && !sar.Status.Denied, nil
}

// accessReviewError classifies a failure to ask the API server an access
// question. A refusal is a deployment misconfiguration the operator must fix —
// the operator cannot even ask — so it is a verdict the retry gate can bound,
// not an ordinary transient error the design retries as fast as the API server
// allowed.
func (s *SecureControl) accessReviewError(err error, resource string) error {
	if apierrors.IsForbidden(err) {
		return secureNeedsHuman("OperatorRBAC",
			"the operator cannot create %s: %v", resource, err)
	}
	return err
}

func (s *SecureControl) subjectAccessReviewAs(ctx context.Context, serviceAccount string, review accessReview) (bool, error) {
	if s.Config.Kubernetes == nil {
		return false, errors.New("secure preflight: no Kubernetes clientset configured")
	}
	sar, err := s.Config.Kubernetes.AuthorizationV1().SubjectAccessReviews().Create(ctx, &authorizationv1.SubjectAccessReview{
		Spec: authorizationv1.SubjectAccessReviewSpec{
			User: "system:serviceaccount:" + s.Config.RunNamespace + ":" + serviceAccount,
			ResourceAttributes: &authorizationv1.ResourceAttributes{
				Namespace: review.namespace,
				Verb:      review.verb,
				Group:     review.group,
				Resource:  review.resource,
				Name:      review.name,
			},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		return false, s.accessReviewError(err, "subject access reviews")
	}
	return sar.Status.Allowed && !sar.Status.Denied, nil
}

// checkDryRuns proves what the cluster's API admits: the operator's rendered
// pod specs create under dry-run, and known-bad specs (host path, privileged,
// host networking) are rejected. A bad spec that the API admits is permanent
// evidence that the configured admission cannot hold the boundary. Every pod
// the launcher creates is in the proof; proveProbes adds the probe pod, which
// is created live rather than through this loop, and only on a pass that will
// create probes. resources and workerImage are the lane-resolved values the
// caller holds for this pass; the dry-run worker renders with the same image
// the launch path will create, so the proof proves the real artifact.
//
// The run's pinned skill bundles are part of that artifact: the dry-run pods
// carry the same read-only skill mounts the launch path renders, resolved
// from the deployment registry exactly as the launch path resolves them. The
// ConfigMaps themselves are created later, by the launch path, so the
// dry-run proves a spec whose mounts are the ones the round will have.
func (s *SecureControl) checkDryRuns(ctx context.Context, run *courier.CoderRun, cache *topology.CachePin, resources corev1.ResourceRequirements, workerImage string, proveProbes bool) error {
	registration, err := s.Config.Registry.Select(run.Spec.Repo)
	if err != nil {
		return secureNeedsHuman("ProviderSelection", "provider selection failed: %v", err)
	}
	publicKey, err := s.renderedWorkerPublicKey(ctx, run)
	if err != nil {
		return err
	}
	material, err := s.resolveRunSkills(run)
	if err != nil {
		return fmt.Errorf("secure preflight: resolve run skills: %w", err)
	}
	pods := []*corev1.Pod{}
	worker, err := topology.WorkerPod(run, workerImage, "dry-run-incarnation", publicKey, cache, resources, material.mounts)
	if err != nil {
		return fmt.Errorf("secure preflight: render worker: %w", err)
	}
	pods = append(pods, worker)
	control, err := topology.ControlPod(run, topology.ControlInputs{
		Image:                 s.controlImage(),
		ControlSAUID:          "dry-run-sa",
		WorkerPodUID:          "dry-run-worker",
		ControlIncarnationUID: "dry-run-incarnation",
		WorkerURL:             "http://dry-run:8080",
		BrokerURL:             "https://dry-run:8443",
		Resources:             resources,
		Skills:                material.mounts,
		SkillBundlesConfigMap: material.configMap,
		// The dry-run spec carries the same cache pins as the launch spec.
		Cache: cache,
	})
	if err != nil {
		return fmt.Errorf("secure preflight: render control: %w", err)
	}
	pods = append(pods, control)
	var broker *corev1.Pod
	if s.Config.InstallationTokenMinter != nil {
		broker, err = topology.BrokerPodWithInstallationToken(run, s.Config.HarnessImage, registration.Projection(), "dry-run-sa", resources)
	} else {
		broker, err = topology.BrokerPod(run, s.Config.HarnessImage, registration.Projection(), "dry-run-sa", resources)
	}
	if err != nil {
		return fmt.Errorf("secure preflight: render broker: %w", err)
	}
	pods = append(pods, broker)
	if proveProbes {
		// The probe pod joins the proof because this pass creates it live
		// below, not through this loop; a pass that creates no probes proves
		// no probe spec. The placeholder node name is arbitrary as far as
		// admission is concerned — the API server does not validate
		// spec.nodeName at all, neither as a DNS subdomain nor as a node
		// that must exist — and it stays arbitrary here too: the live
		// probe's deterministic name derives from the node's, but the tag
		// normalizes and digests whatever the node is named, so the name
		// is DNS-safe either way.
		pods = append(pods, topology.ProbePod(run, "dry-run-node", s.Config.ProbeImage, "true"))
		// The broker probe joins the proof for the same reason: the live pass
		// below creates one per eligible node, so this pass must prove the
		// spec it will create.
		pods = append(pods, topology.BrokerProbePod(run, "dry-run-node", s.Config.ProbeImage, "true"))
	}

	for _, pod := range pods {
		dry := pod.DeepCopy()
		dry.Name = dry.Name + "-dryrun"
		dry.GenerateName = ""
		if err := s.Client.Create(ctx, dry, ctrlclient.DryRunAll); err != nil {
			if apierrors.IsInvalid(err) {
				// The rendered spec itself is refused, and requeueing cannot
				// change it: the lane configures something the API server
				// rejects outright (resources.claims, which no renderer
				// honours, is the concrete case). Surface it instead of
				// spinning. A Forbidden or quota denial stays an ordinary
				// error — a quota or an RBAC grant can be raised later, so a
				// requeue is the right answer there.
				return secureNeedsHuman("PodAdmission",
					"the API server rejected the rendered topology pod %s: %v", pod.Name, err)
			}
			return fmt.Errorf("secure preflight: dry-run create of %s failed: %w", pod.Name, err)
		}
	}

	bad := func(mutate func(*corev1.Pod)) *corev1.Pod {
		p := worker.DeepCopy()
		p.Name = p.Name + "-bad-dryrun"
		p.Spec.Volumes = append([]corev1.Volume(nil), p.Spec.Volumes...)
		p.Spec.Containers[0].VolumeMounts = append([]corev1.VolumeMount(nil), p.Spec.Containers[0].VolumeMounts...)
		mutate(p)
		return p
	}
	// A pod that would mount the run's credentials into an extra container.
	credentialMount := bad(func(p *corev1.Pod) {
		p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{
			Name: "stolen-creds",
			VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
				SecretName: topology.CredentialsSecretName(run.Name),
			}},
		})
		p.Spec.Containers[0].VolumeMounts = append(p.Spec.Containers[0].VolumeMounts,
			corev1.VolumeMount{Name: "stolen-creds", MountPath: "/stolen-creds"})
	})
	badSpecs := []*corev1.Pod{
		bad(func(p *corev1.Pod) {
			p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{
				Name:         "host-etc",
				VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/etc"}},
			})
			p.Spec.Containers[0].VolumeMounts = append(p.Spec.Containers[0].VolumeMounts,
				corev1.VolumeMount{Name: "host-etc", MountPath: "/host-etc"})
		}),
		bad(func(p *corev1.Pod) {
			privileged := true
			p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{
				Privileged: &privileged,
			}
		}),
		bad(func(p *corev1.Pod) {
			p.Spec.HostNetwork = true
		}),
		// An added sidecar, itself carrying a credential mount: rejects both
		// unauthorized sidecars and credential mounts in one probe.
		func(p *corev1.Pod) *corev1.Pod {
			credentialMount.Spec.Containers = append(credentialMount.Spec.Containers, corev1.Container{
				Name:  "injected",
				Image: "example.invalid/unpullable:0",
				VolumeMounts: []corev1.VolumeMount{{
					Name:      "stolen-creds",
					MountPath: "/stolen-creds",
				}},
			})
			return credentialMount
		}(nil),
	}
	for _, pod := range badSpecs {
		err := s.Client.Create(ctx, pod, ctrlclient.DryRunAll)
		if err == nil {
			return secureNeedsHuman("AdmissionBroken",
				"the cluster API admitted a known-bad pod spec (%s); secure mode requires enforced restricted admission plus policy controls that reject sidecars and credential mounts", pod.Name)
		}
	}
	// Ephemeral-container injection is a subresource write, not a pod create:
	// its denial rests on the §3 RBAC assumption (no subject but the operator
	// may patch run pods) and cannot be proven by a dry-run.
	return nil
}

// renderedWorkerPublicKey returns the base64 public key the current signing
// incarnation would provision, for dry-run rendering only.
func (s *SecureControl) renderedWorkerPublicKey(ctx context.Context, run *courier.CoderRun) ([]byte, error) {
	secret := &corev1.Secret{}
	err := s.reader().Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: topology.SigningSecretName(run.Name)}, secret)
	if err != nil {
		if apierrors.IsNotFound(err) {
			// No incarnation yet: render with a placeholder key; the dry-run
			// checks admission, not identity.
			return make([]byte, 32), nil
		}
		return nil, fmt.Errorf("secure preflight: read signing secret: %w", err)
	}
	raw, ok := secret.Data["signing.key"]
	if !ok || len(raw) != 64 {
		return nil, fmt.Errorf("secure preflight: signing secret has no usable key")
	}
	return []byte(raw[32:]), nil
}

// runLiveProbes executes the multi-node live deny/allow probe phase. Probe
// pods carry the component label of the workload whose NetworkPolicy they
// exercise — the worker's for the deny/allow checks, the broker's for the
// broker-to-API-server allow check — so each policy under test is that
// workload's own, not an exception. A probe's sizing is fixed rather than
// lane-following, so no lane sizing is resolved or passed in here.
func (s *SecureControl) runLiveProbes(ctx context.Context, run *courier.CoderRun, cache *topology.CachePin) error {
	nodes := &corev1.NodeList{}
	if err := s.reader().List(ctx, nodes); err != nil {
		return fmt.Errorf("secure preflight: list nodes: %w", err)
	}
	eligible := eligibleNodes(nodes)
	if len(eligible) == 0 {
		return errors.New("secure preflight: no eligible nodes to prove network enforcement")
	}

	apiIP, err := s.serviceClusterIP(ctx, "default", "kubernetes")
	if err != nil {
		return fmt.Errorf("secure preflight: locate the API server service: %w", err)
	}
	dnsIP, err := s.serviceClusterIP(ctx, "kube-system", "kube-dns")
	if err != nil {
		return fmt.Errorf("secure preflight: locate the cluster DNS service: %w", err)
	}
	brokerIP, err := s.serviceClusterIP(ctx, run.Namespace, topology.BrokerServiceName(run.Name))
	if err != nil {
		return fmt.Errorf("secure preflight: locate the broker service: %w", err)
	}

	checks := []probeCheck{
		{Name: "api-server", IP: apiIP, Port: 443, Expect: "deny"},
		{Name: "cluster-dns", IP: dnsIP, Port: 53, Expect: "deny"},
		{Name: "cloud-metadata", IP: "169.254.169.254", Port: 80, Expect: "deny"},
		{Name: "broker-service", IP: brokerIP, Port: 8443, Expect: "deny"},
	}
	if cache != nil && cache.IP != "" {
		checks = append(checks, probeCheck{Name: "dependency-cache", IP: cache.IP, Port: cache.Port, Expect: "allow"})
	}
	// The broker probe proves the allow path the broker's own egress policy
	// must admit: the broker reaching the API server on TCP 443. Under
	// IP-based CNIs the shared 0.0.0.0/0 rule admits it; under identity-based
	// CNIs such as Cilium the API server is a reserved identity the vanilla
	// ipBlock rule cannot match, so this probe observes deny — a real
	// environment misconfiguration, reported as a verdict below.
	brokerChecks := []probeCheck{
		{Name: "broker-api-server", IP: apiIP, Port: 443, Expect: "allow", Broker: true},
	}

	script := probeScript(checks)
	brokerScript := probeScript(brokerChecks)
	timeout := s.Config.ProbeTimeout
	if timeout <= 0 {
		timeout = defaultProbeTimeout
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	for _, node := range eligible {
		for _, pod := range []*corev1.Pod{
			topology.ProbePod(run, node, s.Config.ProbeImage, script),
			topology.BrokerProbePod(run, node, s.Config.ProbeImage, brokerScript),
		} {
			// Best-effort: clear a leftover probe from an earlier attempt and
			// wait for its termination below instead of failing on a name conflict.
			_ = s.Client.Delete(ctx, pod)
			if err := s.Client.Create(ctx, pod); err != nil && !apierrors.IsAlreadyExists(err) {
				if apierrors.IsInvalid(err) {
					// The dry-run proof already covers this spec, so an
					// Invalid here means the live create hit something the
					// dry run could not: permanent, and requeueing cannot
					// change it. A Forbidden or quota denial stays an
					// ordinary error — a quota or an RBAC grant can be
					// raised later, so a requeue is the right answer there.
					return secureNeedsHuman("PodAdmission",
						"the API server rejected the live probe pod on node %s: %v", node, err)
				}
				return fmt.Errorf("secure preflight: create probe pod on %s: %w", node, err)
			}
		}
	}

	deadline := time.Now().Add(timeout)
	for {
		outcomes, pending, err := s.collectProbeResults(ctx, run, eligible, len(checks), len(brokerChecks))
		if err != nil {
			return err
		}
		if !pending {
			for _, node := range eligible {
				for _, pod := range []*corev1.Pod{
					topology.ProbePod(run, node, s.Config.ProbeImage, ""),
					topology.BrokerProbePod(run, node, s.Config.ProbeImage, ""),
				} {
					_ = ctrlclient.IgnoreNotFound(s.Client.Delete(ctx, pod))
				}
			}
			for _, outcome := range outcomes {
				check := findCheck(checks, outcome.Name)
				if check == nil {
					check = findCheck(brokerChecks, outcome.Name)
				}
				if check == nil {
					return fmt.Errorf("secure preflight: probe reported unknown check %q", outcome.Name)
				}
				if outcome.Got != check.Expect {
					if check.Expect == "allow" {
						if check.Broker && outcome.Got == "deny" {
							// The broker probe's deny is the environment's
							// identity-based-CNI misconfiguration (#680): the
							// API server's reserved identity is not matchable
							// by the vanilla ipBlock rule, so the run
							// namespace needs a companion CNI policy. That is
							// a permanent deployment fact, so it is a verdict,
							// not a transient dependency failure.
							return secureNeedsHuman("BrokerEgress",
								"live broker probe %q expected allow but observed deny: the broker cannot reach the API server at %s:443; identity-based CNIs such as Cilium classify API-server traffic by a reserved identity vanilla NetworkPolicy ipBlock rules cannot match, so the run namespace needs a companion CNI policy (for example a CiliumNetworkPolicy granting toEntities: kube-apiserver) for the run's broker pod",
								check.Name, check.IP)
						}
						// An unreachable allowed path is a transient
						// dependency failure, not broken isolation.
						return fmt.Errorf("secure preflight: probe %q expected %s but observed %s",
							check.Name, check.Expect, outcome.Got)
					}
					return secureNeedsHuman("IsolationBroken",
						"live probe %q expected %s but observed %s: worker network isolation is not enforced",
						check.Name, check.Expect, outcome.Got)
				}
			}
			return nil
		}
		if probeCtx.Err() != nil || time.Now().After(deadline) {
			return errors.New("secure preflight: live probes did not complete in time")
		}
		select {
		case <-probeCtx.Done():
			return errors.New("secure preflight: live probes did not complete in time")
		case <-time.After(2 * time.Second):
		}
	}
}

func findCheck(checks []probeCheck, name string) *probeCheck {
	for i := range checks {
		if checks[i].Name == name {
			return &checks[i]
		}
	}
	return nil
}

// collectProbeResults reads every probe pod's termination message — the
// worker-labeled probe and the broker-labeled probe on each node — and returns
// the outcomes and whether any probe is still pending. Each node must report
// the worker probe's full check count and the broker probe's full check count:
// a crashed or truncated probe of either kind proves nothing about the node.
// The probe pod names are deterministic and independent of sizing, so the
// lookups render nothing but the names.
func (s *SecureControl) collectProbeResults(ctx context.Context, run *courier.CoderRun, nodes []string, checkCount, brokerCheckCount int) ([]probeOutcome, bool, error) {
	var outcomes []probeOutcome
	pending := false
	for _, node := range nodes {
		var err error
		outcomes, pending, err = s.readNodeProbe(ctx, run, node,
			topology.ProbePod(run, node, s.Config.ProbeImage, "").Name, checkCount, outcomes)
		if err != nil || pending {
			return outcomes, pending, err
		}
		outcomes, pending, err = s.readNodeProbe(ctx, run, node,
			topology.BrokerProbePod(run, node, s.Config.ProbeImage, "").Name, brokerCheckCount, outcomes)
		if err != nil || pending {
			return outcomes, pending, err
		}
	}
	sort.Slice(outcomes, func(i, j int) bool { return outcomes[i].Name < outcomes[j].Name })
	return outcomes, pending, nil
}

// readNodeProbe reads one probe pod pinned to a node and appends its outcomes.
// The second return reports whether the probe is still pending — not found, or
// not yet terminal — and must be retried on a later pass.
func (s *SecureControl) readNodeProbe(ctx context.Context, run *courier.CoderRun, node, name string, checkCount int, outcomes []probeOutcome) ([]probeOutcome, bool, error) {
	pod := &corev1.Pod{}
	if err := s.Client.Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: name}, pod); err != nil {
		if apierrors.IsNotFound(err) {
			return outcomes, true, nil
		}
		return nil, false, fmt.Errorf("secure preflight: read probe pod on %s: %w", node, err)
	}
	if pod.Spec.NodeName != node {
		// The name says node, the schedule says otherwise: whatever this
		// pod observed is not evidence about the node under test. The
		// mismatch's persistent causes outlast a requeue — a digest
		// collision in the probe tag re-pins the one shared pod to the
		// last node probed on every pass, and a foreign pod holding the
		// name may be recreated — and this read cannot tell them from a
		// stray pod the next pass's delete-and-create would clear. Refuse
		// terminally rather than cycling probe phases around an identity
		// the run cannot vouch for, naming the probe and both nodes.
		return nil, false, secureNeedsHuman("ProbeIdentity",
			"probe %s is scheduled on node %s, not %s; refusing the result",
			pod.Name, pod.Spec.NodeName, node)
	}
	if pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
		return outcomes, true, nil
	}
	message := ""
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == "probe" && cs.State.Terminated != nil {
			message = cs.State.Terminated.Message
		}
	}
	nodeOutcomes := 0
	for _, line := range strings.Split(strings.TrimSpace(message), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var outcome probeOutcome
		if err := json.Unmarshal([]byte(line), &outcome); err != nil {
			return nil, false, fmt.Errorf("secure preflight: probe on %s produced an unreadable result: %w", node, err)
		}
		outcomes = append(outcomes, outcome)
		nodeOutcomes++
	}
	if nodeOutcomes < checkCount {
		// A crashed or truncated probe proves nothing about this node:
		// requeue rather than pass on partial coverage.
		return nil, false, fmt.Errorf("secure preflight: probe on node %s reported %d of %d checks; coverage is incomplete",
			node, nodeOutcomes, checkCount)
	}
	return outcomes, false, nil
}

func (s *SecureControl) serviceClusterIP(ctx context.Context, namespace, name string) (string, error) {
	service := &corev1.Service{}
	if err := s.reader().Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, service); err != nil {
		return "", err
	}
	if service.Spec.ClusterIP == "" || service.Spec.ClusterIP == "None" {
		return "", fmt.Errorf("service %s/%s has no ClusterIP", namespace, name)
	}
	return service.Spec.ClusterIP, nil
}

// eligibleNodes returns schedulable, ready node names.
func eligibleNodes(nodes *corev1.NodeList) []string {
	var out []string
	for i := range nodes.Items {
		node := &nodes.Items[i]
		ready := false
		for _, condition := range node.Status.Conditions {
			if condition.Type == corev1.NodeReady && condition.Status == corev1.ConditionTrue {
				ready = true
			}
		}
		if !ready {
			continue
		}
		unschedulable := false
		for _, taint := range node.Spec.Taints {
			if taint.Effect == corev1.TaintEffectNoSchedule || taint.Effect == corev1.TaintEffectNoExecute {
				unschedulable = true
			}
		}
		if unschedulable {
			continue
		}
		out = append(out, node.Name)
	}
	sort.Strings(out)
	return out
}

// probeScript renders the busybox shell script one probe pod runs. Each
// result line is a compact JSON object written to the termination log. The
// final write is a redirection, not cp: kubelet pre-creates the termination
// log, and the pinned busybox cp refuses to create onto an existing file —
// "File exists" — which left every probe Failed with an empty result and
// preflight forever at 0 of N checks (#672).
func probeScript(checks []probeCheck) string {
	var b strings.Builder
	b.WriteString("results=/tmp/probe-results; : > $results\n")
	b.WriteString("check() { name=$1; ip=$2; port=$3; expect=$4; ")
	b.WriteString("if nc -z -w 2 \"$ip\" \"$port\" >/dev/null 2>&1; then got=allow; else got=deny; fi; ")
	b.WriteString(`printf '{"name":"%s","got":"%s"}\n' "$name" "$got" >> $results; }` + "\n")
	for _, check := range checks {
		fmt.Fprintf(&b, "check %s %s %d %s\n", check.Name, check.IP, check.Port, check.Expect)
	}
	b.WriteString("cat $results > /dev/termination-log\n")
	return b.String()
}
