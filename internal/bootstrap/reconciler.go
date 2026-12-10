package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// OwnerLabelKey marks a LaneProfile whose spec is owned by the manager's
// bootstrap reconciler. A LaneProfile carrying this label has its spec
// reconciled toward the bootstrap config; profiles without it are never
// adopted or overwritten.
const (
	OwnerLabelKey   = "courier.misospace.dev/bootstrap-managed"
	OwnerLabelValue = "true"
)

// ErrProfileUnmanaged is a short sentinel returned when a same-name
// LaneProfile exists without the owner label. The actionable guidance is
// added by the wrap at the detection site.
var ErrProfileUnmanaged = errors.New("LaneProfile is not bootstrap-managed")

const defaultReconcileInterval = 60 * time.Second

// +kubebuilder:rbac:groups=courier.misospace.dev,resources=laneprofiles,verbs=get;list;watch;create;update

// Reconciler creates and updates deployment-managed LaneProfiles on a fixed
// interval. It is a manager.Runnable: Start runs one immediate pass, then
// ticker-driven passes, logging (never exiting on) pass errors. There is no
// delete verb and no deletion logic: removal from config intentionally leaves
// the previously managed CR in place (conservative MVP, because active runs
// reference lanes).
type Reconciler struct {
	client.Client
	Namespace string
	Provider  Provider
	Interval  time.Duration

	// collisionMu guards collidingNames and passEvaluatedNames. A collision
	// (an unmanaged same-name profile) is a steady-state condition, so the
	// transition is logged once per direction (the source runner's laneWaiting
	// precedent) rather than on every pass.
	collisionMu    sync.Mutex
	collidingNames map[string]bool
	// passEvaluatedNames is seeded each pass with the configured profile
	// names; a name is dropped when its evaluation hits a transient/error
	// path. A persisted collision settles only when its name was evaluated
	// without error this pass, or vanished from config.
	passEvaluatedNames map[string]bool
}

// Start validates the reconciler, runs one immediate pass, then runs a pass
// on every tick until the context is done. Pass errors are logged and the
// loop continues.
func (r *Reconciler) Start(ctx context.Context) error {
	if err := r.validate(); err != nil {
		return err
	}

	interval := r.Interval
	if interval <= 0 {
		interval = defaultReconcileInterval
	}

	if err := r.ReconcileAll(ctx); err != nil {
		logPassErrors(ctx, err)
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := r.ReconcileAll(ctx); err != nil {
				logPassErrors(ctx, err)
			}
		}
	}
}

// logPassErrors logs a pass error from Start, skipping collision errors.
// Start previously logged the joined pass error wholesale on every 60s tick,
// which re-emitted the unmanaged-name collision that ensure/logCollision
// already dedupe at the detection site. Skipping ErrProfileUnmanaged
// components keeps that dedup; only other pass errors are logged.
func logPassErrors(ctx context.Context, err error) {
	if err == nil {
		return
	}
	var components []error
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		components = joined.Unwrap()
	} else {
		components = []error{err}
	}
	for _, component := range components {
		if errors.Is(component, ErrProfileUnmanaged) {
			// Collision, already deduped in ensure/logCollision.
			continue
		}
		log.FromContext(ctx).Error(component, "bootstrap reconciliation failed")
	}
}

// ReconcileAll runs one pass: fetch the desired profiles from the Provider and
// ensure each one exists (or is updated) in the cluster. Per-profile errors
// are combined and returned; an empty desired list is a no-op.
func (r *Reconciler) ReconcileAll(ctx context.Context) error {
	if err := r.validate(); err != nil {
		return err
	}
	profiles, err := r.Provider.Profiles(ctx)
	if err != nil {
		return fmt.Errorf("bootstrap provider: %w", err)
	}
	r.collisionMu.Lock()
	r.passEvaluatedNames = make(map[string]bool, len(profiles))
	for i := range profiles {
		r.passEvaluatedNames[profiles[i].Name] = true
	}
	// Colliding names no longer in config are seeded too, so their removal
	// from config settles them.
	for name := range r.collidingNames {
		r.passEvaluatedNames[name] = true
	}
	r.collisionMu.Unlock()
	if len(profiles) == 0 {
		r.settleCollisions(ctx)
		return nil
	}
	var passErrors []error
	for i := range profiles {
		if err := r.ensure(ctx, &profiles[i]); err != nil {
			passErrors = append(passErrors, err)
			r.collisionMu.Lock()
			delete(r.passEvaluatedNames, profiles[i].Name)
			r.collisionMu.Unlock()
		}
	}
	r.settleCollisions(ctx)
	return errors.Join(passErrors...)
}

// ensure creates or updates one deployment-managed LaneProfile. Transient
// write races (AlreadyExists on create, Conflict on update) are absorbed and
// retried on the next pass. A same-name profile without the owner label is
// never modified.
func (r *Reconciler) ensure(ctx context.Context, profile *Profile) error {
	existing := &courierv1alpha1.LaneProfile{}
	err := r.Get(ctx, client.ObjectKey{Namespace: r.Namespace, Name: profile.Name}, existing)
	if apierrors.IsNotFound(err) {
		desired := &courierv1alpha1.LaneProfile{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: r.Namespace,
				Name:      profile.Name,
				Labels:    map[string]string{OwnerLabelKey: OwnerLabelValue},
			},
			Spec: desiredSpec(profile),
		}
		// Add suspend annotation if the profile declares one (#987).
		if annotations := desiredAnnotations(profile); annotations != nil {
			desired.Annotations = annotations
		}
		if err := r.Create(ctx, desired); err != nil {
			if apierrors.IsAlreadyExists(err) {
				log.FromContext(ctx).Info("LaneProfile appeared between get and create; applying next pass", "name", profile.Name, "namespace", r.Namespace)
				return nil
			}
			return fmt.Errorf("create LaneProfile %s/%s: %w", r.Namespace, profile.Name, err)
		}
		log.FromContext(ctx).Info("Created bootstrap-managed LaneProfile", "name", profile.Name, "namespace", r.Namespace)
		return nil
	}
	if err != nil {
		return fmt.Errorf("get LaneProfile %s/%s: %w", r.Namespace, profile.Name, err)
	}
	if existing.Labels[OwnerLabelKey] != OwnerLabelValue {
		err := fmt.Errorf("LaneProfile %s/%s exists but %w; rename or remove the existing profile or drop it from the bootstrap config — the bootstrap reconciler never adopts or overwrites unmanaged profiles", r.Namespace, profile.Name, ErrProfileUnmanaged)
		r.logCollision(ctx, profile.Name, err)
		return err
	}
	
	// Check if spec needs update.
	desired := desiredSpec(profile)
	specNeedsUpdate := !apiequality.Semantic.DeepEqual(existing.Spec, desired)
	
	// Check if annotations need update (#987).
	annotationsNeedUpdate := false
	if desiredAnn := desiredAnnotations(profile); desiredAnn != nil {
		// Profile declares suspend intent: reconcile the annotation.
		currentSuspend := existing.Annotations[courierv1alpha1.SuspendAnnotation]
		desiredSuspend := desiredAnn[courierv1alpha1.SuspendAnnotation]
		if currentSuspend != desiredSuspend {
			annotationsNeedUpdate = true
		}
	}
	// If desiredAnn is nil (Suspended not declared), preserve operator's annotation.
	
	if specNeedsUpdate || annotationsNeedUpdate {
		existing.Spec = desired
		// Update annotations if needed.
		if desiredAnn := desiredAnnotations(profile); desiredAnn != nil {
			if existing.Annotations == nil {
				existing.Annotations = make(map[string]string)
			}
			if len(desiredAnn) == 0 {
				// Suspended=false: remove the annotation.
				delete(existing.Annotations, courierv1alpha1.SuspendAnnotation)
			} else {
				// Suspended=true: set the annotation.
				for k, v := range desiredAnn {
					existing.Annotations[k] = v
				}
			}
			// Remove empty annotations map to avoid storing an empty map.
			if len(existing.Annotations) == 0 {
				existing.Annotations = nil
			}
		}
		if err := r.Update(ctx, existing); err != nil {
			if apierrors.IsConflict(err) {
				log.FromContext(ctx).Info("LaneProfile update conflict; retrying next pass", "name", existing.Name, "namespace", r.Namespace)
				return nil
			}
			return fmt.Errorf("update LaneProfile %s/%s: %w", r.Namespace, profile.Name, err)
		}
	}
	return nil
}

// desiredSpec maps a bootstrap Profile onto a LaneProfileSpec.
func desiredSpec(profile *Profile) courierv1alpha1.LaneProfileSpec {
	return courierv1alpha1.LaneProfileSpec{
		RuntimeImage:  profile.RuntimeImage,
		Concurrency:   profile.Concurrency,
		Roles:         profile.Roles,
		Transport:     profile.Transport,
		Framing:       profile.Framing,
		CapacityGroup: profile.CapacityGroup,
		// DeepCopy so the managed object never shares the provider-owned
		// policy: the client decodes the server response through the spec,
		// and a cached Provider must not see desired state mutated.
		Context: profile.Context.DeepCopy(),
		// DeepCopy for the same reason: the managed object must never share
		// provider-owned policy with the cached profile (#901).
		Budget:    profile.Budget.DeepCopy(),
		Resources: profile.Resources,
		// DeepCopy for the same reason: the managed object must never share
		// provider-owned policy with the cached profile.
		CIRepair: profile.CIRepair.DeepCopy(),
		// Skills is stored trimmed and nil-when-empty by Parse, so the
		// desired spec stays equal to a server-decoded lane with no skills
		// and the reconciler never churns on absence.
		Skills: profile.Skills,
	}
}

// desiredAnnotations returns the annotations the bootstrap reconciler should
// manage for this profile (#987). When Suspended is nil, the returned map is
// empty and the reconciler leaves the annotation to operators. When Suspended
// is true, the suspend annotation is set to "true". When Suspended is false,
// the annotation is removed (not set to "false") to match the Suspended()
// method's semantics.
func desiredAnnotations(profile *Profile) map[string]string {
	if profile.Suspended == nil {
		return nil
	}
	if *profile.Suspended {
		return map[string]string{courierv1alpha1.SuspendAnnotation: "true"}
	}
	// false means "remove the annotation", represented by an empty map;
	// the caller merges this by deleting the key if present.
	return map[string]string{}
}

// logCollision records that name is in the unmanaged-collision state. The
// first pass for a name logs at Error; subsequent passes log at V(1).
func (r *Reconciler) logCollision(ctx context.Context, name string, err error) {
	r.collisionMu.Lock()
	if r.collidingNames == nil {
		r.collidingNames = map[string]bool{}
	}
	first := !r.collidingNames[name]
	r.collidingNames[name] = true
	r.collisionMu.Unlock()
	if first {
		log.FromContext(ctx).Error(err, "LaneProfile is blocked by an unmanaged same-name profile", "name", name, "namespace", r.Namespace)
	} else {
		log.FromContext(ctx).V(1).Info("LaneProfile is still blocked by an unmanaged same-name profile", "name", name, "namespace", r.Namespace)
	}
}

// settleCollisions logs Info for names whose persisted collision no longer
// holds and clears their state. It runs at the end of every pass where the
// provider call succeeded; removal from config resolves a collision, and a
// transiently failed name keeps its collision state.
func (r *Reconciler) settleCollisions(ctx context.Context) {
	r.collisionMu.Lock()
	resolved := make([]string, 0)
	for name := range r.collidingNames {
		if r.passEvaluatedNames[name] {
			resolved = append(resolved, name)
			delete(r.collidingNames, name)
		}
	}
	r.passEvaluatedNames = map[string]bool{}
	r.collisionMu.Unlock()
	for _, name := range resolved {
		log.FromContext(ctx).Info("LaneProfile collision resolved", "name", name, "namespace", r.Namespace)
	}
}

// validate checks that the reconciler has the fields it needs to run.
func (r *Reconciler) validate() error {
	if r == nil || r.Client == nil {
		return errors.New("bootstrap reconciler: client is required")
	}
	if strings.TrimSpace(r.Namespace) == "" {
		return errors.New("bootstrap reconciler: namespace is required")
	}
	if r.Provider == nil {
		return errors.New("bootstrap reconciler: provider is required")
	}
	return nil
}
