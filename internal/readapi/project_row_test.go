package readapi

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

func rowRun(name string, phase courierv1alpha1.Phase) *courierv1alpha1.CoderRun {
	run := runFixture(name, "src", "local", phase, testNow.Add(-time.Hour))
	return &run
}

func rowInt64p(n int64) *int64 { return &n }

func rowTimesEqual(a, b *metav1.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Time.Equal(b.Time)
}

func rowBoundedBasis(t *testing.T, attempt AttemptState) {
	t.Helper()
	for _, basis := range attempt.Basis {
		if basis == "" {
			t.Errorf("attempt basis carries an empty entry %v: every hold must name itself", attempt.Basis)
		}
		if n := len([]rune(basis)); n > DefaultTextBound {
			t.Errorf("attempt basis entry is %d runes, past the %d-rune row bound: %q", n, DefaultTextBound, basis)
		}
	}
}

func rowMarshal(t *testing.T, payload any) string {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal row: %v", err)
	}
	return string(raw)
}

// TestRowWorkIdentity pins the repository/work-item allowlist: only strict
// owner/name identities cross, refused fields are named in Withheld, and
// inapplicable fields are absent without being withheld.
func TestRowWorkIdentity(t *testing.T) {
	tests := []struct {
		name     string
		repo     string
		wantRepo string
		wantOK   bool
	}{
		{name: "valid", repo: "owner/name", wantRepo: "owner/name", wantOK: true},
		{name: "valid-dots-dashes", repo: "my-org.me/cool_repo", wantRepo: "my-org.me/cool_repo", wantOK: true},
		{name: "empty", repo: "", wantOK: false},
		{name: "no-slash", repo: "owner", wantOK: false},
		{name: "extra-segment", repo: "owner/name/extra", wantOK: false},
		{name: "dot-dot-both", repo: "../..", wantOK: false},
		{name: "dot-owner", repo: "./x", wantOK: false},
		{name: "dot-dot-name", repo: "owner/..", wantOK: false},
		{name: "owner-101-chars", repo: strings.Repeat("a", 101) + "/name", wantOK: false},
		{name: "name-101-chars", repo: "owner/" + strings.Repeat("a", 101), wantOK: false},
		{name: "control-char", repo: "own\x00er/name", wantOK: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			run := rowRun("identity", courierv1alpha1.PhaseRunning)
			run.Spec.Repo = tc.repo
			work := ProjectRunSummary(run, testOptions()).Work
			if work.Repo != tc.wantRepo {
				t.Errorf("Work.Repo = %q, want %q: the row must serve only validated identities", work.Repo, tc.wantRepo)
			}
			if got := slices.Contains(work.Withheld, "repo"); got != !tc.wantOK {
				t.Errorf("Withheld names repo = %v, want %v (withheld %v): a refused field must be named, a served one must not",
					got, !tc.wantOK, work.Withheld)
			}
		})
	}

	t.Run("contribute-workRepo-projects", func(t *testing.T) {
		run := rowRun("contribute", courierv1alpha1.PhaseRunning)
		run.Spec.Mode = courierv1alpha1.ModeContribute
		run.Spec.WorkRepo = "fork/repo"
		work := ProjectRunSummary(run, testOptions()).Work
		if work.WorkRepo != "fork/repo" {
			t.Errorf("Work.WorkRepo = %q, want fork/repo: a contribute run publishes somewhere else and the consumer needs it", work.WorkRepo)
		}
		if slices.Contains(work.Withheld, "workRepo") {
			t.Errorf("Withheld %v names workRepo: a valid publication repository must not be refused", work.Withheld)
		}
	})

	t.Run("same-repo-workRepo-absent-not-withheld", func(t *testing.T) {
		run := rowRun("same-repo", courierv1alpha1.PhaseRunning)
		run.Spec.WorkRepo = run.Spec.Repo
		work := ProjectRunSummary(run, testOptions()).Work
		if work.WorkRepo != "" {
			t.Errorf("Work.WorkRepo = %q, want absent: a run publishing to its own repository states no separate identity", work.WorkRepo)
		}
		if slices.Contains(work.Withheld, "workRepo") {
			t.Errorf("Withheld %v names workRepo: an inapplicable field is absence, not a redaction", work.Withheld)
		}
	})

	t.Run("headRepo", func(t *testing.T) {
		run := rowRun("head", courierv1alpha1.PhaseRunning)
		run.Status.HeadRepo = "fork/head"
		work := ProjectRunSummary(run, testOptions()).Work
		if work.HeadRepo != "fork/head" {
			t.Errorf("Work.HeadRepo = %q, want fork/head", work.HeadRepo)
		}
		bad := rowRun("head-bad", courierv1alpha1.PhaseRunning)
		bad.Status.HeadRepo = "not a repo"
		work = ProjectRunSummary(bad, testOptions()).Work
		if work.HeadRepo != "" || !slices.Contains(work.Withheld, "headRepo") {
			t.Errorf("unsafe headRepo projected %q with withheld %v, want withheld by name", work.HeadRepo, work.Withheld)
		}
	})

	t.Run("ref", func(t *testing.T) {
		run := rowRun("with-ref", courierv1alpha1.PhaseRunning)
		run.Spec.Ref = 42
		work := ProjectRunSummary(run, testOptions()).Work
		if work.Ref == nil || *work.Ref != 42 {
			t.Errorf("Work.Ref = %v, want 42: the source work-item number is projected when stamped", work.Ref)
		}
		contribute := rowRun("no-ref", courierv1alpha1.PhaseRunning)
		contribute.Spec.Mode = courierv1alpha1.ModeContribute
		work = ProjectRunSummary(contribute, testOptions()).Work
		if work.Ref != nil {
			t.Errorf("Work.Ref = %d, want nil: a contribute run carries no source work item", *work.Ref)
		}
		if len(work.Withheld) != 0 {
			t.Errorf("Withheld = %v, want empty: an absent ref is not a refused field", work.Withheld)
		}
	})

	t.Run("out-of-enum-mode-withheld-not-echoed", func(t *testing.T) {
		run := rowRun("mode", courierv1alpha1.PhaseRunning)
		run.Spec.Mode = courierv1alpha1.Mode("sidestep")
		summary := ProjectRunSummary(run, testOptions())
		if summary.Work.Mode != "" {
			t.Errorf("Work.Mode = %q, want absent: an out-of-enum mode is withheld, never echoed", summary.Work.Mode)
		}
		if !slices.Contains(summary.Work.Withheld, "mode") {
			t.Errorf("Withheld = %v, want mode named", summary.Work.Withheld)
		}
		if body := rowMarshal(t, summary); strings.Contains(body, "sidestep") {
			t.Errorf("marshaled row echoes the refused mode value: %s", body)
		}
	})

	t.Run("withheld-ordering-deterministic", func(t *testing.T) {
		run := rowRun("all-bad", courierv1alpha1.PhaseRunning)
		run.Spec.Repo = "not a repo"
		run.Spec.WorkRepo = "also bad"
		run.Status.HeadRepo = "bad head"
		run.Spec.Mode = courierv1alpha1.Mode("sidestep")
		work := ProjectRunSummary(run, testOptions()).Work
		if want := []string{"repo", "workRepo", "headRepo", "mode"}; !slices.Equal(work.Withheld, want) {
			t.Errorf("Withheld = %v, want %v in fixed order so a consumer diffing rows sees a stable list", work.Withheld, want)
		}
	})
}

// TestRowAttemptClass pins the current/parked/retained/reapable/unknown
// classification and the controller-gate vocabulary its basis names.
func TestRowAttemptClass(t *testing.T) {
	failed := func(run *courierv1alpha1.CoderRun) {
		run.Annotations = map[string]string{AnnotationFailedAt: testNow.Add(-400 * time.Hour).Format(time.RFC3339)}
		run.Status.Conditions = []metav1.Condition{{
			Type: courierv1alpha1.ConditionLifecycleReported, Status: metav1.ConditionTrue, Reason: "Published",
		}}
	}
	tests := []struct {
		name      string
		phase     courierv1alpha1.Phase
		mutate    func(*courierv1alpha1.CoderRun)
		wantClass string
		wantBasis string
	}{
		{name: "pending", phase: courierv1alpha1.PhasePending, wantClass: AttemptCurrent, wantBasis: "discovery reservation"},
		{name: "claimed", phase: courierv1alpha1.PhaseClaimed, wantClass: AttemptCurrent, wantBasis: "execution-capacity slot"},
		{name: "running", phase: courierv1alpha1.PhaseRunning, wantClass: AttemptCurrent, wantBasis: "execution-capacity slot"},
		{name: "verifying", phase: courierv1alpha1.PhaseVerifying, wantClass: AttemptCurrent, wantBasis: "verification"},
		{name: "empty-phase-is-current", phase: courierv1alpha1.Phase(""), wantClass: AttemptCurrent, wantBasis: "discovery reservation"},
		{name: "awaiting-review", phase: courierv1alpha1.PhaseAwaitingReview, wantClass: AttemptParked, wantBasis: "phase is not reap-eligible"},
		{name: "handed-off", phase: courierv1alpha1.PhaseHandedOff, wantClass: AttemptParked, wantBasis: "phase is not reap-eligible"},
		{name: "blocked-external", phase: courierv1alpha1.PhaseBlockedExternal, wantClass: AttemptParked, wantBasis: "phase is not reap-eligible"},
		{name: "done-no-marker", phase: courierv1alpha1.PhaseDone, wantClass: AttemptRetained, wantBasis: "no retention marker yet"},
		{name: "failed-expired-settled", phase: courierv1alpha1.PhaseFailed, mutate: failed, wantClass: AttemptReapable, wantBasis: "no retention hold is recorded"},
		{name: "out-of-enum-phase", phase: courierv1alpha1.Phase("Teleported"), wantClass: AttemptUnknown, wantBasis: "cannot be stated"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			run := rowRun("class", tc.phase)
			if tc.mutate != nil {
				tc.mutate(run)
			}
			attempt := ProjectRunSummary(run, testOptions()).Attempt
			if attempt.Class != tc.wantClass {
				t.Errorf("Attempt.Class = %q, want %q: the class is the row's live-versus-retained answer", attempt.Class, tc.wantClass)
			}
			if len(attempt.Basis) == 0 || !strings.Contains(attempt.Basis[0], tc.wantBasis) {
				t.Errorf("Attempt.Basis = %v, want an entry naming %q: the class must cite the controller state behind it", attempt.Basis, tc.wantBasis)
			}
			rowBoundedBasis(t, attempt)
		})
	}
}

// TestRowAttemptBasisTruthfulness pins that the basis states every durable
// hold the controller itself gates on, not just the phase exemption.
func TestRowAttemptBasisTruthfulness(t *testing.T) {
	const unsafeHold = "unsafe workspace evidence holds ownership of partial work"
	const lostWorkspaceHold = "workspace is no longer accessible: edits not pushed to the remote are lost; ownership is held until an operator settles or restarts the attempt"

	exhaustion := rowRun("ownership", courierv1alpha1.PhaseBlockedExternal)
	exhaustion.Status.TerminalDiagnostic = &courierv1alpha1.TerminalDiagnostic{
		Category: courierv1alpha1.TerminalDiagnosticCategoryCapacityExhaustion,
	}
	exhaustion.Status.Conditions = []metav1.Condition{{
		Type: courierv1alpha1.ConditionCapacityRecovery, Status: metav1.ConditionFalse, Reason: CapacityRecoveryUnsafeWork,
	}}

	lostWorkspace := rowRun("lost-workspace", courierv1alpha1.PhaseBlockedExternal)
	lostWorkspace.Status.TerminalDiagnostic = &courierv1alpha1.TerminalDiagnostic{
		Category: courierv1alpha1.TerminalDiagnosticCategoryCapacityExhaustion,
	}
	lostWorkspace.Status.Conditions = []metav1.Condition{{
		Type: courierv1alpha1.ConditionCapacityRecovery, Status: metav1.ConditionFalse, Reason: CapacityRecoveryUnsafeWork,
	}}
	lostWorkspace.Status.WorkspaceLoss = &courierv1alpha1.WorkspaceLossRecord{ObservedAt: metav1.NewTime(testNow)}

	retryHold := rowRun("retry-hold", courierv1alpha1.PhaseFailed)
	retryHold.Status.RetryRequest = &courierv1alpha1.RetryRequest{State: courierv1alpha1.RetryRequestStateRequested}

	settlementHold := rowRun("settlement-hold", courierv1alpha1.PhaseFailed)
	settlementHold.Status.CISettlement = &courierv1alpha1.CISettlement{}

	tests := []struct {
		name      string
		run       *courierv1alpha1.CoderRun
		wantClass string
		wantBasis string
	}{
		{
			name: "capacity-ownership-hold-stated", run: exhaustion,
			wantClass: AttemptParked, wantBasis: unsafeHold,
		},
		{
			name: "lost-workspace-hold-stated", run: lostWorkspace,
			wantClass: AttemptParked, wantBasis: lostWorkspaceHold,
		},
		{
			name: "retry-hold-stated", run: retryHold,
			wantClass: AttemptRetained, wantBasis: "retry request outstanding",
		},
		{
			name: "ci-settlement-hold-stated", run: settlementHold,
			wantClass: AttemptRetained, wantBasis: "ci settlement outstanding",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			attempt := ProjectRunSummary(tc.run, testOptions()).Attempt
			if attempt.Class != tc.wantClass {
				t.Errorf("Attempt.Class = %q, want %q", attempt.Class, tc.wantClass)
			}
			if !slices.Contains(attempt.Basis, tc.wantBasis) {
				t.Errorf("Attempt.Basis = %v, must contain %q: the row must state the hold the controller actually gates on", attempt.Basis, tc.wantBasis)
			}
			rowBoundedBasis(t, attempt)
		})
	}
}

// TestRowAttemptExpiryParity pins that the row's attempt expiry and the
// detail's reap expiry are the same clock, computed from the configured
// window and the marker the reaper reads.
func TestRowAttemptExpiryParity(t *testing.T) {
	opts := Options{Now: testNow, StaleWindow: 15 * time.Minute, DoneRetention: 42 * time.Minute}
	markerAt := testNow.Add(-time.Minute)

	tests := []struct {
		name       string
		phase      courierv1alpha1.Phase
		marker     string
		wantExpiry *time.Time
	}{
		{name: "valid-marker", phase: courierv1alpha1.PhaseDone, marker: markerAt.Format(time.RFC3339)},
		{name: "no-window-phase", phase: courierv1alpha1.PhaseRunning},
		{name: "malformed-marker", phase: courierv1alpha1.PhaseDone, marker: "yesterday"},
		{name: "absent-marker", phase: courierv1alpha1.PhaseDone},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			run := rowRun("expiry", tc.phase)
			if tc.marker != "" {
				run.Annotations = map[string]string{ReapMarkerForPhase(tc.phase): tc.marker}
			}
			attempt := ProjectRunSummary(run, opts).Attempt
			reap := ProjectRunDetail(run, opts).Reap
			if !rowTimesEqual(attempt.ExpiresAt, reap.RetentionExpiresAt) {
				t.Errorf("row expiry %v != detail expiry %v: one run must never state two retention clocks",
					attempt.ExpiresAt, reap.RetentionExpiresAt)
			}
			if tc.marker == "" || tc.phase == courierv1alpha1.PhaseRunning || tc.marker == "yesterday" {
				if attempt.ExpiresAt != nil {
					t.Errorf("expiry = %v, want nil: no valid marker clock means no expiry to promise", attempt.ExpiresAt)
				}
				return
			}
			want := markerAt.Add(42 * time.Minute)
			if attempt.ExpiresAt == nil || !attempt.ExpiresAt.Time.Equal(want) {
				t.Errorf("expiry = %v, want %s: the configured window, not the default, must drive the stated clock", attempt.ExpiresAt, want)
			}
			if reap.RetentionWindowSeconds == nil || *reap.RetentionWindowSeconds != int64(42*60) {
				t.Errorf("detail window = %v, want 2520s from the configured DoneRetention", reap.RetentionWindowSeconds)
			}
		})
	}
}

// TestRowListDetailAgreement pins that heartbeat and publication are one
// projection: the row and the detail can never disagree.
func TestRowListDetailAgreement(t *testing.T) {
	withPublication := rowRun("published", courierv1alpha1.PhaseFailed)
	withPublication.Status.LastCommit = "abc123"
	withPublication.Status.CheckFingerprint = "fp"
	withPublication.Status.FailedCheckFingerprint = "ffp"
	withPublication.Status.DeclaredNoChange = true

	tests := []struct {
		name string
		run  *courierv1alpha1.CoderRun
	}{
		{"fresh-heartbeat", func() *courierv1alpha1.CoderRun {
			run := rowRun("live", courierv1alpha1.PhaseRunning)
			run.Status.Heartbeat = &courierv1alpha1.Heartbeat{At: metav1.NewTime(testNow.Add(-time.Minute))}
			return run
		}()},
		{"no-heartbeat", rowRun("quiet", courierv1alpha1.PhasePending)},
		{"publication", withPublication},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			row := ProjectRunSummary(tc.run, testOptions())
			detail := ProjectRunDetail(tc.run, testOptions())
			if !reflect.DeepEqual(detail.Heartbeat, row.Heartbeat) {
				t.Errorf("detail heartbeat %+v != row heartbeat %+v: the detail states them because the row does",
					detail.Heartbeat, row.Heartbeat)
			}
			if !reflect.DeepEqual(detail.Publication, row.Publication) {
				t.Errorf("detail publication %+v != row publication %+v: one run must never state two publication views",
					detail.Publication, row.Publication)
			}
		})
	}
}

// TestRowCoordinatorPresence pins the durable-status coordinator view: it is
// never a pod read, so it never claims Unavailable or Blocked and never reads
// Healthy from a heartbeat alone.
func TestRowCoordinatorPresence(t *testing.T) {
	live := []struct {
		name      string
		phase     courierv1alpha1.Phase
		heartbeat *metav1.Time
		want      Availability
	}{
		{name: "claimed-retained-fresh-heartbeat", phase: courierv1alpha1.PhaseClaimed, heartbeat: ptrTime(metav1.NewTime(testNow.Add(-time.Minute))), want: AvailabilityUnknown},
		{name: "fresh-heartbeat", phase: courierv1alpha1.PhaseRunning, heartbeat: ptrTime(metav1.NewTime(testNow.Add(-time.Minute))), want: AvailabilityUnknown},
		{name: "stale-heartbeat", phase: courierv1alpha1.PhaseRunning, heartbeat: ptrTime(metav1.NewTime(testNow.Add(-2 * time.Hour))), want: AvailabilityStale},
		{name: "no-heartbeat", phase: courierv1alpha1.PhaseRunning, heartbeat: nil, want: AvailabilityUnknown},
	}
	for _, tc := range live {
		t.Run(tc.name, func(t *testing.T) {
			run := rowRun("presence", tc.phase)
			if tc.heartbeat != nil {
				run.Status.Heartbeat = &courierv1alpha1.Heartbeat{At: *tc.heartbeat}
			}
			presence := ProjectRunSummary(run, testOptions()).CoordinatorState
			if presence.Availability != tc.want {
				t.Errorf("Availability = %q, want %q: the row states heartbeat freshness only and never attests a live pod",
					presence.Availability, tc.want)
			}
			if presence.Availability == AvailabilityHealthy {
				t.Errorf("Availability = %q: a fresh heartbeat can be retained while no coordinator pod exists", presence.Availability)
			}
			if presence.Availability == AvailabilityUnavailable || presence.Availability == AvailabilityBlocked {
				t.Errorf("Availability = %q: the row reads no pods, so it can never hold pod-level negative evidence", presence.Availability)
			}
		})
	}

	// A zero heartbeat stamp carries no time evidence, so it must read Unknown,
	// not Stale: absence and staleness are different facts.
	t.Run("zero-timestamp-heartbeat-is-unknown", func(t *testing.T) {
		run := rowRun("presence", courierv1alpha1.PhaseRunning)
		run.Status.Heartbeat = &courierv1alpha1.Heartbeat{At: metav1.Time{}}
		if got := ProjectRunSummary(run, testOptions()).CoordinatorState.Availability; got != AvailabilityUnknown {
			t.Errorf("Availability = %q, want Unknown: a zero stamp is no timestamp evidence, not a stale one", got)
		}
	})

	// Verifying is the controller's normal post-exit phase (and CI park holds no
	// coordinator pod), so a freshly retained heartbeat must never read Healthy.
	for _, tc := range []struct {
		name   string
		phase  courierv1alpha1.Phase
		ciPark bool
	}{
		{"verifying-post-exit", courierv1alpha1.PhaseVerifying, false},
		{"verifying-ci-parked", courierv1alpha1.PhaseVerifying, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := rowRun("post-exit", tc.phase)
			run.Status.StartedAt = ptrTime(metav1.NewTime(testNow.Add(-30 * time.Minute)))
			run.Status.Heartbeat = &courierv1alpha1.Heartbeat{At: metav1.NewTime(testNow.Add(-time.Minute))}
			if tc.ciPark {
				run.Status.CIPark = &courierv1alpha1.CIParkState{ParkedAt: metav1.NewTime(testNow.Add(-5 * time.Minute))}
			}
			presence := ProjectRunSummary(run, testOptions()).CoordinatorState
			if presence.Availability != AvailabilityEmpty {
				t.Errorf("phase %s Availability = %q, want Empty: the executor exited and observeVerifying watches the forge, not coordinator liveness",
					tc.phase, presence.Availability)
			}
		})
	}

	// Phases with no supported execution evidence stay Unknown even beside a
	// fresh heartbeat: the phase cannot tie it to a live coordinator pod.
	for _, phase := range []courierv1alpha1.Phase{courierv1alpha1.PhasePending, "", courierv1alpha1.Phase("Unreleased")} {
		t.Run("no-execution-evidence-"+string(phase), func(t *testing.T) {
			run := rowRun("no-evidence", phase)
			run.Status.Heartbeat = &courierv1alpha1.Heartbeat{At: metav1.NewTime(testNow.Add(-time.Minute))}
			if got := ProjectRunSummary(run, testOptions()).CoordinatorState.Availability; got != AvailabilityUnknown {
				t.Errorf("phase %q Availability = %q, want Unknown: no supported execution evidence ties a heartbeat to a live coordinator",
					phase, got)
			}
		})
	}

	for _, phase := range []courierv1alpha1.Phase{
		courierv1alpha1.PhaseAwaitingReview, courierv1alpha1.PhaseHandedOff, courierv1alpha1.PhaseNeedsHuman,
		courierv1alpha1.PhaseDone, courierv1alpha1.PhaseAlreadyDone, courierv1alpha1.PhaseFailed,
		courierv1alpha1.PhaseBlockedExternal,
	} {
		t.Run("terminal-"+string(phase), func(t *testing.T) {
			run := rowRun("terminal", phase)
			run.Status.Heartbeat = &courierv1alpha1.Heartbeat{At: metav1.NewTime(testNow.Add(-time.Minute))}
			presence := ProjectRunSummary(run, testOptions()).CoordinatorState
			if presence.Availability != AvailabilityEmpty {
				t.Errorf("terminal phase %s Availability = %q, want Empty: execution ended, no coordinator is expected", phase, presence.Availability)
			}
		})
	}

	t.Run("started-only-when-stamped", func(t *testing.T) {
		run := rowRun("started", courierv1alpha1.PhaseRunning)
		if ProjectRunSummary(run, testOptions()).CoordinatorState.Started {
			t.Error("Started = true without status.startedAt: the row may only claim the container ran when the object says so")
		}
		run.Status.StartedAt = ptrTime(metav1.NewTime(testNow.Add(-30 * time.Minute)))
		if !ProjectRunSummary(run, testOptions()).CoordinatorState.Started {
			t.Error("Started = false with status.startedAt stamped: a recorded start must be stated")
		}
	})
}

// TestRowPhaseAge pins the phase-age clock and the basis that names it, with
// explicit absence when no stamp exists and clamping for future stamps.
func TestRowPhaseAge(t *testing.T) {
	tests := []struct {
		name       string
		created    time.Time
		phaseEnter *metav1.Time
		wantBasis  string
		wantAge    *int64
	}{
		{
			name: "phase-entered-stamp-wins", created: testNow.Add(-3 * time.Hour),
			phaseEnter: ptrTime(metav1.NewTime(testNow.Add(-10 * time.Minute))),
			wantBasis:  PhaseAgeBasisPhaseEnteredAt, wantAge: rowInt64p(600),
		},
		{
			name: "creation-fallback", created: testNow.Add(-1 * time.Hour), phaseEnter: nil,
			wantBasis: PhaseAgeBasisCreationTimestamp, wantAge: rowInt64p(3600),
		},
		{name: "no-clock", created: time.Time{}, phaseEnter: nil, wantBasis: "", wantAge: nil},
		{
			name: "future-stamp-clamps", created: testNow.Add(-time.Hour),
			phaseEnter: ptrTime(metav1.NewTime(testNow.Add(30 * time.Minute))),
			wantBasis:  PhaseAgeBasisPhaseEnteredAt, wantAge: rowInt64p(0),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			run := rowRun("age", courierv1alpha1.PhaseRunning)
			run.CreationTimestamp = metav1.NewTime(tc.created)
			if tc.created.IsZero() {
				run.CreationTimestamp = metav1.Time{}
			}
			run.Status.PhaseEnteredAt = tc.phaseEnter
			summary := ProjectRunSummary(run, testOptions())
			if summary.PhaseAgeBasis != tc.wantBasis {
				t.Errorf("PhaseAgeBasis = %q, want %q: an age must name the clock it measures from", summary.PhaseAgeBasis, tc.wantBasis)
			}
			switch {
			case tc.wantAge == nil && summary.PhaseAgeSeconds != nil:
				t.Errorf("PhaseAgeSeconds = %d, want nil: no stamp means no clock, not a zero age", *summary.PhaseAgeSeconds)
			case tc.wantAge != nil && summary.PhaseAgeSeconds == nil:
				t.Error("PhaseAgeSeconds = nil, want a measured age")
			case tc.wantAge != nil && *summary.PhaseAgeSeconds != *tc.wantAge:
				t.Errorf("PhaseAgeSeconds = %d, want %d", *summary.PhaseAgeSeconds, *tc.wantAge)
			}
		})
	}
}

// TestRowObservedAtFreshness pins ObservedAt as the latest recorded activity
// among the run's own stamps, with explicit Unknown when none exist, and
// pins that the projected instant is a copy of the object's.
func TestRowObservedAtFreshness(t *testing.T) {
	created := testNow.Add(-5 * time.Hour)
	phaseEntered := testNow.Add(-4 * time.Hour)
	finished := testNow.Add(-3 * time.Hour)
	diagnosed := testNow.Add(-2 * time.Hour)
	beat := testNow.Add(-1 * time.Hour)

	base := func() *courierv1alpha1.CoderRun {
		run := rowRun("observed", courierv1alpha1.PhaseFailed)
		run.CreationTimestamp = metav1.NewTime(created)
		run.Status.PhaseEnteredAt = ptrTime(metav1.NewTime(phaseEntered))
		run.Status.FinishedAt = ptrTime(metav1.NewTime(finished))
		run.Status.TerminalDiagnostic = &courierv1alpha1.TerminalDiagnostic{
			Category: courierv1alpha1.TerminalDiagnosticCategoryVerifierRejection, ObservedAt: ptrTime(metav1.NewTime(diagnosed)),
		}
		run.Status.Heartbeat = &courierv1alpha1.Heartbeat{At: metav1.NewTime(beat)}
		return run
	}

	tests := []struct {
		name         string
		mutate       func(*courierv1alpha1.CoderRun)
		wantObserved *time.Time
		wantFresh    Freshness
	}{
		{name: "heartbeat-is-latest", wantObserved: &beat, wantFresh: FreshnessStale},
		{
			name:         "diagnostic-when-no-heartbeat",
			mutate:       func(r *courierv1alpha1.CoderRun) { r.Status.Heartbeat = nil },
			wantObserved: &diagnosed, wantFresh: FreshnessStale,
		},
		{
			name:         "finish-when-no-diagnostic",
			mutate:       func(r *courierv1alpha1.CoderRun) { r.Status.Heartbeat = nil; r.Status.TerminalDiagnostic = nil },
			wantObserved: &finished, wantFresh: FreshnessStale,
		},
		{
			name: "phase-entry-when-no-finish",
			mutate: func(r *courierv1alpha1.CoderRun) {
				r.Status.Heartbeat = nil
				r.Status.TerminalDiagnostic = nil
				r.Status.FinishedAt = nil
			},
			wantObserved: &phaseEntered, wantFresh: FreshnessStale,
		},
		{
			name: "creation-when-nothing-else",
			mutate: func(r *courierv1alpha1.CoderRun) {
				r.Status.Heartbeat = nil
				r.Status.TerminalDiagnostic = nil
				r.Status.FinishedAt = nil
				r.Status.PhaseEnteredAt = nil
			},
			wantObserved: &created, wantFresh: FreshnessStale,
		},
		{name: "fresh-activity-reads-fresh", mutate: func(r *courierv1alpha1.CoderRun) {
			r.CreationTimestamp = metav1.NewTime(testNow.Add(-2 * time.Minute))
			r.Status.PhaseEnteredAt = ptrTime(metav1.NewTime(testNow.Add(-2 * time.Minute)))
			r.Status.FinishedAt = nil
			r.Status.TerminalDiagnostic = nil
			r.Status.Heartbeat = &courierv1alpha1.Heartbeat{At: metav1.NewTime(testNow.Add(-time.Minute))}
		}, wantObserved: nil, wantFresh: FreshnessFresh},
		{
			name: "no-stamps-is-unknown",
			mutate: func(r *courierv1alpha1.CoderRun) {
				r.CreationTimestamp = metav1.Time{}
				r.Status.Heartbeat = nil
				r.Status.TerminalDiagnostic = nil
				r.Status.FinishedAt = nil
				r.Status.PhaseEnteredAt = nil
			},
			wantObserved: nil, wantFresh: FreshnessUnknown,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			run := base()
			if tc.mutate != nil {
				tc.mutate(run)
			}
			summary := ProjectRunSummary(run, testOptions())
			if tc.wantObserved != nil {
				if summary.ObservedAt == nil || !summary.ObservedAt.Time.Equal(*tc.wantObserved) {
					t.Errorf("ObservedAt = %v, want %s: the row must report the latest stamp the object carries",
						summary.ObservedAt, tc.wantObserved)
				}
			} else if tc.wantFresh != FreshnessUnknown {
				if summary.ObservedAt == nil || !summary.ObservedAt.Time.Equal(testNow.Add(-time.Minute)) {
					t.Errorf("ObservedAt = %v, want the fresh heartbeat instant", summary.ObservedAt)
				}
			} else if summary.ObservedAt != nil {
				t.Errorf("ObservedAt = %v, want nil: an unstamped run records no activity", summary.ObservedAt)
			}
			if summary.ActivityFreshness != tc.wantFresh {
				t.Errorf("ActivityFreshness = %q, want %q: a timestamp's absence or age must always be named",
					summary.ActivityFreshness, tc.wantFresh)
			}
		})
	}

	t.Run("observed-at-is-a-copy", func(t *testing.T) {
		run := base()
		summary := ProjectRunSummary(run, testOptions())
		if summary.ObservedAt == nil {
			t.Fatal("fixture lost its observed instant")
		}
		before := summary.ObservedAt.DeepCopy()
		run.Status.Heartbeat.At = metav1.NewTime(testNow)
		run.CreationTimestamp = metav1.NewTime(testNow)
		if !summary.ObservedAt.Time.Equal(before.Time) {
			t.Errorf("ObservedAt drifted to %v after the source run was mutated: the projection must hand back a copy, not a live pointer",
				summary.ObservedAt)
		}
	})
}

// TestRowRetryProjection pins the compact retry record: state vocabulary,
// stamps, and absence.
func TestRowRetryProjection(t *testing.T) {
	t.Run("absent-request-is-nil", func(t *testing.T) {
		if retry := ProjectRunSummary(rowRun("none", courierv1alpha1.PhaseRunning), testOptions()).Retry; retry != nil {
			t.Errorf("Retry = %+v, want nil: no request has ever been recorded, and nil is not a refusal", retry)
		}
	})

	tests := []struct {
		state courierv1alpha1.RetryRequestState
		want  string
	}{
		{state: courierv1alpha1.RetryRequestStateRequested, want: "Requested"},
		{state: courierv1alpha1.RetryRequestStateRequeued, want: "Requeued"},
		{state: courierv1alpha1.RetryRequestStateMoot, want: "Moot"},
		{state: courierv1alpha1.RetryRequestStateRefused, want: "Refused"},
		{state: courierv1alpha1.RetryRequestState("Teleporting"), want: "Unknown"},
	}
	for _, tc := range tests {
		t.Run("state-"+tc.want, func(t *testing.T) {
			run := rowRun("retry", courierv1alpha1.PhaseFailed)
			run.Status.RetryRequest = &courierv1alpha1.RetryRequest{ID: "r1", State: tc.state}
			retry := ProjectRunSummary(run, testOptions()).Retry
			if retry == nil {
				t.Fatal("Retry = nil, want the recorded request projected")
			}
			if retry.State != tc.want {
				t.Errorf("Retry.State = %q, want %q: an out-of-enum state is Unknown, never interpreted", retry.State, tc.want)
			}
		})
	}

	t.Run("stamps-honored", func(t *testing.T) {
		settledAt := metav1.NewTime(testNow.Add(-30 * time.Minute))
		run := rowRun("retry-stamps", courierv1alpha1.PhaseFailed)
		run.Status.RetryRequest = &courierv1alpha1.RetryRequest{ID: "r1", State: courierv1alpha1.RetryRequestStateMoot, SettledAt: &settledAt}
		retry := ProjectRunSummary(run, testOptions()).Retry
		if retry.RequestedAt != nil {
			t.Errorf("RequestedAt = %v, want nil for a zero request stamp", retry.RequestedAt)
		}
		if retry.SettledAt == nil || !retry.SettledAt.Time.Equal(settledAt.Time) {
			t.Errorf("SettledAt = %v, want %v", retry.SettledAt, settledAt)
		}
		requestedAt := metav1.NewTime(testNow.Add(-45 * time.Minute))
		run.Status.RetryRequest.RequestedAt = requestedAt
		retry = ProjectRunSummary(run, testOptions()).Retry
		if retry.RequestedAt == nil || !retry.RequestedAt.Time.Equal(requestedAt.Time) {
			t.Errorf("RequestedAt = %v, want %v", retry.RequestedAt, requestedAt)
		}
	})
}

// TestRowDiagnosticProjection pins the compact terminal cause: category
// folding, bounded outcome, and absence.
func TestRowDiagnosticProjection(t *testing.T) {
	t.Run("absent-diagnostic-is-nil", func(t *testing.T) {
		if diag := ProjectRunSummary(rowRun("none", courierv1alpha1.PhaseRunning), testOptions()).Diagnostic; diag != nil {
			t.Errorf("Diagnostic = %+v, want nil: no terminal cause was recorded", diag)
		}
	})

	t.Run("unrecognized-category-folds", func(t *testing.T) {
		run := rowRun("fold", courierv1alpha1.PhaseFailed)
		run.Status.TerminalDiagnostic = &courierv1alpha1.TerminalDiagnostic{
			Category: courierv1alpha1.TerminalDiagnosticCategory("temporal-anomaly"),
		}
		summary := ProjectRunSummary(run, testOptions())
		if summary.Diagnostic == nil {
			t.Fatal("Diagnostic = nil, want the recorded cause projected")
		}
		if want := string(courierv1alpha1.TerminalDiagnosticCategoryUnknown); summary.Diagnostic.Category != want {
			t.Errorf("Category = %q, want the API's unknown category: an unrecognized cause is never echoed", summary.Diagnostic.Category)
		}
		if body := rowMarshal(t, summary); strings.Contains(body, "temporal-anomaly") {
			t.Errorf("marshaled row echoes the unrecognized category: %s", body)
		}
	})

	t.Run("known-category-and-fields-verbatim", func(t *testing.T) {
		observedAt := metav1.NewTime(testNow.Add(-time.Minute))
		run := rowRun("known", courierv1alpha1.PhaseFailed)
		run.Status.TerminalDiagnostic = &courierv1alpha1.TerminalDiagnostic{
			Category: courierv1alpha1.TerminalDiagnosticCategoryVerifierRejection,
			ExitCode: int32p(7), Outcome: "verifier-rejected", ObservedAt: &observedAt,
		}
		diag := ProjectRunSummary(run, testOptions()).Diagnostic
		if diag == nil {
			t.Fatal("Diagnostic = nil, want the recorded cause projected")
		}
		if diag.Category != "verifier-rejection" || diag.ExitCode == nil || *diag.ExitCode != 7 {
			t.Errorf("diagnostic = %+v, want the recorded category and exit code", diag)
		}
		if diag.Outcome != "verifier-rejected" {
			t.Errorf("Outcome = %q, want verifier-rejected", diag.Outcome)
		}
		if diag.ObservedAt == nil || !diag.ObservedAt.Time.Equal(observedAt.Time) {
			t.Errorf("ObservedAt = %v, want %v", diag.ObservedAt, observedAt)
		}
		if diag.Freshness != FreshnessFresh {
			t.Errorf("Freshness = %q, want Fresh inside the staleness window", diag.Freshness)
		}
	})

	t.Run("outcome-bounded-and-control-stripped", func(t *testing.T) {
		hostile := strings.Repeat("declared outcome ", 60) + "\x00\x01\x1b[31m" + strings.Repeat("x", 500)
		run := rowRun("hostile", courierv1alpha1.PhaseFailed)
		run.Status.TerminalDiagnostic = &courierv1alpha1.TerminalDiagnostic{
			Category: courierv1alpha1.TerminalDiagnosticCategoryNeedsDecision, Outcome: hostile,
		}
		outcome := ProjectRunSummary(run, testOptions()).Diagnostic.Outcome
		if n := len([]rune(outcome)); n > DefaultTextBound {
			t.Errorf("Outcome is %d runes, past the %d-rune row bound", n, DefaultTextBound)
		}
		for _, r := range outcome {
			if r < 0x20 || r == 0x7f {
				t.Errorf("Outcome carries control character %U: hostile text must not smuggle escape sequences into JSON", r)
			}
		}
	})
}

// TestRowRowRedaction pins that the list row never carries the run's
// free-text reason, source-owned identifiers, or pod identity.
func TestRowRowRedaction(t *testing.T) {
	run := rowRun("secrets", courierv1alpha1.PhaseFailed)
	run.Spec.WorkItemID = "SECRET-WORK-ITEM-ID"
	run.Spec.SourceContext = "SECRET-SOURCE-CONTEXT"
	run.Status.SourceReceipt = "SECRET-SOURCE-RECEIPT"
	run.Status.RetryRequest = &courierv1alpha1.RetryRequest{
		ID: "r1", State: courierv1alpha1.RetryRequestStateRefused, Reason: "SECRET-RETRY-REASON",
	}
	run.Status.TerminalDiagnostic = &courierv1alpha1.TerminalDiagnostic{
		Category: courierv1alpha1.TerminalDiagnosticCategoryExecutorCrash,
		Reason:   "SECRET-DIAG-REASON",
		Outcome:  "crashed",
		Container: &courierv1alpha1.TerminalContainerDiagnostic{
			PodName: "SECRET-POD-NAME", PodUID: "SECRET-POD-UID",
			ContainerID: "containerd://SECRET-CONTAINER-ID", Image: "SECRET-IMAGE",
			NodeName: "SECRET-NODE", ContainerName: "coordinator",
		},
	}

	summary := ProjectRunSummary(run, testOptions())
	if summary.Diagnostic == nil || summary.Retry == nil {
		t.Fatal("redaction fixture lost its diagnostic or retry block; the leak check below would pass vacuously")
	}
	body := rowMarshal(t, summary)
	for _, secret := range []string{
		"SECRET-DIAG-REASON", "SECRET-RETRY-REASON", "SECRET-WORK-ITEM-ID",
		"SECRET-SOURCE-CONTEXT", "SECRET-SOURCE-RECEIPT",
		"SECRET-POD-NAME", "SECRET-POD-UID", "SECRET-CONTAINER-ID", "SECRET-IMAGE", "SECRET-NODE",
	} {
		if strings.Contains(body, secret) {
			t.Errorf("row leak: %q appears in the marshaled list row", secret)
		}
	}
}

// TestRowNilRun pins that a nil projection names its unknown states rather
// than serving empty strings a consumer could read as healthy zeros.
func TestRowNilRun(t *testing.T) {
	summary := ProjectRunSummary(nil, testOptions())
	if summary.ActivityFreshness != FreshnessUnknown {
		t.Errorf("ActivityFreshness = %q, want Unknown: absence is a state, not a zero", summary.ActivityFreshness)
	}
	if summary.Heartbeat.Freshness != FreshnessUnknown {
		t.Errorf("Heartbeat.Freshness = %q, want Unknown", summary.Heartbeat.Freshness)
	}
	if summary.CoordinatorState.Availability != AvailabilityUnknown {
		t.Errorf("CoordinatorState.Availability = %q, want Unknown", summary.CoordinatorState.Availability)
	}
	if summary.Attempt.Class != AttemptUnknown {
		t.Errorf("Attempt.Class = %q, want %q", summary.Attempt.Class, AttemptUnknown)
	}
}

// TestRowDetailEmbedsRow pins the response shape the inline row gives the
// detail endpoint: the row's blocks must survive inlining (an outer field of the
// same name would silently drop them) and must state the row's own values.
func TestRowDetailEmbedsRow(t *testing.T) {
	run := rowRun("shape", courierv1alpha1.PhaseFailed)
	run.Status.Heartbeat = &courierv1alpha1.Heartbeat{At: metav1.NewTime(testNow.Add(-time.Minute))}
	run.Status.StartedAt = ptrTime(metav1.NewTime(testNow.Add(-time.Hour)))
	run.Status.LastCommit = "abc1234"
	run.Status.RetryRequest = &courierv1alpha1.RetryRequest{
		ID: "r1", State: courierv1alpha1.RetryRequestStateRefused,
	}
	run.Status.TerminalDiagnostic = &courierv1alpha1.TerminalDiagnostic{
		Category: courierv1alpha1.TerminalDiagnosticCategoryExecutorCrash,
	}

	block := func(t *testing.T, payload any) map[string]json.RawMessage {
		t.Helper()
		var out map[string]json.RawMessage
		if err := json.Unmarshal([]byte(rowMarshal(t, payload)), &out); err != nil {
			t.Fatalf("decode shape: %v", err)
		}
		return out
	}

	opts := testOptions()
	row := block(t, ProjectRunSummary(run, opts))
	detail := block(t, ProjectRunDetail(run, opts))

	for _, key := range []string{
		"work", "activityFreshness", "attempt", "heartbeat",
		"coordinatorState", "publication", "ciParked", "retry", "diagnostic",
	} {
		if _, ok := detail[key]; !ok {
			t.Errorf("detail response has no %q block: the inlined row lost it", key)
		}
		if !reflect.DeepEqual(row[key], detail[key]) {
			t.Errorf("detail %q = %s, want the row's own %s: two surfaces must not state two values",
				key, detail[key], row[key])
		}
	}
	// The detail's own diagnostic keeps its distinct name, so the row's presence
	// block and the detail's redacted container identity never overwrite each other.
	if _, ok := detail["coordinator"]; !ok {
		t.Error("detail response has no coordinator block: the diagnostic must survive the row's coordinatorState")
	}
	if _, ok := row["coordinator"]; ok {
		t.Error("list row carries a coordinator diagnostic block: only the detail projects container identity")
	}
	if _, ok := detail["reap"]; !ok {
		t.Error("detail response has no reap block")
	}
}
