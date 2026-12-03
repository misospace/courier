package readapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

// fltMixedFixture serves the shared #884 filter dataset: eight in-namespace runs
// spanning both repositories, all four work modes, every attempt class, three
// refs, three lanes, four sources, and one run carrying no phase clock at all.
// Creation stamps are whole hours old so an age bound compares against them with
// hours of margin: the server reads its own clock, so a fixture measured in
// seconds could only ever be asserted at zero.
func fltMixedFixture(t *testing.T) http.Handler {
	t.Helper()
	now := time.Now().UTC()
	specs := []struct {
		name, repo, lane, source string
		mode                     courierv1alpha1.Mode
		ref                      int
		phase                    courierv1alpha1.Phase
		hoursAgo                 int
		markerAgo                time.Duration
	}{
		{name: "current-open", repo: "acme/widget", lane: "fast", source: "github-label", mode: courierv1alpha1.ModeResolveIssue, ref: 101, phase: courierv1alpha1.PhaseRunning, hoursAgo: 10},
		{name: "current-verify", repo: "acme/widget", lane: "slow", source: "dispatch", mode: courierv1alpha1.ModeFixPR, ref: 202, phase: courierv1alpha1.PhaseVerifying, hoursAgo: 9},
		{name: "parked-review", repo: "acme/widget", lane: "fast", source: "github-label", mode: courierv1alpha1.ModeFixPR, ref: 202, phase: courierv1alpha1.PhaseAwaitingReview, hoursAgo: 8},
		{name: "retained-done", repo: "other/gadget", lane: "fast", source: "dispatch", mode: courierv1alpha1.ModeResolveIssue, ref: 303, phase: courierv1alpha1.PhaseDone, hoursAgo: 7, markerAgo: time.Minute},
		{name: "reapable-done", repo: "other/gadget", lane: "slow", source: "dispatch", mode: courierv1alpha1.ModeResolveIssue, ref: 303, phase: courierv1alpha1.PhaseDone, hoursAgo: 6, markerAgo: 6 * time.Hour},
		{name: "unknown-phase", repo: "acme/widget", lane: "fast", source: "manual", mode: courierv1alpha1.ModeRebase, ref: 404, phase: courierv1alpha1.Phase("Quantum"), hoursAgo: 5},
		{name: "contribute-run", repo: "acme/widget", lane: "slow", source: "manual", mode: courierv1alpha1.ModeContribute, ref: 0, phase: courierv1alpha1.PhaseRunning, hoursAgo: 4},
		{name: "no-clock", repo: "acme/widget", lane: "fast", source: "github-label", mode: courierv1alpha1.ModeResolveIssue, ref: 101, phase: courierv1alpha1.PhaseRunning},
	}
	runs := make([]*courierv1alpha1.CoderRun, 0, len(specs))
	for _, spec := range specs {
		created := now.Add(-time.Duration(spec.hoursAgo) * time.Hour)
		run := runFixture(spec.name, spec.source, spec.lane, spec.phase, created)
		run.Spec.Repo = spec.repo
		run.Spec.Mode = spec.mode
		run.Spec.Ref = spec.ref
		if spec.mode == courierv1alpha1.ModeContribute {
			run.Spec.WorkRepo = "fork/widget"
		}
		if spec.markerAgo > 0 {
			marker := now.Add(-spec.markerAgo).Truncate(time.Second).Format(time.RFC3339)
			run.Annotations = map[string]string{AnnotationDoneAt: marker}
		}
		runs = append(runs, &run)
	}
	// Carrying neither status.phaseEnteredAt nor a creation timestamp is exactly
	// what makes phaseAgeEvidence report no clock.
	runs[len(runs)-1].CreationTimestamp = metav1.Time{}
	runs[len(runs)-1].Status.PhaseEnteredAt = nil

	objs := make([]ctrlclient.Object, 0, len(runs))
	for _, run := range runs {
		objs = append(objs, run)
	}
	_, handler := serverFixture(t, objs...)
	return handler
}

// fltList asks for a run list and fails the test unless the route answered 200
// with a run-list envelope.
func fltList(t *testing.T, handler http.Handler, query string) RunSummaryList {
	t.Helper()
	rec := get(handler, PathRuns+query)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET %s%s = %d, want 200 (%s)", PathRuns, query, rec.Code, rec.Body.String())
	}
	envelope, body := envelopeOf(t, rec)
	if envelope.Kind != KindRunList {
		t.Fatalf("GET %s%s kind = %q, want %q", PathRuns, query, envelope.Kind, KindRunList)
	}
	var list RunSummaryList
	if err := json.Unmarshal(envelope.Payload, &list); err != nil {
		t.Fatalf("GET %s%s payload: %v\n%s", PathRuns, query, err, body)
	}
	return list
}

func fltNames(list RunSummaryList) []string {
	names := make([]string, 0, len(list.Items))
	for _, item := range list.Items {
		names = append(names, item.Name)
	}
	return names
}

// fltCheckWindow narrows the mixed fixture and pins the served names and total.
// Every window here fits the default page, so the page is never partial.
func fltCheckWindow(t *testing.T, handler http.Handler, query string, want []string) {
	t.Helper()
	list := fltList(t, handler, query)
	if got := fltNames(list); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("%s served %v, want %v", query, got, want)
	}
	if list.Pagination.Total != len(want) {
		t.Errorf("%s total = %d, want the filtered count %d", query, list.Pagination.Total, len(want))
	}
	if list.Pagination.More {
		t.Errorf("%s more = true for %d rows, which fit one default page", query, len(want))
	}
}

// fltReadCountingFixture is serverFixture plus a List counter, so a rejection
// can be pinned to never having reached the cluster reader.
func fltReadCountingFixture(t *testing.T, objs ...ctrlclient.Object) (http.Handler, *int) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := courierv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("add scheme: %v", err)
	}
	reads := 0
	reader := interceptor.NewClient(fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build(), interceptor.Funcs{
		List: func(ctx context.Context, c ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
			reads++
			return c.List(ctx, list, opts...)
		},
	})
	server, err := NewServer(ServerConfig{Reader: reader, Token: testToken, Bind: ":0", Namespace: "courier"})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	return server.Handler(), &reads
}

// fltAssertRejection pins the 400 contract: the fixed single-field error shape,
// and no Retry-After, which belongs to the shed and deadline paths only.
func fltAssertRejection(t *testing.T, handler http.Handler, query string) {
	t.Helper()
	rec := get(handler, PathRuns+query)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("GET %s%s = %d, want 400 (%s)", PathRuns, query, rec.Code, rec.Body.String())
		return
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Errorf("GET %s%s body is not the fixed error shape: %v (%s)", PathRuns, query, err, rec.Body.String())
		return
	}
	if len(body) != 1 || body["error"] == "" {
		t.Errorf("GET %s%s body = %s, want exactly one non-empty \"error\" field", PathRuns, query, rec.Body.String())
	}
	if retryAfter := rec.Header().Get("Retry-After"); retryAfter != "" {
		t.Errorf("GET %s%s carried Retry-After %q: a rejected filter is the caller's bug, not a retryable condition", PathRuns, query, retryAfter)
	}
}

func TestFilterRepoNarrowsToMatchingRuns(t *testing.T) {
	handler := fltMixedFixture(t)

	fltCheckWindow(t, handler, "?repo=acme/widget", []string{
		"contribute-run", "unknown-phase", "parked-review", "current-verify", "current-open", "no-clock",
	})
	fltCheckWindow(t, handler, "?repo=other%2Fgadget", []string{"reapable-done", "retained-done"})
	fltCheckWindow(t, handler, "?repo=nobody%2Fnothing", []string{})
}

func TestFilterModeNarrowsToMatchingRuns(t *testing.T) {
	handler := fltMixedFixture(t)

	tests := []struct {
		mode string
		want []string
	}{
		{mode: "resolve-issue", want: []string{"reapable-done", "retained-done", "current-open", "no-clock"}},
		{mode: "fix-pr", want: []string{"parked-review", "current-verify"}},
		{mode: "rebase", want: []string{"unknown-phase"}},
		{mode: "contribute", want: []string{"contribute-run"}},
	}
	for _, tc := range tests {
		t.Run(tc.mode, func(t *testing.T) {
			fltCheckWindow(t, handler, "?mode="+tc.mode, tc.want)
		})
	}
}

func TestFilterAttemptClassNarrowsToMatchingRuns(t *testing.T) {
	handler := fltMixedFixture(t)

	tests := []struct {
		class string
		want  []string
	}{
		{class: "current", want: []string{"contribute-run", "current-verify", "current-open", "no-clock"}},
		{class: "parked", want: []string{"parked-review"}},
		{class: "retained", want: []string{"retained-done"}},
		{class: "reapable", want: []string{"reapable-done"}},
		{class: "unknown", want: []string{"unknown-phase"}},
	}
	for _, tc := range tests {
		t.Run(tc.class, func(t *testing.T) {
			fltCheckWindow(t, handler, "?attempt="+tc.class, tc.want)
		})
	}
}

func TestFilterRefNarrowsToMatchingRuns(t *testing.T) {
	handler := fltMixedFixture(t)

	fltCheckWindow(t, handler, "?ref=101", []string{"current-open", "no-clock"})
	fltCheckWindow(t, handler, "?ref=202", []string{"parked-review", "current-verify"})
	fltCheckWindow(t, handler, "?ref=303", []string{"reapable-done", "retained-done"})
	fltCheckWindow(t, handler, "?ref=404", []string{"unknown-phase"})
	fltCheckWindow(t, handler, "?ref=999999", []string{})
}

func TestFilterPhaseAgeWindowNarrowsToMatchingRuns(t *testing.T) {
	handler := fltMixedFixture(t)

	fltCheckWindow(t, handler, "?phaseAgeSecondsGte=30000", []string{"current-verify", "current-open"})
	fltCheckWindow(t, handler, "?phaseAgeSecondsLte=20000", []string{"contribute-run", "unknown-phase"})
	fltCheckWindow(t, handler, "?phaseAgeSecondsGte=20000&phaseAgeSecondsLte=30000", []string{
		"reapable-done", "retained-done", "parked-review",
	})
}

func TestFilterPhaseAgeInclusiveBoundary(t *testing.T) {
	// A future phase-entry stamp clamps projected age to exactly zero, the one
	// instant this HTTP surface can state an age equal to its bound: the server
	// reads its own clock, so a past stamp has already aged past the second it
	// was stamped at by the time the bound is compared.
	now := time.Now().UTC()
	edgeZero := runFixture("edge-zero", "github-label", "fast", courierv1alpha1.PhaseRunning, now.Add(-45*time.Second))
	edgeZero.Status.PhaseEnteredAt = ptrTime(metav1.NewTime(now.Add(time.Hour)))
	edgeOld := runFixture("edge-old", "github-label", "fast", courierv1alpha1.PhaseRunning, now.Add(-45*time.Second))
	edgeOld.Status.PhaseEnteredAt = ptrTime(metav1.NewTime(now.Add(-45 * time.Second)))
	_, handler := serverFixture(t, &edgeZero, &edgeOld)

	rec := get(handler, PathRuns+"?phaseAgeSecondsGte=0&phaseAgeSecondsLte=0")
	if rec.Code != http.StatusOK {
		t.Fatalf("gte equal to lte = %d, want 200 (%s)", rec.Code, rec.Body.String())
	}
	envelope, body := envelopeOf(t, rec)
	var list RunSummaryList
	if err := json.Unmarshal(envelope.Payload, &list); err != nil {
		t.Fatalf("payload: %v\n%s", err, body)
	}
	if got := fltNames(list); fmt.Sprint(got) != "[edge-zero]" {
		t.Fatalf("age bound 0..0 served %v, want edge-zero included by both inclusive bounds", got)
	}
	if !strings.Contains(body, `"phaseAgeSeconds":0`) {
		t.Error("the boundary row's projected phaseAgeSeconds is not 0, so the row the window matched is not the zero-age row")
	}

	// A row stamped 45 seconds ago is at least 45 seconds old when read, so gte
	// at exactly that stamp holds it and lte one second below does not.
	fltCheckWindow(t, handler, "?phaseAgeSecondsGte=45", []string{"edge-old"})
	fltCheckWindow(t, handler, "?phaseAgeSecondsLte=44", []string{"edge-zero"})
}

// TestFilterPhaseAgeMatchesProjectedSeconds pins the filter to the whole-second
// value the row displays, on a fractional age the HTTP surface cannot freeze.
// A row reading phaseAgeSeconds=10 must sit inside Lte=10 and outside Lte=9:
// the bound and the row beside it may never disagree (10.5s once read 10 yet was
// excluded by Lte=10 when the filter compared the raw duration).
func TestFilterPhaseAgeMatchesProjectedSeconds(t *testing.T) {
	run := runFixture("fractional", "github-label", "fast", courierv1alpha1.PhaseRunning, testNow.Add(-10500*time.Millisecond))
	summary := ProjectRunSummary(&run, testOptions())
	if summary.PhaseAgeSeconds == nil || *summary.PhaseAgeSeconds != 10 {
		t.Fatalf("projected phaseAgeSeconds = %v, want 10", summary.PhaseAgeSeconds)
	}
	base := runsQuery{minPhaseAge: -1, maxPhaseAge: -1}
	for _, tc := range []struct {
		gte, lte int64
		want     bool
	}{
		{gte: -1, lte: 10, want: true},
		{gte: -1, lte: 9, want: false},
		{gte: 10, lte: -1, want: true},
		{gte: 11, lte: -1, want: false},
		{gte: 5, lte: 10, want: true},
		{gte: 11, lte: 20, want: false},
	} {
		q := base
		q.minPhaseAge, q.maxPhaseAge = tc.gte, tc.lte
		if got := matchesRunsQuery(&run, q, testOptions()); got != tc.want {
			t.Errorf("phaseAgeSecondsGte=%d lte=%d matched = %v, want %v (the row displays %d)",
				tc.gte, tc.lte, got, tc.want, *summary.PhaseAgeSeconds)
		}
	}
}

func TestFilterComposesWithLaneSourcePhase(t *testing.T) {
	handler := fltMixedFixture(t)

	tests := []struct {
		query string
		want  []string
	}{
		{query: "?repo=acme/widget&phase=Running&lane=fast", want: []string{"current-open", "no-clock"}},
		{query: "?mode=fix-pr&lane=slow", want: []string{"current-verify"}},
		{query: "?attempt=current&source=manual", want: []string{"contribute-run"}},
		{query: "?attempt=current&source=manual&phase=Running&lane=slow", want: []string{"contribute-run"}},
		{query: "?repo=other/gadget&ref=303&phase=Done&lane=fast", want: []string{"retained-done"}},
		{query: "?phaseAgeSecondsGte=20000&phaseAgeSecondsLte=30000&lane=slow", want: []string{"reapable-done"}},
	}
	for _, tc := range tests {
		t.Run(tc.query, func(t *testing.T) {
			fltCheckWindow(t, handler, tc.query, tc.want)
		})
	}
}

func TestFilterContradictoryCombinationServesEmptyWindow(t *testing.T) {
	handler := fltMixedFixture(t)

	queries := []string{
		"?phase=Done&attempt=current",
		"?lane=slow&source=github-label",
		"?phase=Running&repo=other/gadget",
		"?mode=contribute&ref=101",
		"?attempt=reapable&phase=Pending",
	}
	for _, query := range queries {
		t.Run(query, func(t *testing.T) {
			list := fltList(t, handler, query)
			if len(list.Items) != 0 {
				t.Errorf("%s served %v, want no rows", query, fltNames(list))
			}
			if list.Items == nil {
				t.Errorf("%s served null items, want an empty array", query)
			}
			if list.Pagination.Total != 0 {
				t.Errorf("%s total = %d, want 0", query, list.Pagination.Total)
			}
			if list.Pagination.More {
				t.Errorf("%s more = true for an empty window", query)
			}
		})
	}
}

func TestFilterUnknownClockExcludedByAgeBound(t *testing.T) {
	handler := fltMixedFixture(t)

	gte := fltList(t, handler, "?phaseAgeSecondsGte=0")
	if strings.Contains(fmt.Sprint(fltNames(gte)), "no-clock") {
		t.Errorf("gte=0 served %v: a run with no phase clock cannot satisfy a stated range", fltNames(gte))
	}
	lte := fltList(t, handler, fmt.Sprintf("?phaseAgeSecondsLte=%d", MaxFilterAgeSeconds))
	if strings.Contains(fmt.Sprint(fltNames(lte)), "no-clock") {
		t.Errorf("lte at the cap served %v: unknown is never a match for a stated range", fltNames(lte))
	}
	if fmt.Sprint(fltNames(gte)) != fmt.Sprint(fltNames(lte)) {
		t.Errorf("gte=0 served %v and lte at the cap served %v, want the same clocked set", fltNames(gte), fltNames(lte))
	}
	if !strings.Contains(fmt.Sprint(fltNames(gte)), "current-open") {
		t.Fatalf("the clocked set = %v, want the clocked fixtures present", fltNames(gte))
	}

	// With no age bound the same run is served, so the exclusion is the bound's
	// doing and not the row being unservable.
	if served := fmt.Sprint(fltNames(fltList(t, handler, "?lane=fast"))); !strings.Contains(served, "no-clock") {
		t.Errorf("no age bound served %v, want the clock-less run present", served)
	}
}

func TestFilterServedRowsCarryTheValueTheyMatched(t *testing.T) {
	handler := fltMixedFixture(t)

	t.Run("attempt=retained", func(t *testing.T) {
		for _, item := range fltList(t, handler, "?attempt=retained").Items {
			if item.Attempt.Class != AttemptRetained {
				t.Errorf("row %s attempt.class = %q, want %q: a row must carry the class its filter matched",
					item.Name, item.Attempt.Class, AttemptRetained)
			}
		}
	})
	t.Run("repo", func(t *testing.T) {
		for _, query := range []string{"?repo=acme/widget", "?repo=other/gadget"} {
			want := strings.TrimPrefix(query, "?repo=")
			for _, item := range fltList(t, handler, query).Items {
				if item.Work.Repo != want {
					t.Errorf("%s row %s work.repo = %q, want %q", query, item.Name, item.Work.Repo, want)
				}
			}
		}
	})
	t.Run("mode", func(t *testing.T) {
		for _, mode := range []string{"resolve-issue", "fix-pr", "rebase", "contribute"} {
			for _, item := range fltList(t, handler, "?mode="+mode).Items {
				if item.Work.Mode != mode {
					t.Errorf("mode=%s row %s work.mode = %q, want %q", mode, item.Name, item.Work.Mode, mode)
				}
			}
		}
	})
	t.Run("ref", func(t *testing.T) {
		for _, item := range fltList(t, handler, "?ref=202").Items {
			if item.Work.Ref == nil || *item.Work.Ref != 202 {
				t.Errorf("ref=202 row %s work.ref = %v, want 202", item.Name, item.Work.Ref)
			}
		}
	})
}

func TestFilterRejectsInvalidValuesWithoutClusterRead(t *testing.T) {
	run := runFixture("run", "github-label", "local", courierv1alpha1.PhaseRunning, testNow)
	handler, reads := fltReadCountingFixture(t, &run)

	queries := []string{
		"?repo=..%2F..",
		"?repo=owner",
		"?repo=owner%2Fname%2Fextra",
		"?repo=" + strings.Repeat("a", 101) + "/name",
		"?repo=owner/" + strings.Repeat("b", 101),
		"?mode=sidestep",
		"?attempt=stuck",
		"?attempt=Retained",
		"?ref=0",
		"?ref=-3",
		"?ref=abc",
		"?phaseAgeSecondsGte=-1",
		"?phaseAgeSecondsLte=abc",
		fmt.Sprintf("?phaseAgeSecondsGte=%d", MaxFilterAgeSeconds+1),
		"?phaseAgeSecondsGte=100&phaseAgeSecondsLte=50",
	}
	for _, query := range queries {
		t.Run(query, func(t *testing.T) {
			*reads = 0
			fltAssertRejection(t, handler, query)
			if *reads != 0 {
				t.Errorf("%s made %d cluster reads, want the query rejected before any scan", query, *reads)
			}
		})
	}
}

func TestFilterAcceptedBoundaryValues(t *testing.T) {
	handler := fltMixedFixture(t)

	// gte=0 is a real question, not "unset": every clocked run answers it and the
	// clock-less one is still excluded.
	clocked := fltList(t, handler, "?phaseAgeSecondsGte=0")
	if len(clocked.Items) != 7 {
		t.Errorf("gte=0 served %v, want the seven clocked runs", fltNames(clocked))
	}
	if rec := get(handler, PathRuns+"?phaseAgeSecondsGte=0&phaseAgeSecondsLte=0"); rec.Code != http.StatusOK {
		t.Errorf("gte equal to lte = %d, want 200 (%s)", rec.Code, rec.Body.String())
	}
	fltCheckWindow(t, handler, "?attempt=unknown", []string{"unknown-phase"})
	fltCheckWindow(t, handler, "?mode=contribute", []string{"contribute-run"})
}

func TestFilterPaginatesFilteredSetNewestFirst(t *testing.T) {
	handler := fltMixedFixture(t)

	const query = "?repo=acme/widget&pageSize=2"
	want := []string{
		"contribute-run", "unknown-phase", "parked-review",
		"current-verify", "current-open", "no-clock",
	}
	lastPage := (len(want) - 1) / 2
	seen := map[string]int{}
	for page := 0; page <= lastPage; page++ {
		list := fltList(t, handler, fmt.Sprintf("%s&page=%d", query, page))
		if list.Pagination.Page != page {
			t.Errorf("page %d echoed pagination.page = %d, want the requested page", page, list.Pagination.Page)
		}
		if list.Pagination.Total != len(want) {
			t.Errorf("page %d total = %d, want the filtered count %d", page, list.Pagination.Total, len(want))
		}
		if list.Pagination.More == (page == lastPage) {
			t.Errorf("page %d more = %v, want %v", page, list.Pagination.More, page != lastPage)
		}
		if got := fltNames(list); fmt.Sprint(got) != fmt.Sprint(want[page*2:min((page+1)*2, len(want))]) {
			t.Errorf("page %d = %v, want %v (newest-first by creationTimestamp)", page, got, want[page*2:min((page+1)*2, len(want))])
		}
		for _, name := range fltNames(list) {
			seen[name]++
		}
	}
	for _, name := range want {
		if seen[name] != 1 {
			t.Errorf("the page walk served %s %d times, want exactly once: the union of pages is the filtered set", name, seen[name])
		}
	}
	if len(seen) != len(want) {
		t.Errorf("the page walk served %d distinct rows, want the filtered set's %d", len(seen), len(want))
	}

	past := fltList(t, handler, fmt.Sprintf("%s&page=%d", query, lastPage+1))
	if len(past.Items) != 0 || past.Items == nil {
		t.Errorf("page past the end = %v, want an empty (not null) items array", fltNames(past))
	}
	if past.Pagination.More {
		t.Error("page past the end reported more = true")
	}
	if past.Pagination.Page != lastPage+1 {
		t.Errorf("page past the end echoed %d, want the requested page", past.Pagination.Page)
	}
}

func TestFilterNamespaceScopeAndRedactionSurviveFilters(t *testing.T) {
	now := time.Now().UTC()
	hostile := runFixture("hostile", "git\x01hub-label", "fast", courierv1alpha1.PhaseRunning, now.Add(-time.Minute))
	hostile.Spec.Repo = "evil/../../x"
	hostile.Spec.WorkItemID = "SECRET-KEY"
	hostile.Status.TerminalDiagnostic = &courierv1alpha1.TerminalDiagnostic{
		Category: courierv1alpha1.TerminalDiagnosticCategoryKubernetesFailure,
		Reason:   "SECRET-REASON",
	}
	inside := runFixture("inside", "acme/widget", "fast", courierv1alpha1.PhaseRunning, now.Add(-2*time.Minute))
	foreign := runFixture("outside", "acme/widget", "fast", courierv1alpha1.PhaseRunning, now.Add(-3*time.Minute))
	foreign.Namespace = "somewhere-else"
	_, handler := serverFixture(t, &hostile, &inside, &foreign)

	rec := get(handler, PathRuns+"?attempt=current")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET runs?attempt=current = %d, want 200 (%s)", rec.Code, rec.Body.String())
	}
	envelope, body := envelopeOf(t, rec)
	var list RunSummaryList
	if err := json.Unmarshal(envelope.Payload, &list); err != nil {
		t.Fatalf("payload: %v\n%s", err, body)
	}
	if got := fltNames(list); fmt.Sprint(got) != "[hostile inside]" {
		t.Errorf("attempt=current served %v, want the two in-namespace runs only", got)
	}
	if list.Pagination.Total != 2 {
		t.Errorf("total = %d, want 2: an out-of-namespace run never counts toward a filtered window", list.Pagination.Total)
	}
	for _, secret := range []string{"SECRET-REASON", "SECRET-KEY", "evil/../../x"} {
		if strings.Contains(body, secret) {
			t.Errorf("a filtered response leaked %q", secret)
		}
	}
	for i := 0; i < len(body); i++ {
		if body[i] < 0x20 && body[i] != '\n' {
			t.Errorf("raw control byte 0x%02x at offset %d survived a filtered list response", body[i], i)
		}
	}
	var withheld *RunSummary
	for i := range list.Items {
		if list.Items[i].Name == "hostile" {
			withheld = &list.Items[i]
		}
	}
	if withheld == nil {
		t.Fatal("the hostile run is absent from its own matching window")
	}
	if fmt.Sprint(withheld.Work.Withheld) != "[repo]" {
		t.Errorf("hostile row work.withheld = %v, want [repo] naming the refused identity", withheld.Work.Withheld)
	}
	if withheld.Work.Repo != "" {
		t.Errorf("hostile row served work.repo = %q, want it withheld", withheld.Work.Repo)
	}
}

func TestFilterBoundsAndUnknownParamsPreserved(t *testing.T) {
	run := runFixture("run", "github-label", "local", courierv1alpha1.PhaseRunning, testNow)
	handler, reads := fltReadCountingFixture(t, &run)

	fltAssertRejection(t, handler, "?pageSize=201")
	fltAssertRejection(t, handler, "?page=-1")

	// Recognized names are an allowlist: an unknown parameter is ignored, not a
	// reason to reject a request the server can answer.
	*reads = 0
	if rec := get(handler, PathRuns+"?bogus=1"); rec.Code != http.StatusOK {
		t.Errorf("unknown query parameter = %d, want 200 (%s)", rec.Code, rec.Body.String())
	}
	if *reads == 0 {
		t.Error("an ignored query parameter must still be served from the cluster, not short-circuited")
	}
	if rec := get(handler, PathRuns+"?repo=acme%2Fwidget&bogus=1&pageSize=201"); rec.Code != http.StatusBadRequest {
		t.Errorf("an out-of-bound pageSize beside a valid filter = %d, want 400", rec.Code)
	}
}
