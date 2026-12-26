package source_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/source"
	"github.com/misospace/courier/internal/source/dispatch"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// TestRunnerMakesProgressAfterExclusionOverflow pins the end-to-end invariant
// behind #286: when retained PR-fix exclusions exceed Dispatch's 32-entry
// contract cap, truncation must not reintroduce the all-lanes-idle starvation.
// Progress has two halves. The Dispatch-side half is the server's per-agent,
// per-generation handout ledger (next-task scans past candidates the agent was
// already handed); this test pins Courier's half against a scripted server: a
// re-offered, truncated-out generation is absorbed by same-identity dedupe
// without a duplicate CoderRun, a missing exclusion acknowledgment still fails
// closed under overflow, and the next genuinely new offer is materialized.
func TestRunnerMakesProgressAfterExclusionOverflow(t *testing.T) {
	const retainedTotal = 40
	const omittedNumber = 40 // oldest terminal retained run: guaranteed truncated out
	const freshNumber = 9001 // genuinely new work
	followupID := func(number int) string {
		return dispatch.EncodeWorkID(dispatch.Task{
			Type:        "followup-pr",
			PullRequest: &dispatch.PullRequest{Repo: "acme/widgets", Number: number},
			PRFixItem:   &dispatch.PRFixItem{ID: fmt.Sprintf("item-%d", number), Generation: 1, OriginalClaimant: "worker"},
		})
	}

	lane := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{Namespace: "courier", Name: "local"},
		Spec:       courierv1alpha1.LaneProfileSpec{Concurrency: 8},
	}
	objs := []client.Object{lane}
	now := time.Now()
	for i := 1; i <= retainedTotal; i++ {
		// The first four runs are unsettled; the rest are terminal retained
		// work with staggered ages, so run 40 is the oldest and ranks last.
		phase := courierv1alpha1.PhaseAwaitingReview
		age := time.Duration(100+i) * time.Hour
		if i <= 4 {
			phase = courierv1alpha1.PhaseRunning
			age = time.Duration(i) * time.Hour
		}
		objs = append(objs, &courierv1alpha1.CoderRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:              fmt.Sprintf("retained-%d", i),
				Namespace:         "courier",
				CreationTimestamp: metav1.NewTime(now.Add(-age)),
			},
			Spec: courierv1alpha1.CoderRunSpec{
				Source:     "dispatch",
				WorkItemID: followupID(i),
				Mode:       courierv1alpha1.ModeFixPR,
				Repo:       "acme/widgets",
				Ref:        i,
				Lane:       "local",
			},
			Status: courierv1alpha1.CoderRunStatus{Phase: phase},
		})
	}

	followupTask := func(number int) map[string]any {
		return map[string]any{
			"type":        "followup-pr",
			"shouldRun":   true,
			"pullRequest": map[string]any{"repoFullName": "acme/widgets", "number": number},
			"prFixItem":   map[string]any{"id": fmt.Sprintf("item-%d", number), "generation": 1, "originalClaimant": "worker"},
		}
	}
	var mu sync.Mutex
	var wire [][]string
	var acks []map[string]any
	step := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method == http.MethodPost && r.URL.Path == "/api/pr-fix-queue/ack" {
			// Hand-out acks accompany discovery but never consume a scripted
			// discovery step.
			var ack map[string]any
			if err := json.NewDecoder(r.Body).Decode(&ack); err != nil {
				t.Errorf("decode hand-out ack: %v", err)
			}
			acks = append(acks, ack)
			_ = json.NewEncoder(w).Encode(map[string]any{"acknowledged": true})
			return
		}
		wire = append(wire, r.URL.Query()["exclude_pr_fix"])
		current := step
		step++
		if current == 1 {
			// Overflow request without the required acknowledgment.
			_ = json.NewEncoder(w).Encode(map[string]any{"type": "idle", "shouldRun": false})
			return
		}
		payload := followupTask(omittedNumber)
		if current == 2 {
			payload = followupTask(freshNumber)
		}
		payload["prFixExclusions"] = map[string]any{"version": 1, "skipped": []any{}}
		_ = json.NewEncoder(w).Encode(payload)
	}))
	defer server.Close()

	httpClient, err := dispatch.NewClient(server.URL, "worker", "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	httpClient.WithOwnershipBindings(map[string]string{"worker": ""})
	httpClient.WithPRFixExclusions(true).WithPullRequestStateChecker(dispatch.PullRequestStateCheckerFunc(
		func(context.Context, string, int) (dispatch.PullRequestState, error) {
			return dispatch.PullRequestState{State: "open"}, nil
		}))
	scheme := runtime.NewScheme()
	if err := courierv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	runner := source.NewRunner(kubeClient, dispatch.New(httpClient), source.RunnerConfig{Source: "dispatch", LaneProfile: "local", Namespace: "courier"})

	listRuns := func() []courierv1alpha1.CoderRun {
		t.Helper()
		var runs courierv1alpha1.CoderRunList
		if err := kubeClient.List(context.Background(), &runs, client.InNamespace("courier")); err != nil {
			t.Fatal(err)
		}
		return runs.Items
	}
	countWorkItem := func(id string) int {
		t.Helper()
		count := 0
		for _, run := range listRuns() {
			if run.Spec.WorkItemID == id {
				count++
			}
		}
		return count
	}
	exclusionValue := func(number int) string {
		return fmt.Sprintf("acme/widgets#%d@1", number)
	}

	// Poll 1: Dispatch re-hands the truncated-out generation. The overflow
	// request carries exactly the contract maximum, the omitted generation is
	// absent from it, and the re-offer is suppressed without a duplicate run.
	if err := runner.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	firstWire := append([]string(nil), wire[0]...)
	mu.Unlock()
	if len(firstWire) != 32 {
		t.Fatalf("first request carried %d exclusions, want 32", len(firstWire))
	}
	for _, value := range firstWire {
		if value == exclusionValue(omittedNumber) {
			t.Fatal("omitted generation was excluded despite truncation")
		}
	}
	if countWorkItem(followupID(omittedNumber)) != 1 {
		t.Fatal("re-handed omitted generation was not absorbed by same-identity dedupe")
	}
	mu.Lock()
	poll1Acks := len(acks)
	mu.Unlock()
	if poll1Acks != 1 {
		t.Fatalf("hand-out acks after re-offer poll = %d, want the skip-path re-ack", poll1Acks)
	}
	if got := len(listRuns()); got != retainedTotal {
		t.Fatalf("runs = %d after re-handed generation, want %d", got, retainedTotal)
	}

	// Poll 2: a missing exclusion acknowledgment still fails closed under
	// overflow, with no work materialized.
	if err := runner.Poll(context.Background()); err == nil {
		t.Fatal("missing exclusion acknowledgment was accepted under overflow")
	}
	if got := len(listRuns()); got != retainedTotal {
		t.Fatalf("runs = %d after failed acknowledgment, want %d", got, retainedTotal)
	}

	// Poll 3: the next genuinely new offer is materialized.
	if err := runner.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if countWorkItem(followupID(freshNumber)) != 1 {
		t.Fatal("genuinely new work was not materialized after overflow")
	}
	if got := len(listRuns()); got != retainedTotal+1 {
		t.Fatalf("runs = %d after new work, want %d", got, retainedTotal+1)
	}
	mu.Lock()
	requests := len(wire)
	acked := append([]map[string]any(nil), acks...)
	mu.Unlock()
	if requests != 3 {
		t.Fatalf("discovery requests = %d, want 3", requests)
	}
	if len(acked) != 2 {
		t.Fatalf("hand-out acks = %d, want one skip-path re-ack and one materialization ack", len(acked))
	}
	for _, ack := range acked {
		if ack["repo"] != "acme/widgets" || ack["generation"] != float64(1) || ack["agentName"] != "worker" {
			t.Fatalf("hand-out ack body = %#v, want the queue identity pinned to the agent", ack)
		}
	}
	if acked[0]["pr"] != float64(omittedNumber) || acked[1]["pr"] != float64(freshNumber) {
		t.Fatalf("ack order = %v, %v, want the re-offered generation then the new offer", acked[0]["pr"], acked[1]["pr"])
	}
}

// TestRunnerVerifyingRunReOfferAndGenerationBump reproduces the #1017 shape: a
// retained run that published and sits in Verifying keeps the acknowledged
// PR-fix generation fenced, so a re-offer of that same generation is absorbed
// by dedupe and re-acked without a second writer, and its unsettled attempt is
// never discarded. The fixture models the attempt's published head and the
// hand-out receipt Dispatch stamped on each generation, alongside the synthetic
// PR, attempt, and generation. The fence is generation-scoped, so new evidence
// Dispatch hands back at a fresh generation reaches a worker as a successor
// run. This is Courier's half of "new actionable evidence can reach an
// eligible worker without creating duplicate writers"; whether Dispatch issues
// that fresh generation while the old ack is live is the source's lifecycle
// decision.
func TestRunnerVerifyingRunReOfferAndGenerationBump(t *testing.T) {
	const pr = 77
	// publishedHead is the commit the run pushed and published before it
	// entered Verifying; the hand-out token is the receipt Dispatch stamps
	// on each generation's hand-out.
	const publishedHead = "10170000000000000000000000000000000000aa"
	handoutToken := func(generation int) string {
		return fmt.Sprintf("handout-token-%d", generation)
	}
	followupID := func(generation int) string {
		return dispatch.EncodeWorkID(dispatch.Task{
			Type:        "followup-pr",
			PullRequest: &dispatch.PullRequest{Repo: "acme/widgets", Number: pr},
			PRFixItem:   &dispatch.PRFixItem{ID: "item-77", Generation: generation, HandoutToken: handoutToken(generation), OriginalClaimant: "worker"},
		})
	}
	followupTask := func(generation int) map[string]any {
		return map[string]any{
			"type":        "followup-pr",
			"shouldRun":   true,
			"pullRequest": map[string]any{"repoFullName": "acme/widgets", "number": pr},
			"prFixItem": map[string]any{
				"id": "item-77", "generation": generation, "handoutToken": handoutToken(generation), "originalClaimant": "worker",
			},
			"prFixExclusions": map[string]any{"version": 1, "skipped": []any{}},
		}
	}

	lane := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{Namespace: "courier", Name: "local"},
		Spec:       courierv1alpha1.LaneProfileSpec{Concurrency: 8},
	}
	// A published fix-pr run that Dispatch acknowledged at generation 3 and that
	// is still Verifying: no lane slot, but a live generation fence.
	retained := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "retained-verifying", Namespace: "courier"},
		Spec: courierv1alpha1.CoderRunSpec{
			Source:     "dispatch",
			WorkItemID: followupID(3),
			Mode:       courierv1alpha1.ModeFixPR,
			Repo:       "acme/widgets",
			Ref:        pr,
			Lane:       "local",
		},
		Status: courierv1alpha1.CoderRunStatus{
			Phase:      courierv1alpha1.PhaseVerifying,
			PR:         "77",
			HeadSHA:    publishedHead,
			LastCommit: publishedHead,
		},
	}

	var mu sync.Mutex
	var exclusions [][]string
	var acks []map[string]any
	step := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method == http.MethodPost && r.URL.Path == "/api/pr-fix-queue/ack" {
			var ack map[string]any
			if err := json.NewDecoder(r.Body).Decode(&ack); err != nil {
				t.Errorf("decode hand-out ack: %v", err)
			}
			acks = append(acks, ack)
			_ = json.NewEncoder(w).Encode(map[string]any{"acknowledged": true})
			return
		}
		exclusions = append(exclusions, r.URL.Query()["exclude_pr_fix"])
		generation := 3
		if step == 1 {
			generation = 4
		}
		step++
		_ = json.NewEncoder(w).Encode(followupTask(generation))
	}))
	defer server.Close()

	httpClient, err := dispatch.NewClient(server.URL, "worker", "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	httpClient.WithOwnershipBindings(map[string]string{"worker": ""})
	httpClient.WithPRFixExclusions(true).WithPullRequestStateChecker(dispatch.PullRequestStateCheckerFunc(
		func(context.Context, string, int) (dispatch.PullRequestState, error) {
			return dispatch.PullRequestState{State: "open"}, nil
		}))
	scheme := runtime.NewScheme()
	if err := courierv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(lane, retained).Build()
	runner := source.NewRunner(kubeClient, dispatch.New(httpClient), source.RunnerConfig{Source: "dispatch", LaneProfile: "local", Namespace: "courier"})

	countWorkItem := func(id string) int {
		t.Helper()
		var runs courierv1alpha1.CoderRunList
		if err := kubeClient.List(context.Background(), &runs, client.InNamespace("courier")); err != nil {
			t.Fatal(err)
		}
		count := 0
		for _, run := range runs.Items {
			if run.Spec.WorkItemID == id {
				count++
			}
		}
		return count
	}
	totalRuns := func() int {
		t.Helper()
		var runs courierv1alpha1.CoderRunList
		if err := kubeClient.List(context.Background(), &runs, client.InNamespace("courier")); err != nil {
			t.Fatal(err)
		}
		return len(runs.Items)
	}

	// Poll 1: the acknowledged generation is re-offered. The retained Verifying
	// run excludes exactly its own generation, the re-offer is deduped with no
	// second writer, and the hand-out is re-acked.
	if err := runner.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	firstExclusions := append([]string(nil), exclusions[0]...)
	firstAckCount := len(acks)
	mu.Unlock()
	if !containsString(firstExclusions, "acme/widgets#77@3") {
		t.Fatalf("exclusions = %v, want the retained generation acme/widgets#77@3 fenced", firstExclusions)
	}
	if containsString(firstExclusions, "acme/widgets#77@4") {
		t.Fatalf("exclusions = %v, want a new generation NOT fenced by a generation-3 run", firstExclusions)
	}
	if totalRuns() != 1 {
		t.Fatalf("runs = %d after same-generation re-offer, want 1: the fence must not add a duplicate writer", totalRuns())
	}
	if firstAckCount != 1 {
		t.Fatalf("hand-out acks after re-offer = %d, want the skip-path re-ack", firstAckCount)
	}

	// Poll 2: the same PR at a fresh generation is offered. The generation fence
	// does not block it: a successor run materializes while the retained run's
	// unsettled generation-3 attempt survives.
	if err := runner.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if countWorkItem(followupID(4)) != 1 {
		t.Fatal("new generation did not reach a worker: no successor run for generation 4")
	}
	if countWorkItem(followupID(3)) != 1 {
		t.Fatal("the retained unsettled generation-3 attempt was discarded")
	}
	if totalRuns() != 2 {
		t.Fatalf("runs = %d, want the retained run plus one successor", totalRuns())
	}
	mu.Lock()
	var sawGeneration4 bool
	for _, ack := range acks {
		if ack["generation"] == float64(4) && ack["repo"] == "acme/widgets" {
			sawGeneration4 = true
		}
	}
	mu.Unlock()
	if !sawGeneration4 {
		t.Fatalf("hand-out acks = %v, want a generation-4 ack for the successor", acks)
	}
}

// TestRunnerVerifyingFenceSurvivesRestartAndStaleAck pins the #1017
// regression cases the basic re-offer test does not reach. The fence a retained
// Verifying run holds is derived from the cluster each poll, not from runner
// memory, and it is generation-scoped:
//
//   - restart: a fresh runner process over the same cluster re-derives the
//     fence and keeps absorbing re-offers of the acknowledged generation, so a
//     restart never spawns a duplicate writer.
//   - stale acknowledgment: a lost hand-out ack (the endpoint refuses) still
//     leaves the re-offer absorbed — the hand-out stays in the reclaimable
//     state Dispatch's reclaimer owns, but Courier never turns it into a
//     second run.
//
// This is a generation-only test on purpose. A Dispatch offer carries the
// generation and the pull request's open/merged state, never its head, so a
// moved head reaches the source boundary only as a fresh-generation offer —
// the last phase covers that shape and pins that absorbing never rewrites the
// retained attempt. Whether Dispatch issues that fresh generation while an
// acknowledged hand-out is live is Dispatch's lifecycle decision, tracked on
// the Dispatch side (see docs/pr-fix-verification-recovery.md).
func TestRunnerVerifyingFenceSurvivesRestartAndStaleAck(t *testing.T) {
	const pr = 77
	const publishedHead = "10170000000000000000000000000000000000aa"
	handoutToken := func(generation int) string {
		return fmt.Sprintf("handout-token-%d", generation)
	}
	followupID := func(generation int) string {
		return dispatch.EncodeWorkID(dispatch.Task{
			Type:        "followup-pr",
			PullRequest: &dispatch.PullRequest{Repo: "acme/widgets", Number: pr},
			PRFixItem:   &dispatch.PRFixItem{ID: "item-77", Generation: generation, HandoutToken: handoutToken(generation), OriginalClaimant: "worker"},
		})
	}
	followupTask := func(generation int) map[string]any {
		return map[string]any{
			"type":        "followup-pr",
			"shouldRun":   true,
			"pullRequest": map[string]any{"repoFullName": "acme/widgets", "number": pr},
			"prFixItem": map[string]any{
				"id": "item-77", "generation": generation, "handoutToken": handoutToken(generation), "originalClaimant": "worker",
			},
			"prFixExclusions": map[string]any{"version": 1, "skipped": []any{}},
		}
	}

	lane := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{Namespace: "courier", Name: "local"},
		Spec:       courierv1alpha1.LaneProfileSpec{Concurrency: 8},
	}
	retained := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "retained-verifying", Namespace: "courier"},
		Spec: courierv1alpha1.CoderRunSpec{
			Source:     "dispatch",
			WorkItemID: followupID(3),
			Mode:       courierv1alpha1.ModeFixPR,
			Repo:       "acme/widgets",
			Ref:        pr,
			Lane:       "local",
		},
		Status: courierv1alpha1.CoderRunStatus{
			Phase:      courierv1alpha1.PhaseVerifying,
			PR:         "77",
			HeadSHA:    publishedHead,
			LastCommit: publishedHead,
		},
	}

	var mu sync.Mutex
	var exclusions [][]string
	var acks []map[string]any
	offerGeneration := 3
	failAcks := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method == http.MethodPost && r.URL.Path == "/api/pr-fix-queue/ack" {
			var ack map[string]any
			if err := json.NewDecoder(r.Body).Decode(&ack); err != nil {
				t.Errorf("decode hand-out ack: %v", err)
			}
			if failAcks {
				// A lost acknowledgment: the hand-out stays reclaimable, but
				// the source must never turn the re-offer into a duplicate.
				w.WriteHeader(http.StatusInternalServerError)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": "ack lost"})
				return
			}
			acks = append(acks, ack)
			_ = json.NewEncoder(w).Encode(map[string]any{"acknowledged": true})
			return
		}
		exclusions = append(exclusions, r.URL.Query()["exclude_pr_fix"])
		_ = json.NewEncoder(w).Encode(followupTask(offerGeneration))
	}))
	defer server.Close()

	httpClient, err := dispatch.NewClient(server.URL, "worker", "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	httpClient.WithOwnershipBindings(map[string]string{"worker": ""})
	httpClient.WithPRFixExclusions(true).WithPullRequestStateChecker(dispatch.PullRequestStateCheckerFunc(
		func(context.Context, string, int) (dispatch.PullRequestState, error) {
			return dispatch.PullRequestState{State: "open"}, nil
		}))
	scheme := runtime.NewScheme()
	if err := courierv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(lane, retained).Build()
	// newRunner builds a fresh runner process over the same cluster. Each call
	// has empty in-memory dedupe state, so a fence that only lives in memory
	// would fail to re-derive after a restart.
	newRunner := func() *source.Runner {
		return source.NewRunner(kubeClient, dispatch.New(httpClient), source.RunnerConfig{Source: "dispatch", LaneProfile: "local", Namespace: "courier"})
	}

	totalRuns := func() int {
		var runs courierv1alpha1.CoderRunList
		if err := kubeClient.List(context.Background(), &runs, client.InNamespace("courier")); err != nil {
			t.Fatal(err)
		}
		return len(runs.Items)
	}
	getRetained := func() courierv1alpha1.CoderRun {
		var run courierv1alpha1.CoderRun
		if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "retained-verifying"}, &run); err != nil {
			t.Fatal(err)
		}
		return run
	}
	countWorkItem := func(id string) int {
		var runs courierv1alpha1.CoderRunList
		if err := kubeClient.List(context.Background(), &runs, client.InNamespace("courier")); err != nil {
			t.Fatal(err)
		}
		count := 0
		for _, run := range runs.Items {
			if run.Spec.WorkItemID == id {
				count++
			}
		}
		return count
	}
	lastExclusions := func() []string {
		mu.Lock()
		defer mu.Unlock()
		if len(exclusions) == 0 {
			return nil
		}
		return append([]string(nil), exclusions[len(exclusions)-1]...)
	}

	// Phase 1 — first process: the acknowledged generation is re-offered and
	// absorbed, fenced, and re-acked. No duplicate writer.
	first := newRunner()
	if err := first.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !containsString(lastExclusions(), "acme/widgets#77@3") {
		t.Fatalf("exclusions = %v, want the retained generation fenced", lastExclusions())
	}
	if totalRuns() != 1 {
		t.Fatalf("runs = %d after re-offer, want 1", totalRuns())
	}

	// Phase 2 — restart: a fresh runner process re-derives the fence from the
	// cluster and still absorbs the re-offer. A memory-only fence would fail
	// here and spawn a duplicate.
	restarted := newRunner()
	if err := restarted.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !containsString(lastExclusions(), "acme/widgets#77@3") {
		t.Fatalf("exclusions after restart = %v, want the fence re-derived from the cluster", lastExclusions())
	}
	if totalRuns() != 1 {
		t.Fatalf("runs = %d after restart re-offer, want 1: a restart must not duplicate the writer", totalRuns())
	}

	// Phase 3 — stale acknowledgment: the hand-out ack is lost. The re-offer is
	// still absorbed (no duplicate run); the lost ack is Dispatch's to reclaim,
	// never a second writer's.
	mu.Lock()
	failAcks = true
	mu.Unlock()
	if err := restarted.Poll(context.Background()); err != nil {
		t.Fatalf("a lost hand-out ack must not fail the poll: %v", err)
	}
	mu.Lock()
	failAcks = false
	mu.Unlock()
	if totalRuns() != 1 {
		t.Fatalf("runs = %d after a lost ack, want 1: a stale ack must not create a duplicate writer", totalRuns())
	}

	// Phase 4 — repeated absorption leaves the record intact: with the ack
	// endpoint healthy again, another same-generation re-offer is absorbed, and
	// the retained run keeps the work identity and published head it recorded.
	// Absorbing a re-offer never rewrites the retained attempt.
	if err := restarted.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := getRetained(); got.Status.HeadSHA != publishedHead || got.Status.LastCommit != publishedHead {
		t.Fatalf("retained headSHA/lastCommit = %q/%q, want the published head %q kept", got.Status.HeadSHA, got.Status.LastCommit, publishedHead)
	}
	if got := getRetained(); got.Spec.WorkItemID != followupID(3) {
		t.Fatalf("retained workItemID = %q, want the acknowledged generation-3 identity kept", got.Spec.WorkItemID)
	}
	if totalRuns() != 1 {
		t.Fatalf("runs = %d after a repeated re-offer, want 1: absorption must not duplicate the writer", totalRuns())
	}

	// Phase 5 — a fresh generation (the only shape in which new evidence,
	// including a moved head, reaches this boundary) reaches a worker as a
	// successor, while the retained generation-3 attempt and its recorded head
	// survive intact.
	mu.Lock()
	offerGeneration = 4
	mu.Unlock()
	if err := restarted.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if countWorkItem(followupID(4)) != 1 {
		t.Fatal("a fresh generation did not reach a worker: no successor run")
	}
	if countWorkItem(followupID(3)) != 1 {
		t.Fatal("the retained unsettled generation-3 attempt was discarded")
	}
	if totalRuns() != 2 {
		t.Fatalf("runs = %d, want the retained run plus one successor", totalRuns())
	}
	if got := getRetained(); got.Status.HeadSHA != publishedHead {
		t.Fatalf("retained headSHA = %q after the successor, want it left at the published head %q", got.Status.HeadSHA, publishedHead)
	}
}

// TestRunnerBriefBearingGenerationIsNotWireFenced pins the #1169 review
// exclusion finding end to end. The wire exclusion fence is generation-granular,
// but a retained run that carries a brief has the dedupe identity
// (generation, brief epoch). Fencing that generation on the wire would also
// fence a later re-transfer of the same generation under a changed brief — a
// distinct delivery the digest-bearing identity exists to materialize — on the
// Dispatch side, before the identity is ever applied. So the brief-bearing
// retained run does not ride the wire exclusion, the changed-brief re-transfer
// materializes a successor with a distinct epoch, and an unbriefed retained
// run's generation stays fenced, proving the fence mechanism is still active.
func TestRunnerBriefBearingGenerationIsNotWireFenced(t *testing.T) {
	const pr = 77
	// Two deliveries of the same generation that differ only in their brief: the
	// changed decision makes brief B a distinct transfer epoch.
	briefA := `{"target":"design-review-lane","decisionNeeded":"Which persistence backend?","alternativesConsidered":["Postgres","DynamoDB"]}`
	briefB := `{"target":"design-review-lane","decisionNeeded":"Which persistence backend at scale?","alternativesConsidered":["Postgres","DynamoDB"]}`

	lane := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{Namespace: "courier", Name: "local"},
		Spec:       courierv1alpha1.LaneProfileSpec{Concurrency: 8},
	}
	// A retained unbriefed run for a different PR: its generation must stay fenced
	// on the wire even while the brief-bearing generation is skipped.
	unbriefed := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "retained-unbriefed", Namespace: "courier"},
		Spec: courierv1alpha1.CoderRunSpec{
			Source: "dispatch",
			WorkItemID: dispatch.EncodeWorkID(dispatch.Task{
				Type:        "followup-pr",
				PullRequest: &dispatch.PullRequest{Repo: "acme/widgets", Number: 55},
				PRFixItem:   &dispatch.PRFixItem{ID: "item-55", Generation: 1, OriginalClaimant: "worker"},
			}),
			Mode: courierv1alpha1.ModeFixPR,
			Repo: "acme/widgets",
			Ref:  55,
			Lane: "local",
		},
		Status: courierv1alpha1.CoderRunStatus{Phase: courierv1alpha1.PhaseAwaitingReview},
	}

	followupTask := func(briefJSON string) map[string]any {
		return map[string]any{
			"type":        "followup-pr",
			"shouldRun":   true,
			"pullRequest": map[string]any{"repoFullName": "acme/widgets", "number": pr},
			"prFixItem": map[string]any{
				"id": "item-77", "generation": 3, "handoutToken": "handout-token-3", "originalClaimant": "worker",
			},
			"escalation":      json.RawMessage(briefJSON),
			"prFixExclusions": map[string]any{"version": 1, "skipped": []any{}},
		}
	}

	var mu sync.Mutex
	var exclusions [][]string
	step := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method == http.MethodPost && r.URL.Path == "/api/pr-fix-queue/ack" {
			// Hand-out acks accompany discovery but never consume a step.
			_ = json.NewEncoder(w).Encode(map[string]any{"acknowledged": true})
			return
		}
		exclusions = append(exclusions, r.URL.Query()["exclude_pr_fix"])
		brief := briefA
		if step == 1 {
			brief = briefB
		}
		step++
		_ = json.NewEncoder(w).Encode(followupTask(brief))
	}))
	defer server.Close()

	httpClient, err := dispatch.NewClient(server.URL, "worker", "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	httpClient.WithOwnershipBindings(map[string]string{"worker": ""})
	httpClient.WithPRFixExclusions(true).WithPullRequestStateChecker(dispatch.PullRequestStateCheckerFunc(
		func(context.Context, string, int) (dispatch.PullRequestState, error) {
			return dispatch.PullRequestState{State: "open"}, nil
		}))
	scheme := runtime.NewScheme()
	if err := courierv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(lane, unbriefed).Build()
	runner := source.NewRunner(kubeClient, dispatch.New(httpClient), source.RunnerConfig{Source: "dispatch", LaneProfile: "local", Namespace: "courier"})

	listGen3 := func() []courierv1alpha1.CoderRun {
		t.Helper()
		var runs courierv1alpha1.CoderRunList
		if err := kubeClient.List(context.Background(), &runs, client.InNamespace("courier")); err != nil {
			t.Fatal(err)
		}
		var gen3 []courierv1alpha1.CoderRun
		for _, run := range runs.Items {
			if run.Spec.Repo == "acme/widgets" && run.Spec.Ref == pr {
				gen3 = append(gen3, run)
			}
		}
		return gen3
	}
	wireExclusions := func(i int) []string {
		mu.Lock()
		defer mu.Unlock()
		if i >= len(exclusions) {
			return nil
		}
		return append([]string(nil), exclusions[i]...)
	}

	// Poll 1: the first delivery of generation 3 materializes. The unbriefed
	// retained run's generation is fenced; generation 3 has no retained run yet.
	if err := runner.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if first := wireExclusions(0); !containsString(first, "acme/widgets#55@1") {
		t.Fatalf("poll 1 exclusions = %v, want the unbriefed retained generation fenced", first)
	}
	if got := len(listGen3()); got != 1 {
		t.Fatalf("gen-3 runs after the first delivery = %d, want 1", got)
	}

	// Poll 2: the same generation is re-transferred under a changed brief. The
	// retained brief-bearing run does not fence generation 3 on the wire, so the
	// re-transfer survives Dispatch-side filtering and materializes a successor
	// with a distinct epoch, while the unbriefed generation stays fenced.
	if err := runner.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	second := wireExclusions(1)
	if containsString(second, "acme/widgets#77@3") {
		t.Fatalf("poll 2 exclusions = %v, want the brief-bearing generation NOT fenced so the changed-brief re-transfer can materialize", second)
	}
	if !containsString(second, "acme/widgets#55@1") {
		t.Fatalf("poll 2 exclusions = %v, want the unbriefed retained generation still fenced", second)
	}
	gen3 := listGen3()
	if len(gen3) != 2 {
		t.Fatalf("gen-3 runs after the changed-brief re-transfer = %d, want 2: the successor must materialize", len(gen3))
	}
	if gen3[0].Spec.WorkItemID == gen3[1].Spec.WorkItemID {
		t.Fatal("the two gen-3 runs share a work identity: the changed brief did not distinguish the epoch")
	}
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
