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
// never discarded. The fence is generation-scoped, so new evidence Dispatch
// hands back at a fresh generation reaches a worker as a successor run. This is
// Courier's half of "new actionable evidence can reach an eligible worker
// without creating duplicate writers"; whether Dispatch issues that fresh
// generation while the old ack is live is the source's lifecycle decision.
func TestRunnerVerifyingRunReOfferAndGenerationBump(t *testing.T) {
	const pr = 77
	followupID := func(generation int) string {
		return dispatch.EncodeWorkID(dispatch.Task{
			Type:        "followup-pr",
			PullRequest: &dispatch.PullRequest{Repo: "acme/widgets", Number: pr},
			PRFixItem:   &dispatch.PRFixItem{ID: "item-77", Generation: generation, OriginalClaimant: "worker"},
		})
	}
	followupTask := func(generation int) map[string]any {
		return map[string]any{
			"type":        "followup-pr",
			"shouldRun":   true,
			"pullRequest": map[string]any{"repoFullName": "acme/widgets", "number": pr},
			"prFixItem": map[string]any{
				"id": "item-77", "generation": generation, "originalClaimant": "worker",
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
		Status: courierv1alpha1.CoderRunStatus{Phase: courierv1alpha1.PhaseVerifying, PR: "77"},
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

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
