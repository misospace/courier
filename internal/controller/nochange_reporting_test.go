package controller

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/source"
	"github.com/misospace/courier/internal/source/dispatch"
)

// A bare no-change without an evidence resolver must never reach Dispatch's
// already_addressed head-guard bypass: the observer exposes CI, not review
// resolution, so without the controller's forge-evidence reading the actual
// wire outcome is an operational failure returned for repair under Dispatch's
// attempt cap — a failed report and no queue mark, never already_addressed.
// Only a resolved reading may settle already_addressed (the companion test
// below).
func TestNoChangeActualDispatchReportDoesNotAuthorizeFeedbackSettlement(t *testing.T) {
	for _, scenario := range []struct {
		name     string
		exit     int32
		want     string
		wantMark string
	}{
		{"unreadable review evidence on unchanged green head", 3, "failed", ""},
		{"pushed work keeps ordinary head guard", 0, "pr_updated", ""},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			var outcomes []string
			fixed := false
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				var body map[string]any
				if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
					t.Error(err)
					w.WriteHeader(400)
					return
				}
				switch req.URL.Path {
				case "/api/agents/worker/tasks/report":
					outcome, _ := body["outcome"].(string)
					outcomes = append(outcomes, outcome)
					// Dispatch's dangerous bypass authorizes FIXED even on an unchanged
					// head when the worker asserts already_addressed.
					if outcome == "already_addressed" {
						fixed = true
					}
					token, _ := body["prFixItem"].(map[string]any)
					if token["generation"] != float64(7) {
						t.Errorf("lost generation fence: %#v", body)
					}
				case "/api/pr-fix-queue/mark":
					if scenario.wantMark == "" {
						t.Errorf("unexpected queue mark: %#v", body)
					} else if body["status"] != scenario.wantMark || body["generation"] != float64(7) {
						t.Errorf("unsafe queue mark: %#v", body)
					}
				default:
					t.Errorf("unexpected endpoint %s", req.URL.Path)
				}
				w.WriteHeader(http.StatusNoContent)
			}))
			defer server.Close()
			wire, err := dispatch.NewClientWithLane(server.URL, "worker", "normal", "token", time.Second)
			if err != nil {
				t.Fatal(err)
			}
			adapter := dispatch.New(wire)
			run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
			run.Spec.Mode = courierv1alpha1.ModeFixPR
			run.Spec.Source = "dispatch"
			run.Spec.WorkItemID = dispatch.EncodeWorkID(dispatch.Task{Type: "followup-pr", PullRequest: &dispatch.PullRequest{Repo: run.Spec.Repo, Number: run.Spec.Ref}, PRFixItem: &dispatch.PRFixItem{ID: "queued-review", Generation: 7}})
			run.Status.HeadSHA = "unchanged-head"
			kube := phaseClient(t, run, coordinatorPodWithOutcome(run, scenario.exit, "no_change_needed", "clean workspace"))
			r := &CoderRunReconciler{Client: kube, Sources: NewSourceRegistry(map[string]source.Adapter{"dispatch": adapter}), StatusWriter: fakeStatusWriter{client: kube}, Observer: fakeWorldObserver{observation: greenObservation("unchanged-head", "test")}}
			for i := 0; i < 3; i++ {
				if _, err := r.Reconcile(context.Background(), admissionRequest("run")); err != nil {
					t.Fatal(err)
				}
			}
			if len(outcomes) != 1 || outcomes[0] != scenario.want || fixed {
				t.Fatalf("outcomes=%v fixed=%v, want %s without already_addressed", outcomes, fixed, scenario.want)
			}
		})
	}
}

// The controller's resolved forge-evidence reading is the one settlement that
// may reach already_addressed on the wire: the queue item settles through
// Dispatch's already-addressed path with the bounded evidence, no WAITING_EXTERNAL
// mark, and the attempt fence still echoed.
func TestNoChangeResolvedForgeEvidenceReachesAlreadyAddressedOnTheWire(t *testing.T) {
	const evidence = "forge list-reviews: 1 approval(s) and no outstanding changes-requested decision on head unchanged-head; 1 review(s) observed"
	var outcomes []string
	var marks []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		switch req.URL.Path {
		case "/api/agents/worker/tasks/report":
			outcome, _ := body["outcome"].(string)
			outcomes = append(outcomes, outcome)
			if got, _ := body["evidence"].(string); got != evidence {
				t.Errorf("evidence = %q, want %q", got, evidence)
			}
			token, _ := body["prFixItem"].(map[string]any)
			if token["generation"] != float64(7) || token["id"] != "queued-review" {
				t.Errorf("lost attempt fence: %#v", body)
			}
		case "/api/pr-fix-queue/mark":
			marks = append(marks, body)
		default:
			t.Errorf("unexpected endpoint %s", req.URL.Path)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	wire, err := dispatch.NewClientWithLane(server.URL, "worker", "normal", "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	adapter := dispatch.New(wire)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Spec.Source = "dispatch"
	run.Spec.WorkItemID = dispatch.EncodeWorkID(dispatch.Task{Type: "followup-pr", PullRequest: &dispatch.PullRequest{Repo: run.Spec.Repo, Number: run.Spec.Ref}, PRFixItem: &dispatch.PRFixItem{ID: "queued-review", Generation: 7}})
	run.Status.HeadSHA = "unchanged-head"
	kube := phaseClient(t, run, coordinatorPodWithOutcome(run, 3, "no_change_needed", "clean workspace"))
	r := &CoderRunReconciler{
		Client:       kube,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"dispatch": adapter}),
		StatusWriter: fakeStatusWriter{client: kube},
		Observer:     fakeWorldObserver{observation: greenObservation("unchanged-head", "test")},
		PRFeedback: PRFeedbackResolverFunc(func(_ context.Context, repo string, number int, headSHA string, notices PRFeedbackNotices) (PRFeedbackEvidence, error) {
			if headSHA != "unchanged-head" {
				t.Errorf("resolver head = %q, want unchanged-head", headSHA)
			}
			return PRFeedbackEvidence{Verdict: PRFeedbackResolved, Evidence: evidence}, nil
		}),
	}
	for i := 0; i < 3; i++ {
		if _, err := r.Reconcile(context.Background(), admissionRequest("run")); err != nil {
			t.Fatal(err)
		}
	}
	if len(outcomes) != 1 || outcomes[0] != "already_addressed" {
		t.Fatalf("outcomes=%v, want exactly one already_addressed", outcomes)
	}
	if len(marks) != 0 {
		t.Fatalf("queue marks=%v, want none: the report itself settles the item", marks)
	}
}

// An unchanged unknown review — the exact trigger shape #1025 hands out —
// ends the run as an operational failure through the production Dispatch
// adapter: the failed report requeues the item under Dispatch's attempt cap
// for repair, never already_addressed and never a BLOCKED park.
func TestNoChangeUnknownReviewReturnsForRepairOnTheWire(t *testing.T) {
	var outcomes []string
	var marks []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		switch req.URL.Path {
		case "/api/agents/worker/tasks/report":
			outcome, _ := body["outcome"].(string)
			outcomes = append(outcomes, outcome)
			token, _ := body["prFixItem"].(map[string]any)
			if token["generation"] != float64(7) {
				t.Errorf("lost generation fence: %#v", body)
			}
		case "/api/pr-fix-queue/mark":
			marks = append(marks, body)
		default:
			t.Errorf("unexpected endpoint %s", req.URL.Path)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	wire, err := dispatch.NewClientWithLane(server.URL, "worker", "normal", "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	adapter := dispatch.New(wire)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Spec.Source = "dispatch"
	run.Spec.WorkItemID = dispatch.EncodeWorkID(dispatch.Task{Type: "followup-pr", PullRequest: &dispatch.PullRequest{Repo: run.Spec.Repo, Number: run.Spec.Ref}, PRFixItem: &dispatch.PRFixItem{ID: "queued-review", Generation: 7}})
	run.Status.HeadSHA = "unchanged-head"
	kube := phaseClient(t, run, coordinatorPodWithOutcome(run, 3, "no_change_needed", "clean workspace"))
	r := &CoderRunReconciler{
		Client:       kube,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"dispatch": adapter}),
		StatusWriter: fakeStatusWriter{client: kube},
		Observer:     fakeWorldObserver{observation: greenObservation("unchanged-head", "test")},
		PRFeedback: PRFeedbackResolverFunc(func(_ context.Context, repo string, number int, headSHA string, notices PRFeedbackNotices) (PRFeedbackEvidence, error) {
			if headSHA != "unchanged-head" {
				t.Errorf("resolver head = %q, want unchanged-head", headSHA)
			}
			return PRFeedbackEvidence{Verdict: PRFeedbackUnknown, Evidence: "forge list-reviews: no review decision on head unchanged-head; 1 review(s) observed"}, nil
		}),
	}
	for i := 0; i < 3; i++ {
		if _, err := r.Reconcile(context.Background(), admissionRequest("run")); err != nil {
			t.Fatal(err)
		}
	}
	if len(outcomes) != 1 || outcomes[0] != "failed" {
		t.Fatalf("outcomes=%v, want exactly one failed report returned for repair, never already_addressed", outcomes)
	}
	if len(marks) != 0 {
		t.Fatalf("marks=%#v, want no queue mark: the failed report requeues under Dispatch's own attempt policy", marks)
	}
}
