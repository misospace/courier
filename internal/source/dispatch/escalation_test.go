package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/misospace/courier/internal/source"
)

// An escalated ending (#930) is a lane transfer: the run handed an unresolved
// design question to the lane's escalation target with a bounded brief. The
// Dispatch report carries that outcome and the brief, and it never advances
// the source's failed-attempt accounting — the work moved, it did not fail.

func TestHTTPClientReportEscalatedSendsTheEscalationOutcome(t *testing.T) {
	var reports []map[string]any
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		body, _ := io.ReadAll(r.Body)
		var request map[string]any
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		reports = append(reports, request)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{ID: "issue-1", Repo: "acme/widgets", Number: 42}, escalationOutcomeGranted: true})
	lifecycle := source.Lifecycle{
		State:  source.StateInProgress,
		Result: source.ResultEscalated,
		Error:  "Which persistence backend should the service use?",
		Escalation: &source.EscalationReport{
			Target:                 "design-review-lane",
			DecisionNeeded:         "Which persistence backend should the service use?",
			AlternativesConsidered: []string{"Postgres", "DynamoDB"},
			Evidence:               "the repository documents both",
			WorkCompleted:          "the read path is implemented",
		},
	}
	if err := client.Report(context.Background(), id, lifecycle); err != nil {
		t.Fatal(err)
	}
	if len(reports) != 1 {
		t.Fatalf("reports = %#v, want exactly one task report", reports)
	}
	report := reports[0]
	if report["outcome"] != "escalated" {
		t.Fatalf("report outcome = %v, want escalated", report["outcome"])
	}
	if report["outcome"] == "failed" {
		t.Fatal("the escalate report used the failed outcome; a lane transfer is not a failed attempt")
	}
	if report["error"] != "Which persistence backend should the service use?" {
		t.Fatalf("report error = %v, want the decision text", report["error"])
	}
	escalation, ok := report["escalation"].(map[string]any)
	if !ok {
		t.Fatalf("report escalation = %#v, want the escalation block", report["escalation"])
	}
	if escalation["target"] != "design-review-lane" {
		t.Fatalf("escalation target = %v, want design-review-lane", escalation["target"])
	}
	if escalation["decisionNeeded"] != "Which persistence backend should the service use?" {
		t.Fatalf("escalation decisionNeeded = %v, want the decision text", escalation["decisionNeeded"])
	}
	alternatives, ok := escalation["alternativesConsidered"].([]any)
	if !ok || len(alternatives) != 2 || alternatives[0] != "Postgres" {
		t.Fatalf("escalation alternativesConsidered = %#v, want the coordinator's alternatives", escalation["alternativesConsidered"])
	}
	if escalation["evidence"] != "the repository documents both" {
		t.Fatalf("escalation evidence = %v, want the coordinator's evidence", escalation["evidence"])
	}
	if escalation["workCompleted"] != "the read path is implemented" {
		t.Fatalf("escalation workCompleted = %v, want the coordinator's account of the work done", escalation["workCompleted"])
	}
	if len(paths) != 1 || paths[0] != "/api/agents/worker/tasks/report" {
		t.Fatalf("paths = %#v, want only the task report", paths)
	}
}

// TestHTTPClientReportEscalatedNeverAdvancesAttemptAccounting pins the
// acceptance rule on the queue-backed path: the escalate report carries no
// queue mark at all, so no mark can advance the attempt or park the item for
// a human.
func TestHTTPClientReportEscalatedNeverAdvancesAttemptAccounting(t *testing.T) {
	var paths []string
	var outcomes []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		body, _ := io.ReadAll(r.Body)
		var request map[string]any
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		outcomes = append(outcomes, string(request["outcome"].(string)))
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{
		Type:                     "followup-pr",
		PullRequest:              &PullRequest{Repo: "acme/widgets", Number: 42},
		PRFixItem:                &PRFixItem{ID: "queue-item", Generation: 3, HandoutToken: "fence-token"},
		escalationOutcomeGranted: true,
	})
	lifecycle := source.Lifecycle{
		State:  source.StateInProgress,
		Result: source.ResultEscalated,
		Error:  "which queue should the worker consume?",
		Escalation: &source.EscalationReport{
			Target:         "design-review-lane",
			DecisionNeeded: "which queue should the worker consume?",
		},
	}
	if err := client.Report(context.Background(), id, lifecycle); err != nil {
		t.Fatal(err)
	}
	if len(paths) != 1 || paths[0] != "/api/agents/worker/tasks/report" {
		t.Fatalf("paths = %#v, want only the task report (no attempt-advancing queue mark)", paths)
	}
	if len(outcomes) != 1 || outcomes[0] != "escalated" {
		t.Fatalf("outcomes = %#v, want exactly one escalated report", outcomes)
	}
}

// TestHTTPClientReportEscalatedWithoutGrantKeepsTheHumanDecisionOutcome pins
// the capability gate (#930 review): the escalated outcome is sent only when
// the poll's intake acknowledgment granted escalation-outcome:1. A peer that
// predates the capability receives the prior human-decision settlement — a
// blocked report and the PR-fix queue mark — never an outcome it cannot parse
// and never a report parked pending manual retry.
func TestHTTPClientReportEscalatedWithoutGrantKeepsTheHumanDecisionOutcome(t *testing.T) {
	var outcomes []string
	var paths []string
	marked := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		if r.URL.Path == "/api/pr-fix-queue/mark" {
			var mark map[string]any
			if err := json.NewDecoder(r.Body).Decode(&mark); err != nil {
				t.Fatal(err)
			}
			if mark["status"] != "BLOCKED" {
				t.Fatalf("mark status = %v, want BLOCKED", mark["status"])
			}
			marked = true
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true})
			return
		}
		var request map[string]any
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatal(err)
		}
		if outcome, ok := request["outcome"].(string); ok {
			outcomes = append(outcomes, outcome)
		}
		if _, ok := request["escalation"]; ok {
			t.Fatal("the blocked fallback carried an escalation block")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{
		Type:        "followup-pr",
		PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42},
		PRFixItem:   &PRFixItem{ID: "queue-item", Generation: 3, HandoutToken: "fence-token"},
	})
	if err := client.Report(context.Background(), id, source.Lifecycle{
		State:      source.StateInProgress,
		Result:     source.ResultEscalated,
		Error:      "which queue should the worker consume?",
		Escalation: &source.EscalationReport{Target: "design-review-lane", DecisionNeeded: "which queue should the worker consume?"},
	}); err != nil {
		t.Fatalf("Report: %v", err)
	}
	if len(outcomes) != 1 || outcomes[0] != "blocked" {
		t.Fatalf("outcomes = %#v, want the prior human-decision blocked report", outcomes)
	}
	if !marked {
		t.Fatalf("paths = %#v, want the PR-fix queue mark beside the blocked report", paths)
	}
}

// TestHTTPClientReportEscalatedWithoutGrantParksTheIssueStatus pins the
// status half of the no-grant fallback (#930 review): an escalated ending on
// a peer that granted nothing was previously left in-progress (the
// lane-transfer transition) while sending only a blocked report. It now
// sends the blocked issue-status update an ordinary NeedsHuman ending sends,
// so the source item is parked the same way regardless of the peer.
func TestHTTPClientReportEscalatedWithoutGrantParksTheIssueStatus(t *testing.T) {
	var statusBodies []map[string]any
	var outcomes []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/issues/state":
			_ = json.NewEncoder(w).Encode(issueState{IssueID: "issue-1"})
		case "/api/issues/status":
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			statusBodies = append(statusBodies, body)
			w.WriteHeader(http.StatusNoContent)
		case "/api/agents/worker/tasks/report":
			var request map[string]any
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Fatal(err)
			}
			if outcome, ok := request["outcome"].(string); ok {
				outcomes = append(outcomes, outcome)
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{ID: "issue-1", Repo: "acme/widgets", Number: 42}})
	if err := client.Report(context.Background(), id, source.Lifecycle{
		State:      source.StateInProgress,
		Result:     source.ResultEscalated,
		Error:      "which backend should the service use?",
		Escalation: &source.EscalationReport{Target: "design-review-lane", DecisionNeeded: "which backend should the service use?"},
	}); err != nil {
		t.Fatalf("Report: %v", err)
	}
	if len(statusBodies) != 1 || statusBodies[0]["status"] != "blocked" || statusBodies[0]["blockedReason"] == nil {
		t.Fatalf("status updates = %#v, want the blocked issue-status update an ordinary human park sends", statusBodies)
	}
	if len(outcomes) != 1 || outcomes[0] != "blocked" {
		t.Fatalf("outcomes = %#v, want the prior human-decision blocked report", outcomes)
	}
}

// TestHTTPClientReportEscalatedGrantedButRejectedIsUnsupportedClassified keeps
// the rejection classification for a peer that granted the capability but
// still refused the outcome: the skew surfaces as ErrUnsupportedOutcome and
// the report parks pending an explicit retry, never as a failed run.
func TestHTTPClientReportEscalatedGrantedButRejectedIsUnsupportedClassified(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"Invalid outcome. Must be one of: pr_opened, pr_updated, issue_updated, issue_closed, blocked, failed"}`))
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{ID: "issue-1", Repo: "acme/widgets", Number: 42}, escalationOutcomeGranted: true})
	err = client.Report(context.Background(), id, source.Lifecycle{
		State:      source.StateInProgress,
		Result:     source.ResultEscalated,
		Error:      "which queue should the worker consume?",
		Escalation: &source.EscalationReport{Target: "design-review-lane", DecisionNeeded: "which queue should the worker consume?"},
	})
	if !errors.Is(err, source.ErrUnsupportedOutcome) {
		t.Fatalf("Report error = %v, want source.ErrUnsupportedOutcome", err)
	}
	if errors.Is(err, source.ErrPermanentRefusal) {
		t.Fatal("the rejection is a version skew, not a permanent refusal")
	}
}

// TestDiscoverDeclaresEscalationOutcomeCapabilityAndThreadsTheGrant pins the
// negotiation half of the gate (#930 review): every next-task poll declares
// escalation-outcome:1, and the intake acknowledgment's verdict rides the
// encoded work descriptor to the report boundary. An older peer that sends no
// acknowledgment grants nothing.
func TestDiscoverDeclaresEscalationOutcomeCapabilityAndThreadsTheGrant(t *testing.T) {
	for _, tc := range []struct {
		name    string
		intake  map[string]any
		granted bool
	}{
		{
			name: "granted",
			intake: map[string]any{
				"version": 1, "scope": "rebase-only", "scopeEnforced": true,
				"capabilities": []any{map[string]any{"name": "escalation-outcome", "requested": 1, "granted": true}},
			},
			granted: true,
		},
		{
			name: "ungranted",
			intake: map[string]any{
				"version": 1, "scope": "rebase-only", "scopeEnforced": true,
				"capabilities": []any{map[string]any{"name": "escalation-outcome", "requested": 1, "granted": false}},
			},
			granted: false,
		},
		{
			name:    "no acknowledgment",
			intake:  nil,
			granted: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/agents/worker/next-task" {
					t.Fatalf("unexpected path %q", r.URL.Path)
				}
				q := r.URL.Query()
				if caps := q.Get("capabilities"); caps != "pr-ownership-evidence:1,escalation-outcome:1" {
					t.Fatalf("poll capabilities = %q, want the escalation-outcome capability declared", caps)
				}
				body := map[string]any{
					"type": "implement", "shouldRun": true,
					"issue": map[string]any{"id": "issue-1", "repoFullName": "acme/widgets", "number": 42},
				}
				if tc.intake != nil {
					body["intake"] = tc.intake
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(body)
			}))
			defer server.Close()
			client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
			if err != nil {
				t.Fatal(err)
			}
			items, err := client.Discover(context.Background())
			if err != nil {
				t.Fatalf("Discover: %v", err)
			}
			if len(items) != 1 {
				t.Fatalf("items = %#v, want one offer", items)
			}
			d, err := decodeWorkID(items[0].ID)
			if err != nil {
				t.Fatalf("decode work ID: %v", err)
			}
			if d.EscalationOutcome != tc.granted {
				t.Fatalf("descriptor EscalationOutcome = %v, want %v", d.EscalationOutcome, tc.granted)
			}
		})
	}
}

// TestWorkIdentityIgnoresTheEscalationGrant pins the dedupe invariant (#930
// review): the intake grant is per-poll and can change on a Dispatch rollout
// or rollback, but the work item is the same task. WorkIdentity must return
// the same dedupe key whether or not the offer carried the grant, or a
// reoffer would compute a different run name and create a second run.
func TestWorkIdentityIgnoresTheEscalationGrant(t *testing.T) {
	cases := []struct {
		name string
		task Task
	}{
		{
			name: "implement",
			task: Task{Type: "implement", Issue: &Issue{ID: "issue-1", Repo: "acme/widgets", Number: 42}},
		},
		{
			name: "linked pull request followup",
			task: Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42}},
		},
		{
			name: "queue-backed followup",
			task: Task{
				Type:        "followup-pr",
				PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42},
				PRFixItem:   &PRFixItem{ID: "queue-item", Generation: 3, HandoutToken: "fence-token"},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			without := tc.task
			with := tc.task
			with.escalationOutcomeGranted = true
			plainID, grantedID := EncodeWorkID(without), EncodeWorkID(with)
			if plainID == grantedID {
				t.Fatal("fixture did not embed the grant in the work ID")
			}
			if got, want := WorkIdentity(grantedID), WorkIdentity(plainID); got != want {
				t.Fatalf("WorkIdentity(granted) = %q, want the ungranted identity %q", got, want)
			}
			if tc.task.Type == "implement" || tc.task.PRFixItem == nil {
				if got, want := WorkIdentity(grantedID), plainID; got != want {
					t.Fatalf("WorkIdentity(granted) = %q, want the canonical ungranted ID %q", got, want)
				}
			}
		})
	}
}
