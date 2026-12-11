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
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{ID: "issue-1", Repo: "acme/widgets", Number: 42}})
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
		Type:        "followup-pr",
		PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42},
		PRFixItem:   &PRFixItem{ID: "queue-item", Generation: 3, HandoutToken: "fence-token"},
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

// TestHTTPClientReportEscalatedIsUnsupportedByAnOlderPeer pins the
// compatibility posture: a Dispatch that does not know the outcome rejects
// the report, and the operator parks it pending an explicit retry. The run is
// never treated as failed.
func TestHTTPClientReportEscalatedIsUnsupportedByAnOlderPeer(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"Invalid outcome. Must be one of: pr_opened, pr_updated, issue_updated, issue_closed, blocked, failed"}`))
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{ID: "issue-1", Repo: "acme/widgets", Number: 42}})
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
