package dispatch

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/misospace/courier/internal/source"
)

// recordDispatchReports answers task reports and PR-fix queue marks, recording
// every request body for assertion.
func recordDispatchReports(t *testing.T, reports, marks *[]map[string]any) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch {
		case strings.HasSuffix(r.URL.Path, "/tasks/report"):
			*reports = append(*reports, body)
		case r.URL.Path == "/api/pr-fix-queue/mark":
			*marks = append(*marks, body)
		default:
			t.Fatalf("unexpected request %s", r.URL.Path)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"success": true})
	}))
	t.Cleanup(server.Close)
	return server
}

func rebaseRefusalTestClient(t *testing.T, serverURL string) *HTTPClient {
	t.Helper()
	client, err := newTestDispatchClient(serverURL, "worker", "normal", "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func rebaseRefusalWorkID() string {
	return EncodeWorkID(Task{
		Type:        "followup-pr",
		PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42, URL: "https://github.com/acme/widgets/pull/42"},
		PRFixItem:   &PRFixItem{ID: "fix-1", Generation: 3, HandoutToken: "hand-9"},
	})
}

func rebaseRefusalLifecycle() source.Lifecycle {
	return source.Lifecycle{
		Result: source.ResultBlocked,
		Error:  "semantic conflict in code.go",
		RebaseRefusal: &source.RebaseRefusal{
			Kind:               "nonmechanical_conflict",
			ConflictingFiles:   []string{"code.go"},
			Explanation:        "the hunks rewrite the same function",
			BaseRef:            "main",
			ExpectedRemoteHead: "abc123",
		},
	}
}

// The blocked report for a rebase semantic conflict carries Dispatch's exact
// transfer contract: outcome blocked, blockReason human_decision, and the
// bounded rebaseRefusal evidence beside the unchanged receipt (#1077).
func TestRebaseRefusalBlockedReportCarriesTransferContract(t *testing.T) {
	var reports, marks []map[string]any
	client := rebaseRefusalTestClient(t, recordDispatchReports(t, &reports, &marks).URL)

	lifecycle := rebaseRefusalLifecycle()
	if err := client.Report(context.Background(), rebaseRefusalWorkID(), lifecycle); err != nil {
		t.Fatal(err)
	}
	if len(reports) != 1 {
		t.Fatalf("reports = %#v, want exactly one task report", reports)
	}
	body := reports[0]
	if body["taskType"] != "followup-pr" || body["outcome"] != "blocked" || body["error"] != "semantic conflict in code.go" {
		t.Fatalf("report = %#v, want the ordinary blocked report", body)
	}
	if body["blockReason"] != "human_decision" {
		t.Fatalf("blockReason = %#v, want human_decision", body["blockReason"])
	}
	refusal, ok := body["rebaseRefusal"].(map[string]any)
	if !ok {
		t.Fatalf("rebaseRefusal = %#v, want the structured refusal", body["rebaseRefusal"])
	}
	if refusal["kind"] != "nonmechanical_conflict" {
		t.Fatalf("refusal kind = %#v, want nonmechanical_conflict", refusal["kind"])
	}
	files, ok := refusal["conflictingFiles"].([]any)
	if !ok || len(files) != 1 || files[0] != "code.go" {
		t.Fatalf("refusal conflictingFiles = %#v, want the conflicted paths", refusal["conflictingFiles"])
	}
	if refusal["explanation"] != "the hunks rewrite the same function" || refusal["baseRef"] != "main" || refusal["expectedRemoteHead"] != "abc123" {
		t.Fatalf("refusal = %#v, want the bounded evidence fields", refusal)
	}
	item, ok := body["prFixItem"].(map[string]any)
	if !ok || item["id"] != "fix-1" || item["generation"] != float64(3) || item["handoutToken"] != "hand-9" {
		t.Fatalf("prFixItem = %#v, want the exact receipt", body["prFixItem"])
	}
	// The secondary BLOCKED mark is unchanged: it still targets the issued
	// generation, so Dispatch's fence makes it a no-op after a transfer.
	if len(marks) != 1 || marks[0]["status"] != "BLOCKED" || marks[0]["generation"] != float64(3) {
		t.Fatalf("marks = %#v, want the BLOCKED mark on the old generation", marks)
	}
}

// Without a refusal the blocked report is byte-identical to today's: no
// blockReason, no rebaseRefusal, and the same BLOCKED mark.
func TestRebaseRefusalNilBlockedReportIsUnchanged(t *testing.T) {
	var reports, marks []map[string]any
	client := rebaseRefusalTestClient(t, recordDispatchReports(t, &reports, &marks).URL)

	lifecycle := source.Lifecycle{Result: source.ResultBlocked, Error: "needs a decision"}
	if err := client.Report(context.Background(), rebaseRefusalWorkID(), lifecycle); err != nil {
		t.Fatal(err)
	}
	if len(reports) != 1 {
		t.Fatalf("reports = %#v, want exactly one task report", reports)
	}
	body := reports[0]
	if body["outcome"] != "blocked" || body["error"] != "needs a decision" {
		t.Fatalf("report = %#v, want the ordinary blocked report", body)
	}
	if _, ok := body["blockReason"]; ok {
		t.Fatalf("blocked report carries blockReason %#v, want it absent", body["blockReason"])
	}
	if _, ok := body["rebaseRefusal"]; ok {
		t.Fatalf("blocked report carries rebaseRefusal %#v, want it absent", body["rebaseRefusal"])
	}
	if len(marks) != 1 || marks[0]["status"] != "BLOCKED" {
		t.Fatalf("marks = %#v, want the BLOCKED mark", marks)
	}
}

// A refusal a non-blocked outcome or an unusable kind must never reach the
// wire: the ordinary body fails closed, and oversized values are bounded so a
// malformed field can never 400 the report.
func TestRebaseRefusalFailsClosedAndBounded(t *testing.T) {
	t.Run("empty kind sends no refusal", func(t *testing.T) {
		var reports, marks []map[string]any
		client := rebaseRefusalTestClient(t, recordDispatchReports(t, &reports, &marks).URL)
		lifecycle := rebaseRefusalLifecycle()
		lifecycle.RebaseRefusal.Kind = "   "
		if err := client.Report(context.Background(), rebaseRefusalWorkID(), lifecycle); err != nil {
			t.Fatal(err)
		}
		body := reports[0]
		if _, ok := body["blockReason"]; ok || body["rebaseRefusal"] != nil {
			t.Fatalf("report = %#v, want the ordinary blocked body", body)
		}
	})

	t.Run("oversized values are bounded", func(t *testing.T) {
		var reports, marks []map[string]any
		client := rebaseRefusalTestClient(t, recordDispatchReports(t, &reports, &marks).URL)
		lifecycle := rebaseRefusalLifecycle()
		lifecycle.RebaseRefusal.Kind = strings.Repeat("k", 100)
		lifecycle.RebaseRefusal.Explanation = strings.Repeat("é", 1200)
		lifecycle.RebaseRefusal.BaseRef = strings.Repeat("b", 300)
		lifecycle.RebaseRefusal.ExpectedRemoteHead = strings.Repeat("h", 150)
		files := []string{"bad\x00file.go", strings.Repeat("a", 201), "  "}
		for i := 0; i < 25; i++ {
			files = append(files, "file.go")
		}
		lifecycle.RebaseRefusal.ConflictingFiles = files
		if err := client.Report(context.Background(), rebaseRefusalWorkID(), lifecycle); err != nil {
			t.Fatal(err)
		}
		refusal := reports[0]["rebaseRefusal"].(map[string]any)
		if utf8.RuneCountInString(refusal["kind"].(string)) != 64 {
			t.Fatalf("kind = %q, want a 64-char cap", refusal["kind"])
		}
		if utf8.RuneCountInString(refusal["explanation"].(string)) != 1000 {
			t.Fatalf("explanation runes = %d, want a 1000-char cap", utf8.RuneCountInString(refusal["explanation"].(string)))
		}
		if utf8.RuneCountInString(refusal["baseRef"].(string)) != 200 {
			t.Fatalf("baseRef runes = %d, want a 200-char cap", utf8.RuneCountInString(refusal["baseRef"].(string)))
		}
		if utf8.RuneCountInString(refusal["expectedRemoteHead"].(string)) != 100 {
			t.Fatalf("expectedRemoteHead runes = %d, want a 100-char cap", utf8.RuneCountInString(refusal["expectedRemoteHead"].(string)))
		}
		boundedFiles := refusal["conflictingFiles"].([]any)
		if len(boundedFiles) != 20 {
			t.Fatalf("conflictingFiles = %d entries, want the 20-entry cap", len(boundedFiles))
		}
		for _, file := range boundedFiles {
			if utf8.RuneCountInString(file.(string)) > 200 {
				t.Fatalf("conflictingFiles entry %q exceeds 200 chars", file)
			}
		}
	})

	t.Run("non-blocked outcomes never carry a refusal", func(t *testing.T) {
		var reports, marks []map[string]any
		client := rebaseRefusalTestClient(t, recordDispatchReports(t, &reports, &marks).URL)
		lifecycle := rebaseRefusalLifecycle()
		lifecycle.Result = source.ResultFailed
		if err := client.Report(context.Background(), rebaseRefusalWorkID(), lifecycle); err != nil {
			t.Fatal(err)
		}
		body := reports[0]
		if body["outcome"] != "failed" {
			t.Fatalf("report = %#v, want the failed outcome", body)
		}
		if _, ok := body["blockReason"]; ok || body["rebaseRefusal"] != nil {
			t.Fatalf("failed report = %#v, want no refusal fields", body)
		}
	})
}

// A retried blocked report is safe: the idempotency key rides when the
// deployment supports it, and the retry reproduces the same refusal evidence.
func TestRebaseRefusalReportRetryIsIdempotent(t *testing.T) {
	var reports, marks []map[string]any
	client := rebaseRefusalTestClient(t, recordDispatchReports(t, &reports, &marks).URL)

	lifecycle := rebaseRefusalLifecycle()
	lifecycle.IdempotencyKey = "coderun/default/refusal-run/NeedsHuman"
	for i := 0; i < 2; i++ {
		if err := client.Report(context.Background(), rebaseRefusalWorkID(), lifecycle); err != nil {
			t.Fatal(err)
		}
	}
	if len(reports) != 2 {
		t.Fatalf("reports = %#v, want two task reports", reports)
	}
	for _, body := range reports {
		if body["idempotencyKey"] != "coderun/default/refusal-run/NeedsHuman" {
			t.Fatalf("report = %#v, want the idempotency key", body)
		}
		refusal := body["rebaseRefusal"].(map[string]any)
		if refusal["kind"] != "nonmechanical_conflict" || refusal["baseRef"] != "main" || refusal["expectedRemoteHead"] != "abc123" {
			t.Fatalf("retried refusal = %#v, want the same evidence", refusal)
		}
	}
}
