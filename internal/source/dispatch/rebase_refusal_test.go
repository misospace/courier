package dispatch

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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
	// The valid structured refusal settles the queue item exclusively through
	// the report: no independent BLOCKED mark may be sent, because a mark
	// landing after a failed or ambiguous report would park the row on the
	// same live generation and clear the receipt the transfer requires.
	if len(marks) != 0 {
		t.Fatalf("marks = %#v, want no independent BLOCKED mark for a structured refusal", marks)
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
		// A refusal that fails closed to the ordinary body is an ordinary
		// blocked report: the ordinary report+mark pair still settles it.
		if len(marks) != 1 || marks[0]["status"] != "BLOCKED" {
			t.Fatalf("marks = %#v, want the ordinary BLOCKED mark", marks)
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

	t.Run("astral text is bounded in UTF-16 code units", func(t *testing.T) {
		// Dispatch measures strings with JavaScript length (UTF-16 code
		// units); a rune-count bound can exceed it and 400 the whole
		// report, so every retained value is bounded in UTF-16 units.
		var reports, marks []map[string]any
		client := rebaseRefusalTestClient(t, recordDispatchReports(t, &reports, &marks).URL)
		lifecycle := rebaseRefusalLifecycle()
		lifecycle.RebaseRefusal.Kind = strings.Repeat("k", 100) + strings.Repeat("𝚿", 40)
		lifecycle.RebaseRefusal.Explanation = strings.Repeat("𝚿", 600)
		lifecycle.RebaseRefusal.BaseRef = strings.Repeat("𝚿", 150)
		lifecycle.RebaseRefusal.ExpectedRemoteHead = strings.Repeat("𝚿", 80)
		lifecycle.RebaseRefusal.ConflictingFiles = []string{
			strings.Repeat("𝚿", 101),
			strings.Repeat("𝚿", 100),
			"ok.go",
		}
		if err := client.Report(context.Background(), rebaseRefusalWorkID(), lifecycle); err != nil {
			t.Fatal(err)
		}
		refusal := reports[0]["rebaseRefusal"].(map[string]any)
		if units := utf16Len(refusal["kind"].(string)); units != 64 {
			t.Fatalf("kind = %d UTF-16 units, want the 64-unit cap", units)
		}
		if units := utf16Len(refusal["explanation"].(string)); units != 1000 {
			t.Fatalf("explanation = %d UTF-16 units, want the 1000-unit cap", units)
		}
		if units := utf16Len(refusal["baseRef"].(string)); units != 200 {
			t.Fatalf("baseRef = %d UTF-16 units, want the 200-unit cap", units)
		}
		if units := utf16Len(refusal["expectedRemoteHead"].(string)); units != 100 {
			t.Fatalf("expectedRemoteHead = %d UTF-16 units, want the 100-unit cap", units)
		}
		files := refusal["conflictingFiles"].([]any)
		if len(files) != 2 || files[0].(string) != strings.Repeat("𝚿", 100) || files[1].(string) != "ok.go" {
			t.Fatalf("conflictingFiles = %#v, want the 202-unit entry dropped and the conforming entries kept", files)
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

// A structured refusal whose first report fails transiently before Dispatch
// accepts it (503, nothing committed) must not send the independent BLOCKED
// mark: the mark would land on the same live generation, clear the hand-out
// receipt, and park the row, so the pending retry could never transfer. The
// retried report settles the item exclusively through the report.
func TestRebaseRefusalTransientReportFailureSendsNoBlockedMark(t *testing.T) {
	var mu sync.Mutex
	var reports, marks []map[string]any
	attempts := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch {
		case strings.HasSuffix(r.URL.Path, "/tasks/report"):
			mu.Lock()
			attempts++
			attempt := attempts
			mu.Unlock()
			if attempt == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": "upstream unavailable"})
				return
			}
			mu.Lock()
			reports = append(reports, body)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true})
		case r.URL.Path == "/api/pr-fix-queue/mark":
			mu.Lock()
			marks = append(marks, body)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true})
		default:
			t.Fatalf("unexpected request %s", r.URL.Path)
		}
	}))
	t.Cleanup(server.Close)
	client := rebaseRefusalTestClient(t, server.URL)

	lifecycle := rebaseRefusalLifecycle()
	lifecycle.IdempotencyKey = "coderun/default/refusal-run/NeedsHuman"
	if err := client.Report(context.Background(), rebaseRefusalWorkID(), lifecycle); err == nil {
		t.Fatal("the transiently failed report should surface its error for the lifecycle retry")
	}
	mu.Lock()
	markCount := len(marks)
	mu.Unlock()
	if markCount != 0 {
		t.Fatalf("marks = %d, want none after the failed report: a BLOCKED mark on the live generation would clear the receipt the transfer requires", markCount)
	}
	if err := client.Report(context.Background(), rebaseRefusalWorkID(), lifecycle); err != nil {
		t.Fatalf("the retried report should settle through the report alone: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(reports) != 1 {
		t.Fatalf("accepted reports = %d, want the one retried report", len(reports))
	}
	if len(marks) != 0 {
		t.Fatalf("marks = %d, want none: the structured refusal settles exclusively through the report", len(marks))
	}
	if reports[0]["blockReason"] != "human_decision" || reports[0]["rebaseRefusal"] == nil {
		t.Fatalf("retried report = %#v, want the structured refusal contract", reports[0])
	}
}

// The report was accepted — Dispatch settled the transfer — but the response
// was lost on the wire: the client sees a transport failure and must not send
// the independent BLOCKED mark, which could clear a live receipt on the
// settled row. The idempotency-keyed retry replays the stored resolution.
func TestRebaseRefusalLostResponseAfterAcceptanceSendsNoBlockedMark(t *testing.T) {
	var mu sync.Mutex
	var accepted, marks []map[string]any
	attempts := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch {
		case strings.HasSuffix(r.URL.Path, "/tasks/report"):
			mu.Lock()
			attempts++
			attempt := attempts
			mu.Unlock()
			if attempt == 1 {
				// Accepted, then the response is lost: record the body and
				// close the connection without writing any reply.
				mu.Lock()
				accepted = append(accepted, body)
				mu.Unlock()
				conn, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Errorf("hijacking the connection: %v", err)
					return
				}
				_ = conn.Close()
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true})
		case r.URL.Path == "/api/pr-fix-queue/mark":
			mu.Lock()
			marks = append(marks, body)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true})
		default:
			t.Fatalf("unexpected request %s", r.URL.Path)
		}
	}))
	t.Cleanup(server.Close)
	client := rebaseRefusalTestClient(t, server.URL)

	lifecycle := rebaseRefusalLifecycle()
	lifecycle.IdempotencyKey = "coderun/default/refusal-run/NeedsHuman"
	if err := client.Report(context.Background(), rebaseRefusalWorkID(), lifecycle); err == nil {
		t.Fatal("the lost response should surface as a report failure")
	}
	mu.Lock()
	acceptedCount := len(accepted)
	markCount := len(marks)
	mu.Unlock()
	if acceptedCount != 1 {
		t.Fatalf("accepted reports = %d, want the one accepted report", acceptedCount)
	}
	if markCount != 0 {
		t.Fatalf("marks = %d, want none after the lost response: the mark could clear a live receipt on the settled row", markCount)
	}
	if err := client.Report(context.Background(), rebaseRefusalWorkID(), lifecycle); err != nil {
		t.Fatalf("the idempotency-keyed retry should replay the stored resolution: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(marks) != 0 {
		t.Fatalf("marks = %d, want none on the retry either", len(marks))
	}
	if len(accepted) != 1 {
		t.Fatalf("accepted reports = %d, want the retry to replay, not re-settle", len(accepted))
	}
}
