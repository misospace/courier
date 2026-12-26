package dispatch

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

const rebaseModelPollCapabilities = "rebase-executor:1,pr-ownership-evidence:1,escalation-outcome:1,pr-fix-publication:1,rebase-model-executor:1"

const (
	rebaseModelGrantNull   = `{"capability":"rebase-model-executor","version":1,"semanticConflict":null}`
	rebaseModelGrantObject = `{"capability":"rebase-model-executor","version":1,"semanticConflict":{"base":"main","files":["a.go"],"reason":"two-sided"}}`
)

var rebaseModelGrantedVerdict = map[string]any{"name": "rebase-model-executor", "requested": 1, "granted": true}

// rebaseModelAckBody is the v1 rebase-only intake acknowledgment plus one
// model-executor verdict (nil means the plain pre-#1674 acknowledgment).
func rebaseModelAckBody(verdict map[string]any) map[string]any {
	ack := rebaseIntakeAckBody()
	if verdict != nil {
		ack["capabilities"] = append(ack["capabilities"].([]any), verdict)
	}
	return ack
}

// serveRebaseModelOffer answers the next-task poll with one followup-pr offer
// carrying an optional intake acknowledgment and an optional raw top-level
// rebaseModel block, asserting the exact poll declaration.
func serveRebaseModelOffer(t *testing.T, wantCapabilities string, wantScope bool, intake map[string]any, block, fixType string) http.HandlerFunc {
	t.Helper()
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/pr-fix-queue/mark" {
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true})
			return
		}
		q := r.URL.Query()
		if wantCapabilities != "" && q.Get("capabilities") != wantCapabilities {
			t.Fatalf("poll declaration = %q, want capabilities %q", r.URL.RawQuery, wantCapabilities)
		}
		if wantScope != q.Has("work_scope") {
			t.Fatalf("work_scope presence = %v, want %v: %s", q.Has("work_scope"), wantScope, r.URL.RawQuery)
		}
		body := map[string]any{
			"type": "followup-pr", "shouldRun": true,
			"pullRequest": map[string]any{"repoFullName": "acme/widgets", "number": 42, "state": "open"},
			"prFixItem":   map[string]any{"id": "fix-1", "generation": 3, "handoutToken": "hand-9", "fixType": fixType, "originalClaimant": "local"},
		}
		if intake != nil {
			body["intake"] = intake
		}
		if block != "" {
			body["rebaseModel"] = json.RawMessage(block)
		}
		_ = json.NewEncoder(w).Encode(body)
	}
}

// discoverRebaseReceipt discovers with an offer-accepting expectation and
// returns the durable per-hand-out receipt the item carries.
func discoverRebaseReceipt(t *testing.T, client *HTTPClient) dispatchContext {
	t.Helper()
	items, err := client.Discover(context.Background())
	if err != nil {
		t.Fatalf("Discover() error = %v, want the offer accepted", err)
	}
	if len(items) != 1 || items[0].Mode != "rebase" {
		t.Fatalf("items = %#v, want one rebase-mode item", items)
	}
	var receipt dispatchContext
	if err := json.Unmarshal([]byte(items[0].Context), &receipt); err != nil {
		t.Fatal(err)
	}
	if receipt.PRFixID != "fix-1" || receipt.Generation != 3 {
		t.Fatalf("receipt = %#v, want the exact offer receipt", receipt)
	}
	return receipt
}

// Both rebase poll shapes declare exactly the three-capability string,
// unconditional on the offer and on the work scope (#924).
func TestRebaseModelPollsDeclareModelExecutorCapability(t *testing.T) {
	for _, shape := range []struct {
		name  string
		scope bool
		build func(*testing.T, string) *HTTPClient
	}{
		{"rebase-only", true, func(t *testing.T, url string) *HTTPClient { return newTestClient(t, url, true) }},
		{"rebase-capable", false, func(t *testing.T, url string) *HTTPClient { return newTestCapableClient(t, url) }},
	} {
		t.Run(shape.name, func(t *testing.T) {
			var got string
			var scope bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got = r.URL.Query().Get("capabilities")
				scope = r.URL.Query().Has("work_scope")
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{"type": "idle", "shouldRun": false})
			}))
			defer server.Close()
			if _, err := shape.build(t, server.URL).Discover(context.Background()); err != nil {
				t.Fatal(err)
			}
			if got != rebaseModelPollCapabilities {
				t.Fatalf("capabilities = %q, want %q", got, rebaseModelPollCapabilities)
			}
			if scope != shape.scope {
				t.Fatalf("work_scope presence = %v, want %v", scope, shape.scope)
			}
		})
	}
}

// A granted version-1 intake verdict plus a valid version-1 transport block
// records the grant on the durable receipt (#924).
func TestRebaseModelDiscoveryRecordsValidGrant(t *testing.T) {
	capableAck := rebaseCapableIntakeAckBody()
	capableAck["capabilities"] = append(capableAck["capabilities"].([]map[string]any), map[string]any{"name": "rebase-model-executor", "requested": 1, "granted": true})
	for _, test := range []struct {
		name    string
		capable bool
		intake  map[string]any
		block   string
	}{
		{"scoped-null-conflict", false, rebaseModelAckBody(rebaseModelGrantedVerdict), rebaseModelGrantNull},
		{"scoped-populated-conflict", false, rebaseModelAckBody(rebaseModelGrantedVerdict), rebaseModelGrantObject},
		{"capable-populated-conflict", true, capableAck, rebaseModelGrantObject},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(serveRebaseModelOffer(t, rebaseModelPollCapabilities, !test.capable, test.intake, test.block, "REBASE")))
			defer server.Close()
			var client *HTTPClient
			if test.capable {
				client = newTestCapableClient(t, server.URL)
			} else {
				client = newTestClient(t, server.URL, true)
			}
			if receipt := discoverRebaseReceipt(t, client); !receipt.RebaseModel {
				t.Fatalf("receipt = %#v, want RebaseModel true", receipt)
			}
		})
	}
}

// Every malformed or ungranted shape denies model assist while still
// accepting the rebase offer: the mechanical path is the default, never a
// poll failure (#924).
func TestRebaseModelDiscoveryDeniesWithoutFailingTheOffer(t *testing.T) {
	granted := rebaseModelGrantedVerdict
	for _, test := range []struct {
		name    string
		block   string
		verdict map[string]any
	}{
		{"no-block", "", granted},
		{"wrong-capability-name", `{"capability":"rebase-executor","version":1,"semanticConflict":null}`, granted},
		{"version-2", `{"capability":"rebase-model-executor","version":2,"semanticConflict":null}`, granted},
		{"version-missing", `{"capability":"rebase-model-executor","semanticConflict":null}`, granted},
		{"block-not-object", `"oops"`, granted},
		{"conflict-string", `{"capability":"rebase-model-executor","version":1,"semanticConflict":"text"}`, granted},
		{"conflict-array", `{"capability":"rebase-model-executor","version":1,"semanticConflict":["a.go"]}`, granted},
		{"verdict-not-granted", rebaseModelGrantNull, map[string]any{"name": "rebase-model-executor", "requested": 1, "granted": false, "reason": "unknown-capability"}},
		{"verdict-wrong-version", rebaseModelGrantNull, map[string]any{"name": "rebase-model-executor", "requested": 2, "granted": true}},
		{"verdict-absent", rebaseModelGrantNull, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(serveRebaseModelOffer(t, rebaseModelPollCapabilities, true, rebaseModelAckBody(test.verdict), test.block, "REBASE")))
			defer server.Close()
			if receipt := discoverRebaseReceipt(t, newTestClient(t, server.URL, true)); receipt.RebaseModel {
				t.Fatalf("receipt = %#v, want RebaseModel false", receipt)
			}
		})
	}
}

// A rebaseModel block on ordinary work records nothing: only rebase-mode
// offers can carry the grant (#924).
func TestRebaseModelGrantNeverRecordsOnOrdinaryWork(t *testing.T) {
	for _, shape := range []struct {
		name  string
		caps  string
		build func(*testing.T, string) *HTTPClient
	}{
		{"ordinary", "pr-ownership-evidence:1,escalation-outcome:1,pr-fix-publication:1", func(t *testing.T, url string) *HTTPClient { return newTestClient(t, url, false) }},
		{"rebase-capable", rebaseModelPollCapabilities, func(t *testing.T, url string) *HTTPClient { return newTestCapableClient(t, url) }},
	} {
		t.Run(shape.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(serveRebaseModelOffer(t, shape.caps, false, nil, rebaseModelGrantNull, "ci-failure")))
			defer server.Close()
			items, err := shape.build(t, server.URL).Discover(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if len(items) != 1 || items[0].Mode != "fix-pr" {
				t.Fatalf("items = %#v, want one fix-pr item", items)
			}
			var receipt dispatchContext
			if err := json.Unmarshal([]byte(items[0].Context), &receipt); err != nil {
				t.Fatal(err)
			}
			if receipt.RebaseModel {
				t.Fatalf("receipt = %#v, want RebaseModel false on ordinary work", receipt)
			}
		})
	}
}

func TestValidateRebaseModelGrant(t *testing.T) {
	for _, test := range []struct {
		name string
		raw  string
		want bool
	}{
		{"absent", "", false},
		{"json-null", "null", false},
		{"not-json", "oops", false},
		{"array", `[]`, false},
		{"wrong-capability", `{"capability":"rebase-executor","version":1,"semanticConflict":null}`, false},
		{"version-2", `{"capability":"rebase-model-executor","version":2,"semanticConflict":null}`, false},
		{"version-missing", `{"capability":"rebase-model-executor","semanticConflict":null}`, false},
		{"conflict-omitted", `{"capability":"rebase-model-executor","version":1}`, false},
		{"conflict-empty-object", `{"capability":"rebase-model-executor","version":1,"semanticConflict":{}}`, true},
		{"conflict-null", rebaseModelGrantNull, true},
		{"conflict-object", rebaseModelGrantObject, true},
		{"conflict-string", `{"capability":"rebase-model-executor","version":1,"semanticConflict":"text"}`, false},
		{"conflict-number", `{"capability":"rebase-model-executor","version":1,"semanticConflict":7}`, false},
		{"conflict-array", `{"capability":"rebase-model-executor","version":1,"semanticConflict":["a.go"]}`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := validateRebaseModelGrant(json.RawMessage(test.raw)); got != test.want {
				t.Fatalf("validateRebaseModelGrant(%q) = %v, want %v", test.raw, got, test.want)
			}
		})
	}
}

func TestRebaseModelIntakeGranted(t *testing.T) {
	for _, test := range []struct {
		name string
		raw  string
		want bool
	}{
		{"absent", "", false},
		{"not-json", "oops", false},
		{"legacy-pre-capability-lists", `{"version":1,"scope":"rebase-only","scopeEnforced":true}`, false},
		{"plain-rebase-ack", `{"version":1,"scope":"rebase-only","scopeEnforced":true,"capabilities":[{"name":"rebase-executor","requested":1,"granted":true}]}`, false},
		{"granted", `{"version":1,"scope":"rebase-only","scopeEnforced":true,"capabilities":[{"name":"rebase-executor","requested":1,"granted":true},{"name":"rebase-model-executor","requested":1,"granted":true}]}`, true},
		{"not-granted", `{"version":1,"capabilities":[{"name":"rebase-model-executor","requested":1,"granted":false,"reason":"unknown-capability"}]}`, false},
		{"wrong-requested-version", `{"version":1,"capabilities":[{"name":"rebase-model-executor","requested":2,"granted":true}]}`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := rebaseModelIntakeGranted(json.RawMessage(test.raw)); got != test.want {
				t.Fatalf("rebaseModelIntakeGranted(%q) = %v, want %v", test.raw, got, test.want)
			}
		})
	}
}

// Authorization is the conjunction of the intake verdict and the transport
// block; either half alone grants nothing.
func TestRebaseModelAuthorized(t *testing.T) {
	grantedIntake := json.RawMessage(`{"version":1,"scope":"rebase-only","scopeEnforced":true,"capabilities":[{"name":"rebase-model-executor","requested":1,"granted":true}]}`)
	for _, test := range []struct {
		name   string
		intake json.RawMessage
		grant  json.RawMessage
		want   bool
	}{
		{"both", grantedIntake, json.RawMessage(rebaseModelGrantNull), true},
		{"intake-only", grantedIntake, nil, false},
		{"block-only", nil, json.RawMessage(rebaseModelGrantNull), false},
		{"legacy-intake", json.RawMessage(`{"version":1,"scope":"rebase-only","scopeEnforced":true}`), json.RawMessage(rebaseModelGrantNull), false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := rebaseModelAuthorized(test.intake, test.grant); got != test.want {
				t.Fatalf("rebaseModelAuthorized() = %v, want %v", got, test.want)
			}
		})
	}
}

// The grant authorizes exactly its own hand-out generation: a re-encode at
// the same receipt survives, any other receipt drops it, and a claim-token-
// only re-encode keeps whatever the struct carried.
func TestEncodeDispatchContextScopesGrantToItsHandout(t *testing.T) {
	granted := `{"prFixId":"fix-1","generation":3,"handoutToken":"hand-9","fixType":"REBASE","rebaseModel":true}`
	for _, test := range []struct {
		name       string
		existing   string
		token      string
		fixID      string
		generation int
		want       bool
	}{
		{"same-receipt-survives", granted, "", "fix-1", 3, true},
		{"other-generation-dropped", granted, "", "fix-1", 4, false},
		{"other-fix-id-dropped", granted, "", "fix-2", 3, false},
		{"claim-token-only-keeps", granted, "claim-1", "", 0, true},
		{"no-grant-stays-false", `{"prFixId":"fix-1","generation":3}`, "", "fix-1", 3, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			encoded := encodeDispatchContext(test.existing, test.token, test.fixID, test.generation)
			var receipt dispatchContext
			if err := json.Unmarshal([]byte(encoded), &receipt); err != nil {
				t.Fatal(err)
			}
			if receipt.RebaseModel != test.want {
				t.Fatalf("RebaseModel = %v, want %v (encoded %s)", receipt.RebaseModel, test.want, encoded)
			}
		})
	}
}

func TestAdapterRebaseModelGrantedReadsDurableReceipt(t *testing.T) {
	grant := `{"prFixId":"fix-1","generation":3,"rebaseModel":true}`
	denial := `{"prFixId":"fix-1","generation":3}`
	for _, test := range []struct {
		name string
		run  *courierv1alpha1.CoderRun
		want bool
	}{
		{"nil-run", nil, false},
		{"spec-only-denies", &courierv1alpha1.CoderRun{Spec: courierv1alpha1.CoderRunSpec{SourceContext: grant}}, false},
		{"receipt-grant", &courierv1alpha1.CoderRun{Status: courierv1alpha1.CoderRunStatus{SourceReceipt: grant}}, true},
		{"receipt-denies-despite-spec-grant", &courierv1alpha1.CoderRun{Spec: courierv1alpha1.CoderRunSpec{SourceContext: grant}, Status: courierv1alpha1.CoderRunStatus{SourceReceipt: denial}}, false},
		{"garbage-context", &courierv1alpha1.CoderRun{Status: courierv1alpha1.CoderRunStatus{SourceReceipt: "not-json"}}, false},
		{"empty-both", &courierv1alpha1.CoderRun{}, false},
		{"receipt-without-field", &courierv1alpha1.CoderRun{Status: courierv1alpha1.CoderRunStatus{SourceReceipt: denial}}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := New(nil).RebaseModelGranted(test.run); got != test.want {
				t.Fatalf("RebaseModelGranted() = %v, want %v", got, test.want)
			}
		})
	}
}
