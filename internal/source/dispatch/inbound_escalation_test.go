package dispatch

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/misospace/courier/internal/source"
)

// The inbound half of the escalation lane transfer (#1169, peer contract
// misospace/dispatch#1918): a transferred work item arrives carrying the
// bounded brief a previous run handed to this lane. These tests pin the
// parsing (absent versus malformed distinguishable), the exact claim echo,
// the terminal classification of the acknowledgment refusal, the dedupe
// invariant, and both release orders — a peer that sends no brief keeps
// byte-identical behavior, and a peer that delivers one is acknowledged.

const inboundTestBriefJSON = `{"target":"design-review-lane","decisionNeeded":"Which persistence backend should the service use?","alternativesConsidered":["Postgres","DynamoDB"],"evidence":"the repository documents both","workCompleted":"the read path is implemented"}`

func inboundTestBrief() *source.InboundEscalationBrief {
	return &source.InboundEscalationBrief{
		Target:                 "design-review-lane",
		DecisionNeeded:         "Which persistence backend should the service use?",
		AlternativesConsidered: []string{"Postgres", "DynamoDB"},
		Evidence:               "the repository documents both",
		WorkCompleted:          "the read path is implemented",
	}
}

// implementOfferBody renders the next-task response body for an implement
// offer, with the escalation block included only when briefJSON is non-empty.
func implementOfferBody(briefJSON string) map[string]any {
	body := map[string]any{
		"type":      "implement",
		"shouldRun": true,
		"issue":     map[string]any{"id": "issue-1", "repoFullName": "acme/widgets", "number": 42},
	}
	if briefJSON != "" {
		body["escalation"] = json.RawMessage(briefJSON)
	}
	return body
}

func TestParseInboundEscalationBriefValidNormalizesLikeThePeer(t *testing.T) {
	brief, err := parseInboundEscalationBrief(json.RawMessage(`{
		"target": "design-review-lane",
		"decisionNeeded": "  Which backend?  ",
		"alternativesConsidered": [ " Postgres ", "DynamoDB"],
		"evidence": "",
		"workCompleted": "the read path is implemented",
		"unknownFutureKey": {"nested": true}
	}`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if brief.Target != "design-review-lane" {
		t.Fatalf("target = %q", brief.Target)
	}
	if brief.DecisionNeeded != "Which backend?" {
		t.Fatalf("decisionNeeded = %q, want the trimmed decision", brief.DecisionNeeded)
	}
	if len(brief.AlternativesConsidered) != 2 || brief.AlternativesConsidered[0] != "Postgres" || brief.AlternativesConsidered[1] != "DynamoDB" {
		t.Fatalf("alternatives = %#v, want the trimmed alternatives", brief.AlternativesConsidered)
	}
	if brief.Evidence != "" {
		t.Fatalf("evidence = %q, want absent for an empty optional text", brief.Evidence)
	}
	if brief.WorkCompleted != "the read path is implemented" {
		t.Fatalf("workCompleted = %q", brief.WorkCompleted)
	}
}

func TestParseInboundEscalationBriefPreservesThePeerTrimBoundaryNEL(t *testing.T) {
	// The delivering peer trims with JavaScript semantics, which leave U+0085
	// (NEL) in place, so a brief it stored and delivered with an edge NEL keeps
	// that NEL. The claim echo must match the stored brief byte for byte, so
	// the parser trims with the peer's semantics (trimEscalationSpace) rather
	// than Go's strings.TrimSpace — Go would strip the NEL, the echo would then
	// mismatch the stored brief, and Dispatch would refuse the claim (#1169).
	const nel = "\u0085"
	brief, err := parseInboundEscalationBrief(json.RawMessage(`{
		"target": "design-review-lane",
		"decisionNeeded": "\u0085Which backend?\u0085",
		"alternativesConsidered": ["\u0085Postgres\u0085"]
	}`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if brief.DecisionNeeded != nel+"Which backend?"+nel {
		t.Fatalf("decisionNeeded = %q, want the edge NEL preserved verbatim", brief.DecisionNeeded)
	}
	if len(brief.AlternativesConsidered) != 1 || brief.AlternativesConsidered[0] != nel+"Postgres"+nel {
		t.Fatalf("alternatives = %#v, want the edge NEL preserved verbatim", brief.AlternativesConsidered)
	}
}

func TestParseInboundEscalationBriefAcceptsANelEdgeTargetLikeThePeer(t *testing.T) {
	// The peer rejects a target only for JavaScript-trimmable surrounding
	// whitespace; NEL is not in that set, so it stores and delivers a target
	// with an edge NEL. Courier must accept the same target rather than refuse
	// it as padded with Go's broader whitespace notion.
	const nel = "\u0085"
	brief, err := parseInboundEscalationBrief(json.RawMessage(`{"target":"\u0085design-review-lane\u0085","decisionNeeded":"d"}`))
	if err != nil {
		t.Fatalf("parse: %v, want the NEL-edge target accepted like the peer", err)
	}
	if brief.Target != nel+"design-review-lane"+nel {
		t.Fatalf("target = %q, want the edge NEL preserved", brief.Target)
	}
}

func TestTrimEscalationSpaceMatchesThePeerTrim(t *testing.T) {
	// Pins both directions of the peer-trim boundary so a future narrowing of
	// isEscalationTrimSpace cannot pass unnoticed: every rune JavaScript trim
	// removes must go, and U+0085 (NEL), which JavaScript trim keeps, must stay.
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"ascii space trimmed", "  x  ", "x"},
		{"tab newline and vertical tab trimmed", "\t\r\nx\v\f", "x"},
		{"nbsp trimmed", "\u00a0x\u00a0", "x"},
		{"ogham space mark trimmed", "\u1680x", "x"},
		{"unicode space separators trimmed", "\u2000x\u200a", "x"},
		{"ideographic space trimmed", "\u3000x", "x"},
		{"line and paragraph separators trimmed", "\u2028x\u2029", "x"},
		{"zwsp/bom trimmed", "\ufeffx\ufeff", "x"},
		{"nel preserved because js trim keeps u+0085", "\u0085x\u0085", "\u0085x\u0085"},
		{"interior whitespace preserved", "a\u00a0b  c", "a\u00a0b  c"},
		{"non-space unicode preserved", "héllo wörld", "héllo wörld"},
		{"empty stays empty", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := trimEscalationSpace(tc.in); got != tc.want {
				t.Fatalf("trimEscalationSpace(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestParseInboundEscalationBriefMalformedIsDistinguishable(t *testing.T) {
	cases := []struct {
		name string
		raw  string
	}{
		{"not an object", `"a string"`},
		{"an array", `[1,2]`},
		{"missing target", `{"decisionNeeded":"d"}`},
		{"blank target", `{"target":"  ","decisionNeeded":"d"}`},
		{"padded target", `{"target":" design-review-lane ","decisionNeeded":"d"}`},
		{"over-bound target", `{"target":"` + strings.Repeat("t", 254) + `","decisionNeeded":"d"}`},
		{"missing decision", `{"target":"t"}`},
		{"blank decision", `{"target":"t","decisionNeeded":"  "}`},
		{"over-bound decision", `{"target":"t","decisionNeeded":"` + strings.Repeat("d", 8193) + `"}`},
		{"non-string decision", `{"target":"t","decisionNeeded":42}`},
		{"alternatives not an array", `{"target":"t","decisionNeeded":"d","alternativesConsidered":"x"}`},
		{"too many alternatives", `{"target":"t","decisionNeeded":"d","alternativesConsidered":["a","b","c","d","e","f","g","h","i"]}`},
		{"blank alternative", `{"target":"t","decisionNeeded":"d","alternativesConsidered":["  "]}`},
		{"over-bound alternative", `{"target":"t","decisionNeeded":"d","alternativesConsidered":["` + strings.Repeat("a", 2049) + `"]}`},
		{"non-string alternative", `{"target":"t","decisionNeeded":"d","alternativesConsidered":[7]}`},
		{"non-string evidence", `{"target":"t","decisionNeeded":"d","evidence":{}}`},
		{"over-bound evidence", `{"target":"t","decisionNeeded":"d","evidence":"` + strings.Repeat("e", 4097) + `"}`},
		{"over-bound workCompleted", `{"target":"t","decisionNeeded":"d","workCompleted":"` + strings.Repeat("w", 4097) + `"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if brief, err := parseInboundEscalationBrief(json.RawMessage(tc.raw)); err == nil {
				t.Fatalf("parse(%s) = %#v, want a malformed error", tc.raw, brief)
			}
		})
	}
	// Absence is the caller's distinction: no raw bytes means no brief, and a
	// JSON null reads as no brief either — a peer that serializes an optional
	// block as null must not have its ordinary offer dropped.
	if brief, err := parseInboundEscalationBrief(json.RawMessage(`null`)); err != nil || brief != nil {
		t.Fatalf("parse(null) = %#v, %v; want nil, nil (absent)", brief, err)
	}
}

func TestDiscoverDeliversTheBriefIntoTheItemAndDigestsTheWorkID(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/agents/worker/next-task" {
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(implementOfferBody(inboundTestBriefJSON))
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
	if items[0].InboundEscalationBrief == nil {
		t.Fatal("work item carries no inbound brief, want the delivered one")
	}
	got := items[0].InboundEscalationBrief
	want := inboundTestBrief()
	if got.Target != want.Target || got.DecisionNeeded != want.DecisionNeeded || got.Evidence != want.Evidence || got.WorkCompleted != want.WorkCompleted {
		t.Fatalf("brief = %#v, want %#v", got, want)
	}
	if len(got.AlternativesConsidered) != 2 || got.AlternativesConsidered[0] != "Postgres" {
		t.Fatalf("alternatives = %#v", got.AlternativesConsidered)
	}
	d, err := decodeWorkID(items[0].ID)
	if err != nil {
		t.Fatalf("decode work ID: %v", err)
	}
	// The work ID carries the brief's digest, never its text (#1169 review): the
	// digest distinguishes the transfer epoch, and the model-authored brief stays
	// out of the identifier diagnostic consumers log.
	if d.InboundEscalationDigest != inboundBriefDigest(want) {
		t.Fatalf("work descriptor digest = %q, want the delivered brief's digest", d.InboundEscalationDigest)
	}
}

func TestDiscoverWithoutBriefKeepsOrdinaryOfferUnchanged(t *testing.T) {
	// Release order "Courier before Dispatch": a peer that predates the
	// inbound half sends no escalation block, and the offer is byte-identical
	// to the ordinary one — no brief on the item or the work descriptor.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(implementOfferBody(""))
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
	if items[0].InboundEscalationBrief != nil {
		t.Fatalf("item brief = %#v, want none for a peer that delivers no brief", items[0].InboundEscalationBrief)
	}
	d, err := decodeWorkID(items[0].ID)
	if err != nil {
		t.Fatalf("decode work ID: %v", err)
	}
	if d.InboundEscalationDigest != "" {
		t.Fatalf("work descriptor digest = %q, want none for a peer that delivers no brief", d.InboundEscalationDigest)
	}
}

func TestDiscoverNullBriefKeepsOrdinaryOffer(t *testing.T) {
	// A peer that serializes the optional block as JSON null rather than
	// omitting it delivers no brief: the offer proceeds as ordinary work with
	// no acknowledgment on the claim, exactly as when the key is absent.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(implementOfferBody(`null`))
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
	if items[0].InboundEscalationBrief != nil {
		t.Fatalf("item brief = %#v, want none for a null block", items[0].InboundEscalationBrief)
	}
	d, err := decodeWorkID(items[0].ID)
	if err != nil {
		t.Fatalf("decode work ID: %v", err)
	}
	if d.InboundEscalationDigest != "" {
		t.Fatalf("work descriptor digest = %q, want none for a peer that delivers no brief", d.InboundEscalationDigest)
	}
}

func TestDiscoverMalformedBriefSkipsTheOfferAndKeepsPolling(t *testing.T) {
	// A malformed block is a contract violation: the offer is skipped without
	// failing the poll, so the item stays available at the source and the
	// lane keeps serving other work. Running the work without its brief
	// would only produce a claim refusal later.
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{"padded target", `{"target":" design-review-lane ","decisionNeeded":"d"}`},
		{"not an object", `"nope"`},
		{"over-bound decision", `{"target":"t","decisionNeeded":"` + strings.Repeat("d", 8193) + `"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(implementOfferBody(tc.raw))
			}))
			defer server.Close()
			client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
			if err != nil {
				t.Fatal(err)
			}
			items, err := client.Discover(context.Background())
			if err != nil {
				t.Fatalf("Discover: %v, want the poll to keep going", err)
			}
			if len(items) != 0 {
				t.Fatalf("items = %#v, want the malformed offer skipped", items)
			}
		})
	}
}

func TestDiscoverIdleParsesEscalationAndPendingEscalations(t *testing.T) {
	// An idle response carries the oldest brief in escalation and every
	// deliverable brief in pendingEscalations. Idle polls produce no work
	// item either way; the fields are parsed so absent and malformed stay
	// distinguishable instead of passing silently.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"type": "idle", "shouldRun": false, "reason": "no work",
			"escalation":         json.RawMessage(inboundTestBriefJSON),
			"pendingEscalations": []any{json.RawMessage(inboundTestBriefJSON), json.RawMessage(`{"target":"t","decisionNeeded":"d"}`)},
		})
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
	if len(items) != 0 {
		t.Fatalf("items = %#v, want no work from an idle response", items)
	}
}

func TestDiscoverIdleMalformedBriefsAreNotWork(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"type": "idle", "shouldRun": false, "reason": "no work",
			"escalation":         json.RawMessage(`{"target":" padded ","decisionNeeded":"d"}`),
			"pendingEscalations": json.RawMessage(`"not-an-array"`),
		})
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	items, err := client.Discover(context.Background())
	if err != nil {
		t.Fatalf("Discover: %v, want the idle poll to keep going", err)
	}
	if len(items) != 0 {
		t.Fatalf("items = %#v, want no work from an idle response", items)
	}
}

func TestClaimEchoesTheExactDeliveredBrief(t *testing.T) {
	// Release order "Dispatch before Courier": the peer delivered the brief,
	// and the claim must echo it back exactly — target, decision, alternatives,
	// and the optional text — or the hand-off stays unacknowledged.
	var claimBody map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/agents/worker/next-task":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(implementOfferBody(inboundTestBriefJSON))
		case "/api/issues/state":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"issueId": "issue-1"})
		case "/api/issues/claim":
			body, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(body, &claimBody)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"claimToken": "claim-receipt"})
		default:
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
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
	if _, err := client.ClaimWithReceipt(context.Background(), items[0].ID, "", items[0].InboundEscalationBrief); err != nil {
		t.Fatalf("ClaimWithReceipt: %v", err)
	}
	echo, ok := claimBody["escalationBrief"].(map[string]any)
	if !ok {
		t.Fatalf("claim body = %#v, want the escalationBrief acknowledgment", claimBody)
	}
	want := inboundTestBrief()
	if echo["target"] != want.Target || echo["decisionNeeded"] != want.DecisionNeeded {
		t.Fatalf("echo = %#v, want the exact delivered target and decision", echo)
	}
	alternatives, ok := echo["alternativesConsidered"].([]any)
	if !ok || len(alternatives) != 2 || alternatives[0] != "Postgres" || alternatives[1] != "DynamoDB" {
		t.Fatalf("echo alternatives = %#v, want the exact delivered order", echo["alternativesConsidered"])
	}
	if echo["evidence"] != want.Evidence || echo["workCompleted"] != want.WorkCompleted {
		t.Fatalf("echo = %#v, want the exact delivered optional text", echo)
	}
}

func TestClaimEchoPreservesTheDeliveredNELByteForByte(t *testing.T) {
	// A brief delivered with an edge NEL — which the peer's JavaScript trim
	// leaves in place — must be echoed back with that NEL intact: the peer
	// compares the echo against the stored brief byte for byte, and stripping
	// the NEL with Go's broader whitespace notion would mismatch it and refuse
	// the claim (#1169).
	briefJSON := `{"target":"design-review-lane","decisionNeeded":"\u0085Which backend?\u0085","alternativesConsidered":["\u0085Postgres\u0085"]}`
	var claimBody map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/agents/worker/next-task":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(implementOfferBody(briefJSON))
		case "/api/issues/state":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"issueId": "issue-1"})
		case "/api/issues/claim":
			body, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(body, &claimBody)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"claimToken": "claim-receipt"})
		default:
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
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
	if _, err := client.ClaimWithReceipt(context.Background(), items[0].ID, "", items[0].InboundEscalationBrief); err != nil {
		t.Fatalf("ClaimWithReceipt: %v", err)
	}
	echo, ok := claimBody["escalationBrief"].(map[string]any)
	if !ok {
		t.Fatalf("claim body = %#v, want the escalationBrief acknowledgment", claimBody)
	}
	const nel = "\u0085"
	if echo["decisionNeeded"] != nel+"Which backend?"+nel {
		t.Fatalf("echo decisionNeeded = %q, want the delivered edge NEL preserved", echo["decisionNeeded"])
	}
	alternatives, ok := echo["alternativesConsidered"].([]any)
	if !ok || len(alternatives) != 1 || alternatives[0] != nel+"Postgres"+nel {
		t.Fatalf("echo alternatives = %#v, want the delivered edge NEL preserved", echo["alternativesConsidered"])
	}
}

func TestClaimEchoOmitsAbsentOptionalText(t *testing.T) {
	// A brief delivered without optional text is echoed without it: the
	// delivering peer reads an absent field as absent, the same value it
	// stored, and an empty alternatives list still travels as an array.
	var claimBody map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/agents/worker/next-task":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(implementOfferBody(`{"target":"design-review-lane","decisionNeeded":"Which queue?"}`))
		case "/api/issues/state":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"issueId": "issue-1"})
		case "/api/issues/claim":
			body, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(body, &claimBody)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"claimToken": "claim-receipt"})
		default:
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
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
	if _, err := client.ClaimWithReceipt(context.Background(), items[0].ID, "", items[0].InboundEscalationBrief); err != nil {
		t.Fatalf("ClaimWithReceipt: %v", err)
	}
	echo, ok := claimBody["escalationBrief"].(map[string]any)
	if !ok {
		t.Fatalf("claim body = %#v, want the escalationBrief acknowledgment", claimBody)
	}
	if _, present := echo["evidence"]; present {
		t.Fatalf("echo = %#v, want evidence omitted when the delivery had none", echo)
	}
	if _, present := echo["workCompleted"]; present {
		t.Fatalf("echo = %#v, want workCompleted omitted when the delivery had none", echo)
	}
	if alternatives, ok := echo["alternativesConsidered"].([]any); !ok || len(alternatives) != 0 {
		t.Fatalf("echo alternatives = %#v, want an empty array", echo["alternativesConsidered"])
	}
}

func TestClaimWithoutBriefSendsNoAcknowledgment(t *testing.T) {
	// An ordinary offer carries no brief, so the claim body stays exactly as
	// it was before the inbound half existed.
	var claimBody map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/agents/worker/next-task":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(implementOfferBody(""))
		case "/api/issues/state":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"issueId": "issue-1"})
		case "/api/issues/claim":
			body, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(body, &claimBody)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"claimToken": "claim-receipt"})
		default:
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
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
	if _, err := client.ClaimWithReceipt(context.Background(), items[0].ID, "", items[0].InboundEscalationBrief); err != nil {
		t.Fatalf("ClaimWithReceipt: %v", err)
	}
	if _, present := claimBody["escalationBrief"]; present {
		t.Fatalf("claim body = %#v, want no escalationBrief for an ordinary offer", claimBody)
	}
}

func TestFollowupPrClaimPostsNoIssueClaimForABriefBearingHandout(t *testing.T) {
	// Dispatch ships the inbound brief on a matching followup-pr hand-out, but
	// the hand-off is consumed only by the destination's issue claim — the one
	// endpoint Dispatch fences on the brief echo — and the PR-fix hand-out
	// acknowledgement carries no brief. The linked issue is a separate work
	// item, so a brief-bearing followup-pr claim posts no issue claim and no
	// echo; the strict server fails this test if this path ever posts one
	// (#1169).
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatalf("unexpected request %s %s: the followup-pr claim path posts no issue claim", r.Method, r.URL.Path)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithOwnershipBindings(map[string]string{"local": "normal"})
	id := EncodeWorkID(Task{
		Type:              "followup-pr",
		PullRequest:       &PullRequest{Repo: "acme/widgets", Number: 42},
		PRFixItem:         &PRFixItem{ID: "fix-9", Generation: 4, HandoutToken: "hand-4", OriginalClaimant: "local"},
		inboundEscalation: inboundTestBrief(),
	})
	receipt, err := client.ClaimWithReceipt(context.Background(), id, "", inboundTestBrief())
	if err != nil {
		t.Fatalf("ClaimWithReceipt: %v", err)
	}
	var value dispatchContext
	if err := json.Unmarshal([]byte(receipt), &value); err != nil {
		t.Fatalf("decode receipt %q: %v", receipt, err)
	}
	if value.PRFixID != "fix-9" || value.Generation != 4 {
		t.Fatalf("receipt = %#v, want the PR-fix attempt receipt", value)
	}
	if value.ClaimToken != "" {
		t.Fatalf("receipt = %#v, want no issue claim token for a followup-pr handout", value)
	}
}

func TestClaimAcknowledgmentRefusalIsClassifiedTerminal(t *testing.T) {
	// The mismatched-echo refusal: the peer refuses the claim with HTTP 409
	// before any lease or label write because the acknowledgment does not
	// match the stored brief. Retrying the same claim can never succeed, so
	// the client classifies it as the terminal brief refusal.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/issues/state":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"issueId": "issue-1"})
		case "/api/issues/claim":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "Escalation brief acknowledgment required; claim again with the exact escalationBrief from the task"})
		default:
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{
		Type:              "implement",
		Issue:             &Issue{ID: "issue-1", Repo: "acme/widgets", Number: 42},
		inboundEscalation: inboundTestBrief(),
	})
	_, err = client.ClaimWithReceipt(context.Background(), id, "", inboundTestBrief())
	if !errors.Is(err, source.ErrEscalationBriefRefused) {
		t.Fatalf("ClaimWithReceipt error = %v, want source.ErrEscalationBriefRefused", err)
	}
}

func TestClaimOther409KeepsItsOrdinaryClassification(t *testing.T) {
	// A 409 that is not the acknowledgment refusal — a lease held by another
	// agent, say — keeps its ordinary retryable classification.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/issues/state":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"issueId": "issue-1"})
		case "/api/issues/claim":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "Issue is actively leased to other-agent. Use force=true to override."})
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
	_, err = client.ClaimWithReceipt(context.Background(), id, "", nil)
	if err == nil {
		t.Fatal("ClaimWithReceipt error = nil, want the lease refusal")
	}
	if errors.Is(err, source.ErrEscalationBriefRefused) {
		t.Fatalf("error = %v, must not classify an ordinary 409 as the brief refusal", err)
	}
}

func TestEncodeWorkIDNeverCarriesTheBriefText(t *testing.T) {
	// The encoded work ID is diagnostic metadata consumers log (#1169 review):
	// it must never carry the model-authored brief text — or any credential the
	// brief holds — in a form a reader can recover. Base64 is reversible, so the
	// brief used to ride the ID and reach operator logs verbatim; only its
	// non-reversible digest rides it now.
	brief := inboundTestBrief()
	id := EncodeWorkID(Task{
		Type:              "implement",
		Issue:             &Issue{ID: "issue-1", Repo: "acme/widgets", Number: 42},
		inboundEscalation: brief,
	})
	payload, err := base64.RawURLEncoding.DecodeString(id)
	if err != nil {
		t.Fatalf("decode work ID: %v", err)
	}
	decoded := string(payload)
	for _, field := range []string{brief.Target, brief.DecisionNeeded, brief.Evidence, brief.WorkCompleted, "Postgres", "DynamoDB"} {
		if field != "" && strings.Contains(decoded, field) {
			t.Fatalf("work ID carries the brief text %q in a recoverable form", field)
		}
	}
	if !strings.Contains(decoded, inboundBriefDigest(brief)) {
		t.Fatal("work ID carries no brief digest")
	}
}

func TestWorkIdentityDistinguishesBriefEpochs(t *testing.T) {
	// The delivered brief is transfer-epoch identity (#1169 review): a re-transfer
	// carrying a changed brief is a different delivery that must not be absorbed by
	// a run retained for the earlier brief, while a reoffer of the same brief keeps
	// the same identity. The work ID itself carries only the digest, never the
	// brief text (#1169 review), so the identity is safe to log. The intake grant
	// stays per-poll delivery metadata: it is normalized out, so a rollout or
	// rollback reoffer of the same brief keeps the same identity and run name
	// (#930 review).
	base := Task{Type: "implement", Issue: &Issue{ID: "issue-1", Repo: "acme/widgets", Number: 42}}
	plainID := EncodeWorkID(base)

	withBrief := base
	withBrief.inboundEscalation = inboundTestBrief()
	briefID := EncodeWorkID(withBrief)

	// The same brief digests to the same identity: a reoffer is absorbed.
	sameBrief := base
	sameBrief.inboundEscalation = inboundTestBrief()
	if WorkIdentity(briefID) != WorkIdentity(EncodeWorkID(sameBrief)) {
		t.Fatal("a reoffer of the same brief must keep the same dedupe identity")
	}
	// A changed brief is a new epoch: it must not collide with unbriefed work or
	// with a different brief.
	if WorkIdentity(briefID) == WorkIdentity(plainID) {
		t.Fatal("a delivered brief must distinguish its epoch from unbriefed work")
	}
	other := base
	other.inboundEscalation = &source.InboundEscalationBrief{Target: "other-lane", DecisionNeeded: "another decision"}
	if WorkIdentity(briefID) == WorkIdentity(EncodeWorkID(other)) {
		t.Fatal("different briefs must not share a dedupe identity")
	}
	// The intake grant is normalized out: the same brief with the grant keeps the
	// identity it has without it.
	granted := withBrief
	granted.escalationOutcomeGranted = true
	if WorkIdentity(EncodeWorkID(granted)) != WorkIdentity(briefID) {
		t.Fatal("the intake grant must not change the dedupe identity")
	}
	// The identity never carries the brief text: it is the digest bearing form.
	if strings.Contains(WorkIdentity(briefID), inboundTestBrief().DecisionNeeded) {
		t.Fatal("the dedupe identity must not carry the delivered brief text")
	}
}

func TestWorkIdentityCarriesBriefEpochForQueueBackedFollowups(t *testing.T) {
	// The queue-backed follow-up identity used to be spelled before the inbound
	// brief digest was considered (#1169 review): a reoffer of the same
	// generation with a changed brief matched the retained run, skipped
	// materializing the new hand-off, and only re-acked it. The digest is the
	// transfer epoch there too: the generation fence still absorbs a reoffer of
	// the same delivery, a changed brief is a different delivery, and the
	// unbriefed spelling is unchanged.
	base := Task{
		Type:        "followup-pr",
		PullRequest: &PullRequest{Repo: "acme/widgets", Number: 77},
		PRFixItem:   &PRFixItem{ID: "queue-item-1", Generation: 3, OriginalClaimant: "worker"},
	}
	if got, want := WorkIdentity(EncodeWorkID(base)), "followup-pr/acme/widgets#77/queue-item-1@3"; got != want {
		t.Fatalf("unbriefed identity = %q, want %q", got, want)
	}
	withBrief := base
	withBrief.inboundEscalation = inboundTestBrief()
	briefID := EncodeWorkID(withBrief)

	// The same brief digests to the same identity: a reoffer is absorbed.
	sameBrief := base
	sameBrief.inboundEscalation = inboundTestBrief()
	if WorkIdentity(briefID) != WorkIdentity(EncodeWorkID(sameBrief)) {
		t.Fatal("a reoffer of the same brief must keep the same dedupe identity")
	}
	// A changed brief is a new epoch: it must not collide with the unbriefed
	// work or with a different brief.
	if WorkIdentity(briefID) == WorkIdentity(EncodeWorkID(base)) {
		t.Fatal("a delivered brief must distinguish its epoch from unbriefed work")
	}
	other := base
	other.inboundEscalation = &source.InboundEscalationBrief{Target: "other-lane", DecisionNeeded: "another decision"}
	if WorkIdentity(briefID) == WorkIdentity(EncodeWorkID(other)) {
		t.Fatal("a reoffer carrying a changed brief must not share the retained run's identity")
	}
	// The generation fence still holds under a brief: a reissued generation is
	// a new attempt identity even for the same brief.
	nextGeneration := Task{
		Type:              "followup-pr",
		PullRequest:       &PullRequest{Repo: "acme/widgets", Number: 77},
		PRFixItem:         &PRFixItem{ID: "queue-item-1", Generation: 4, OriginalClaimant: "worker"},
		inboundEscalation: inboundTestBrief(),
	}
	if WorkIdentity(EncodeWorkID(nextGeneration)) == WorkIdentity(briefID) {
		t.Fatal("the generation fence must still distinguish a reissued generation")
	}
	// The identity never carries the brief text: it is the digest bearing form.
	if strings.Contains(WorkIdentity(briefID), inboundTestBrief().DecisionNeeded) {
		t.Fatal("the dedupe identity must not carry the delivered brief text")
	}
}

func TestDiscoverExcludingLeavesBriefBearingGenerationsUnfenced(t *testing.T) {
	// The wire exclusion fence is generation-granular (#1169 review): fencing a
	// generation whose retained run carries a brief epoch would also fence a
	// later re-transfer of that generation under a changed brief — the delivery
	// the digest-bearing dedupe identity exists to materialize — Dispatch-side,
	// before the identity ever applies. Brief-bearing exclusions therefore do
	// not ride the wire; the local identity dedupe is the exact fence. Unbriefed
	// exclusions keep the generation fence unchanged.
	followupItem := func(id string, number, generation int, brief *source.InboundEscalationBrief) source.WorkItem {
		task := Task{
			Type:        "followup-pr",
			PullRequest: &PullRequest{Repo: "acme/widgets", Number: number},
			PRFixItem:   &PRFixItem{ID: id, Generation: generation},
		}
		task.inboundEscalation = brief
		return source.WorkItem{ID: EncodeWorkID(task)}
	}
	briefed := followupItem("item-77", 77, 3, inboundTestBrief())
	plain := followupItem("item-55", 55, 1, nil)

	t.Run("mixed exclusions fence only the unbriefed generation", func(t *testing.T) {
		var mu sync.Mutex
		var fenced []string
		var declaredVersion bool
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			fenced = r.URL.Query()["exclude_pr_fix"]
			declaredVersion = r.URL.Query().Has("exclude_pr_fix_version")
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"type": "idle", "shouldRun": false, "prFixExclusions": map[string]any{"version": 1, "skipped": []any{}}})
		}))
		defer server.Close()
		client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
		if err != nil {
			t.Fatal(err)
		}
		client.WithPRFixExclusions(true)
		if _, err := client.DiscoverExcluding(context.Background(), []source.WorkItem{briefed, plain}); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		gotFenced, gotVersion := fenced, declaredVersion
		mu.Unlock()
		if !gotVersion {
			t.Fatal("request declared no exclusion version while carrying an exclusion")
		}
		if len(gotFenced) != 1 || gotFenced[0] != "acme/widgets#55@1" {
			t.Fatalf("exclude_pr_fix = %v, want only the unbriefed generation fenced", gotFenced)
		}
	})

	t.Run("all brief bearing degrades to ordinary discovery", func(t *testing.T) {
		var mu sync.Mutex
		var hadFence, hadVersion bool
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			hadFence = r.URL.Query().Has("exclude_pr_fix")
			hadVersion = r.URL.Query().Has("exclude_pr_fix_version")
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"type": "idle", "shouldRun": false})
		}))
		defer server.Close()
		client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
		if err != nil {
			t.Fatal(err)
		}
		client.WithPRFixExclusions(true)
		if _, err := client.DiscoverExcluding(context.Background(), []source.WorkItem{briefed}); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		fence, version := hadFence, hadVersion
		mu.Unlock()
		if fence || version {
			t.Fatal("brief-bearing exclusions rode the wire; want ordinary discovery")
		}
	})
}

func TestDecodeWorkIDRejectsAMalformedBriefDigest(t *testing.T) {
	// The work ID carries the brief's digest, never its text (#1169 review). A
	// digest present but malformed — the wrong length or a non-lowercase-hex
	// character — is a corrupted or foreign work ID and fails closed instead of
	// reaching a claim; a well-formed digest, or no digest at all, decodes.
	cases := []struct {
		name   string
		digest string
		valid  bool
	}{
		{"absent", "", true},
		{"too short", "abc123", false},
		{"too long", strings.Repeat("a", 33), false},
		{"non-hex character", strings.Repeat("g", 32), false},
		{"uppercase hex", strings.Repeat("A", 32), false},
		{"well formed", strings.Repeat("a1", 16), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := workDescriptor{
				Type:                    "implement",
				Repo:                    "acme/widgets",
				Number:                  42,
				InboundEscalationDigest: tc.digest,
			}
			payload, _ := json.Marshal(d)
			id := base64.RawURLEncoding.EncodeToString(payload)
			_, err := decodeWorkID(id)
			if tc.valid && err != nil {
				t.Fatalf("decodeWorkID error = %v, want it to decode", err)
			}
			if !tc.valid && !errors.Is(err, ErrUnknownWorkID) {
				t.Fatalf("decodeWorkID error = %v, want ErrUnknownWorkID for a malformed digest", err)
			}
		})
	}
}
