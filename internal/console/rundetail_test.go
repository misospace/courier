package console

import (
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/misospace/courier/internal/readapi"
)

// TestValidRunNameMatchesAPIMachinery pins the hand-rolled validation to the
// API server's own object-name gate: the console must never report a name
// the read API would serve as not found, and never accept what the API
// server would reject. A fixed-seed generated corpus keeps the comparison
// deterministic.
func TestValidRunNameMatchesAPIMachinery(t *testing.T) {
	rng := rand.New(rand.NewSource(826))
	charset := []byte("abz09.-_/A ")
	for i := 0; i < 200_000; i++ {
		var sb strings.Builder
		n := 1 + rng.Intn(40)
		if i%1000 == 0 {
			n = 200 + rng.Intn(60) // exercise the 253-byte total bound
		}
		for j := 0; j < n; j++ {
			sb.WriteByte(charset[rng.Intn(len(charset))])
		}
		name := sb.String()
		want := len(validation.IsDNS1123Subdomain(name)) == 0
		if got := validRunName(name); got != want {
			t.Fatalf("validRunName(%q) = %v, want %v (api-machinery)", name, got, want)
		}
	}
}

func TestRunDetailWireConstantsAndNameValidation(t *testing.T) {
	if backendRunDetailPrefix != readapi.PathRun[:strings.LastIndex(readapi.PathRun, "{")] {
		t.Fatalf("detail prefix = %q, expected prefix of %q", backendRunDetailPrefix, readapi.PathRun)
	}
	if kindRunDetail != readapi.KindRunDetail {
		t.Fatalf("detail kind = %q, want %q", kindRunDetail, readapi.KindRunDetail)
	}
	for _, name := range []string{"a", "run-1", "a.b", strings.Repeat("a", 63), strings.Repeat("a", 64), strings.Repeat("a", 100), strings.Repeat("a", 63) + "." + strings.Repeat("b", 63)} {
		if !validRunName(name) {
			t.Errorf("validRunName(%q) = false", name)
		}
	}
	bad := []string{"../secret", "a/b", "a b", "A-upper", "-lead", "trail-", "", strings.Repeat("a", 254), "a.-b", "a-.b", "a..b", ".lead", "trail."}
	for _, name := range bad {
		if validRunName(name) {
			t.Errorf("validRunName(%q) = true", name)
		}
	}
	for path, want := range map[string]bool{
		"/v1/runs/ok-name":    true,
		"/v1/runs/../healthz": false,
		"/v1/runs/x/../../v2": false,
	} {
		if got := allowlistedBackendPath(path); got != want {
			t.Errorf("allowlistedBackendPath(%q) = %v, want %v", path, got, want)
		}
	}
}

func TestRunDetailPageAndBackendRequest(t *testing.T) {
	const token = "read-token"
	body := `{"apiVersion":"courier.misospace.dev/v1","kind":"RunDetail","payload":{"name":"run-one","namespace":"ns","phase":"Done","terminal":true,"ageSeconds":65,"source":"dispatch","lane":"fast","prNumber":42,"branch":"work","headSHA":"abc123","restarts":2,"terminalReason":"finished","heartbeat":{"hasHeartbeat":true,"lastHeartbeatAt":"2026-01-01T00:00:00Z","freshness":"Fresh"},"incarnation":{"state":"historical","started":true,"restarts":2,"historyRecorded":false,"note":"execution ended: a retained heartbeat is history, not the live incarnation"},"admission":{"disagreement":false},"checkpoint":{"present":true,"briefCount":2},"publication":{"lastCommit":"abc123","hasCheckFingerprint":true},"ciPark":{"head":"abc123","parkedAt":"2026-01-01T00:00:00Z","attempts":1,"lastOutcome":"repushed"},"lifecycleReport":{"conditionPresent":true,"conditionStatus":"True","hasActiveRetryToken":false,"hasLastRetryToken":true},"sourceAttempt":{"posture":"retry-requeued","hasRetryRequest":true,"requestedAt":"2026-01-01T00:00:00Z","settledAt":"2026-01-01T00:05:00Z","repairAttemptsConsumed":2,"repairBudgetMaxAttempts":3,"reportSettlement":"report-settled"},"coordinator":{"category":"workload-failure","exitCode":1,"outcome":"failed","reason":"exit","observedAt":"2026-01-01T00:00:00Z","freshness":"Fresh","container":{"name":"coordinator","restartCount":2,"terminationReason":"Error"}},"reap":{"markerAnnotation":"courier.misospace.dev/done-at","markerAt":"2026-01-01T00:00:00Z","reason":"resolved","eligibleByPhase":true,"retentionWindowSeconds":300,"retentionExpiresAt":"2026-01-01T00:05:00Z","holds":["retention window still open"]},"workspaceSafety":{"state":"pushed","branch":"work","head":"abc123"},"nativeResultKind":"published","conditions":[{"type":"LifecycleReported","status":"True","observedAt":"2026-01-01T00:00:00Z"}],"timeline":[{"at":"2026-01-01T00:00:00Z","label":"created","source":"metadata.creationTimestamp","authority":"apiserver"},{"at":"2026-01-01T00:01:00Z","label":"finished","detail":"Done","source":"status.finishedAt","authority":"operator"}],"timelineTruncated":false,"timelineObservedAt":"2026-01-01T00:02:00Z"}}`
	capture := &stubCapture{}
	backend := newStubReadAPI(t, http.StatusOK, body, capture)
	defer backend.Close()
	secrets := newTestSecrets(t)
	_, base := newTestServerWithToken(t, secrets, backend.URL, token)
	client := login(t, base, secrets.token)
	resp, page := get(t, client, base+"/runs/run-one")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	for _, want := range []string{"run-one", "dispatch", "fast", "Done", "1m", "#42", "abc123", "Checkpoint", "completed briefs", "CI park", "repushed", "retention window still open", "5m", "2026-01-01T00:05:00Z",
		"Source attempt", "retry-requeued", "Coordinator incarnation", "historical", "Per-incarnation restart history is not recorded", "execution ended: a retained heartbeat is history, not the live incarnation",
		"created", "finished", "apiserver", "metadata.creationTimestamp", "operator", "status.finishedAt",
		"recorded by", "No logs or model transcripts", "2026-01-01T00:02:00Z"} {
		if !strings.Contains(page, want) {
			t.Errorf("page missing %q", want)
		}
	}
	// The console ships exactly two same-origin theme scripts on every page;
	// an inline script, an extra tag, or the not-found state is a regression.
	if strings.Contains(page, "Run not found") ||
		strings.Count(page, "<script") != 2 ||
		!strings.Contains(page, `<script src="/static/vendor/misospace-ui/design/theme.js" integrity=`) ||
		!strings.Contains(page, `<script src="/static/theme-controls.js"></script>`) {
		t.Fatalf("page has unexpected script or not-found state: %s", page)
	}
	if capture.method != http.MethodGet || capture.path != "/v1/runs/run-one" || capture.auth != "Bearer "+token {
		t.Fatalf("backend request = %s %s %q", capture.method, capture.path, capture.auth)
	}
}

// TestRunDetailIncarnationRendering pins the two incarnation states the page
// must keep apart: a retained heartbeat stated as history, and the no-heartbeat
// unknown. Neither renders as a live-pod claim.
func TestRunDetailIncarnationRendering(t *testing.T) {
	cases := []struct {
		name        string
		incarnation string
		want        []string
	}{
		{"historical", `{"state":"historical","started":true,"restarts":1,"historyRecorded":false}`, []string{"Coordinator incarnation", "historical", "<dt>Started</dt><dd>yes</dd>", "<dt>Restarts</dt><dd>1</dd>", "Per-incarnation restart history is not recorded"}},
		{"missing pod", `{"state":"unknown","started":false,"restarts":0,"historyRecorded":false,"note":"no heartbeat recorded: the run object cannot name the coordinator incarnation"}`, []string{"Coordinator incarnation", "unknown", "no heartbeat recorded: the run object cannot name the coordinator incarnation", "Per-incarnation restart history is not recorded"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := `{"apiVersion":"courier.misospace.dev/v1","kind":"RunDetail","payload":{"name":"run-one","phase":"Running","incarnation":` + tc.incarnation + `}}`
			stub := newStubReadAPI(t, http.StatusOK, body, nil)
			defer stub.Close()
			secrets := newTestSecrets(t)
			_, base := newTestServerWithToken(t, secrets, stub.URL, "tok")
			client := login(t, base, secrets.token)
			_, page := get(t, client, base+"/runs/run-one")
			for _, want := range tc.want {
				if !strings.Contains(page, want) {
					t.Errorf("page missing %q:\n%s", want, page)
				}
			}
		})
	}
}

// TestRunDetailReapHoldStatesRendering pins the three retention states the page
// must keep apart: a stated hold, a phase the per-repository audit floor governs,
// and a phase it cannot govern. Implying the floor on a Done run would send an
// operator hunting a hold the controller will simply delete past.
func TestRunDetailReapHoldStatesRendering(t *testing.T) {
	const floorSentence = "per-repository audit floor"
	cases := []struct {
		name          string
		reap          string
		wantHold      string
		wantFloorSeen bool
	}{
		{"hold stated",
			`{"markerAnnotation":"courier.misospace.dev/done-at","reason":"resolved","eligibleByPhase":true,"holds":["retention window still open"]}`,
			"retention window still open", false},
		{"floor governs",
			`{"markerAnnotation":"courier.misospace.dev/failed-at","reason":"failed","eligibleByPhase":true,"auditFloorGovernsPhase":true}`,
			"No per-run hold recorded.", true},
		{"floor cannot govern",
			`{"markerAnnotation":"courier.misospace.dev/done-at","reason":"resolved","eligibleByPhase":true}`,
			"No per-run hold recorded.", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := `{"apiVersion":"courier.misospace.dev/v1","kind":"RunDetail","payload":{"name":"run-one","phase":"Done","reap":` + tc.reap + `}}`
			stub := newStubReadAPI(t, http.StatusOK, body, nil)
			defer stub.Close()
			secrets := newTestSecrets(t)
			_, base := newTestServerWithToken(t, secrets, stub.URL, "tok")
			client := login(t, base, secrets.token)
			_, page := get(t, client, base+"/runs/run-one")
			if !strings.Contains(page, tc.wantHold) {
				t.Fatalf("page missing %q:\n%s", tc.wantHold, page)
			}
			if got := strings.Contains(page, floorSentence); got != tc.wantFloorSeen {
				t.Errorf("audit-floor wording present = %v, want %v:\n%s", got, tc.wantFloorSeen, page)
			}
		})
	}
}

// TestRunDetailSourceAttemptRendering pins the derived source-attempt block:
// the closed posture vocabulary renders verbatim, absent stamps and repair
// counts render as the muted em dash rather than a zero, and the console never
// renames an unknown retry state.
func TestRunDetailSourceAttemptRendering(t *testing.T) {
	const mutedRepairUsed = `<dt>Repair attempts used</dt><dd><span class="muted">—</span></dd>`
	const mutedRepairBudget = `<dt>Repair budget</dt><dd><span class="muted">—</span></dd>`
	cases := []struct {
		name          string
		sourceAttempt string
		want          []string
		deny          []string
	}{
		{"settled requeue",
			`{"posture":"retry-requeued","hasRetryRequest":true,"requestedAt":"2026-01-01T00:00:00Z","settledAt":"2026-01-01T00:05:00Z","repairAttemptsConsumed":2,"repairBudgetMaxAttempts":3,"reportSettlement":"report-settled"}`,
			[]string{"Source attempt", "retry-requeued", "2026-01-01T00:00:00Z", "2026-01-01T00:05:00Z",
				"<dt>Repair attempts used</dt><dd>2</dd>", "<dt>Repair budget</dt><dd>3</dd>", "report-settled"},
			nil},
		{"refusal",
			`{"posture":"retry-refused","hasRetryRequest":true,"refusalReason":"upstream-closed","reportSettlement":"report-outstanding"}`,
			[]string{"retry-refused", "upstream-closed", "report-outstanding", mutedRepairUsed, mutedRepairBudget},
			[]string{"<dt>Repair attempts used</dt><dd>0</dd>", "<dt>Repair budget</dt><dd>0</dd>"}},
		{"no retry request",
			`{"posture":"no-retry-request","reportSettlement":"report-not-due"}`,
			[]string{"no-retry-request", "report-not-due"},
			nil},
		{"out-of-enum posture passthrough",
			`{"posture":"retry-state-unknown","reportSettlement":"report-not-due"}`,
			[]string{"retry-state-unknown", "report-not-due"},
			nil},
		// A read API older than the block sends neither these fields nor the key
		// at all, and the page must say "not recorded" rather than guess.
		{"older read api without the vocabulary",
			`{}`,
			[]string{`<dt>Posture</dt><dd><span class="muted">—</span></dd>`,
				`<dt>Lifecycle report</dt><dd><span class="muted">—</span></dd>`,
				`<dt>Retry request recorded</dt><dd><span class="muted">—</span></dd>`},
			[]string{"retry-requeued", "report-settled"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := `{"apiVersion":"courier.misospace.dev/v1","kind":"RunDetail","payload":{"name":"run-one","phase":"Done","sourceAttempt":` + tc.sourceAttempt + `}}`
			stub := newStubReadAPI(t, http.StatusOK, body, nil)
			defer stub.Close()
			secrets := newTestSecrets(t)
			_, base := newTestServerWithToken(t, secrets, stub.URL, "tok")
			client := login(t, base, secrets.token)
			_, page := get(t, client, base+"/runs/run-one")
			for _, want := range tc.want {
				if !strings.Contains(page, want) {
					t.Errorf("page missing %q:\n%s", want, page)
				}
			}
			for _, deny := range tc.deny {
				if strings.Contains(page, deny) {
					t.Errorf("page contains %q:\n%s", deny, page)
				}
			}
		})
	}
}

func TestRunDetailNotFoundAndErrors(t *testing.T) {
	cases := []struct {
		name   string
		url    string
		token  string
		status int
		body   string
		want   string
	}{
		{"unconfigured", "", "tok", 0, "", "not configured for this console"},
		{"no token", "http://127.0.0.1:1", "", 0, "", "no token"},
		{"401", "", "tok", 401, `{}`, "refused this console"},
		{"400", "", "tok", 400, `{}`, "rejected the run detail request"},
		{"503", "", "tok", 503, `{}`, "read budget"},
		{"500", "", "tok", 500, `{}`, "unexpected status (500)"},
		{"wrong kind", "", "tok", 200, `{"kind":"Overview","payload":{}}`, "not with run detail"},
		{"garbage", "", "tok", 200, `<html>bad</html>`, "not with run detail"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			backendURL := tc.url
			if tc.status != 0 {
				stub := newStubReadAPI(t, tc.status, tc.body, nil)
				defer stub.Close()
				backendURL = stub.URL
			}
			secrets := newTestSecrets(t)
			_, base := newTestServerWithToken(t, secrets, backendURL, tc.token)
			client := login(t, base, secrets.token)
			_, page := get(t, client, base+"/runs/run-one")
			if !strings.Contains(page, tc.want) {
				t.Fatalf("page missing %q:\n%s", tc.want, page)
			}
		})
	}

	stub := newStubReadAPI(t, http.StatusNotFound, `{}`, nil)
	secrets := newTestSecrets(t)
	_, base := newTestServerWithToken(t, secrets, stub.URL, "tok")
	client := login(t, base, secrets.token)
	_, page := get(t, client, base+"/runs/run-one")
	stub.Close()
	if !strings.Contains(page, "was not found in this namespace") || !strings.Contains(page, `href="/runs"`) || strings.Contains(page, "state-error") {
		t.Fatalf("404 did not render not-found state:\n%s", page)
	}
}

func TestRunDetailTimeoutAndUnreachableMessages(t *testing.T) {
	secrets := newTestSecrets(t)
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closed.URL
	closed.Close()
	_, base := newTestServerWithToken(t, secrets, closedURL, "tok")
	client := login(t, base, secrets.token)
	_, page := get(t, client, base+"/runs/run-one")
	if !strings.Contains(page, "could not be reached") {
		t.Fatalf("unreachable message missing: %s", page)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { time.Sleep(100 * time.Millisecond); fmt.Fprint(w, `{}`) }))
	defer server.Close()
	console, err := NewServer(Config{Mode: AuthModeToken, SessionKey: []byte(secrets.sessionKey), OperatorTokens: [][]byte{[]byte(secrets.token)}, BackendURL: server.URL, BackendToken: []byte("tok"), BackendTimeout: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	httpConsole := httptest.NewServer(console.Handler())
	defer httpConsole.Close()
	timeoutClient := login(t, httpConsole.URL, secrets.token)
	_, page = get(t, timeoutClient, httpConsole.URL+"/runs/run-one")
	if !strings.Contains(page, "request timed out") {
		t.Fatalf("timeout message missing: %s", page)
	}
}
