package console

import (
	"encoding/json"
	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/misospace/courier/internal/readapi"
)

// mainRegion returns the page body inside <main>, excluding the shell chrome,
// so run-row assertions are not tripped by nav links the layout ships on
// every page (the nav carries a fixed https://github.com repository anchor).
func mainRegion(t *testing.T, page string) string {
	t.Helper()
	i := strings.Index(page, "<main>")
	j := strings.Index(page, "</main>")
	if i < 0 || j < 0 || j < i {
		t.Fatalf("page has no <main> region:\n%s", page)
	}
	return page[i:j]
}

// newTestServerWithForge builds a token-mode console pointed at a stub read
// API and a forge origin, so the explorer can compose outbound issue and
// pull-request links. An empty forgeURL leaves links off (the default).
func newTestServerWithForge(t *testing.T, secrets *testSecrets, backendURL, readAPIToken, forgeURL string) (*Server, string) {
	t.Helper()
	server, err := NewServer(Config{
		Mode:           AuthModeToken,
		SessionKey:     []byte(secrets.sessionKey),
		OperatorTokens: [][]byte{[]byte(secrets.token)},
		BackendURL:     backendURL,
		BackendToken:   []byte(readAPIToken),
		BackendTimeout: time.Second,
		ForgeBaseURL:   forgeURL,
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server.Handler())
	t.Cleanup(httpServer.Close)
	return server, httpServer.URL
}

// TestFilterVocabulariesMirrorReadAPI guards the console's local mode, attempt,
// and phase-age bounds against drift from the read API it deliberately does not
// import, and the repository shape against the read model's own identity check.
func TestFilterVocabulariesMirrorReadAPI(t *testing.T) {
	for _, mode := range modeFilterOptions {
		if !readapi.ValidMode(courierv1alpha1.Mode(mode)) {
			t.Errorf("mode filter option %q is rejected by readapi.ValidMode", mode)
		}
	}
	if readapi.ValidMode(courierv1alpha1.Mode("bogus-mode")) {
		t.Fatal("readapi.ValidMode accepted a bogus mode; the guard is vacuous")
	}
	for _, class := range attemptFilterOptions {
		if !readapi.ValidAttemptClass(class) {
			t.Errorf("attempt filter option %q is rejected by readapi.ValidAttemptClass", class)
		}
	}
	if readapi.ValidAttemptClass("bogus-class") {
		t.Fatal("readapi.ValidAttemptClass accepted a bogus class; the guard is vacuous")
	}
	if maxExplorerPhaseAge != readapi.MaxFilterAgeSeconds {
		t.Errorf("maxExplorerPhaseAge = %d, want readapi.MaxFilterAgeSeconds %d", maxExplorerPhaseAge, readapi.MaxFilterAgeSeconds)
	}
}

// TestRunRowDecoderMatchesReadAPIDTO pins the console's row decoder against
// the read API's DTO: a fully projected RunSummary must decode into RunRow
// with every rendered field populated, so a wire-name rename on either side
// fails here instead of silently blanking a column.
func TestRunRowDecoderMatchesReadAPIDTO(t *testing.T) {
	age := int64(600)
	ref := 815
	pr := 900
	exit := int32(2)
	summary := readapi.RunSummary{
		Name: "run-1", Namespace: "ns", Phase: "Verifying", Terminal: true,
		AgeSeconds: &age, Source: "github", Lane: "ci", PRNumber: &pr, Restarts: 1,
		Work: readapi.WorkIdentity{
			Repo: "misospace/courier", Mode: "resolve-issue", Ref: &ref,
			Withheld: []string{"mode"},
		},
		ActivityFreshness: "Fresh",
		PhaseAgeSeconds:   &age,
		PhaseAgeBasis:     readapi.PhaseAgeBasisPhaseEnteredAt,
		Attempt:           readapi.AttemptState{Class: readapi.AttemptCurrent},
		Heartbeat:         readapi.HeartbeatHealth{HasHeartbeat: true, Freshness: "Fresh"},
		CoordinatorState: readapi.CoordinatorPresence{
			Started: true, Availability: readapi.AvailabilityHealthy,
		},
		Publication: readapi.PublicationHealth{
			HasCheckFingerprint: true, HasFailedCheckFingerprint: true, DeclaredNoChange: true,
		},
		CIParked:   true,
		Retry:      &readapi.RetryState{State: "Requested"},
		Diagnostic: &readapi.TerminalDiagnosticSummary{Category: "ExecutorCrash", ExitCode: &exit},
	}
	raw, err := json.Marshal(summary)
	if err != nil {
		t.Fatal(err)
	}
	var row RunRow
	if err := json.Unmarshal(raw, &row); err != nil {
		t.Fatal(err)
	}
	switch {
	case row.Name != "run-1" || row.Namespace != "ns" || row.Phase != "Verifying" || !row.Terminal:
		t.Fatalf("identity fields did not decode: %+v", row)
	case row.AgeSeconds == nil || *row.AgeSeconds != age || row.PRNumber == nil || *row.PRNumber != pr:
		t.Fatalf("numeric fields did not decode: %+v", row)
	case row.Work.Repo != "misospace/courier" || row.Work.Mode != "resolve-issue" ||
		row.Work.Ref == nil || *row.Work.Ref != ref || len(row.Work.Withheld) != 1:
		t.Fatalf("work identity did not decode: %+v", row.Work)
	case row.ActivityFreshness != "Fresh" || row.PhaseAgeSeconds == nil ||
		row.PhaseAgeBasis != readapi.PhaseAgeBasisPhaseEnteredAt:
		t.Fatalf("activity/phase-age fields did not decode: %+v", row)
	case row.Attempt.Class != readapi.AttemptCurrent:
		t.Fatalf("attempt class did not decode: %+v", row.Attempt)
	case !row.Heartbeat.HasHeartbeat || row.Heartbeat.Freshness != "Fresh":
		t.Fatalf("heartbeat did not decode: %+v", row.Heartbeat)
	case !row.Coordinator.Started || row.Coordinator.Availability != string(readapi.AvailabilityHealthy):
		t.Fatalf("coordinator presence did not decode: %+v", row.Coordinator)
	case !row.Publication.HasCheckFingerprint || !row.Publication.HasFailedCheckFingerprint || !row.Publication.DeclaredNoChange:
		t.Fatalf("publication state did not decode: %+v", row.Publication)
	case !row.CIParked:
		t.Fatal("ciParked did not decode")
	case row.Retry == nil || row.Retry.State != "Requested":
		t.Fatalf("retry did not decode: %+v", row.Retry)
	case row.Diagnostic == nil || row.Diagnostic.Category != "ExecutorCrash" ||
		row.Diagnostic.ExitCode == nil || *row.Diagnostic.ExitCode != exit:
		t.Fatalf("diagnostic did not decode: %+v", row.Diagnostic)
	}
}

// TestRunExplorerTriageColumnsRender pins that a fully projected row renders
// each list-level triage field with its own state, so an operator can answer
// the deferred #825 questions from the list alone.
func TestRunExplorerTriageColumnsRender(t *testing.T) {
	body := runListJSON(t, 0, 50, 1, false, false, runItemJSON(t, map[string]any{
		"name": "run-1", "namespace": "ns", "phase": "Verifying", "terminal": false,
		"source": "github", "lane": "ci", "ageSeconds": 600,
		"work":              map[string]any{"mode": "resolve-issue", "ref": 815},
		"attempt":           map[string]any{"class": "current"},
		"heartbeat":         map[string]any{"hasHeartbeat": true, "freshness": "Stale"},
		"coordinatorState":  map[string]any{"started": true, "availability": "Healthy"},
		"publication":       map[string]any{"hasCheckFingerprint": true, "hasFailedCheckFingerprint": true},
		"activityFreshness": "Stale",
		"phaseAgeSeconds":   125,
		"phaseAgeBasis":     "phaseEnteredAt",
		"retry":             map[string]any{"state": "Requested"},
		"diagnostic":        map[string]any{"category": "ExecutorCrash", "exitCode": 2},
	}))
	backend := newStubReadAPI(t, http.StatusOK, body, nil)
	defer backend.Close()
	secrets := newTestSecrets(t)
	_, base := newTestServerWithToken(t, secrets, backend.URL, "tok")
	client := login(t, base, secrets.token)
	_, htmlBody := get(t, client, base+"/runs")

	for _, want := range []string{
		`badge-current">current`,                          // explicit current attempt
		"in phase 2m (phaseEnteredAt)",                    // phase age names its basis
		`activity <span class="badge badge-stale">Stale`,  // activity freshness, distinct from healthy
		`heartbeat <span class="badge badge-stale">Stale`, // heartbeat freshness
		`badge-healthy">Healthy`,                          // coordinator presence
		"pod started",                                     // pod presence evidence
		"failed checks", "checks",                         // publication summary
		"Requested",               // retry state
		"ExecutorCrash", "exit 2", // compact terminal cause
	} {
		if !strings.Contains(htmlBody, want) {
			t.Fatalf("triage row missing %q:\n%s", want, htmlBody)
		}
	}
}

// TestRunExplorerTriageAbsenceIsExplicit pins that a minimal row never invents
// healthy zeros: unknown attempt, no clock, no heartbeat, unknown activity, and
// no links render as a dash, none, or an explicit Unknown.
func TestRunExplorerTriageAbsenceIsExplicit(t *testing.T) {
	body := runListJSON(t, 0, 50, 1, false, false, runItemJSON(t, map[string]any{
		"name": "bare-run", "phase": "Pending", "source": "github", "lane": "ci",
	}))
	backend := newStubReadAPI(t, http.StatusOK, body, nil)
	defer backend.Close()
	secrets := newTestSecrets(t)
	_, base := newTestServerWithForge(t, secrets, backend.URL, "tok", "https://github.com")
	client := login(t, base, secrets.token)
	_, htmlBody := get(t, client, base+"/runs")

	if !strings.Contains(htmlBody, `badge-unknown">unknown`) {
		t.Fatalf("missing attempt class must render an explicit unknown, not blank:\n%s", htmlBody)
	}
	if !strings.Contains(htmlBody, "in phase —") {
		t.Fatalf("missing phase age must render a dash:\n%s", htmlBody)
	}
	if !strings.Contains(htmlBody, "heartbeat <span class=\"muted\">none</span>") {
		t.Fatalf("absent heartbeat must read none:\n%s", htmlBody)
	}
	if !strings.Contains(htmlBody, "activity <span class=\"badge badge-unknown\">Unknown") {
		t.Fatalf("absent activity must read Unknown, never Fresh:\n%s", htmlBody)
	}
	if !strings.Contains(htmlBody, "pod start not recorded") {
		t.Fatalf("a row without pod-start evidence must state the absence, never a start:\n%s", htmlBody)
	}
	// No work identity means no forge links on the row.
	if strings.Contains(mainRegion(t, htmlBody), `href="https://github.com/`) {
		t.Fatalf("row composed a forge link with no safe work identity:\n%s", htmlBody)
	}
}

// TestRunExplorerForgeLinks pins that a safe repository identity yields a link
// only on the configured forge origin, and that an unsafe or withheld identity
// — including a backend that drifted past the read model — never composes one.
func TestRunExplorerForgeLinks(t *testing.T) {
	safe := runItemJSON(t, map[string]any{
		"name": "safe-run", "phase": "Verifying", "source": "github", "lane": "ci",
		"work":     map[string]any{"repo": "misospace/courier", "mode": "resolve-issue", "ref": 815},
		"prNumber": 900,
	})
	withheld := runItemJSON(t, map[string]any{
		"name": "withheld-run", "phase": "Verifying", "source": "github", "lane": "ci",
		"work":     map[string]any{"withheld": []string{"repo", "mode"}, "ref": 5},
		"prNumber": 7,
	})
	drifted := runItemJSON(t, map[string]any{
		"name": "drifted-run", "phase": "Verifying", "source": "github", "lane": "ci",
		"work":     map[string]any{"repo": "../evil/repo", "mode": "resolve-issue", "ref": 3},
		"prNumber": 9,
	})
	body := runListJSON(t, 0, 50, 3, false, false, safe, withheld, drifted)
	backend := newStubReadAPI(t, http.StatusOK, body, nil)
	defer backend.Close()
	secrets := newTestSecrets(t)
	_, base := newTestServerWithForge(t, secrets, backend.URL, "tok", "https://github.com")
	client := login(t, base, secrets.token)
	_, htmlBody := get(t, client, base+"/runs")

	if !strings.Contains(htmlBody, `href="https://github.com/misospace/courier/issues/815"`) {
		t.Fatalf("safe resolve-issue run missing its issue link:\n%s", htmlBody)
	}
	if !strings.Contains(htmlBody, `href="https://github.com/misospace/courier/pull/900"`) {
		t.Fatalf("safe run missing its PR link:\n%s", htmlBody)
	}
	// Withheld or dot-segment identities render their numbers as plain text and
	// compose no link; only the one safe row may link.
	if got := strings.Count(mainRegion(t, htmlBody), `href="https://github.com/`); got != 2 {
		t.Fatalf("expected exactly 2 forge links (safe row only), got %d:\n%s", got, htmlBody)
	}
	if !strings.Contains(htmlBody, "#7 PR") || !strings.Contains(htmlBody, "#9 PR") {
		t.Fatalf("unlinked rows must still show their PR number as text:\n%s", htmlBody)
	}
}

// TestRunExplorerForgeLinksSafeWorkRef pins that a fix-pr run shows the pull
// request it was delegated to work on even before its status PR is recorded.
func TestRunExplorerForgeLinksSafeWorkRef(t *testing.T) {
	body := runListJSON(t, 0, 50, 1, false, false, runItemJSON(t, map[string]any{
		"name": "fixpr-run", "phase": "Running", "source": "github", "lane": "ci",
		"work": map[string]any{"repo": "misospace/courier", "mode": "fix-pr", "ref": 42},
	}))
	backend := newStubReadAPI(t, http.StatusOK, body, nil)
	defer backend.Close()
	secrets := newTestSecrets(t)
	_, base := newTestServerWithForge(t, secrets, backend.URL, "tok", "https://github.com")
	client := login(t, base, secrets.token)
	_, htmlBody := get(t, client, base+"/runs")
	if !strings.Contains(htmlBody, `href="https://github.com/misospace/courier/pull/42"`) {
		t.Fatalf("fix-pr run with no recorded status PR should link its work ref:\n%s", htmlBody)
	}
}

// TestRunExplorerNoForgeOriginIsPlainNumbers pins the default: with no forge
// origin configured the explorer never composes an outbound link.
func TestRunExplorerNoForgeOriginIsPlainNumbers(t *testing.T) {
	body := runListJSON(t, 0, 50, 1, false, false, runItemJSON(t, map[string]any{
		"name": "safe-run", "phase": "Verifying", "source": "github", "lane": "ci",
		"work":     map[string]any{"repo": "misospace/courier", "mode": "resolve-issue", "ref": 815},
		"prNumber": 900,
	}))
	backend := newStubReadAPI(t, http.StatusOK, body, nil)
	defer backend.Close()
	secrets := newTestSecrets(t)
	_, base := newTestServerWithToken(t, secrets, backend.URL, "tok")
	client := login(t, base, secrets.token)
	_, htmlBody := get(t, client, base+"/runs")
	if strings.Contains(mainRegion(t, htmlBody), "https://github.com") {
		t.Fatalf("no forge origin configured, yet the page linked out:\n%s", htmlBody)
	}
	for _, want := range []string{"#815 issue", "#900 PR"} {
		if !strings.Contains(htmlBody, want) {
			t.Fatalf("plain identity text %q missing:\n%s", want, htmlBody)
		}
	}
}

// TestRunExplorerNewFiltersForwardAndPreserve pins the new shareable-URL
// filters reach the backend as query state and echo back into the form.
func TestRunExplorerNewFiltersForwardAndPreserve(t *testing.T) {
	body := runListJSON(t, 0, 50, 0, false, false)
	capture := &stubCapture{}
	backend := newStubReadAPI(t, http.StatusOK, body, capture)
	defer backend.Close()
	secrets := newTestSecrets(t)
	_, base := newTestServerWithToken(t, secrets, backend.URL, "tok")
	client := login(t, base, secrets.token)

	query := "/runs?repo=misospace/courier&mode=resolve-issue&attempt=retained&ref=885&phaseAgeSecondsGte=60&phaseAgeSecondsLte=3600"
	_, htmlBody := get(t, client, base+query)
	for key, want := range map[string]string{
		"repo": "misospace/courier", "mode": "resolve-issue", "attempt": "retained",
		"ref": "885", "phaseAgeSecondsGte": "60", "phaseAgeSecondsLte": "3600",
	} {
		if got := capture.query.Get(key); got != want {
			t.Fatalf("backend query %s = %q, want %q", key, got, want)
		}
	}
	for _, want := range []string{
		`name="repo" value="misospace/courier"`, `value="resolve-issue" selected`,
		`value="retained" selected`, `name="ref" value="885"`,
		`name="phaseAgeSecondsGte" value="60"`, `name="phaseAgeSecondsLte" value="3600"`,
		`href="/runs">Clear filters`,
	} {
		if !strings.Contains(htmlBody, want) {
			t.Fatalf("form did not preserve %q:\n%s", want, htmlBody)
		}
	}
}

// TestRunExplorerNewFiltersRejectedWithoutBackend pins invalid new-filter state
// renders a message and never reaches the backend.
func TestRunExplorerNewFiltersRejectedWithoutBackend(t *testing.T) {
	cases := []struct{ name, query, want string }{
		{"repo not owner/name", "/runs?repo=just-a-name", "owner/name"},
		{"repo dot segment", "/runs?repo=../evil", "owner/name"},
		{"unknown mode", "/runs?mode=bogus", "work modes"},
		{"unknown attempt", "/runs?attempt=bogus", "attempt classes"},
		{"ref zero", "/runs?ref=0", "positive integer"},
		{"ref negative", "/runs?ref=-5", "positive integer"},
		{"ref non-numeric", "/runs?ref=x", "positive integer"},
		{"age negative", "/runs?phaseAgeSecondsGte=-1", "between 0 and"},
		{"age inverted", "/runs?phaseAgeSecondsGte=100&phaseAgeSecondsLte=50", "must not exceed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			capture := &stubCapture{}
			backend := newStubReadAPI(t, http.StatusOK, runListJSON(t, 0, 50, 0, false, false), capture)
			defer backend.Close()
			secrets := newTestSecrets(t)
			_, base := newTestServerWithToken(t, secrets, backend.URL, "tok")
			client := login(t, base, secrets.token)
			_, htmlBody := get(t, client, base+tc.query)
			if !strings.Contains(htmlBody, tc.want) {
				t.Fatalf("missing rejection %q:\n%s", tc.want, htmlBody)
			}
			if capture.calls != 0 {
				t.Fatalf("backend reached %d times for an invalid filter, want 0", capture.calls)
			}
		})
	}
}

// TestRunExplorerPaginationPreservesNewFilters pins prev/next links carry the
// new filters so paging never silently drops an operator's triage state.
func TestRunExplorerPaginationPreservesNewFilters(t *testing.T) {
	body := runListJSON(t, 1, 50, 3, true, false, runItemJSON(t, map[string]any{
		"name": "r", "phase": "Pending", "source": "gh", "lane": "ci",
	}))
	backend := newStubReadAPI(t, http.StatusOK, body, nil)
	defer backend.Close()
	secrets := newTestSecrets(t)
	_, base := newTestServerWithToken(t, secrets, backend.URL, "tok")
	client := login(t, base, secrets.token)
	_, htmlBody := get(t, client, base+"/runs?page=1&repo=misospace/courier&attempt=current&ref=885&phaseAgeSecondsGte=10")
	if !strings.Contains(htmlBody, `repo=misospace%2Fcourier`) {
		t.Fatalf("next link did not carry the repo filter:\n%s", htmlBody)
	}
	for _, want := range []string{"attempt=current", "ref=885", "phaseAgeSecondsGte=10"} {
		if !strings.Contains(htmlBody, want) {
			t.Fatalf("next link did not preserve %q:\n%s", want, htmlBody)
		}
	}
}

// TestRunExplorerCIParkedAndRetained pins a parked (retained) terminal run
// reads distinctly from a reapable one and shows the ci-park marker.
func TestRunExplorerCIParkedAndRetained(t *testing.T) {
	parked := runItemJSON(t, map[string]any{
		"name": "parked", "phase": "HandedOff", "terminal": true, "source": "gh", "lane": "ci",
		"attempt": map[string]any{"class": "parked"}, "ciParked": true,
	})
	reapable := runItemJSON(t, map[string]any{
		"name": "reapable", "phase": "Done", "terminal": true, "source": "gh", "lane": "ci",
		"attempt": map[string]any{"class": "reapable"},
	})
	body := runListJSON(t, 0, 50, 2, false, false, parked, reapable)
	backend := newStubReadAPI(t, http.StatusOK, body, nil)
	defer backend.Close()
	secrets := newTestSecrets(t)
	_, base := newTestServerWithToken(t, secrets, backend.URL, "tok")
	client := login(t, base, secrets.token)
	_, htmlBody := get(t, client, base+"/runs")
	if !strings.Contains(htmlBody, "ci-parked") {
		t.Fatalf("ci-parked marker missing:\n%s", htmlBody)
	}
	if !strings.Contains(htmlBody, `badge-retained">parked`) {
		t.Fatalf("parked attempt badge missing:\n%s", htmlBody)
	}
	if !strings.Contains(htmlBody, `badge-reapable">reapable`) {
		t.Fatalf("reapable attempt badge missing:\n%s", htmlBody)
	}
}

// TestRunExplorerEscapesHostileWorkIdentity pins that a repository or work
// field carrying markup cannot inject, and that an unsafe identity composes no
// outbound link even with a forge origin configured.
func TestRunExplorerEscapesHostileWorkIdentity(t *testing.T) {
	body := runListJSON(t, 0, 50, 1, false, false, runItemJSON(t, map[string]any{
		"name": "hostile", "phase": "Verifying", "source": "gh", "lane": "ci",
		"work":     map[string]any{"repo": `<img src=x onerror=alert(1)>`, "mode": "resolve-issue", "ref": 1},
		"prNumber": 2,
	}))
	backend := newStubReadAPI(t, http.StatusOK, body, nil)
	defer backend.Close()
	secrets := newTestSecrets(t)
	_, base := newTestServerWithForge(t, secrets, backend.URL, "tok", "https://github.com")
	client := login(t, base, secrets.token)
	_, htmlBody := get(t, client, base+"/runs")
	if strings.Contains(htmlBody, "<img src=x") {
		t.Fatalf("hostile repository identity rendered raw markup:\n%s", htmlBody)
	}
	if !strings.Contains(htmlBody, "&lt;img src=x") {
		t.Fatalf("hostile repository identity was dropped instead of escaped:\n%s", htmlBody)
	}
	if strings.Contains(htmlBody, `href="https://github.com/<`) || strings.Contains(htmlBody, `href="https://github.com/%3C`) {
		t.Fatalf("composed a forge link from an unsafe repository identity:\n%s", htmlBody)
	}
}

// TestRetryClassCoversReadAPIRetryStates pins every in-enum retry state the
// read API projects to its own badge, so settled Moot never reads as the
// unknown style beside its own name.
func TestRetryClassCoversReadAPIRetryStates(t *testing.T) {
	for state, want := range map[courierv1alpha1.RetryRequestState]string{
		courierv1alpha1.RetryRequestStateRequested: "badge badge-current",
		courierv1alpha1.RetryRequestStateRequeued:  "badge badge-current",
		courierv1alpha1.RetryRequestStateMoot:      "badge badge-retained",
		courierv1alpha1.RetryRequestStateRefused:   "badge badge-stale",
	} {
		if got := retryClass(string(state)); got != want {
			t.Errorf("retryClass(%q) = %q, want %q", state, got, want)
		}
	}
	if got := retryClass("Unknown"); got != "badge badge-unknown" {
		t.Errorf("retryClass on the read API's unknown fold = %q, want the unknown badge", got)
	}
}
