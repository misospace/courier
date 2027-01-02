package main

import (
	"bytes"
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"unicode/utf8"

	courierlog "github.com/misospace/courier/internal/log"
	"github.com/misospace/courier/internal/rebase"
)

// setRebaseEnv points a run at remote in rebase mode against a fake GitHub
// API, pinning the head admission leased the publication to.
func setRebaseEnv(t *testing.T, root, remote, githubBase, headSHA string) string {
	t.Helper()
	workspace := setResolveIssueEnv(t, root, remote, githubBase, "opencode-unused")
	t.Setenv("COURIER_MODE", "rebase")
	t.Setenv("COURIER_HEAD_REPO", "acme/widgets")
	t.Setenv("COURIER_HEAD_SHA", headSHA)
	t.Setenv("COURIER_RUN_NAME", "coderrun-it-7")
	t.Setenv("COURIER_REF", "7")
	return workspace
}

// serveOpenRebasePR writes the open-pull-request fixture the rebase launch
// guards read and returns the fake forge server.
func serveOpenRebasePR(t *testing.T, headSHA string) *httptest.Server {
	t.Helper()
	prServer, prState := fakeForgePullRequestServer(t)
	write(t, prState, fixPRMergeStateFixtureJSON(headSHA, true, "clean"))
	return prServer
}

// The dedicated rebase lane's semantic conflict ends NeedsHuman carrying the
// bounded structured refusal: the typed conflict evidence the source needs for
// its episode transfer (#1077), and nothing is published.
func TestRunRebaseSemanticConflictCarriesRefusalEvidence(t *testing.T) {
	root := t.TempDir()
	remote := remoteWithConflictingBranch(t, root)
	branchHead := remoteHeadSHA(t, remote, "courier/resolve-issue/acme-widgets/7")
	prServer := serveOpenRebasePR(t, branchHead)
	setRebaseEnv(t, root, remote, prServer.URL, branchHead)

	var output bytes.Buffer
	var errorsOut bytes.Buffer
	if code := run(context.Background(), &output, &errorsOut); code != exitNeedsHuman {
		t.Fatalf("run exit code = %d, want %d; stdout=%q stderr=%q", code, exitNeedsHuman, output.String(), errorsOut.String())
	}
	handoff := terminationLineJSON(t, output.String())
	if handoff["phase"] != "NeedsHuman" || handoff["category"] != string(terminalCategoryNeedsDecision) {
		t.Fatalf("handoff = %#v, want the NeedsHuman semantic-conflict ending", handoff)
	}
	refusal, ok := handoff["rebase_refusal"].(map[string]any)
	if !ok {
		t.Fatalf("handoff rebase_refusal = %#v, want the structured refusal", handoff["rebase_refusal"])
	}
	if refusal["kind"] != "nonmechanical_conflict" {
		t.Fatalf("refusal kind = %#v, want nonmechanical_conflict", refusal["kind"])
	}
	files, ok := refusal["conflictingFiles"].([]any)
	if !ok || len(files) != 1 || files[0] != "README.md" {
		t.Fatalf("refusal conflictingFiles = %#v, want the conflicted README.md", refusal["conflictingFiles"])
	}
	if refusal["baseRef"] != "main" {
		t.Fatalf("refusal baseRef = %#v, want the base the engine stopped on", refusal["baseRef"])
	}
	if refusal["expectedRemoteHead"] != branchHead {
		t.Fatalf("refusal expectedRemoteHead = %#v, want the verified remote head %q", refusal["expectedRemoteHead"], branchHead)
	}
	explanation, ok := refusal["explanation"].(string)
	if !ok || strings.TrimSpace(explanation) == "" {
		t.Fatalf("refusal explanation = %#v, want the bounded worker reason", refusal["explanation"])
	}
	if head := remoteHeadSHA(t, remote, "courier/resolve-issue/acme-widgets/7"); head != branchHead {
		t.Fatalf("remote branch head = %q, want the untouched %q: a semantic conflict publishes nothing", head, branchHead)
	}
}

// An oversized conflict in the rebase lane posts the full-context-repair
// notice, not a human-decision request, and still carries the typed refusal.
func TestRunRebaseOversizedConflictPostsFullContextRepairNotice(t *testing.T) {
	root := t.TempDir()
	remote := remoteWithOversizedConflictingBranch(t, root)
	branchHead := remoteHeadSHA(t, remote, "courier/resolve-issue/acme-widgets/7")
	prServer, prState := fakeForgePullRequestServer(t)
	write(t, prState, fixPRMergeStateFixtureJSON(branchHead, true, "clean"))
	setRebaseEnv(t, root, remote, prServer.URL, branchHead)

	var output bytes.Buffer
	var errorsOut bytes.Buffer
	if code := run(context.Background(), &output, &errorsOut); code != exitNeedsHuman {
		t.Fatalf("run exit code = %d, want %d; stdout=%q stderr=%q", code, exitNeedsHuman, output.String(), errorsOut.String())
	}
	comments := readForgeComments(t, prState)
	if len(comments) != 1 {
		t.Fatalf("comments = %d, want exactly one: %q", len(comments), comments)
	}
	body := comments[0]
	for _, required := range []string{"needs full-context repair", "left untouched", "big.go", "full-context worker"} {
		if !strings.Contains(body, required) {
			t.Fatalf("comment body missing %q:\n%s", required, body)
		}
	}
	if strings.Contains(body, "a human decision is required") {
		t.Fatalf("comment body asks for a human decision:\n%s", body)
	}
	refusal, ok := terminationLineJSON(t, output.String())["rebase_refusal"].(map[string]any)
	if !ok || refusal["kind"] != "nonmechanical_conflict" {
		t.Fatalf("handoff rebase_refusal = %#v, want kind nonmechanical_conflict", refusal)
	}
	if head := remoteHeadSHA(t, remote, "courier/resolve-issue/acme-widgets/7"); head != branchHead {
		t.Fatalf("remote branch head = %q, want the untouched %q", head, branchHead)
	}
}

// Every other rebase ending keeps its current handoff: a published replay and
// a moved remote head carry no refusal at all.
func TestRunRebaseNonSemanticEndingsCarryNoRefusal(t *testing.T) {
	t.Run("published", func(t *testing.T) {
		root := t.TempDir()
		remote := remoteWithMechanicallyConflictingBranch(t, root)
		branchHead := remoteHeadSHA(t, remote, "courier/resolve-issue/acme-widgets/7")
		prServer := serveOpenRebasePR(t, branchHead)
		setRebaseEnv(t, root, remote, prServer.URL, branchHead)

		var output bytes.Buffer
		var errorsOut bytes.Buffer
		if code := run(context.Background(), &output, &errorsOut); code != exitSuccess {
			t.Fatalf("run exit code = %d, want %d; stdout=%q stderr=%q", code, exitSuccess, output.String(), errorsOut.String())
		}
		handoff := terminationLineJSON(t, output.String())
		if handoff["phase"] != "Verifying" {
			t.Fatalf("handoff phase = %#v, want Verifying", handoff["phase"])
		}
		if _, ok := handoff["rebase_refusal"]; ok {
			t.Fatalf("published handoff carries a refusal: %#v", handoff["rebase_refusal"])
		}
	})
	t.Run("remote-head-moved", func(t *testing.T) {
		root := t.TempDir()
		remote := remoteWithConflictingBranch(t, root)
		mainHead := remoteHeadSHA(t, remote, "main")
		prServer := serveOpenRebasePR(t, mainHead)
		// The admission pins a head the PR branch is not at: the engine
		// declines without publishing, the writer-contention ending.
		setRebaseEnv(t, root, remote, prServer.URL, mainHead)

		var output bytes.Buffer
		var errorsOut bytes.Buffer
		if code := run(context.Background(), &output, &errorsOut); code != exitFailed {
			t.Fatalf("run exit code = %d, want %d; stdout=%q stderr=%q", code, exitFailed, output.String(), errorsOut.String())
		}
		handoff := terminationLineJSON(t, output.String())
		if handoff["phase"] != "Failed" {
			t.Fatalf("handoff phase = %#v, want Failed", handoff["phase"])
		}
		if _, ok := handoff["rebase_refusal"]; ok {
			t.Fatalf("remote-head-moved handoff carries a refusal: %#v", handoff["rebase_refusal"])
		}
	})
}

// The refusal evidence builder bounds and redacts every field before it rides
// the handoff: non-conforming file entries are dropped, oversized text is cut
// on a rune boundary, and the explanation never carries a registered secret.
func TestRebaseRefusalEvidenceBounds(t *testing.T) {
	red := courierlog.NewRedactor()
	red.Register("super-secret-conflict-token")

	t.Run("no conflict is no refusal", func(t *testing.T) {
		if got := rebaseRefusalEvidence(rebase.Result{Outcome: rebase.OutcomeSemanticConflict}, red); got != nil {
			t.Fatalf("refusal = %#v, want nil without a conflict report", got)
		}
	})

	t.Run("happy path carries the typed evidence", func(t *testing.T) {
		outcome := rebase.Result{
			Outcome:   rebase.OutcomeSemanticConflict,
			LeaseHead: "  abc123  ",
			Conflict: &rebase.ConflictReport{
				Base:   " main ",
				Files:  []string{" code.go ", "", "docs/readme.md"},
				Reason: " the hunks rewrite the same function; token super-secret-conflict-token leaked here ",
			},
		}
		got := rebaseRefusalEvidence(outcome, red)
		if got == nil {
			t.Fatal("refusal = nil, want the typed evidence")
		}
		if got.Kind != "nonmechanical_conflict" {
			t.Fatalf("kind = %q, want nonmechanical_conflict", got.Kind)
		}
		if len(got.ConflictingFiles) != 2 || got.ConflictingFiles[0] != "code.go" || got.ConflictingFiles[1] != "docs/readme.md" {
			t.Fatalf("conflictingFiles = %#v, want the trimmed non-empty paths", got.ConflictingFiles)
		}
		if got.BaseRef != "main" {
			t.Fatalf("baseRef = %q, want the trimmed base", got.BaseRef)
		}
		if got.ExpectedRemoteHead != "abc123" {
			t.Fatalf("expectedRemoteHead = %q, want the trimmed verified head", got.ExpectedRemoteHead)
		}
		if !strings.HasPrefix(got.Explanation, "the hunks rewrite") || strings.Contains(got.Explanation, "super-secret-conflict-token") {
			t.Fatalf("explanation = %q, want the trimmed redacted reason", got.Explanation)
		}
		if !strings.Contains(got.Explanation, courierlog.RedactedPlaceholder) {
			t.Fatalf("explanation = %q, want the redaction placeholder", got.Explanation)
		}
	})

	t.Run("file entries are dropped, never rewritten", func(t *testing.T) {
		files := []string{
			"keep.go",
			"   ",
			"control\x00char.go",
			"unit\x1fsep.go",
			"del\x7fchar.go",
			strings.Repeat("a", 201),
			strings.Repeat("b", 200),
		}
		for i := 0; i < 25; i++ {
			files = append(files, "extra.go")
		}
		got := rebaseRefusalEvidence(rebase.Result{Conflict: &rebase.ConflictReport{Files: files}}, red)
		if len(got.ConflictingFiles) != 20 {
			t.Fatalf("conflictingFiles = %d entries, want the 20-entry cap", len(got.ConflictingFiles))
		}
		if got.ConflictingFiles[0] != "keep.go" || got.ConflictingFiles[1] != strings.Repeat("b", 200) {
			t.Fatalf("conflictingFiles = %#v, want the conforming entries in order", got.ConflictingFiles)
		}
	})

	t.Run("oversized text is cut on a rune boundary", func(t *testing.T) {
		outcome := rebase.Result{
			LeaseHead: strings.Repeat("é", 150),
			Conflict: &rebase.ConflictReport{
				Base:   strings.Repeat("x", 300),
				Reason: strings.Repeat("é", 1200),
			},
		}
		got := rebaseRefusalEvidence(outcome, red)
		if utf8.RuneCountInString(got.Explanation) != 1000 || !utf8.ValidString(got.Explanation) {
			t.Fatalf("explanation runes = %d valid = %t, want a 1000-rune cut", utf8.RuneCountInString(got.Explanation), utf8.ValidString(got.Explanation))
		}
		if utf8.RuneCountInString(got.BaseRef) != 200 {
			t.Fatalf("baseRef runes = %d, want a 200-rune cap", utf8.RuneCountInString(got.BaseRef))
		}
		if utf8.RuneCountInString(got.ExpectedRemoteHead) != 100 {
			t.Fatalf("expectedRemoteHead runes = %d, want a 100-rune cap", utf8.RuneCountInString(got.ExpectedRemoteHead))
		}
	})

	t.Run("astral text is bounded in UTF-16 code units", func(t *testing.T) {
		// The wire receiver measures JavaScript string length (UTF-16 code
		// units), which a rune count can exceed: astral entries past the
		// 200-unit cap are dropped and astral text is cut on the UTF-16
		// bound, never past it.
		outcome := rebase.Result{
			LeaseHead: strings.Repeat("𝚿", 60),
			Conflict: &rebase.ConflictReport{
				Base: strings.Repeat("𝚿", 150),
				Files: []string{
					strings.Repeat("𝚿", 101),
					strings.Repeat("𝚿", 100),
					"ok.go",
				},
				Reason: strings.Repeat("𝚿", 600),
			},
		}
		got := rebaseRefusalEvidence(outcome, red)
		if len(got.ConflictingFiles) != 2 || got.ConflictingFiles[0] != strings.Repeat("𝚿", 100) || got.ConflictingFiles[1] != "ok.go" {
			t.Fatalf("conflictingFiles = %#v, want the 202-unit entry dropped and the conforming entries kept", got.ConflictingFiles)
		}
		if utf16Len(got.Explanation) != 1000 || utf8.RuneCountInString(got.Explanation) != 500 {
			t.Fatalf("explanation units = %d (runes = %d), want a 1000-UTF-16-unit cut", utf16Len(got.Explanation), utf8.RuneCountInString(got.Explanation))
		}
		if utf16Len(got.BaseRef) != 200 {
			t.Fatalf("baseRef units = %d, want the 200-UTF-16-unit cap", utf16Len(got.BaseRef))
		}
		if utf16Len(got.ExpectedRemoteHead) != 100 {
			t.Fatalf("expectedRemoteHead units = %d, want the 100-UTF-16-unit cap", utf16Len(got.ExpectedRemoteHead))
		}
	})
}
