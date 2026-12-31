package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/misospace/courier/internal/forge"
)

// The fix-pr follow-up summary workflow (#1150): the coordinator publishes one
// summary on the pull request after its local validation and before it
// creates the fix commit and pushes. These tests drive a whole executor run
// with a coordinator that follows the contract, and they read the forge's own
// record of what it received and in which order.

// fixPRSummaryBranch is the run branch the fix-pr workflow publishes to.
const fixPRSummaryBranch = "courier/fix-pr/acme-widgets/7"

// fixPRSummaryRunID is the run identity the round's marker carries.
const fixPRSummaryRunID = "coderrun-it-7"

// fixPRSummaryPublisher is the login the forge authenticates the run's own
// publishing identity as: only a marker line this author carries counts as
// a receipt for the round's summary.
const fixPRSummaryPublisher = "courier-publisher"

// fixPRSummaryCommentsPath is the forge capability's conversation endpoint
// for the pinned pull request.
const fixPRSummaryCommentsPath = "/repos/acme/widgets/issues/7/comments"

// fixPRSummaryCoordinatorScript is the fake coordinator: it follows the
// contract the executor composes into the goal. It finds the round's marker
// in the prompt it was given, runs the local validation the summary reports,
// publishes the summary once, then commits and pushes. A marker line only
// counts as a receipt when the comment's body starts with the marker (its
// exact first line) and the comment is authenticated to the run's own
// publishing identity; a participant quoting the marker does not suppress
// the summary.
const fixPRSummaryCoordinatorScript = `#!/bin/bash
case "$1" in mcp) exit 0;; esac

prompt="${!#}"
marker=$(printf '%%s' "$prompt" | grep -o '<!-- courier-notice:fix-pr-summary:[^>]*-->' | head -1)
if [ -z "$marker" ]; then
  echo "the goal carries no follow-up summary marker" >&2
  exit 3
fi

printf 'validated\n' > "$COURIER_SCRATCH_DIR/validation.marker"
printf 'validation\n' >> %[1]q

listing=$(%[2]q GET %[3]s "")
if ! printf '%%s' "$listing" | grep -F "\"body\":\"$marker" | grep -qF '"author":"%[4]s"'; then
  head=$(git rev-parse HEAD)
  summary=$(printf '%%s\n\nHead: %%s\nFindings addressed: the reviewer asked for the fixwork.txt change.\nChanges prepared: rewrote fixwork.txt.\nLocal validation: the repository checks passed.' "$marker" "$head")
  escaped=${summary//$'\n'/\\n}
  envelope=$(printf '{"body":"%%s","author":"%[4]s"}' "$escaped")
  response=$(%[2]q POST %[3]s "$envelope")
  case "$(printf '%%s' "$response" | head -1)" in
    "HTTP/1.1 2"*) ;;
    *)
      listing=$(%[2]q GET %[3]s "")
      if printf '%%s' "$listing" | grep -F "\"body\":\"$marker" | grep -qF '"author":"%[4]s"'; then
        printf 'summary-reconciled\n' >> %[1]q
      else
        %[2]q POST %[3]s "$envelope" > /dev/null
      fi
      ;;
  esac
fi

printf 'work\n' > fixwork.txt
git add --all -- .
git commit -m 'fix: apply feedback' >/dev/null
printf 'commit\n' >> %[1]q
git push origin "$COURIER_BRANCH" >/dev/null 2>&1
mkdir -p "$COURIER_SCRATCH_DIR"
printf '{"outcome":"changes"}' > "$COURIER_SCRATCH_DIR/outcome.json"
exit 0
`

// fixPRSummaryReviewerScript is the reviewer that answers the moment the
// push lands: the remote runs it as the post-receive hook.
const fixPRSummaryReviewerScript = `#!/bin/bash
printf 'push-landed\n' >> %[1]q
%[2]q POST %[3]s '{"body":"The reviewer answered the new head immediately.","author":"reviewer"}' > /dev/null 2>&1
exit 0
`

// fixPRSummaryHTTPClientScript is the shell client a fake coordinator uses to
// reach the forge capability: bash carries one HTTP request over /dev/tcp and
// prints the response.
const fixPRSummaryHTTPClientScript = `#!/bin/bash
method="$1"
path="$2"
body="${3-}"
exec 3<>"/dev/tcp/%[1]s/%[2]d" || exit 7
printf '%%s %%s HTTP/1.1\r\nHost: %[1]s:%[2]d\r\nContent-Type: application/json\r\nContent-Length: %%d\r\nConnection: close\r\n\r\n%%s' "$method" "$path" "${#body}" "$body" >&3
cat <&3
exec 3<&-
`

// summaryComment is one comment the forge stores: the author the forge
// authenticated it to, and its body.
type summaryComment struct {
	author string
	body   string
}

// summaryForge is the forge fixture the fix-pr summary workflow runs against.
// It serves the pull-request reads the executor's guards and handoff need,
// it stores the comments the coordinator and the reviewer publish, and it
// records the order in which it received them.
type summaryForge struct {
	server   *httptest.Server
	mu       sync.Mutex
	comments []summaryComment
	posts    int
}

// newSummaryForge stands up the forge fixture. When loseFirstResponse is
// set, the first comment is stored but its response is lost: the write
// landed and the coordinator never learned that it did. seed pre-loads
// comments the fixture already holds when the run starts, each recorded as
// an event before the run's own writes.
func newSummaryForge(t *testing.T, eventsPath, pullRequestFixture string, loseFirstResponse bool, seed []summaryComment) *summaryForge {
	t.Helper()
	f := &summaryForge{comments: append([]summaryComment(nil), seed...)}
	for _, comment := range seed {
		appendSummaryEvent(eventsPath, summaryCommentEvent(comment.author, comment.body))
	}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/comments"):
			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			var envelope struct {
				Body   string `json:"body"`
				Author string `json:"author"`
			}
			if err := json.Unmarshal(body, &envelope); err != nil {
				envelope.Body = string(body)
			}
			comment := summaryComment{author: envelope.Author, body: envelope.Body}
			f.mu.Lock()
			f.comments = append(f.comments, comment)
			f.posts++
			lose := loseFirstResponse && f.posts == 1
			f.mu.Unlock()
			appendSummaryEvent(eventsPath, summaryCommentEvent(comment.author, comment.body))
			if lose {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":1}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/comments"):
			f.mu.Lock()
			stored := append([]summaryComment(nil), f.comments...)
			f.mu.Unlock()
			// One comment per line, HTML escaping off so the marker line
			// survives verbatim: a coordinator reconciling its own marker
			// correlates the marker with the author on the same line.
			var payload bytes.Buffer
			payload.WriteString("[\n")
			for i, comment := range stored {
				if i > 0 {
					payload.WriteString(",\n")
				}
				var entry bytes.Buffer
				encoder := json.NewEncoder(&entry)
				encoder.SetEscapeHTML(false)
				if err := encoder.Encode(map[string]string{
					"id":     strconv.Itoa(i + 1),
					"body":   comment.body,
					"author": comment.author,
				}); err != nil {
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				payload.Write(bytes.TrimSuffix(entry.Bytes(), []byte("\n")))
			}
			payload.WriteString("\n]\n")
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Length", strconv.Itoa(payload.Len()))
			_, _ = w.Write(payload.Bytes())
		case strings.Contains(r.URL.Path, "/pulls/"):
			number, _ := pullRequestReadNumber(r.URL.Path)
			serveSinglePullRequest(w, []byte(pullRequestFixture), number)
		case strings.Contains(r.URL.Path, "/pulls"):
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(pullRequestFixture))
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[]`))
		}
	}))
	t.Cleanup(f.server.Close)
	return f
}

// receivedComments returns the comment bodies the forge received, in order.
func (f *summaryForge) receivedComments() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	bodies := make([]string, 0, len(f.comments))
	for _, comment := range f.comments {
		bodies = append(bodies, comment.body)
	}
	return bodies
}

// summaryCommentEvent names the event a received comment records: the
// round's own summary carries Courier's notice marker and is authenticated
// to the run's publishing identity; a marker line any other author carries
// is a participant quoting the marker, never a receipt.
func summaryCommentEvent(author, body string) string {
	if strings.HasPrefix(body, forge.CourierNoticeMarkerPrefix) {
		if author == fixPRSummaryPublisher {
			return "summary"
		}
		return "foreign-marker"
	}
	return "review"
}

// appendSummaryEvent records one event of the workflow in order. Several
// processes append to the same file, so every line is written whole.
func appendSummaryEvent(path, event string) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	_, _ = f.WriteString(event + "\n")
	_ = f.Close()
}

// readSummaryEvents returns the recorded events in order.
func readSummaryEvents(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read workflow events: %v", err)
	}
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "\n")
}

// summaryWorkflow is what one fix-pr summary workflow run left behind.
type summaryWorkflow struct {
	code     int
	output   string
	comments []string
	events   []string
	scratch  string
}

// runFixPRSummaryWorkflow drives a whole fix-pr run whose coordinator follows
// the follow-up contract, and returns what the forge received and the order
// the workflow's events happened in. seed pre-loads comments the forge
// already holds when the run starts.
func runFixPRSummaryWorkflow(t *testing.T, loseFirstResponse bool, seed []summaryComment) summaryWorkflow {
	t.Helper()
	root := t.TempDir()
	remote := remoteWithExistingBranch(t, root)
	publishFixPRBranch(t, root, remote, fixPRSummaryBranch)
	events := filepath.Join(root, "events.log")
	fixture := newSummaryForge(t, events, fixPRPullRequestFixture(fixPRSummaryBranch), loseFirstResponse, seed)

	client := filepath.Join(root, "forge-http")
	writeForgeHTTPClient(t, client, fixture.server.URL)

	// The reviewer answers the moment the push lands, so the hook is
	// installed after the fixture published the branch.
	hook := filepath.Join(remote, "hooks", "post-receive")
	writeExecutable(t, hook, fmt.Sprintf(fixPRSummaryReviewerScript, events, client, fixPRSummaryCommentsPath))

	fakeOpenCode := filepath.Join(root, "opencode")
	script := fmt.Sprintf(fixPRSummaryCoordinatorScript, events, client, fixPRSummaryCommentsPath, fixPRSummaryPublisher)
	writeExecutable(t, fakeOpenCode, script)

	setResolveIssueEnv(t, root, remote, fixture.server.URL, fakeOpenCode)
	t.Setenv("COURIER_MODE", "fix-pr")
	t.Setenv("COURIER_BRANCH", fixPRSummaryBranch)
	t.Setenv("COURIER_HEAD_REPO", "acme/widgets")
	t.Setenv("COURIER_REF", "7")
	t.Setenv("COURIER_RUN_NAME", fixPRSummaryRunID)
	t.Setenv("GITHUB_TOKEN", "test-token")
	// A coordinator that fails must fail the run at once: the workflow's
	// own assertions are about the order of the writes, not about retries.
	t.Setenv("COURIER_RESUME_BACKOFF_SECONDS", "0")
	t.Setenv("COURIER_MAX_AVAILABILITY_RETRIES", "1")

	var output bytes.Buffer
	var errorsOut bytes.Buffer
	code := run(context.Background(), &output, &errorsOut)
	return summaryWorkflow{
		code:     code,
		output:   output.String(),
		comments: fixture.receivedComments(),
		events:   readSummaryEvents(t, events),
		scratch:  filepath.Join(root, "scratch"),
	}
}

// publishFixPRBranch publishes the run's branch on the remote, so the
// workspace adopts a branch that already carries a previous commit.
func publishFixPRBranch(t *testing.T, root, remote, branch string) {
	t.Helper()
	clone := filepath.Join(root, "fixpr-branch")
	runGit(t, root, "clone", remote, clone)
	configureGit(t, clone)
	runGit(t, clone, "checkout", "-b", branch, "origin/main")
	write(t, filepath.Join(clone, "work.txt"), "previous brief\n")
	commit(t, clone, "work: previous brief")
	runGit(t, clone, "push", "origin", "HEAD:refs/heads/"+branch)
}

// fixPRPullRequestFixture renders the pinned pull request on the run's branch
// in the shape the identity-checked forge read requires.
func fixPRPullRequestFixture(branch string) string {
	return fmt.Sprintf(`[{"number":7,"state":"open","draft":false,"title":"Work","base":{"ref":"main","repo":{"full_name":"acme/widgets"}},"head":{"ref":%q,"sha":"deadbeef","repo":{"full_name":"acme/widgets"}},"body":"Feedback applied."}]`, branch)
}

// forgeHost and forgePort split a forge fixture's base URL.
func forgeHost(baseURL string) string {
	host, _, _ := strings.Cut(strings.TrimPrefix(baseURL, "http://"), ":")
	return host
}

func forgePort(baseURL string) int {
	_, port, _ := strings.Cut(strings.TrimPrefix(baseURL, "http://"), ":")
	number, _ := strconv.Atoi(port)
	return number
}

// writeForgeHTTPClient writes the shell client a fake coordinator uses to
// reach the forge capability.
func writeForgeHTTPClient(t *testing.T, path, baseURL string) {
	t.Helper()
	writeExecutable(t, path, fmt.Sprintf(fixPRSummaryHTTPClientScript, forgeHost(baseURL), forgePort(baseURL)))
}

// summaryComments returns the comments that carry the round's marker.
func summaryComments(comments []string, marker string) []string {
	var summaries []string
	for _, body := range comments {
		if strings.HasPrefix(body, marker) {
			summaries = append(summaries, body)
		}
	}
	return summaries
}

// assertOnlyTheRoundSummary fails unless the forge holds exactly the round's
// one follow-up summary and no notice of the executor's own.
func assertOnlyTheRoundSummary(t *testing.T, comments []string) {
	t.Helper()
	marker := fixPRSummaryMarker(fixPRSummaryRunID, "", fixPRAttemptIdentity())
	if len(comments) != 1 || !strings.HasPrefix(comments[0], marker) {
		t.Fatalf("comments = %q, want exactly the round's one follow-up summary and no notice of the executor's own", comments)
	}
}

// TestFixPRFollowUpSummaryReachesTheForgeBeforeTheCommitAndPush is the
// workflow the follow-up summary contract exists for: the coordinator runs
// its local validation, the forge receives exactly one summary, and that
// summary arrives before the fix commit and the push — so the reviewer who
// answers the new head immediately reads a summary that describes the round
// it is about to look at.
func TestFixPRFollowUpSummaryReachesTheForgeBeforeTheCommitAndPush(t *testing.T) {
	run := runFixPRSummaryWorkflow(t, false, nil)
	if run.code != exitSuccess {
		t.Fatalf("run exit code = %d, want %d; output=%q", run.code, exitSuccess, run.output)
	}
	if !strings.Contains(run.output, `"phase":"Verifying"`) {
		t.Fatalf("verifying phase missing: %q", run.output)
	}

	marker := fixPRSummaryMarker(fixPRSummaryRunID, "", fixPRAttemptIdentity())
	summaries := summaryComments(run.comments, marker)
	if len(summaries) != 1 {
		t.Fatalf("summaries = %d, want exactly 1; comments = %q", len(summaries), run.comments)
	}
	summary := summaries[0]
	if !strings.Contains(summary, "the repository checks passed") {
		t.Fatalf("summary must report the local validation it completed: %q", summary)
	}
	if strings.Contains(summary, "published") || strings.Contains(summary, "CI passed") {
		t.Fatalf("summary must claim nothing about the publication or CI: %q", summary)
	}

	// The validation finished, and the forge held the summary before the
	// commit and the push that carried the new head.
	want := []string{"validation", "summary", "commit", "push-landed", "review"}
	if !reflect.DeepEqual(run.events, want) {
		t.Fatalf("workflow events = %q, want %q", run.events, want)
	}
	if _, err := os.Stat(filepath.Join(run.scratch, "validation.marker")); err != nil {
		t.Fatalf("the local validation never finished: %v", err)
	}
}

// TestFixPRFollowUpSummaryIsNotDuplicatedWhenTheResponseIsLost is the
// ambiguous post the reconciliation exists for: the forge stores the summary
// and the response never arrives. The coordinator reads the pull request's
// comments, finds its own marker, and publishes nothing a second time.
func TestFixPRFollowUpSummaryIsNotDuplicatedWhenTheResponseIsLost(t *testing.T) {
	run := runFixPRSummaryWorkflow(t, true, nil)
	if run.code != exitSuccess {
		t.Fatalf("run exit code = %d, want %d; output=%q", run.code, exitSuccess, run.output)
	}
	marker := fixPRSummaryMarker(fixPRSummaryRunID, "", fixPRAttemptIdentity())
	summaries := summaryComments(run.comments, marker)
	if len(summaries) != 1 {
		t.Fatalf("summaries = %d, want exactly 1: a lost response must not publish a second summary; comments = %q", len(summaries), run.comments)
	}
	if !containsEvent(run.events, "summary-reconciled") {
		t.Fatalf("the coordinator never reconciled the lost response: %q", run.events)
	}
}

// TestFixPRFollowUpSummaryIgnoresAForeignMarker pins the provenance the
// contract demands: a participant that quotes the round's marker line does
// not suppress the summary. The forge already holds a marker-first comment
// authenticated to another author when the round starts; the coordinator
// must still post its own summary, and the run must still commit and push.
func TestFixPRFollowUpSummaryIgnoresAForeignMarker(t *testing.T) {
	marker := fixPRSummaryMarker(fixPRSummaryRunID, "", fixPRAttemptIdentity())
	run := runFixPRSummaryWorkflow(t, false, []summaryComment{{
		author: "reviewer",
		body:   marker + "\n\nA participant quoting the round's marker line.",
	}})
	if run.code != exitSuccess {
		t.Fatalf("run exit code = %d, want %d; output=%q", run.code, exitSuccess, run.output)
	}
	want := []string{"foreign-marker", "validation", "summary", "commit", "push-landed", "review"}
	if !reflect.DeepEqual(run.events, want) {
		t.Fatalf("workflow events = %q, want %q: a foreign marker must not suppress the round's own summary", run.events, want)
	}
	if len(run.comments) != 3 {
		t.Fatalf("comments = %q, want the participant's quoted marker, the round's one summary, and the reviewer's answer", run.comments)
	}
	for i, wantPrefix := range []string{marker, marker, "The reviewer answered"} {
		if !strings.HasPrefix(run.comments[i], wantPrefix) {
			t.Fatalf("comment %d = %q, want it to start with %q", i, run.comments[i], wantPrefix)
		}
	}
}

// TestFixPRFollowUpSummaryIgnoresALostAttemptSummary pins the regenerated
// attempt: a previous attempt of the same run posted its summary and died
// before its push, so the pull request holds a marker-first comment authored
// by the publishing identity that describes work the remote never received.
// The relaunched attempt carries a fresh attempt identity in its marker,
// finds no match for it, and posts its own summary instead of pushing
// regenerated work under the lost attempt's description.
func TestFixPRFollowUpSummaryIgnoresALostAttemptSummary(t *testing.T) {
	stale := fixPRSummaryMarker(fixPRSummaryRunID, "", "ffffffffffffffff")
	run := runFixPRSummaryWorkflow(t, false, []summaryComment{{
		author: fixPRSummaryPublisher,
		body:   stale + "\n\nThe lost attempt's summary of work the remote never received.",
	}})
	if run.code != exitSuccess {
		t.Fatalf("run exit code = %d, want %d; output=%q", run.code, exitSuccess, run.output)
	}
	marker := fixPRSummaryMarker(fixPRSummaryRunID, "", fixPRAttemptIdentity())
	if summaries := summaryComments(run.comments, marker); len(summaries) != 1 {
		t.Fatalf("summaries = %d, want the regenerated attempt's own summary; comments = %q", len(summaries), run.comments)
	}
	want := []string{"summary", "validation", "summary", "commit", "push-landed", "review"}
	if !reflect.DeepEqual(run.events, want) {
		t.Fatalf("workflow events = %q, want %q: a lost attempt's summary must not suppress the regenerated attempt's own", run.events, want)
	}
}

// containsEvent reports whether the workflow recorded one event.
func containsEvent(events []string, want string) bool {
	for _, event := range events {
		if event == want {
			return true
		}
	}
	return false
}
