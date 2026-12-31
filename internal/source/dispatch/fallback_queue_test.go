package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/misospace/courier/internal/connector"
	"github.com/misospace/courier/internal/source"
)

// lanePoll records the queue lanes one discovery cycle polled, in order.
type lanePoll struct {
	mu     sync.Mutex
	queues []string
}

func (p *lanePoll) record(queue string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.queues = append(p.queues, queue)
}

func (p *lanePoll) seen() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.queues...)
}

func openPullRequestState(context.Context, string, int) (PullRequestState, error) {
	return PullRequestState{State: "open"}, nil
}

func mergedPullRequestState(context.Context, string, int) (PullRequestState, error) {
	return PullRequestState{State: "closed", Merged: true}, nil
}

func TestFallbackQueuePrimaryAssignmentStopsTheCycle(t *testing.T) {
	polls := &lanePoll{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/agents/worker/next-task" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		polls.record(r.URL.Query().Get("lane"))
		_ = json.NewEncoder(w).Encode(map[string]any{
			"type": "implement", "shouldRun": true,
			"issue": map[string]any{"id": "issue-1", "repoFullName": "acme/widgets", "number": 42},
		})
	}))
	defer server.Close()

	client, err := NewClientWithLanes(server.URL, "worker", "frontier", []string{"local"}, "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	items, err := client.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 {
		t.Fatalf("items = %#v", items)
	}
	if got := polls.seen(); !reflect.DeepEqual(got, []string{"frontier"}) {
		t.Fatalf("polled queues = %#v", got)
	}
}

func TestFallbackQueuePollsFallbackAfterPrimaryIdle(t *testing.T) {
	polls := &lanePoll{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/agents/worker/next-task" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		lane := r.URL.Query().Get("lane")
		polls.record(lane)
		if lane == "frontier" {
			_ = json.NewEncoder(w).Encode(map[string]any{"type": "idle", "shouldRun": false})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"type": "followup-pr", "shouldRun": true,
			"pullRequest": map[string]any{"repoFullName": "acme/widgets", "number": 77},
			"prFixItem":   map[string]any{"id": "item-1", "generation": 2, "handoutToken": "handout-1", "originalClaimant": "worker"},
		})
	}))
	defer server.Close()

	client, err := NewClientWithLanes(server.URL, "worker", "frontier", []string{"local"}, "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithOwnershipQueues(map[string][]string{"worker": {"local"}})
	client.WithPullRequestStateChecker(PullRequestStateCheckerFunc(openPullRequestState))
	items, err := client.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := polls.seen(); !reflect.DeepEqual(got, []string{"frontier", "local"}) {
		t.Fatalf("polled queues = %#v", got)
	}
	if len(items) != 1 {
		t.Fatalf("items = %#v", items)
	}
	descriptor, err := decodeWorkID(items[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if descriptor.QueueLane != "local" || descriptor.AgentName != "worker" {
		t.Fatalf("descriptor = %#v", descriptor)
	}
	var receipt dispatchContext
	if err := json.Unmarshal([]byte(items[0].Context), &receipt); err != nil {
		t.Fatal(err)
	}
	if receipt.QueueLane != "local" || receipt.AgentName != "worker" {
		t.Fatalf("receipt = %#v", receipt)
	}
	// The identity of the work never depends on the queue that served it.
	legacy := EncodeWorkID(Task{
		Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 77},
		PRFixItem: &PRFixItem{ID: "item-1", Generation: 2, HandoutToken: "handout-1", OriginalClaimant: "worker"},
	})
	if WorkIdentity(items[0].ID) != WorkIdentity(legacy) {
		t.Fatalf("identity = %q, want %q", WorkIdentity(items[0].ID), WorkIdentity(legacy))
	}
}

func TestFallbackQueueBothIdleYieldsNoWork(t *testing.T) {
	polls := &lanePoll{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		polls.record(r.URL.Query().Get("lane"))
		_ = json.NewEncoder(w).Encode(map[string]any{"type": "idle", "shouldRun": false})
	}))
	defer server.Close()

	client, err := NewClientWithLanes(server.URL, "worker", "frontier", []string{"local"}, "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	items, err := client.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if items != nil {
		t.Fatalf("items = %#v", items)
	}
	if got := polls.seen(); !reflect.DeepEqual(got, []string{"frontier", "local"}) {
		t.Fatalf("polled queues = %#v", got)
	}
}

func TestFallbackQueuePrimaryWorkReturnsAfterFallback(t *testing.T) {
	polls := &lanePoll{}
	var frontierPolls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lane := r.URL.Query().Get("lane")
		polls.record(lane)
		if lane == "frontier" {
			frontierPolls++
			if frontierPolls == 1 {
				_ = json.NewEncoder(w).Encode(map[string]any{"type": "idle", "shouldRun": false})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"type": "implement", "shouldRun": true,
				"issue": map[string]any{"id": "issue-2", "repoFullName": "acme/widgets", "number": 43},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"type": "implement", "shouldRun": true,
			"issue": map[string]any{"id": "issue-1", "repoFullName": "acme/widgets", "number": 42},
		})
	}))
	defer server.Close()

	client, err := NewClientWithLanes(server.URL, "worker", "frontier", []string{"local"}, "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	items, err := client.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 {
		t.Fatalf("items = %#v", items)
	}
	descriptor, err := decodeWorkID(items[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if descriptor.QueueLane != "local" {
		t.Fatalf("descriptor = %#v", descriptor)
	}
	items, err = client.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 {
		t.Fatalf("items = %#v", items)
	}
	descriptor, err = decodeWorkID(items[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if descriptor.QueueLane != "frontier" {
		t.Fatalf("descriptor = %#v", descriptor)
	}
	if got := polls.seen(); !reflect.DeepEqual(got, []string{"frontier", "local", "frontier"}) {
		t.Fatalf("polled queues = %#v", got)
	}
}

func TestFallbackQueuePrimaryFailuresStopTheCycle(t *testing.T) {
	cases := []struct {
		name    string
		handler http.HandlerFunc
	}{
		{
			name: "unauthorized",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = io.WriteString(w, `{"error":"unauthorized"}`)
			},
		},
		{
			name: "forbidden",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, `{"error":"forbidden"}`)
			},
		},
		{
			name: "malformed response",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, `{"type":`)
			},
		},
		{
			name: "idle marked runnable",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_ = json.NewEncoder(w).Encode(map[string]any{"type": "idle", "shouldRun": true})
			},
		},
		{
			name: "work type not runnable",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_ = json.NewEncoder(w).Encode(map[string]any{"type": "implement", "shouldRun": false})
			},
		},
		{
			name: "idle missing shouldRun",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, `{"type":"idle"}`)
			},
		},
		{
			name: "idle shouldRun null",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, `{"type":"idle","shouldRun":null}`)
			},
		},
		{
			name: "work offer missing shouldRun",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, `{"type":"implement"}`)
			},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			polls := &lanePoll{}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/agents/worker/next-task" {
					t.Fatalf("path = %q", r.URL.Path)
				}
				polls.record(r.URL.Query().Get("lane"))
				testCase.handler(w, r)
			}))
			defer server.Close()

			client, err := NewClientWithLanes(server.URL, "worker", "frontier", []string{"local"}, "token", time.Second)
			if err != nil {
				t.Fatal(err)
			}
			items, err := client.Discover(context.Background())
			if err == nil {
				t.Fatalf("items = %#v", items)
			}
			if got := polls.seen(); !reflect.DeepEqual(got, []string{"frontier"}) {
				t.Fatalf("polled queues = %#v", got)
			}
		})
	}
}

func TestMissingShouldRunCountsAmbiguousProtocolError(t *testing.T) {
	f := newDiagnosticsFixture(t, nil, func(_ *diagnosticsFixture, w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"type":"idle"}`)
	})
	if _, err := f.client.Discover(context.Background()); err == nil {
		t.Fatal("Discover succeeded for an idle answer without shouldRun")
	}
	if got := diagnosticsCounter(t, f, connector.SignalProtocolError, reasonAmbiguousTaskResponse); got != 1 {
		t.Fatalf("ambiguous-task-response diagnostics = %v, want 1", got)
	}
}

func TestFallbackQueuePrimaryTimeoutStopsTheCycle(t *testing.T) {
	polls := &lanePoll{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		polls.record(r.URL.Query().Get("lane"))
		time.Sleep(200 * time.Millisecond)
		_ = json.NewEncoder(w).Encode(map[string]any{"type": "idle", "shouldRun": false})
	}))
	defer server.Close()

	client, err := NewClientWithLanes(server.URL, "worker", "frontier", []string{"local"}, "token", 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Discover(context.Background()); err == nil {
		t.Fatal("expected a transport failure")
	}
	if got := polls.seen(); !reflect.DeepEqual(got, []string{"frontier"}) {
		t.Fatalf("polled queues = %#v", got)
	}
}

func TestFallbackQueueDeclineStopsTheWholeCycle(t *testing.T) {
	polls := &lanePoll{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/pr-fix-queue/mark" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		lane := r.URL.Query().Get("lane")
		polls.record(lane)
		switch lane {
		case "frontier":
			_ = json.NewEncoder(w).Encode(map[string]any{"type": "idle", "shouldRun": false})
		case "local":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"type": "followup-pr", "shouldRun": true,
				"pullRequest": map[string]any{"repoFullName": "acme/widgets", "number": 77},
				"prFixItem":   map[string]any{"id": "item-1", "generation": 2, "handoutToken": "handout-1", "originalClaimant": "worker"},
			})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"type": "implement", "shouldRun": true,
				"issue": map[string]any{"id": "issue-9", "repoFullName": "acme/widgets", "number": 99},
			})
		}
	}))
	defer server.Close()

	client, err := NewClientWithLanes(server.URL, "worker", "frontier", []string{"local", "remote"}, "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithOwnershipQueues(map[string][]string{"worker": {"frontier"}})
	client.WithPullRequestStateChecker(PullRequestStateCheckerFunc(openPullRequestState))
	items, err := client.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if items != nil {
		t.Fatalf("items = %#v", items)
	}
	if got := polls.seen(); !reflect.DeepEqual(got, []string{"frontier", "local"}) {
		t.Fatalf("polled queues = %#v", got)
	}
}

func TestFallbackQueueOwnershipRefusalStopsTheCycle(t *testing.T) {
	polls := &lanePoll{}
	var marks []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/pr-fix-queue/mark" {
			body, _ := io.ReadAll(r.Body)
			var mark map[string]any
			_ = json.Unmarshal(body, &mark)
			marks = append(marks, mark)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		lane := r.URL.Query().Get("lane")
		polls.record(lane)
		if lane == "frontier" {
			_ = json.NewEncoder(w).Encode(map[string]any{"type": "idle", "shouldRun": false})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"type": "followup-pr", "shouldRun": true,
			"pullRequest": map[string]any{"repoFullName": "acme/widgets", "number": 77},
			"prFixItem":   map[string]any{"id": "item-1", "generation": 2, "handoutToken": "handout-1", "originalClaimant": "worker"},
		})
	}))
	defer server.Close()

	client, err := NewClientWithLanes(server.URL, "worker", "frontier", []string{"local"}, "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithOwnershipQueues(map[string][]string{"worker": {"frontier"}})
	client.WithPullRequestStateChecker(PullRequestStateCheckerFunc(openPullRequestState))
	items, err := client.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if items != nil {
		t.Fatalf("items = %#v", items)
	}
	if got := polls.seen(); !reflect.DeepEqual(got, []string{"frontier", "local"}) {
		t.Fatalf("polled queues = %#v", got)
	}
	if len(marks) != 1 || marks[0]["status"] != "WAITING_EXTERNAL" {
		t.Fatalf("marks = %#v", marks)
	}
}

func TestFallbackQueueMergedPullRequestStopsTheCycle(t *testing.T) {
	polls := &lanePoll{}
	var marks []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/pr-fix-queue/mark" {
			body, _ := io.ReadAll(r.Body)
			var mark map[string]any
			_ = json.Unmarshal(body, &mark)
			marks = append(marks, mark)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		lane := r.URL.Query().Get("lane")
		polls.record(lane)
		if lane == "frontier" {
			_ = json.NewEncoder(w).Encode(map[string]any{"type": "idle", "shouldRun": false})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"type": "followup-pr", "shouldRun": true,
			"pullRequest": map[string]any{"repoFullName": "acme/widgets", "number": 77},
			"prFixItem":   map[string]any{"id": "item-1", "generation": 2, "handoutToken": "handout-1", "originalClaimant": "worker"},
		})
	}))
	defer server.Close()

	client, err := NewClientWithLanes(server.URL, "worker", "frontier", []string{"local"}, "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithOwnershipQueues(map[string][]string{"worker": {"local"}})
	client.WithPullRequestStateChecker(PullRequestStateCheckerFunc(mergedPullRequestState))
	items, err := client.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if items != nil {
		t.Fatalf("items = %#v", items)
	}
	if got := polls.seen(); !reflect.DeepEqual(got, []string{"frontier", "local"}) {
		t.Fatalf("polled queues = %#v", got)
	}
	if len(marks) != 1 || marks[0]["status"] != "STALE" {
		t.Fatalf("marks = %#v", marks)
	}
}

func TestFallbackQueueFallbackFailureStopsTheCycle(t *testing.T) {
	polls := &lanePoll{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lane := r.URL.Query().Get("lane")
		polls.record(lane)
		if lane == "frontier" {
			_ = json.NewEncoder(w).Encode(map[string]any{"type": "idle", "shouldRun": false})
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	client, err := NewClientWithLanes(server.URL, "worker", "frontier", []string{"local"}, "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Discover(context.Background()); err == nil {
		t.Fatal("expected the fallback failure to surface")
	}
	if got := polls.seen(); !reflect.DeepEqual(got, []string{"frontier", "local"}) {
		t.Fatalf("polled queues = %#v", got)
	}
}

func TestValidateFallbackQueueLanesRejectsInvalidConfiguration(t *testing.T) {
	cases := []struct {
		name      string
		primary   string
		fallbacks []string
	}{
		{name: "blank", primary: "frontier", fallbacks: []string{" "}},
		{name: "duplicate", primary: "frontier", fallbacks: []string{"local", "local"}},
		{name: "primary repetition", primary: "frontier", fallbacks: []string{"local", "frontier"}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if _, err := ValidateFallbackQueueLanes(testCase.primary, testCase.fallbacks); err == nil {
				t.Fatal("expected the invalid fallback configuration to be rejected")
			}
			if _, err := NewClientWithLanes("https://dispatch.example", "worker", testCase.primary, testCase.fallbacks, "token", time.Second); err == nil {
				t.Fatal("expected the invalid fallback configuration to be rejected")
			}
		})
	}
}

func TestValidateFallbackQueueLanesAcceptsEmptyConfiguration(t *testing.T) {
	lanes, err := ValidateFallbackQueueLanes("frontier", nil)
	if err != nil {
		t.Fatal(err)
	}
	if lanes != nil {
		t.Fatalf("lanes = %#v", lanes)
	}
	lanes, err = ValidateFallbackQueueLanes("frontier", []string{})
	if err != nil {
		t.Fatal(err)
	}
	if lanes != nil {
		t.Fatalf("lanes = %#v", lanes)
	}
}

func TestWithFallbackQueueLanesNormalizesAndRejectsInvalidConfiguration(t *testing.T) {
	client, err := NewClientWithLane("https://dispatch.example", "worker", "frontier", "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithFallbackQueueLanes(" local ", "remote")
	if got := client.configuredQueueLanes(); !reflect.DeepEqual(got, []string{"frontier", "local", "remote"}) {
		t.Fatalf("configured queues = %#v", got)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("expected the invalid fallback configuration to panic")
		}
	}()
	client.WithFallbackQueueLanes("frontier")
}

func TestFallbackQueueImplementIdentityIgnoresTheSourceQueue(t *testing.T) {
	primary := encodeWorkID(Task{Type: "implement", Issue: &Issue{ID: "issue-1", Repo: "acme/widgets", Number: 42}}, workSource{queueLane: "frontier", agentName: "worker"})
	fallback := encodeWorkID(Task{Type: "implement", Issue: &Issue{ID: "issue-1", Repo: "acme/widgets", Number: 42}}, workSource{queueLane: "local", agentName: "worker"})
	if primary == fallback {
		t.Fatal("the two offers must carry different work IDs")
	}
	if WorkIdentity(primary) != WorkIdentity(fallback) {
		t.Fatalf("identity = %q and %q", WorkIdentity(primary), WorkIdentity(fallback))
	}
	legacy := EncodeWorkID(Task{Type: "implement", Issue: &Issue{ID: "issue-1", Repo: "acme/widgets", Number: 42}})
	if WorkIdentity(primary) != WorkIdentity(legacy) {
		t.Fatalf("identity = %q, want %q", WorkIdentity(primary), WorkIdentity(legacy))
	}
	if WorkIdentity(legacy) != legacy {
		t.Fatalf("legacy identity = %q, want it unchanged", WorkIdentity(legacy))
	}
}

func TestSingleQueueConnectorKeepsItsBytesAndPollsOnlyThePrimaryLane(t *testing.T) {
	polls := &lanePoll{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		polls.record(r.URL.Query().Get("lane"))
		_ = json.NewEncoder(w).Encode(map[string]any{
			"type": "implement", "shouldRun": true,
			"issue": map[string]any{"id": "issue-1", "repoFullName": "acme/widgets", "number": 42},
		})
	}))
	defer server.Close()

	client, err := NewClientWithLane(server.URL, "worker", "frontier", "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	items, err := client.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 {
		t.Fatalf("items = %#v", items)
	}
	if got := polls.seen(); !reflect.DeepEqual(got, []string{"frontier"}) {
		t.Fatalf("polled queues = %#v", got)
	}
	want := EncodeWorkID(Task{Type: "implement", Issue: &Issue{ID: "issue-1", Repo: "acme/widgets", Number: 42}})
	if items[0].ID != want {
		t.Fatalf("work ID = %q, want %q", items[0].ID, want)
	}
	descriptor, err := decodeWorkID(items[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if descriptor.QueueLane != "" || descriptor.AgentName != "" {
		t.Fatalf("descriptor = %#v", descriptor)
	}
}

func TestFallbackQueueRestartPreservesTheActualQueueAndAgent(t *testing.T) {
	var mu sync.Mutex
	var paths []string
	var bodies []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		switch {
		case r.URL.Path == "/api/agents/worker/next-task":
			lane := r.URL.Query().Get("lane")
			if lane == "frontier" {
				_ = json.NewEncoder(w).Encode(map[string]any{"type": "idle", "shouldRun": false})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"type": "followup-pr", "shouldRun": true,
				"pullRequest": map[string]any{"repoFullName": "acme/widgets", "number": 77},
				"prFixItem":   map[string]any{"id": "item-1", "generation": 2, "handoutToken": "handout-1", "originalClaimant": "worker"},
			})
		case r.URL.Path == "/api/pr-fix-queue/ack":
			body, _ := io.ReadAll(r.Body)
			var payload map[string]any
			_ = json.Unmarshal(body, &payload)
			mu.Lock()
			bodies = append(bodies, payload)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		case strings.HasSuffix(r.URL.Path, "/tasks/report"):
			body, _ := io.ReadAll(r.Body)
			var payload map[string]any
			_ = json.Unmarshal(body, &payload)
			mu.Lock()
			bodies = append(bodies, payload)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer server.Close()

	newClient := func(fallbacks []string) *HTTPClient {
		client, err := NewClientWithLanes(server.URL, "worker", "frontier", fallbacks, "token", time.Second)
		if err != nil {
			t.Fatal(err)
		}
		client.WithOwnershipQueues(map[string][]string{"worker": {"local"}})
		client.WithPullRequestStateChecker(PullRequestStateCheckerFunc(openPullRequestState))
		return client
	}

	first := newClient([]string{"local"})
	items, err := first.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 {
		t.Fatalf("items = %#v", items)
	}

	// A restarted connector with the same configuration claims, acknowledges,
	// revalidates, and settles the attempt it discovered.
	second := newClient([]string{"local"})
	receipt, err := second.ClaimWithReceipt(context.Background(), items[0].ID, items[0].Context, nil)
	if err != nil {
		t.Fatal(err)
	}
	var claim dispatchContext
	if err := json.Unmarshal([]byte(receipt), &claim); err != nil {
		t.Fatal(err)
	}
	if claim.QueueLane != "local" || claim.AgentName != "worker" {
		t.Fatalf("claim receipt = %#v", claim)
	}
	if err := second.AckHandout(context.Background(), source.WorkItem{ID: items[0].ID}); err != nil {
		t.Fatal(err)
	}
	if err := second.PreLaunch(context.Background(), items[0].ID); err != nil {
		t.Fatal(err)
	}
	if err := second.Report(context.Background(), items[0].ID, source.Lifecycle{Result: source.ResultReady}); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	var acked bool
	for _, body := range bodies {
		if body["agentName"] == "worker" {
			acked = true
		}
	}
	if !acked {
		t.Fatalf("no agent-addressed request carried the agent name: %#v", bodies)
	}
}

func TestFallbackQueueNarrowedConnectorRefusesTheOldDescriptor(t *testing.T) {
	var mu sync.Mutex
	var marks []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/agents/worker/next-task":
			lane := r.URL.Query().Get("lane")
			if lane == "frontier" {
				_ = json.NewEncoder(w).Encode(map[string]any{"type": "idle", "shouldRun": false})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"type": "followup-pr", "shouldRun": true,
				"pullRequest": map[string]any{"repoFullName": "acme/widgets", "number": 77},
				"prFixItem":   map[string]any{"id": "item-1", "generation": 2, "handoutToken": "handout-1", "originalClaimant": "worker"},
			})
		case r.URL.Path == "/api/pr-fix-queue/mark":
			body, _ := io.ReadAll(r.Body)
			var mark map[string]any
			_ = json.Unmarshal(body, &mark)
			mu.Lock()
			marks = append(marks, mark)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer server.Close()

	wide, err := NewClientWithLanes(server.URL, "worker", "frontier", []string{"local"}, "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	wide.WithOwnershipQueues(map[string][]string{"worker": {"local"}})
	wide.WithPullRequestStateChecker(PullRequestStateCheckerFunc(openPullRequestState))
	items, err := wide.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 {
		t.Fatalf("items = %#v", items)
	}

	narrow, err := NewClientWithLanes(server.URL, "worker", "frontier", nil, "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	narrow.WithOwnershipQueues(map[string][]string{"worker": {"local"}})
	narrow.WithPullRequestStateChecker(PullRequestStateCheckerFunc(openPullRequestState))
	if _, err := narrow.ClaimWithReceipt(context.Background(), items[0].ID, items[0].Context, nil); err == nil {
		t.Fatal("expected the narrowed connector to refuse the fallback descriptor")
	}
	ackErr := narrow.AckHandout(context.Background(), source.WorkItem{ID: items[0].ID})
	if !errors.Is(ackErr, ErrOwnershipDeclined) {
		t.Fatalf("ack error = %v", ackErr)
	}
	if strings.Contains(ackErr.Error(), "handout-1") {
		t.Fatalf("ack error = %v, want no handout token", ackErr)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(marks) != 1 || marks[0]["status"] != "WAITING_EXTERNAL" {
		t.Fatalf("marks = %#v", marks)
	}
}
