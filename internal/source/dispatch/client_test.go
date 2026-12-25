package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/misospace/courier/internal/source"
)

func TestHTTPClientDiscoverForCapacityUsesCapacityParameter(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("capacity") != "pool-a" || r.URL.Query().Has("capacity_id") {
			t.Fatalf("query = %s", r.URL.RawQuery)
		}
		_ = json.NewEncoder(w).Encode(Task{Type: "idle"})
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.DiscoverForCapacity(context.Background(), "pool-a", nil); err != nil {
		t.Fatal(err)
	}
}

func TestHTTPClientDiscoverMapsTasksAndQueueLane(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/prefix/api/agents/worker/next-task" || r.URL.Query().Get("lane") != "normal" {
			t.Fatalf("request = %s?%s", r.URL.Path, r.URL.RawQuery)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer secret-token" {
			t.Fatalf("Authorization = %q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(Task{
			Type:      "implement",
			ShouldRun: true,
			Issue:     &Issue{Repo: "acme/widgets", Number: 42},
		})
	}))
	defer server.Close()

	client, err := newTestDispatchClient(server.URL+"/prefix/", "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	items, err := client.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 || items[0].Mode != "resolve-issue" || items[0].Repo != "acme/widgets" || items[0].Ref != 42 {
		t.Fatalf("items = %#v", items)
	}
	if items[0].ID == "" {
		t.Fatal("item has an empty opaque ID")
	}
}

func TestHTTPClientDiscoverExcludingEncodesCanonicalUniqueQueueKeys(t *testing.T) {
	var gets int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gets++
		if r.URL.Path != "/prefix/api/agents/worker/next-task" || r.URL.Query().Get("lane") != "cloud" || !reflect.DeepEqual(r.URL.Query()["exclude_pr_fix_version"], []string{"1"}) {
			t.Fatalf("request = %s?%s", r.URL.Path, r.URL.RawQuery)
		}
		if r.Header.Get("Authorization") != "Bearer token" {
			t.Fatalf("Authorization = %q", r.Header.Get("Authorization"))
		}
		values := r.URL.Query()["exclude_pr_fix"]
		if !reflect.DeepEqual(values, []string{"acme/widgets#42@3"}) {
			t.Fatalf("exclude_pr_fix = %#v", values)
		}
		if r.URL.Query().Has("exclude_pr_fix_ack") {
			t.Fatal("unexpected query key")
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"type": "idle", "shouldRun": false, "prFixExclusions": map[string]any{"version": 1, "skipped": []any{}}})
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL+"/prefix/", "worker", "cloud", "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithPRFixExclusions(true)
	id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "Acme/Widgets", Number: 42}, PRFixItem: &PRFixItem{ID: "item", Generation: 3}})
	if _, err := client.DiscoverExcluding(context.Background(), []source.WorkItem{{ID: id}, {ID: id}}); err != nil {
		t.Fatal(err)
	}
	if gets != 1 {
		t.Fatalf("GET count = %d, want 1", gets)
	}
}

func TestHTTPClientDiscoverExcludingBoundsFilteredUniqueKeys(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("lane") != "cloud" || r.URL.Query().Has("exclude_pr_fix_version") {
			t.Fatalf("unexpected query %s", r.URL.RawQuery)
		}
		_ = json.NewEncoder(w).Encode(Task{Type: "idle"})
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "cloud", "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithPRFixExclusions(true)
	legacy := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 7}})
	if _, err := client.DiscoverExcluding(context.Background(), []source.WorkItem{{ID: legacy}}); err != nil {
		t.Fatal(err)
	}
}

func TestHTTPClientDiscoverExcludingTruncatesToContractMaximum(t *testing.T) {
	const total = 40
	want := make([]string, 0, maxPRFixExclusions)
	items := make([]source.WorkItem, 0, total)
	for i := 1; i <= total; i++ {
		value := fmt.Sprintf("acme/widgets#%d@1", i)
		if len(want) < maxPRFixExclusions {
			want = append(want, value)
		}
		items = append(items, source.WorkItem{ID: EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: i}, PRFixItem: &PRFixItem{ID: "q", Generation: 1}})})
	}
	var gets int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gets++
		if !reflect.DeepEqual(r.URL.Query()["exclude_pr_fix"], want) {
			t.Fatalf("exclude_pr_fix = %#v, want the first %d entries in order", r.URL.Query()["exclude_pr_fix"], maxPRFixExclusions)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"type": "idle", "shouldRun": false, "prFixExclusions": map[string]any{"version": 1, "skipped": []any{}}})
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "cloud", "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithPRFixExclusions(true)
	if _, err := client.DiscoverExcluding(context.Background(), items); err != nil {
		t.Fatal(err)
	}
	if gets != 1 {
		t.Fatalf("GET count = %d, want 1", gets)
	}
}

func TestHTTPClientDiscoverExcludingKeepsExactContractMaximum(t *testing.T) {
	items := make([]source.WorkItem, 0, maxPRFixExclusions)
	for i := 1; i <= maxPRFixExclusions; i++ {
		items = append(items, source.WorkItem{ID: EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: i}, PRFixItem: &PRFixItem{ID: "q", Generation: 1}})})
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := len(r.URL.Query()["exclude_pr_fix"]); got != maxPRFixExclusions {
			t.Fatalf("exclude_pr_fix count = %d, want %d", got, maxPRFixExclusions)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"type": "idle", "shouldRun": false, "prFixExclusions": map[string]any{"version": 1, "skipped": []any{}}})
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "cloud", "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithPRFixExclusions(true)
	if _, err := client.DiscoverExcluding(context.Background(), items); err != nil {
		t.Fatal(err)
	}
}

func TestHTTPClientDiscoverExcludingDefaultsToOrdinaryDiscover(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("exclude_pr_fix") || r.URL.Query().Has("exclude_pr_fix_version") {
			t.Fatalf("default client sent exclusions: %s", r.URL.RawQuery)
		}
		_ = json.NewEncoder(w).Encode(Task{Type: "idle"})
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "cloud", "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42}, PRFixItem: &PRFixItem{ID: "q", Generation: 1}})
	if _, err := client.DiscoverExcluding(context.Background(), []source.WorkItem{{ID: id}}); err != nil {
		t.Fatal(err)
	}
}

func TestHTTPClientDiscoverExcludingOlderServerIgnoresParams(t *testing.T) {
	for _, task := range []Task{
		{Type: "implement", ShouldRun: true, Issue: &Issue{Repo: "acme/widgets", Number: 5}},
		{Type: "idle"},
	} {
		t.Run(task.Type, func(t *testing.T) {
			gets := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gets++
				if !r.URL.Query().Has("exclude_pr_fix") {
					t.Errorf("missing exclusion query")
				}
				_ = json.NewEncoder(w).Encode(task)
			}))
			defer server.Close()
			client, err := newTestDispatchClient(server.URL, "worker", "cloud", "token", time.Second)
			if err != nil {
				t.Fatal(err)
			}
			client.WithPRFixExclusions(true)
			id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42}, PRFixItem: &PRFixItem{ID: "q", Generation: 1}})
			items, err := client.DiscoverExcluding(context.Background(), []source.WorkItem{{ID: id}})
			if err == nil || items != nil || gets != 1 {
				t.Fatalf("items=%#v err=%v GETs=%d", items, err, gets)
			}
		})
	}
}

func TestHTTPClientDiscoverExcludingRejectsInvalidAcknowledgments(t *testing.T) {
	for _, ack := range []string{`<missing>`, `null`, `{}`, `{"version":null}`, `{"version":"1"}`, `{"version":2}`} {
		t.Run(ack, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				payload := `{"type":"idle","shouldRun":false}`
				if ack != `<missing>` {
					payload = `{"type":"idle","shouldRun":false,"prFixExclusions":` + ack + `}`
				}
				_, _ = io.WriteString(w, payload)
			}))
			defer server.Close()
			client, err := NewClient(server.URL, "worker", "token", time.Second)
			if err != nil {
				t.Fatal(err)
			}
			client.WithPRFixExclusions(true)
			id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42}, PRFixItem: &PRFixItem{ID: "q", Generation: 1}})
			items, err := client.DiscoverExcluding(context.Background(), []source.WorkItem{{ID: id}})
			if err == nil || items != nil {
				t.Fatalf("items=%#v err=%v", items, err)
			}
		})
	}
}

func TestHTTPClientDiscoverExcludingAllowsNewerGeneration(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !reflect.DeepEqual(r.URL.Query()["exclude_pr_fix"], []string{"acme/widgets#42@3"}) {
			t.Errorf("unexpected exclusions: %s", r.URL.RawQuery)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"type": "followup-pr", "shouldRun": true,
			"pullRequest":     PullRequest{Repo: "acme/widgets", Number: 42},
			"prFixItem":       PRFixItem{ID: "item", Generation: 4, OriginalClaimant: "worker"},
			"prFixExclusions": map[string]any{"version": 1},
		})
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "worker", "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithPRFixExclusions(true)
	client.WithOwnershipBindings(map[string]string{"worker": ""})
	client.WithPullRequestStateChecker(PullRequestStateCheckerFunc(func(context.Context, string, int) (PullRequestState, error) {
		return PullRequestState{State: "open"}, nil
	}))
	oldID := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42}, PRFixItem: &PRFixItem{ID: "item", Generation: 3}})
	items, err := client.DiscoverExcluding(context.Background(), []source.WorkItem{{ID: oldID}})
	if err != nil || len(items) != 1 {
		t.Fatalf("items=%#v err=%v", items, err)
	}
	descriptor, err := decodeWorkID(items[0].ID)
	if err != nil || descriptor.Generation != 4 || WorkIdentity(items[0].ID) == WorkIdentity(oldID) {
		t.Fatalf("new generation lost: descriptor=%#v err=%v", descriptor, err)
	}
}

func TestHTTPClientDiscoverMapsFollowupPR(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(Task{
			Type:        "followup-pr",
			ShouldRun:   true,
			Issue:       &Issue{ID: "issue-id", Repo: "acme/widgets", Number: 41},
			PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42, URL: "https://github.com/acme/widgets/pull/42"},
			PRFixItem:   &PRFixItem{ID: "queue-item", Generation: 1, OriginalClaimant: "worker"},
		})
	}))
	defer server.Close()

	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithOwnershipBindings(map[string]string{"worker": "normal"})
	client.WithPullRequestStateChecker(PullRequestStateCheckerFunc(func(context.Context, string, int) (PullRequestState, error) {
		return PullRequestState{State: "open"}, nil
	}))
	items, err := client.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 || items[0].Mode != "fix-pr" || items[0].Ref != 42 {
		t.Fatalf("items = %#v", items)
	}
	descriptor, err := decodeWorkID(items[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if descriptor.IssueID != "" || descriptor.IssueNumber != 41 || descriptor.Number != 42 || descriptor.PRFixID != "queue-item" || descriptor.Generation != 1 {
		t.Fatalf("descriptor = %#v", descriptor)
	}
}

func TestHTTPClientPRFixGenerationChangesWorkID(t *testing.T) {
	base := Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42}, PRFixItem: &PRFixItem{ID: "queue-item", Generation: 1, OriginalClaimant: "worker"}}
	if got, want := EncodeWorkID(base), EncodeWorkID(base); got != want {
		t.Fatalf("same PR-fix item IDs differ: %q != %q", got, want)
	}
	changed := base
	changed.PRFixItem = &PRFixItem{ID: "queue-item", Generation: 2}
	if got, want := EncodeWorkID(base), EncodeWorkID(changed); got == want {
		t.Fatalf("generation change did not change work ID: %q", got)
	}
}

func TestHTTPClientLinkedFollowupFallbackIDIgnoresIssueIdentity(t *testing.T) {
	base := Task{
		Type:        "followup-pr",
		Issue:       &Issue{ID: "issue-id-1", Repo: "acme/widgets", Number: 41},
		PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42},
	}
	changedIssue := base
	changedIssue.Issue = &Issue{ID: "issue-id-2", Repo: "acme/widgets", Number: 41}
	if got, want := EncodeWorkID(base), EncodeWorkID(changedIssue); got != want {
		t.Fatalf("linked followup fallback IDs differ: %q != %q", got, want)
	}
	descriptor, err := decodeWorkID(EncodeWorkID(base))
	if err != nil {
		t.Fatal(err)
	}
	if descriptor.IssueID != "" || descriptor.PRFixID != "" || descriptor.Generation != 0 {
		t.Fatalf("fallback descriptor carries mutation identity: %#v", descriptor)
	}
}

func TestHTTPClientPreLaunchAllowsOpenFollowup(t *testing.T) {
	var staleMarked bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/pr-fix-queue/mark" {
			staleMarked = true
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithPullRequestStateChecker(PullRequestStateCheckerFunc(func(context.Context, string, int) (PullRequestState, error) {
		return PullRequestState{State: "open"}, nil
	}))
	id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42}, PRFixItem: &PRFixItem{ID: "queue-item", Generation: 1, OriginalClaimant: "worker"}})
	if err := client.PreLaunch(context.Background(), id); err != nil {
		t.Fatalf("PreLaunch() error = %v", err)
	}
	if staleMarked {
		t.Fatal("PreLaunch() marked open followup stale")
	}
}

func TestHTTPClientPreLaunchRejectsClosedFollowup(t *testing.T) {
	var request map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/pr-fix-queue/mark" {
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithPullRequestStateChecker(PullRequestStateCheckerFunc(func(context.Context, string, int) (PullRequestState, error) {
		return PullRequestState{State: "closed"}, nil
	}))
	id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42}, PRFixItem: &PRFixItem{ID: "queue-item", Generation: 1, OriginalClaimant: "worker"}})
	if err := client.PreLaunch(context.Background(), id); !errors.Is(err, source.ErrStaleWork) {
		t.Fatalf("PreLaunch() error = %v, want ErrStaleWork", err)
	}
	if request["repo"] != "acme/widgets" || request["pr"] != float64(42) || request["status"] != "STALE" || request["generation"] != float64(1) {
		t.Fatalf("stale request = %#v", request)
	}
}

func TestHTTPClientPreLaunchRejectsMergedFollowup(t *testing.T) {
	var request map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/pr-fix-queue/mark" {
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithPullRequestStateChecker(PullRequestStateCheckerFunc(func(context.Context, string, int) (PullRequestState, error) {
		return PullRequestState{State: "closed", Merged: true}, nil
	}))
	id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42}, PRFixItem: &PRFixItem{ID: "queue-item", Generation: 1, OriginalClaimant: "worker"}})
	if err := client.PreLaunch(context.Background(), id); !errors.Is(err, source.ErrStaleWork) {
		t.Fatalf("PreLaunch() error = %v, want ErrStaleWork", err)
	}
	if request["repo"] != "acme/widgets" || request["pr"] != float64(42) || request["status"] != "STALE" || request["note"] != "upstream pull request is merged" || request["generation"] != float64(1) {
		t.Fatalf("stale request = %#v", request)
	}
}

func TestHTTPClientDiscoverMarksClosedUnmergedFollowupStale(t *testing.T) {
	var request map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/agents/worker/next-task":
			_ = json.NewEncoder(w).Encode(Task{Type: "followup-pr", ShouldRun: true, PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42}, PRFixItem: &PRFixItem{ID: "queue-item", Generation: 1, OriginalClaimant: "worker"}})
		case "/api/pr-fix-queue/mark":
			body, _ := io.ReadAll(r.Body)
			if err := json.Unmarshal(body, &request); err != nil {
				t.Fatal(err)
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
	}))
	defer server.Close()

	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithOwnershipBindings(map[string]string{"worker": "normal"})
	client.WithPullRequestStateChecker(PullRequestStateCheckerFunc(func(context.Context, string, int) (PullRequestState, error) {
		return PullRequestState{State: "closed"}, nil
	}))
	items, err := client.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 0 || request["note"] != "upstream pull request is closed without merge" {
		t.Fatalf("items/request = %#v/%#v", items, request)
	}
}

func TestHTTPClientDiscoverMarksMergedFollowupStale(t *testing.T) {
	var request map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/agents/worker/next-task":
			_ = json.NewEncoder(w).Encode(Task{Type: "followup-pr", ShouldRun: true, PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42}, PRFixItem: &PRFixItem{ID: "queue-item", Generation: 1, OriginalClaimant: "worker"}})
		case "/api/pr-fix-queue/mark":
			body, _ := io.ReadAll(r.Body)
			if err := json.Unmarshal(body, &request); err != nil {
				t.Fatal(err)
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
	}))
	defer server.Close()

	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithOwnershipBindings(map[string]string{"worker": "normal"})
	client.WithPullRequestStateChecker(PullRequestStateCheckerFunc(func(context.Context, string, int) (PullRequestState, error) {
		return PullRequestState{State: "closed", Merged: true}, nil
	}))
	items, err := client.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 0 {
		t.Fatalf("items = %#v, want no work", items)
	}
	if request["repo"] != "acme/widgets" || request["pr"] != float64(42) || request["status"] != "STALE" || request["generation"] != float64(1) {
		t.Fatalf("stale request = %#v", request)
	}
}

func TestHTTPClientPreLaunchStaleGenerationMismatchMapsToSuperseded(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/pr-fix-queue/mark" {
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"error":"PR fix queue item generation mismatch: expected generation 1 did not match the item's current generation"}`))
	}))
	defer server.Close()

	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithPullRequestStateChecker(PullRequestStateCheckerFunc(func(context.Context, string, int) (PullRequestState, error) {
		return PullRequestState{State: "closed"}, nil
	}))
	id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42}, PRFixItem: &PRFixItem{ID: "queue-item", Generation: 1, OriginalClaimant: "worker"}})
	if err := client.PreLaunch(context.Background(), id); !errors.Is(err, source.ErrSuperseded) {
		t.Fatalf("PreLaunch() error = %v, want ErrSuperseded", err)
	}
}

func TestHTTPClientDiscoverStaleGenerationMismatchMapsToSuperseded(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/agents/worker/next-task":
			_ = json.NewEncoder(w).Encode(Task{Type: "followup-pr", ShouldRun: true, PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42}, PRFixItem: &PRFixItem{ID: "queue-item", Generation: 1, OriginalClaimant: "worker"}})
		case "/api/pr-fix-queue/mark":
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"error":"PR fix queue item generation mismatch: expected generation 1 did not match the item's current generation"}`))
		default:
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
	}))
	defer server.Close()

	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithOwnershipBindings(map[string]string{"worker": "normal"})
	client.WithPullRequestStateChecker(PullRequestStateCheckerFunc(func(context.Context, string, int) (PullRequestState, error) {
		return PullRequestState{State: "closed", Merged: true}, nil
	}))
	items, err := client.Discover(context.Background())
	if !errors.Is(err, source.ErrSuperseded) {
		t.Fatalf("Discover() error = %v, want ErrSuperseded", err)
	}
	if len(items) != 0 {
		t.Fatalf("items = %#v, want no work", items)
	}
}

func TestHTTPClientDiscoverRejectsFollowupWithoutStateChecker(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(Task{Type: "followup-pr", ShouldRun: true, PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42}, PRFixItem: &PRFixItem{ID: "queue-item", Generation: 1, OriginalClaimant: "worker"}})
	}))
	defer server.Close()

	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithOwnershipBindings(map[string]string{"worker": "normal"})
	if _, err := client.Discover(context.Background()); !errors.Is(err, ErrPRStateCheckerNeeded) {
		t.Fatalf("Discover() error = %v, want ErrPRStateCheckerNeeded", err)
	}
}

func TestHTTPClientIdleReturnsNoWork(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(Task{Type: "idle", ShouldRun: false})
	}))
	defer server.Close()

	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	items, err := client.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if items != nil {
		t.Fatalf("items = %#v, want nil", items)
	}
}

func TestHTTPClientClaimResolvesImplementIssueIDFromState(t *testing.T) {
	var request map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/issues/state" {
			if r.URL.Query().Get("repo") != "acme/widgets" || r.URL.Query().Get("number") != "42" {
				t.Fatalf("state query = %s", r.URL.RawQuery)
			}
			_ = json.NewEncoder(w).Encode(issueState{IssueID: "opaque-issue"})
			return
		}
		if r.URL.Path != "/api/issues/claim" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"claimToken": "claim-receipt"})
	}))
	defer server.Close()

	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{ID: "stale-client-id", Repo: "acme/widgets", Number: 42}})
	receipt, err := client.ClaimWithReceipt(context.Background(), id, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(receipt, "claim-receipt") {
		t.Fatalf("receipt = %q, want claim token", receipt)
	}
	if request["issueId"] != "opaque-issue" || request["repoFullName"] != "acme/widgets" || request["issueNumber"] != float64(42) || request["agentName"] != "worker" {
		t.Fatalf("request = %#v", request)
	}
}

func TestHTTPClientImplementNeedsHumanUsesBlockedStatus(t *testing.T) {
	var request map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/issues/state" {
			_ = json.NewEncoder(w).Encode(issueState{IssueID: "opaque-issue"})
			return
		}
		if r.URL.Path != "/api/issues/status" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{Repo: "acme/widgets", Number: 42}})
	if err := client.SetStatus(context.Background(), id, "needs-human"); err != nil {
		t.Fatal(err)
	}
	if request["status"] != "blocked" || request["blockedReason"] == nil {
		t.Fatalf("request = %#v", request)
	}
}

func TestHTTPClientLinkedFollowupLifecycleDoesNotCallIssueEndpoints(t *testing.T) {
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		if strings.HasPrefix(r.URL.Path, "/api/issues/") {
			t.Fatalf("linked followup called issue endpoint %q", r.URL.Path)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{
		Type:        "followup-pr",
		Issue:       &Issue{ID: "opaque-issue", Repo: "acme/widgets", Number: 41},
		PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42, URL: "https://github.com/acme/widgets/pull/42"},
	})
	ctx := context.Background()
	// A linked follow-up carries no queue identity, so it carries no ownership
	// evidence either: the configured-ownership gate refuses the claim without
	// accepting the work and without any release call.
	if err := client.Claim(ctx, id); !errors.Is(err, ErrOwnershipDeclined) {
		t.Fatalf("Claim() error = %v, want the ownership decline", err)
	}
	if err := client.Release(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := client.SetStatus(ctx, id, "needs-human"); err != nil {
		t.Fatal(err)
	}
	if err := client.Resolve(ctx, id); err != nil {
		t.Fatal(err)
	}
	if len(paths) != 0 {
		t.Fatalf("linked followup made unexpected requests: %#v", paths)
	}
}

func TestHTTPClientReportMapsObservedPR(t *testing.T) {
	var request map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/prefix/api/agents/worker/tasks/report" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL+"/prefix/", "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{Repo: "acme/widgets", Number: 42}})
	if err := client.Report(context.Background(), id, source.Lifecycle{State: source.StateInReview, Result: source.ResultReady, PR: "https://github.com/acme/widgets/pull/77"}); err != nil {
		t.Fatal(err)
	}
	if request["taskType"] != "implement" || request["outcome"] != "pr_opened" || request["repoFullName"] != "acme/widgets" || request["issueNumber"] != float64(42) || request["pullRequestNumber"] != float64(77) || request["pullRequestUrl"] != "https://github.com/acme/widgets/pull/77" {
		t.Fatalf("request = %#v", request)
	}
}

// TestHTTPClientReportBlockedExternalIsWaitingExternal pins issue #267: a
// recoverable dependency block must not be reported as a regular Dispatch
// failure (which would advance the PR-fix generation and burn fixAttempts on
// a prerequisite Courier cannot satisfy). Instead it sends a dedicated
// "waiting-external" outcome, and a queue-backed follow-up is also marked
// "WAITING_EXTERNAL" so the issued generation stays current without surfacing
// a human block. An implement task has no PR-fix item, so it sends only the
// task report. See DESIGN.md §267 for the cross-repo contract.
func TestHTTPClientReportBlockedExternalIsWaitingExternal(t *testing.T) {
	t.Run("followup-pr", func(t *testing.T) {
		var reports, marks []map[string]any
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			var request map[string]any
			if err := json.Unmarshal(body, &request); err != nil {
				t.Fatal(err)
			}
			switch r.URL.Path {
			case "/api/agents/worker/tasks/report":
				reports = append(reports, request)
			case "/api/pr-fix-queue/mark":
				marks = append(marks, request)
			default:
				t.Errorf("unexpected path %q", r.URL.Path)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		}))
		defer server.Close()
		client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
		if err != nil {
			t.Fatal(err)
		}
		id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42}, PRFixItem: &PRFixItem{ID: "item-1", Generation: 3, HandoutToken: "fence-token"}})
		if err := client.Report(context.Background(), id, source.Lifecycle{State: source.StateInProgress, Result: source.ResultBlockedExternal, Error: "missing prerequisite: secrets/prod"}); err != nil {
			t.Fatal(err)
		}
		if len(reports) != 1 {
			t.Fatalf("reports = %#v, want exactly one task report (not a failed report)", reports)
		}
		report := reports[0]
		if report["outcome"] != "waiting-external" {
			t.Fatalf("report outcome = %v, want waiting-external so Dispatch's failed-attempt accounting does not fire", report["outcome"])
		}
		if report["error"] != "missing prerequisite: secrets/prod" {
			t.Fatalf("report error = %v, want the missing prerequisite reason", report["error"])
		}
		if report["taskType"] != "followup-pr" {
			t.Fatalf("report taskType = %v, want followup-pr", report["taskType"])
		}
		if got := report["prFixItem"]; got == nil {
			t.Fatalf("report must echo the prFixItem so Dispatch settles the issued attempt, got %#v", got)
		}
		if item := report["prFixItem"].(map[string]any); item["handoutToken"] != "fence-token" {
			t.Fatalf("prFixItem handoutToken = %#v, want the issued token echoed on every outcome so Dispatch fences the hand-out release to the exact issuance", item["handoutToken"])
		}
		// #786: the waiting-external report settles the issued attempt, so it
		// must carry the structured cooldown-recheck contract — a report
		// without a valid dependency parks the item fail-closed on modern
		// Dispatch (#1250).
		if report["externalWait"] == nil {
			t.Fatalf("report externalWait = nil, want the structured cooldown-recheck contract")
		}
		wantCooldownExternalWait(t, report["externalWait"], workDescriptor{Type: "followup-pr", PRFixID: "item-1", Generation: 3}, "missing prerequisite: secrets/prod")
		if len(marks) != 1 {
			t.Fatalf("marks = %#v, want exactly one WAITING_EXTERNAL queue mark", marks)
		}
		mark := marks[0]
		if mark["status"] != "WAITING_EXTERNAL" {
			t.Fatalf("mark status = %v, want WAITING_EXTERNAL (never BLOCKED for a human)", mark["status"])
		}
		if mark["repo"] != "acme/widgets" || mark["pr"] != float64(42) {
			t.Fatalf("mark target = %#v, want repo acme/widgets pr 42", mark)
		}
		if mark["generation"] != float64(3) {
			t.Fatalf("mark generation = %v, want 3 (must not advance)", mark["generation"])
		}
		if mark["note"] != "missing prerequisite: secrets/prod" {
			t.Fatalf("mark note = %v, want the missing prerequisite reason", mark["note"])
		}
		// The mark presents the same structured contract as the report: one
		// wait identity (ref names the attempt receipt), so a repeated
		// same-generation mark is Dispatch's #1231 idempotent replay, never a
		// new wait or a deadline reset (#786).
		if mark["externalWait"] == nil {
			t.Fatalf("mark externalWait = nil, want the structured cooldown-recheck contract")
		}
		wantCooldownExternalWait(t, mark["externalWait"], workDescriptor{Type: "followup-pr", PRFixID: "item-1", Generation: 3}, "missing prerequisite: secrets/prod")
	})

	t.Run("implement", func(t *testing.T) {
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
		id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{Repo: "acme/widgets", Number: 42}})
		if err := client.Report(context.Background(), id, source.Lifecycle{State: source.StateInProgress, Result: source.ResultBlockedExternal, Error: "missing prerequisite: secrets/prod"}); err != nil {
			t.Fatal(err)
		}
		if len(reports) != 1 {
			t.Fatalf("reports = %#v, want exactly one task report", reports)
		}
		if reports[0]["outcome"] != "waiting-external" {
			t.Fatalf("report outcome = %v, want waiting-external", reports[0]["outcome"])
		}
		if reports[0]["error"] != "missing prerequisite: secrets/prod" {
			t.Fatalf("report error = %v, want the missing prerequisite reason", reports[0]["error"])
		}
		if len(paths) != 1 || paths[0] != "/api/agents/worker/tasks/report" {
			t.Fatalf("paths = %#v, want only the task report (no queue mark for an implement task)", paths)
		}
		// A report with no queue receipt never settles the queue (Dispatch's
		// resolver requires the attempt token), so the structured contract is
		// queue-scoped: pinned absent here so the scoping stays deliberate.
		if _, present := reports[0]["externalWait"]; present {
			t.Fatalf("implement waiting-external report carries externalWait; the contract is scoped to queue-backed attempts")
		}
	})
}

// TestHTTPClientReportWaitingExternalNoBlockedMark guards the failure mode
// issue #267 review flagged: the queue mark must use a recoverable, generation-
// fenced WAITING_EXTERNAL status and never reach for the BLOCKED human park
// that ResultBlocked would issue. A regression here would silently convert a
// recoverable external wait into a human block at the cap.
func TestHTTPClientReportWaitingExternalNoBlockedMark(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/pr-fix-queue/mark" {
			body, _ := io.ReadAll(r.Body)
			var request map[string]any
			if err := json.Unmarshal(body, &request); err != nil {
				t.Fatal(err)
			}
			if request["status"] == "BLOCKED" {
				t.Errorf("waiting-external mark must not be BLOCKED: %#v", request)
			}
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42}, PRFixItem: &PRFixItem{ID: "item-1", Generation: 7}})
	if err := client.Report(context.Background(), id, source.Lifecycle{State: source.StateInProgress, Result: source.ResultBlockedExternal, Error: "missing prerequisite: secrets/prod"}); err != nil {
		t.Fatal(err)
	}
}

// A bare no-change assertion cannot authorize already-addressed settlement.

func TestHTTPClientReportNoChangeSettlesWithoutAnAttempt(t *testing.T) {
	var reports []map[string]any
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		body, _ := io.ReadAll(r.Body)
		var request map[string]any
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		if r.URL.Path == "/api/agents/worker/tasks/report" {
			reports = append(reports, request)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42}, PRFixItem: &PRFixItem{ID: "item-1", Generation: 5}})
	if err := client.Report(context.Background(), id, source.Lifecycle{State: source.StateInReview, Result: source.ResultNoChange, PR: "https://github.com/acme/widgets/pull/77"}); !errors.Is(err, source.ErrUnsupportedOutcome) {
		t.Fatalf("Report error = %v, want unsupported outcome", err)
	}
	if len(paths) != 0 || len(reports) != 0 {
		t.Fatalf("unverified no-change had wire effects: %v %v", paths, reports)
	}
}

// The evidence-verified no-change settlement (#1025) posts the dedicated
// already_addressed outcome with the bounded evidence and the attempt fence;
// the report itself settles the queue item, so no queue mark rides along.
func TestHTTPClientReportAlreadyAddressedWire(t *testing.T) {
	var reports []map[string]any
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		body, _ := io.ReadAll(r.Body)
		var request map[string]any
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		if r.URL.Path == "/api/agents/worker/tasks/report" {
			reports = append(reports, request)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42}, PRFixItem: &PRFixItem{ID: "item-1", Generation: 5, HandoutToken: "fence-token"}})
	evidence := "forge list-reviews: no changes-requested review on head abc; 0 review(s) observed; 0 changes-requested on older commits are stale"
	if err := client.Report(context.Background(), id, source.Lifecycle{State: source.StateInReview, Result: source.ResultAlreadyAddressed, Evidence: evidence, IdempotencyKey: "run/awaiting-review"}); err != nil {
		t.Fatal(err)
	}
	if len(paths) != 1 || paths[0] != "/api/agents/worker/tasks/report" {
		t.Fatalf("paths = %v, want only the tasks/report route: the report settles the item", paths)
	}
	if len(reports) != 1 {
		t.Fatalf("reports = %#v, want exactly one", reports)
	}
	report := reports[0]
	if report["outcome"] != "already_addressed" || report["taskType"] != "followup-pr" || report["repoFullName"] != "acme/widgets" {
		t.Fatalf("report = %#v, want the already_addressed followup-pr report", report)
	}
	if report["idempotencyKey"] != "run/awaiting-review" {
		t.Fatalf("report = %#v, want the idempotency key carried", report)
	}
	if report["pullRequestNumber"] != float64(42) {
		t.Fatalf("report = %#v, want the pull request number", report)
	}
	if report["evidence"] != evidence {
		t.Fatalf("report evidence = %#v, want %q", report["evidence"], evidence)
	}
	fence, _ := report["prFixItem"].(map[string]any)
	if fence["id"] != "item-1" || fence["generation"] != float64(5) || fence["handoutToken"] != "fence-token" {
		t.Fatalf("prFixItem = %#v, want the full attempt fence", fence)
	}
}

// Over-long already-addressed evidence is bounded Courier-side, well under
// Dispatch's cap, so an oversized reading can never be refused downstream.
func TestHTTPClientReportAlreadyAddressedBoundsEvidence(t *testing.T) {
	var reports []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
	id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42}, PRFixItem: &PRFixItem{ID: "item-1", Generation: 5}})
	if err := client.Report(context.Background(), id, source.Lifecycle{State: source.StateInReview, Result: source.ResultAlreadyAddressed, Evidence: strings.Repeat("e", 2000)}); err != nil {
		t.Fatal(err)
	}
	if len(reports) != 1 {
		t.Fatalf("reports = %#v, want exactly one", reports)
	}
	evidence, _ := reports[0]["evidence"].(string)
	if len(evidence) > outcomeAlreadyAddressedEvidenceMax {
		t.Fatalf("evidence length = %d, want at most %d bytes", len(evidence), outcomeAlreadyAddressedEvidenceMax)
	}
}

// A Dispatch that does not yet recognize already_addressed refuses the report
// as an invalid outcome: the exchange classifies as an unsupported outcome,
// like every other task report.
func TestHTTPClientReportAlreadyAddressedInvalidOutcomeIsUnsupported(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"Invalid outcome. Must be one of: pr_opened, pr_updated, issue_updated, issue_closed, blocked, failed"}`))
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42}, PRFixItem: &PRFixItem{ID: "item-1", Generation: 5}})
	err = client.Report(context.Background(), id, source.Lifecycle{State: source.StateInReview, Result: source.ResultAlreadyAddressed, Evidence: "forge list-reviews: no changes-requested review on head abc"})
	if !errors.Is(err, source.ErrUnsupportedOutcome) {
		t.Fatalf("Report() error = %v, want ErrUnsupportedOutcome", err)
	}
}

func TestHTTPClientReportCarriesIdempotencyKey(t *testing.T) {
	var request map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/prefix/api/agents/worker/tasks/report" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL+"/prefix/", "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{Repo: "acme/widgets", Number: 42}})
	key := "coderun/default/run-1/needs-human"
	if err := client.Report(context.Background(), id, source.Lifecycle{State: source.StateInReview, Result: source.ResultReady, PR: "https://github.com/acme/widgets/pull/77", IdempotencyKey: key}); err != nil {
		t.Fatal(err)
	}
	if request["idempotencyKey"] != key {
		t.Fatalf("request = %#v", request)
	}
}

func TestHTTPClientReportOmitsIdempotencyKeyWhenUnsupported(t *testing.T) {
	var request map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&request)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithReportIdempotency(false)
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{Repo: "acme/widgets", Number: 42}})
	if err := client.Report(context.Background(), id, source.Lifecycle{Result: source.ResultReady, IdempotencyKey: "run/phase"}); err != nil {
		t.Fatal(err)
	}
	if _, ok := request["idempotencyKey"]; ok {
		t.Fatalf("unsupported handler received idempotencyKey: %#v", request)
	}
}

func TestHTTPClientReportOmitsEmptyIdempotencyKey(t *testing.T) {
	var request map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{Repo: "acme/widgets", Number: 42}})
	if err := client.Report(context.Background(), id, source.Lifecycle{State: source.StateInReview, Result: source.ResultReady}); err != nil {
		t.Fatal(err)
	}
	if _, ok := request["idempotencyKey"]; ok {
		t.Fatalf("request unexpectedly included idempotencyKey: %#v", request)
	}
}

func TestHTTPClientReportEmbedsTelemetry(t *testing.T) {
	var request map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/prefix/api/agents/worker/tasks/report" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL+"/prefix/", "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{Repo: "acme/widgets", Number: 42}})
	telemetry, err := json.Marshal(map[string]any{"modelCalls": 3})
	if err != nil {
		t.Fatal(err)
	}
	lifecycle := source.Lifecycle{State: source.StateInReview, Result: source.ResultReady, PR: "https://github.com/acme/widgets/pull/77", Telemetry: telemetry}
	if err := client.Report(context.Background(), id, lifecycle); err != nil {
		t.Fatal(err)
	}
	embedded, ok := request["telemetry"].(map[string]any)
	if !ok {
		t.Fatalf("request telemetry = %#v, want an embedded telemetry object", request["telemetry"])
	}
	if embedded["modelCalls"] != float64(3) {
		t.Fatalf("request telemetry = %#v, want modelCalls 3", embedded)
	}
}

func TestHTTPClientReportOmitsAbsentTelemetry(t *testing.T) {
	var request map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/prefix/api/agents/worker/tasks/report" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL+"/prefix/", "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{Repo: "acme/widgets", Number: 42}})
	if err := client.Report(context.Background(), id, source.Lifecycle{State: source.StateInReview, Result: source.ResultReady, PR: "https://github.com/acme/widgets/pull/77"}); err != nil {
		t.Fatal(err)
	}
	if _, ok := request["telemetry"]; ok {
		t.Fatalf("request unexpectedly included telemetry: %#v", request)
	}
}

func TestHTTPClientReportCarriesStartedAt(t *testing.T) {
	var request map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/prefix/api/agents/worker/tasks/report" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL+"/prefix/", "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{Repo: "acme/widgets", Number: 42}})
	startedAt := time.Date(2026, 10, 1, 12, 34, 56, 789000000, time.UTC)
	if err := client.Report(context.Background(), id, source.Lifecycle{State: source.StateInReview, Result: source.ResultReady, PR: "https://github.com/acme/widgets/pull/77", StartedAt: &startedAt}); err != nil {
		t.Fatal(err)
	}
	if want := startedAt.Format(time.RFC3339Nano); request["startedAt"] != want {
		t.Fatalf("request startedAt = %q, want %q", request["startedAt"], want)
	}
}

func TestHTTPClientReportOmitsStartedAtWhenNil(t *testing.T) {
	var request map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{Repo: "acme/widgets", Number: 42}})
	if err := client.Report(context.Background(), id, source.Lifecycle{State: source.StateInReview, Result: source.ResultReady}); err != nil {
		t.Fatal(err)
	}
	if _, ok := request["startedAt"]; ok {
		t.Fatalf("request unexpectedly included startedAt: %#v", request)
	}
}

func TestHTTPClientReportIgnoresLifecycleWithoutResult(t *testing.T) {
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{Repo: "acme/widgets", Number: 42}})
	if err := client.Report(context.Background(), id, source.Lifecycle{State: source.StateInReview}); err != nil {
		t.Fatal(err)
	}
	if len(paths) != 0 {
		t.Fatalf("Report made unexpected requests: %#v", paths)
	}
}

func TestHTTPClientReportUsesTaskReportAndPRFixQueueOnlyForFollowups(t *testing.T) {
	var requests []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.URL.Path)
		if r.URL.Path == "/api/issues/state" || strings.HasPrefix(r.URL.Path, "/api/issues/") {
			t.Fatalf("followup report called issue endpoint %q", r.URL.Path)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "followup-pr", Issue: &Issue{ID: "issue-id", Repo: "acme/widgets", Number: 41}, PullRequest: &PullRequest{Repo: "acme/widgets", Number: 77}, PRFixItem: &PRFixItem{ID: "queue-item", Generation: 1, OriginalClaimant: "worker"}})
	if err := client.Report(context.Background(), id, source.Lifecycle{Result: source.ResultBlocked, Error: "blocked"}); err != nil {
		t.Fatal(err)
	}
	want := []string{"/api/agents/worker/tasks/report", "/api/pr-fix-queue/mark"}
	if !reflect.DeepEqual(requests, want) {
		t.Fatalf("request paths = %#v, want %#v", requests, want)
	}
}

func TestHTTPClientReportBlockedBlockedReportParksPRFix(t *testing.T) {
	var requests []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/pr-fix-queue/mark" {
			t.Fatalf("skip-queue-mark blocked report made a queue request: %s", r.URL.Path)
		}
		if r.Method != http.MethodPost || r.URL.Path != "/api/agents/worker/tasks/report" {
			t.Fatalf("request = %s %s, want POST /api/agents/worker/tasks/report", r.Method, r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		var request map[string]any
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		requests = append(requests, request)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "followup-pr", Issue: &Issue{ID: "issue-id", Repo: "acme/widgets", Number: 41}, PullRequest: &PullRequest{Repo: "acme/widgets", Number: 77}, PRFixItem: &PRFixItem{ID: "queue-item", Generation: 1, OriginalClaimant: "worker"}})
	if err := client.Report(context.Background(), id, source.Lifecycle{Result: source.ResultBlocked, Error: "blocked", BlockedReportParksPRFix: true}); err != nil {
		t.Fatal(err)
	}
	if len(requests) != 1 || requests[0]["taskType"] != "followup-pr" || requests[0]["outcome"] != "blocked" || requests[0]["error"] != "blocked" {
		t.Fatalf("requests = %#v, want exactly one blocked task report", requests)
	}
}

func TestHTTPClientReportMapsBlockedAndFailed(t *testing.T) {
	var requests []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wantPath := "/api/agents/worker/tasks/report"
		if len(requests) == 1 {
			wantPath = "/api/pr-fix-queue/mark"
		}
		if r.Method != http.MethodPost || r.URL.Path != wantPath {
			t.Fatalf("request %d = %s %s, want POST %s", len(requests), r.Method, r.URL.Path, wantPath)
		}
		body, _ := io.ReadAll(r.Body)
		var request map[string]any
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		requests = append(requests, request)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 77, URL: "https://github.com/acme/widgets/pull/77"}, PRFixItem: &PRFixItem{ID: "queue-item", Generation: 1, OriginalClaimant: "worker"}})
	failedID := EncodeWorkID(Task{Type: "implement", Issue: &Issue{ID: "issue-id", Repo: "acme/widgets", Number: 42}})
	if err := client.Report(context.Background(), id, source.Lifecycle{State: source.StateNeedsHuman, Result: source.ResultBlocked, Error: "blocked"}); err != nil {
		t.Fatal(err)
	}
	if err := client.Report(context.Background(), failedID, source.Lifecycle{State: source.StateInProgress, Result: source.ResultFailed, Error: "failed"}); err != nil {
		t.Fatal(err)
	}
	if len(requests) != 3 || requests[0]["taskType"] != "followup-pr" || requests[0]["outcome"] != "blocked" || requests[0]["error"] != "blocked" || requests[1]["status"] != "BLOCKED" || requests[1]["repo"] != "acme/widgets" || requests[1]["pr"] != float64(77) || requests[2]["taskType"] != "implement" || requests[2]["outcome"] != "failed" || requests[2]["error"] != "failed" || requests[2]["issueNumber"] != float64(42) || requests[2]["pullRequestNumber"] != nil || requests[2]["prFixItem"] != nil {
		t.Fatalf("requests = %#v, want blocked report + queue mark, then an issue-work failed report without a queue mark", requests)
	}
}

// TestHTTPClientReportDistinguishesCoordinatorFailureFromHumanDecision pins
// the two wire dispositions side by side: a coordinator failure is the
// source-neutral failed outcome carrying its diagnostic in the report's error
// and never parks the PR-fix queue, while a genuine human decision is the
// blocked outcome with the queue's BLOCKED mark (#1061).
func TestHTTPClientReportDistinguishesCoordinatorFailureFromHumanDecision(t *testing.T) {
	var reports []map[string]any
	var marks []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Fatalf("request = %s %s, want POST", r.Method, r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		var request map[string]any
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		switch r.URL.Path {
		case "/api/agents/worker/tasks/report":
			reports = append(reports, request)
		case "/api/pr-fix-queue/mark":
			marks = append(marks, request)
		default:
			t.Fatalf("request = %s %s, want a task report or a pr-fix queue mark", r.Method, r.URL.Path)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 77, URL: "https://github.com/acme/widgets/pull/77"}, PRFixItem: &PRFixItem{ID: "queue-item", Generation: 1, OriginalClaimant: "worker"}})

	failure := "coordinator failed (executor-crash): coordinator exited without a valid handoff"
	if err := client.Report(context.Background(), id, source.Lifecycle{State: source.StateInProgress, Result: source.ResultFailed, Error: failure}); err != nil {
		t.Fatal(err)
	}
	if len(reports) != 1 || reports[0]["outcome"] != "failed" || reports[0]["error"] != failure {
		t.Fatalf("reports = %#v, want one failed report carrying the diagnostic", reports)
	}
	if len(marks) != 0 {
		t.Fatalf("pr-fix queue marks = %#v, want none; a coordinator failure never parks the queue", marks)
	}

	question := "coordinator needs a decision: which payment provider should the run use?"
	if err := client.Report(context.Background(), id, source.Lifecycle{State: source.StateNeedsHuman, Result: source.ResultBlocked, Error: question}); err != nil {
		t.Fatal(err)
	}
	if len(reports) != 2 || reports[1]["outcome"] != "blocked" || reports[1]["error"] != question {
		t.Fatalf("reports = %#v, want the blocked report carrying the question", reports)
	}
	if len(marks) != 1 || marks[0]["status"] != "BLOCKED" || marks[0]["repo"] != "acme/widgets" || marks[0]["pr"] != float64(77) || marks[0]["note"] != question {
		t.Fatalf("pr-fix queue marks = %#v, want the BLOCKED mark for the human decision", marks)
	}
}

func TestHTTPClientClassifiesOnlyInvalidOutcomeBadRequestAsUnsupported(t *testing.T) {
	for _, tt := range []struct {
		name        string
		statusCode  int
		body        string
		unsupported bool
	}{
		{name: "invalid outcome", statusCode: http.StatusBadRequest, body: `{"error":"Invalid outcome. Must be one of: pr_opened, pr_updated, issue_updated, issue_closed, blocked, failed, no_changes_needed, already_addressed"}`, unsupported: true},
		{name: "reordered valid outcomes", statusCode: http.StatusBadRequest, body: `{"error":"Invalid outcome. Must be one of: already_addressed, blocked, issue_closed, issue_updated, no_changes_needed, failed, pr_updated, pr_opened"}`, unsupported: true},
		{name: "new allowlisted outcome", statusCode: http.StatusBadRequest, body: `{"error":"Invalid outcome. Must be one of: pr_opened, pr_updated, issue_updated, issue_closed, blocked, failed, no_changes_needed, already_addressed, queued"}`, unsupported: true},
		{name: "other bad request", statusCode: http.StatusBadRequest, body: `{"error":"invalid task schema"}`},
		{name: "malformed bad request", statusCode: http.StatusBadRequest, body: `{"error":`},
		{name: "server error", statusCode: http.StatusInternalServerError, body: `{"error":"Invalid outcome. Must be one of: pr_opened"}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.statusCode)
				_, _ = w.Write([]byte(tt.body))
			}))
			defer server.Close()
			client, err := NewClient(server.URL, "worker", "secret-token", time.Second)
			if err != nil {
				t.Fatal(err)
			}
			id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{ID: "issue-1", Repo: "acme/widgets", Number: 42}})
			err = client.Report(context.Background(), id, source.Lifecycle{Result: source.ResultHandedOff, PR: "42"})
			if got := errors.Is(err, source.ErrUnsupportedOutcome); got != tt.unsupported {
				t.Fatalf("errors.Is(ErrUnsupportedOutcome) = %t, error %v; want %t", got, err, tt.unsupported)
			}
			if err == nil {
				t.Fatal("Report() error = nil, want API error")
			}
		})
	}
}

func TestHTTPClientReportHandedOffDoesNotParkPRFix(t *testing.T) {
	var reports []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/pr-fix-queue/mark" {
			t.Fatalf("handed-off report made a queue request: %s", r.URL.Path)
		}
		if r.Method != http.MethodPost || r.URL.Path != "/api/agents/worker/tasks/report" {
			t.Fatalf("request = %s %s, want POST /api/agents/worker/tasks/report", r.Method, r.URL.Path)
		}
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
	id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 77}, PRFixItem: &PRFixItem{ID: "queue-item", Generation: 1, OriginalClaimant: "worker"}})
	if err := client.Report(context.Background(), id, source.Lifecycle{Result: source.ResultHandedOff, PR: "88", Error: "external verification failed"}); err != nil {
		t.Fatal(err)
	}
	if len(reports) != 1 {
		t.Fatalf("reports = %#v, want exactly one handed-off task report", reports)
	}
	if reports[0]["outcome"] != "handed-off" || reports[0]["error"] != "external verification failed" || reports[0]["pullRequestNumber"] != float64(88) {
		t.Fatalf("report = %#v, want handed-off outcome, error, and echoed PR 88", reports[0])
	}
}

func TestHTTPClientReportHandedOffImplementDoesNotParkPRFix(t *testing.T) {
	var reports []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/pr-fix-queue/mark" {
			t.Fatalf("handed-off implement report made a queue request: %s", r.URL.Path)
		}
		if r.Method != http.MethodPost || r.URL.Path != "/api/agents/worker/tasks/report" {
			t.Fatalf("request = %s %s, want POST /api/agents/worker/tasks/report", r.Method, r.URL.Path)
		}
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
	if err := client.Report(context.Background(), id, source.Lifecycle{Result: source.ResultHandedOff, PR: "77", Error: "external verification failed"}); err != nil {
		t.Fatal(err)
	}
	if len(reports) != 1 {
		t.Fatalf("reports = %#v, want exactly one handed-off task report", reports)
	}
	report := reports[0]
	if report["taskType"] != "implement" || report["outcome"] != "handed-off" || report["issueNumber"] != float64(42) || report["pullRequestNumber"] != float64(77) || report["error"] != "external verification failed" {
		t.Fatalf("report = %#v, want an implement handed-off report for issue 42 PR 77", report)
	}
	if _, ok := report["prFixItem"]; ok {
		t.Fatalf("implement handed-off report included prFixItem: %#v", report)
	}
}

func TestWorkIdentityIgnoresTaskURLForQueueBackedFollowups(t *testing.T) {
	attempt := func(url string, generation int) string {
		return EncodeWorkID(Task{Type: "followup-pr", Issue: &Issue{Repo: "acme/widgets", Number: 111}, PullRequest: &PullRequest{Repo: "acme/widgets", Number: 113, URL: url}, PRFixItem: &PRFixItem{ID: "queue-item", Generation: generation}})
	}
	viaPR := attempt("https://api.github.com/repos/acme/widgets/pulls/113", 1)
	viaJob := attempt("https://github.com/acme/widgets/actions/runs/36320266950/job/108622630814", 1)
	if viaPR == viaJob {
		t.Fatal("test setup: expected the two offers to encode differently")
	}
	if WorkIdentity(viaPR) != WorkIdentity(viaJob) {
		t.Fatalf("same attempt has different identities: %q vs %q", WorkIdentity(viaPR), WorkIdentity(viaJob))
	}
	if WorkIdentity(attempt("https://api.github.com/repos/acme/widgets/pulls/113", 2)) == WorkIdentity(viaPR) {
		t.Fatal("a new generation must be a new identity")
	}

	linked := EncodeWorkID(Task{Type: "followup-pr", Issue: &Issue{Repo: "acme/widgets", Number: 41}, PullRequest: &PullRequest{Repo: "acme/widgets", Number: 77}})
	if WorkIdentity(linked) != linked {
		t.Fatalf("linked-PR follow-up identity = %q, want its opaque ID", WorkIdentity(linked))
	}
	implement := EncodeWorkID(Task{Type: "implement", Issue: &Issue{ID: "issue-id", Repo: "acme/widgets", Number: 42}})
	if WorkIdentity(implement) != implement {
		t.Fatalf("implement identity = %q, want its opaque ID", WorkIdentity(implement))
	}
	if WorkIdentity("not-a-dispatch-id") != "not-a-dispatch-id" {
		t.Fatal("an undecodable ID must keep itself as its identity")
	}
}

func TestEncodeWorkIDDropsNonPullRequestURLs(t *testing.T) {
	id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 113, URL: "https://github.com/acme/widgets/actions/runs/1/job/2"}, PRFixItem: &PRFixItem{ID: "queue-item", Generation: 1, OriginalClaimant: "worker"}})
	d, err := decodeWorkID(id)
	if err != nil {
		t.Fatal(err)
	}
	if d.PRURL != "" {
		t.Fatalf("PRURL = %q, want a CI job URL dropped so it is never reported as pullRequestUrl", d.PRURL)
	}
}

func TestHTTPClientQueueBackedFollowupEchoesAttemptToken(t *testing.T) {
	var reports, marks []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var request map[string]any
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		switch r.URL.Path {
		case "/api/agents/worker/tasks/report":
			reports = append(reports, request)
		case "/api/pr-fix-queue/mark":
			marks = append(marks, request)
		default:
			t.Fatalf("unexpected request path %q", r.URL.Path)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 77}, PRFixItem: &PRFixItem{ID: "queue-item", Generation: 3, HandoutToken: "fence-token"}})
	for _, result := range []source.Result{source.ResultReady, source.ResultBlocked, source.ResultFailed} {
		if err := client.Report(context.Background(), id, source.Lifecycle{Result: result, Error: "why", IdempotencyKey: "run-1/" + string(result)}); err != nil {
			t.Fatalf("Report(%s) error = %v", result, err)
		}
	}

	want := map[string]any{"id": "queue-item", "generation": float64(3), "handoutToken": "fence-token"}
	if len(reports) != 3 {
		t.Fatalf("reports = %#v, want one per result", reports)
	}
	for _, report := range reports {
		if !reflect.DeepEqual(report["prFixItem"], want) {
			t.Fatalf("report prFixItem = %#v, want %#v", report["prFixItem"], want)
		}
	}
	if len(marks) != 1 {
		t.Fatalf("marks = %#v, want one for the blocked result; failed reports handle retry policy", marks)
	}
	for _, mark := range marks {
		if mark["generation"] != float64(3) {
			t.Fatalf("mark generation = %#v, want 3", mark["generation"])
		}
	}
}

func TestHTTPClientLinkedFollowupReportOmitsAttemptToken(t *testing.T) {
	var request map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "followup-pr", Issue: &Issue{ID: "issue-id", Repo: "acme/widgets", Number: 41}, PullRequest: &PullRequest{Repo: "acme/widgets", Number: 77}})
	if err := client.Report(context.Background(), id, source.Lifecycle{Result: source.ResultReady}); err != nil {
		t.Fatal(err)
	}
	if _, ok := request["prFixItem"]; ok {
		t.Fatalf("linked-PR follow-up has no issued attempt, but report included prFixItem: %#v", request)
	}
}

func TestHTTPClientFollowupReportWithoutLinkedIssueOmitsIssueNumber(t *testing.T) {
	var request map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 77}})
	if err := client.Report(context.Background(), id, source.Lifecycle{Result: source.ResultReady}); err != nil {
		t.Fatal(err)
	}
	if request["outcome"] != "pr_updated" {
		t.Fatalf("request = %#v", request)
	}
	if _, ok := request["issueNumber"]; ok {
		t.Fatalf("request unexpectedly included issueNumber: %#v", request)
	}
}

func TestHTTPClientRedactsTokenFromAPIError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"secret-token"}`))
	}))
	defer server.Close()

	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Discover(context.Background())
	if err == nil || strings.Contains(err.Error(), "secret-token") || !strings.Contains(err.Error(), "redacted") {
		t.Fatalf("error = %v", err)
	}
}

func TestHTTPClientClassifiesPermanentRefusal(t *testing.T) {
	workID := EncodeWorkID(Task{Type: "implement", Issue: &Issue{ID: "issue-1", Repo: "acme/widgets", Number: 7}})
	for _, tc := range []struct {
		name       string
		status     int
		wantRefuse bool
	}{
		{name: "closed issue 400", status: http.StatusBadRequest, wantRefuse: true},
		{name: "moved owner 403", status: http.StatusForbidden, wantRefuse: true},
		{name: "contention 409", status: http.StatusConflict, wantRefuse: false},
		{name: "server error 500", status: http.StatusInternalServerError, wantRefuse: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/issues/state" {
					_, _ = w.Write([]byte(`{"issueId":"issue-1"}`))
					return
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(`{"error":"refused"}`))
			}))
			defer server.Close()
			client, err := NewClient(server.URL, "worker", "secret-token", time.Second)
			if err != nil {
				t.Fatal(err)
			}
			err = client.SetStatus(context.Background(), workID, "in-review")
			if err == nil {
				t.Fatal("SetStatus() error = nil, want the refusal")
			}
			if got := errors.Is(err, source.ErrPermanentRefusal); got != tc.wantRefuse {
				t.Fatalf("errors.Is(ErrPermanentRefusal) = %t for %v, want %t", got, err, tc.wantRefuse)
			}
			var apiErr *APIError
			if !errors.As(err, &apiErr) || apiErr.StatusCode != tc.status {
				t.Fatalf("error = %v, want an APIError with status %d", err, tc.status)
			}
		})
	}
	t.Run("transport failure stays transient", func(t *testing.T) {
		client, err := NewClient("http://127.0.0.1:1", "worker", "secret-token", time.Second, failingDoer{})
		if err != nil {
			t.Fatal(err)
		}
		if err := client.SetStatus(context.Background(), workID, "in-review"); err == nil {
			t.Fatal("SetStatus() error = nil, want the transport failure")
		} else if errors.Is(err, source.ErrPermanentRefusal) {
			t.Fatalf("SetStatus() error = %v, a transport failure must not be a permanent refusal", err)
		}
	})
	t.Run("unsupported outcome 400 is not a permanent refusal", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"Invalid outcome. Must be one of: pr_opened, pr_updated, blocked, failed"}`))
		}))
		defer server.Close()
		client, err := NewClient(server.URL, "worker", "secret-token", time.Second)
		if err != nil {
			t.Fatal(err)
		}
		err = client.Report(context.Background(), workID, source.Lifecycle{Result: source.ResultReady})
		if !errors.Is(err, source.ErrUnsupportedOutcome) {
			t.Fatalf("Report() error = %v, want ErrUnsupportedOutcome", err)
		}
		if errors.Is(err, source.ErrPermanentRefusal) {
			t.Fatalf("Report() error = %v, an unsupported outcome must keep its own terminal classification", err)
		}
	})
}

func TestHTTPClientReportMapsPRFixGenerationMismatchToSuperseded(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/agents/worker/tasks/report" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.URL.Path != "/api/pr-fix-queue/mark" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"error":"PR fix queue item generation mismatch: expected generation 3 did not match the item's current generation"}`))
	}))
	defer server.Close()

	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 77}, PRFixItem: &PRFixItem{ID: "queue-item", Generation: 3}})
	if err := client.Report(context.Background(), id, source.Lifecycle{State: source.StateNeedsHuman, Result: source.ResultBlocked, Error: "blocked"}); !errors.Is(err, source.ErrSuperseded) {
		t.Fatalf("Report() error = %v, want ErrSuperseded", err)
	}
}

func TestHTTPClientReportOtherConflictIsNotSuperseded(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/agents/worker/tasks/report" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.URL.Path != "/api/pr-fix-queue/mark" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"error":"some other conflict"}`))
	}))
	defer server.Close()

	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 77}, PRFixItem: &PRFixItem{ID: "queue-item", Generation: 3}})
	err = client.Report(context.Background(), id, source.Lifecycle{State: source.StateNeedsHuman, Result: source.ResultBlocked, Error: "blocked"})
	if err == nil {
		t.Fatal("Report() error = nil, want a non-superseded error")
	}
	if errors.Is(err, source.ErrSuperseded) {
		t.Fatalf("Report() error = %v, a non-mismatch 409 must not map to ErrSuperseded", err)
	}
}

func TestHTTPClientReportServerErrorIsNotSuperseded(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/agents/worker/tasks/report" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.URL.Path != "/api/pr-fix-queue/mark" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{"error":"PR fix queue item generation mismatch"}`))
	}))
	defer server.Close()

	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 77}, PRFixItem: &PRFixItem{ID: "queue-item", Generation: 3}})
	err = client.Report(context.Background(), id, source.Lifecycle{State: source.StateNeedsHuman, Result: source.ResultBlocked, Error: "blocked"})
	if err == nil {
		t.Fatal("Report() error = nil, want a non-superseded error")
	}
	if errors.Is(err, source.ErrSuperseded) {
		t.Fatalf("Report() error = %v, a 5xx must not map to ErrSuperseded", err)
	}
}

func TestNewClientValidation(t *testing.T) {
	for name, args := range map[string][]string{
		"base URL": {"", "worker", "normal", "token"},
		"agent":    {"http://example.test", "", "normal", "token"},
		"token":    {"http://example.test", "worker", "normal", ""},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := NewClientWithLane(args[0], args[1], args[2], args[3], time.Second)
			if err == nil {
				t.Fatal("NewClientWithLane() accepted invalid configuration")
			}
		})
	}
	if _, err := newTestDispatchClient("http://example.test", "worker", "normal", "token", 0); err != nil {
		t.Fatal(err)
	}
}

func TestHTTPClientClaimOmitsLaneQuery(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/issues/state" {
			_ = json.NewEncoder(w).Encode(issueState{IssueID: "opaque-issue"})
			return
		}
		if r.URL.Path != "/api/issues/claim" && r.URL.Path != "/api/issues/status" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		if lane := r.URL.Query().Get("lane"); lane != "" {
			t.Fatalf("%s query = %s, want no lane parameter", r.URL.Path, r.URL.RawQuery)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	client, err := newTestDispatchClient(server.URL, "worker", "normal", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{ID: "stale-client-id", Repo: "acme/widgets", Number: 42}})
	if err := client.Claim(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if err := client.SetStatus(context.Background(), id, "in-progress"); err != nil {
		t.Fatal(err)
	}
}

func closeTestLifecycle() source.Lifecycle {
	started := time.Date(2026, 11, 3, 12, 0, 0, 0, time.UTC)
	return source.Lifecycle{
		State:          source.StateInProgress,
		Result:         source.ResultAlreadyDone,
		IdempotencyKey: "close-key-1",
		StartedAt:      &started,
		Close: &source.CloseProposal{
			Criteria: []source.CloseCriterion{{Criterion: "<=300 chars", Path: "docs/limits.md", Excerpt: "the limit is three hundred characters"}},
			Evidence: "docs/limits.md already states the cap",
		},
	}
}

func TestHTTPClientReportCloseSendsGroundedCloseReport(t *testing.T) {
	var request map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/agents/worker/tasks/report" {
			t.Fatalf("request = %s %s, want POST /api/agents/worker/tasks/report", r.Method, r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		_, _ = w.Write([]byte(`{"ok":true,"agentRunId":"run-1","closeResolution":{"matched":true,"action":"closed","reason":"all criteria grounded","reasons":[],"headSha":"abc123","evidenceDigest":"sha256:digest"}}`))
	}))
	defer server.Close()
	// Dispatch requires the idempotency key for this outcome regardless of
	// the deployment's reportIdempotencyEnabled flag, so the client under
	// test explicitly disables ordinary report idempotency.
	client, err := NewClient(server.URL, "worker", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.WithReportIdempotency(false)
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{ID: "issue-1", Repo: "acme/widgets", Number: 42}})
	resolution, err := client.ReportClose(context.Background(), id, closeTestLifecycle())
	if err != nil {
		t.Fatal(err)
	}
	if request["taskType"] != "implement" || request["outcome"] != "already_done" || request["repoFullName"] != "acme/widgets" || request["issueNumber"] != float64(42) || request["idempotencyKey"] != "close-key-1" {
		t.Fatalf("request = %#v", request)
	}
	closeBody, ok := request["close"].(map[string]any)
	if !ok {
		t.Fatalf("request close = %#v, want an object", request["close"])
	}
	rawCriteria, ok := closeBody["criteria"].([]any)
	if !ok || len(rawCriteria) != 1 {
		t.Fatalf("request close.criteria = %#v, want exactly one criterion", closeBody["criteria"])
	}
	criterion := rawCriteria[0].(map[string]any)
	if criterion["criterion"] != "<=300 chars" || criterion["path"] != "docs/limits.md" || criterion["excerpt"] != "the limit is three hundred characters" {
		t.Fatalf("criterion = %#v", criterion)
	}
	if request["evidence"] != "docs/limits.md already states the cap" {
		t.Fatalf("request evidence = %v", request["evidence"])
	}
	if request["startedAt"] == nil {
		t.Fatalf("request = %#v, want startedAt carried when the lifecycle has one", request)
	}
	for _, key := range []string{"prFixItem", "pullRequestNumber", "pullRequestUrl", "telemetry", "error"} {
		if request[key] != nil {
			t.Fatalf("request carries %s = %v, want the close path to send none of the PR-fix, pull request, or telemetry fields", key, request[key])
		}
	}
	want := source.CloseResolution{Action: source.CloseActionClosed, Reason: "all criteria grounded", Reasons: []string{}, HeadSHA: "abc123", EvidenceDigest: "sha256:digest"}
	if !reflect.DeepEqual(resolution, want) {
		t.Fatalf("resolution = %#v, want %#v", resolution, want)
	}
}

func TestHTTPClientReportCloseOmitsEmptyEvidence(t *testing.T) {
	var request map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &request); err != nil {
			t.Fatal(err)
		}
		_, _ = w.Write([]byte(`{"ok":true,"closeResolution":{"matched":true,"action":"closed"}}`))
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "worker", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{Repo: "acme/widgets", Number: 42}})
	lifecycle := source.Lifecycle{Result: source.ResultAlreadyDone, IdempotencyKey: "close-key-1", Close: &source.CloseProposal{Criteria: []source.CloseCriterion{{Criterion: "c", Path: "p", Excerpt: "e"}}}}
	if _, err := client.ReportClose(context.Background(), id, lifecycle); err != nil {
		t.Fatal(err)
	}
	if request["evidence"] != nil || request["startedAt"] != nil {
		t.Fatalf("request = %#v, want empty evidence and nil startedAt omitted", request)
	}
}

func TestHTTPClientReportCloseParsesEveryCloseAction(t *testing.T) {
	for _, action := range []string{source.CloseActionClosed, source.CloseActionRefused, source.CloseActionFailed, source.CloseActionSkipped, "pending-verification"} {
		t.Run(action, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"ok":true,"closeResolution":{"matched":true,"action":"` + action + `","reason":"r","reasons":["policy-a","policy-b"],"headSha":"sha","evidenceDigest":"dig"}}`))
			}))
			defer server.Close()
			client, err := NewClient(server.URL, "worker", "secret-token", time.Second)
			if err != nil {
				t.Fatal(err)
			}
			id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{Repo: "acme/widgets", Number: 42}})
			resolution, err := client.ReportClose(context.Background(), id, closeTestLifecycle())
			if err != nil {
				t.Fatal(err)
			}
			want := source.CloseResolution{Action: action, Reason: "r", Reasons: []string{"policy-a", "policy-b"}, HeadSHA: "sha", EvidenceDigest: "dig"}
			if !reflect.DeepEqual(resolution, want) {
				t.Fatalf("resolution = %#v, want %#v", resolution, want)
			}
		})
	}
}

func TestHTTPClientReportCloseReplaysStoredResolutionOnDuplicate(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"ok":true,"duplicate":true,"closeResolution":{"matched":true,"action":"refused","reason":"closed on the first report","reasons":["issue-already-closed"],"headSha":"sha","evidenceDigest":"dig"}}`))
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "worker", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{Repo: "acme/widgets", Number: 42}})
	resolution, err := client.ReportClose(context.Background(), id, closeTestLifecycle())
	if err != nil {
		t.Fatal(err)
	}
	want := source.CloseResolution{Action: source.CloseActionRefused, Reason: "closed on the first report", Reasons: []string{"issue-already-closed"}, HeadSHA: "sha", EvidenceDigest: "dig"}
	if !reflect.DeepEqual(resolution, want) {
		t.Fatalf("replayed resolution = %#v, want %#v", resolution, want)
	}
}

func TestHTTPClientReportCloseRejectsAcceptedResponseWithoutResolution(t *testing.T) {
	for _, tt := range []struct {
		name       string
		statusCode int
		body       string
	}{
		{name: "accepted without resolution", statusCode: http.StatusOK, body: `{"ok":true,"agentRunId":"run-1"}`},
		{name: "no content", statusCode: http.StatusNoContent, body: ``},
		{name: "empty resolution object", statusCode: http.StatusOK, body: `{"ok":true,"closeResolution":{}}`},
		{name: "resolution without action", statusCode: http.StatusOK, body: `{"ok":true,"closeResolution":{"matched":true,"reason":"r"}}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tt.statusCode != http.StatusOK || tt.body != "" {
					w.WriteHeader(tt.statusCode)
				}
				_, _ = w.Write([]byte(tt.body))
			}))
			defer server.Close()
			client, err := NewClient(server.URL, "worker", "secret-token", time.Second)
			if err != nil {
				t.Fatal(err)
			}
			id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{Repo: "acme/widgets", Number: 42}})
			resolution, err := client.ReportClose(context.Background(), id, closeTestLifecycle())
			if err == nil {
				t.Fatal("ReportClose() error = nil, want an accepted response without a recorded close resolution to fail")
			}
			if !reflect.DeepEqual(resolution, source.CloseResolution{}) {
				t.Fatalf("resolution = %#v, want the zero value", resolution)
			}
		})
	}
}

func TestHTTPClientReportCloseClassifiesInvalidOutcomeAsUnsupported(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"Invalid outcome. Must be one of: pr_opened, pr_updated, issue_updated, issue_closed, blocked, failed"}`))
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "worker", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{Repo: "acme/widgets", Number: 42}})
	resolution, err := client.ReportClose(context.Background(), id, closeTestLifecycle())
	if !errors.Is(err, source.ErrUnsupportedOutcome) {
		t.Fatalf("ReportClose() error = %v, want ErrUnsupportedOutcome", err)
	}
	if errors.Is(err, source.ErrPermanentRefusal) {
		t.Fatalf("ReportClose() error = %v, want the unsupported-outcome class, not a permanent refusal", err)
	}
	if !reflect.DeepEqual(resolution, source.CloseResolution{}) {
		t.Fatalf("resolution = %#v, want the zero value", resolution)
	}
}

func TestHTTPClientReportCloseMapsScopeDenialToPermanentRefusal(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"error":"forbidden"}`))
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "worker", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{Repo: "acme/widgets", Number: 42}})
	resolution, err := client.ReportClose(context.Background(), id, closeTestLifecycle())
	if !errors.Is(err, source.ErrPermanentRefusal) {
		t.Fatalf("ReportClose() error = %v, want ErrPermanentRefusal", err)
	}
	if errors.Is(err, source.ErrUnsupportedOutcome) {
		t.Fatalf("ReportClose() error = %v, want a scope denial, not an unsupported outcome", err)
	}
	if !reflect.DeepEqual(resolution, source.CloseResolution{}) {
		t.Fatalf("resolution = %#v, want the zero value", resolution)
	}
}

func TestHTTPClientReportCloseFailsClosedBeforeHTTP(t *testing.T) {
	for _, tt := range []struct {
		name        string
		id          string
		lifecycle   func(source.Lifecycle) source.Lifecycle
		unsupported bool
	}{
		{name: "nil close", id: EncodeWorkID(Task{Type: "implement", Issue: &Issue{Repo: "acme/widgets", Number: 42}}), lifecycle: func(l source.Lifecycle) source.Lifecycle { l.Close = nil; return l }},
		{name: "empty criteria", id: EncodeWorkID(Task{Type: "implement", Issue: &Issue{Repo: "acme/widgets", Number: 42}}), lifecycle: func(l source.Lifecycle) source.Lifecycle { l.Close = &source.CloseProposal{}; return l }},
		{name: "empty idempotency key", id: EncodeWorkID(Task{Type: "implement", Issue: &Issue{Repo: "acme/widgets", Number: 42}}), lifecycle: func(l source.Lifecycle) source.Lifecycle { l.IdempotencyKey = ""; return l }},
		{name: "followup-pr descriptor", id: EncodeWorkID(Task{Type: "followup-pr", PullRequest: &PullRequest{Repo: "acme/widgets", Number: 77}, PRFixItem: &PRFixItem{ID: "item-1", Generation: 2}}), lifecycle: func(l source.Lifecycle) source.Lifecycle { return l }, unsupported: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var requests int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests++
				w.WriteHeader(http.StatusOK)
			}))
			defer server.Close()
			client, err := NewClient(server.URL, "worker", "secret-token", time.Second)
			if err != nil {
				t.Fatal(err)
			}
			resolution, err := client.ReportClose(context.Background(), tt.id, tt.lifecycle(closeTestLifecycle()))
			if err == nil {
				t.Fatal("ReportClose() error = nil, want fail-closed refusal")
			}
			if got := errors.Is(err, source.ErrUnsupportedOutcome); got != tt.unsupported {
				t.Fatalf("errors.Is(ErrUnsupportedOutcome) = %t, error %v; want %t", got, err, tt.unsupported)
			}
			if requests != 0 {
				t.Fatalf("requests = %d, want validation to fail closed with no HTTP call", requests)
			}
			if !reflect.DeepEqual(resolution, source.CloseResolution{}) {
				t.Fatalf("resolution = %#v, want the zero value", resolution)
			}
		})
	}
}
