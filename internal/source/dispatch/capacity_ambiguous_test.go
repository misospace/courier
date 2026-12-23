package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/misospace/courier/internal/source"
)

func TestIssueCapacityHandoffLostResponseWithoutAuditPreservesReplacement(t *testing.T) {
	id := EncodeWorkID(Task{Type: "implement", Issue: &Issue{ID: "issue-a", Repo: "acme/widgets", Number: 42}})
	var mu sync.Mutex
	owner, token := "worker-a", "issued-a"
	posts, claimAttempts := 0, 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/audit":
			_ = json.NewEncoder(w).Encode([]any{})
		case "/api/issues/claim":
			// #388 settlement adoption re-presents the claim on a rotated-fence
			// refusal. Real Dispatch fences this here: worker-a may not claim
			// over worker-b's active lease, so adoption fails and settlement
			// falls back to the original stale refusal.
			mu.Lock()
			claimAttempts++
			mu.Unlock()
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "Issue is actively leased by worker-b. Use force=true override."})
		case "/api/issues/state":
			// Settle resolves the internal issue ID through the same read-only
			// lookup Claim uses; the claim-token fence below stays the authority.
			_ = json.NewEncoder(w).Encode(map[string]any{"issueId": "issue-a", "repoFullName": "acme/widgets", "number": 42})
		case "/api/issues/capacity-handoff":
			mu.Lock()
			posts++
			mu.Unlock()
			var body struct {
				Token string `json:"claimToken"`
				Agent string `json:"agentName"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			// Model the source's exact-owner fence, including a replacement claiming
			// immediately after the original release commits but its response is lost.
			mu.Lock()
			stale := body.Token != token || body.Agent != owner
			if !stale {
				owner, token = "worker-b", "issued-b"
			}
			mu.Unlock()
			if stale {
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]string{"code": "stale_claim_token"})
				return
			}
			panic(http.ErrAbortHandler)
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	handoff := source.CapacityHandoff{FenceToken: "issued-a", WorkIdentity: WorkIdentity(id), CapacityIdentity: "capacity-a", IdempotencyKey: "attempt-a"}
	receipt := `{"claimToken":"issued-a"}`
	c, err := NewClient(server.URL, "worker-a", "auth", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.SettleCapacityExhaustion(context.Background(), id, receipt, handoff); err == nil {
		t.Fatal("ambiguous release was falsely confirmed")
	}
	// Reconstruct the client as after a controller restart. The consumed receipt
	// must not release the replacement, nor be misrepresented as proven success.
	c, err = NewClient(server.URL, "worker-a", "auth", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.SettleCapacityExhaustion(context.Background(), id, receipt, handoff); !errors.Is(err, source.ErrStaleCapacitySettlement) {
		t.Fatalf("retry = %v, want conservative stale hold", err)
	}
	mu.Lock()
	gotOwner, gotToken, gotPosts, gotClaimAttempts := owner, token, posts, claimAttempts
	mu.Unlock()
	if gotOwner != "worker-b" || gotToken != "issued-b" || gotPosts != 2 {
		t.Fatalf("owner=%s token=%s posts=%d", gotOwner, gotToken, gotPosts)
	}
	// Adoption was attempted exactly once — only on the rotation-refused
	// retry, never on the ambiguous first post — and the source's lease fence
	// stopped it from touching the replacement's claim.
	if gotClaimAttempts != 1 {
		t.Fatalf("claimAttempts = %d, want 1", gotClaimAttempts)
	}
}
