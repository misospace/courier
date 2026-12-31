package harness

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

// ErrDuplicateBrief reports a dispatch of a briefID that already exists in
// the run. Brief IDs identify work units: two executions of one ID would
// double-apply work, so the second is always rejected.
var ErrDuplicateBrief = errors.New(noticeBriefDuplicate)

// ErrBriefCancelled reports dispatch or retry of a brief whose work unit was
// cancelled. A tombstone is final for the work unit: new work needs a new
// brief ID.
var ErrBriefCancelled = errors.New(noticeBriefCancelledLedger)

// ErrBriefUnknown reports an operation against a brief ID control never
// registered.
var ErrBriefUnknown = errors.New(noticeBriefUnknown)

// Brief is one typed delegation unit (HARNESS.md §5). It carries a stable
// briefID unique within the run, the objective, settled decisions with exact
// values, the files the delegate owns, non-goals, and an observable success
// check. Every field is fixed by trusted control from the coordinator's
// request — the worker never amends a brief.
type Brief struct {
	ID           string     `json:"id"`
	Role         string     `json:"role"`
	Objective    string     `json:"objective"`
	Decisions    []Decision `json:"decisions,omitempty"`
	OwnedFiles   []string   `json:"ownedFiles,omitempty"`
	NonGoals     []string   `json:"nonGoals,omitempty"`
	SuccessCheck string     `json:"successCheck"`
}

// Decision is one settled decision with its exact value. Delegates apply the
// value; they do not re-derive it.
type Decision struct {
	Summary string `json:"summary"`
	Value   string `json:"value"`
}

// BriefResult is the outcome of one brief. The summary is untrusted
// worker/agent output — a claim, never validation input. Commit is the
// trusted local integration commit recorded after the artifact passed §5
// validation and the broker confirmed publication; it is empty when the
// brief integrated no changes. A result can never publish anything.
type BriefResult struct {
	BriefID string `json:"briefID"`
	Summary string `json:"summary"`
	Commit  string `json:"commit,omitempty"`
}

// Validate checks a brief's structural invariants before registration: a
// brief without an identity, a role, an objective, or a success check is not
// dispatchable work. The ID must be a single URL path segment because the
// worker protocol carries operation IDs derived from it.
func (b Brief) Validate() error {
	if strings.TrimSpace(b.ID) == "" {
		return errors.New(noticeBriefRequiresID)
	}
	if !isBriefID(b.ID) {
		return errors.New(noticeBriefIDAlphabet)
	}
	if strings.TrimSpace(b.Role) == "" {
		return errors.New(noticeBriefRequiresRole)
	}
	if strings.TrimSpace(b.Objective) == "" {
		return errors.New(noticeBriefRequiresObjective)
	}
	if strings.TrimSpace(b.SuccessCheck) == "" {
		return errors.New(noticeBriefRequiresCheck)
	}
	for _, decision := range b.Decisions {
		if strings.TrimSpace(decision.Summary) == "" || strings.TrimSpace(decision.Value) == "" {
			return errors.New(noticeBriefDecisionShape)
		}
	}
	return nil
}

// maxBriefIDLength caps brief IDs so composed operation IDs
// ("<kind>.<briefID>.<nonce>") stay within the worker protocol's 128-byte
// single path segment bound: "shell." (6) + 96 + "." (1) + 16 hex = 119.
const maxBriefIDLength = 96

// isBriefID reports whether the ID is a non-empty single URL path segment
// from a conservative alphabet, short enough to compose into operation IDs.
func isBriefID(id string) bool {
	if id == "" || len(id) > maxBriefIDLength {
		return false
	}
	for _, r := range id {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '-', r == '_':
		default:
			return false
		}
	}
	return true
}

// BriefRegistry is the run's brief ledger, owned by trusted control. It
// enforces the dedupe and cancellation-tombstone semantics of §5: one
// execution per brief ID, cancellation final — any later dispatch or retry
// with a cancelled ID is rejected regardless of what any worker saw.
type BriefRegistry struct {
	mu      sync.Mutex
	briefs  map[string]Brief
	order   []string
	tombs   map[string]struct{}
	results map[string]BriefResult
	// terminal holds briefs whose work unit ended without a recorded result
	// (a failed session or integration). A terminal brief is spent, not
	// in flight; it never becomes a checkpoint entry.
	terminal map[string]struct{}
}

// NewBriefRegistry returns an empty ledger.
func NewBriefRegistry() *BriefRegistry {
	return &BriefRegistry{
		briefs:   make(map[string]Brief),
		tombs:    make(map[string]struct{}),
		results:  make(map[string]BriefResult),
		terminal: make(map[string]struct{}),
	}
}

// RecordResult binds the delegate's actual result to its stable brief ID.
// The result is untrusted data retained for the coordinator's own
// publication plan; recording it never advances any status.
func (r *BriefRegistry) RecordResult(briefID string, result BriefResult) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.briefs[briefID]; !ok {
		return
	}
	result.BriefID = briefID
	r.results[briefID] = result
	r.terminal[briefID] = struct{}{}
}

// MarkTerminal records that a registered brief's work unit ended without a
// recorded result — a failed session, integration, or durable write. The
// brief is spent (its ID is never reusable) and no longer in flight: a
// soft-stop exit waits on work that may still land, not on briefs that
// already ended in failure.
func (r *BriefRegistry) MarkTerminal(briefID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.briefs[briefID]; !ok {
		return
	}
	r.terminal[briefID] = struct{}{}
}

// HasInFlight reports whether any registered brief has reached no terminal
// state — neither a recorded result nor an end in failure. It includes a
// brief still inside packAndIntegrate: the soft-stop run loop exits only
// after the last in-flight brief resolves.
func (r *BriefRegistry) HasInFlight() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, id := range r.order {
		if _, ok := r.results[id]; ok {
			continue
		}
		if _, ok := r.terminal[id]; ok {
			continue
		}
		return true
	}
	return false
}

// Result returns the recorded result for a brief, if any.
func (r *BriefRegistry) Result(briefID string) (BriefResult, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	result, ok := r.results[briefID]
	return result, ok
}

// BriefHandoffEntry is one registered brief as the structured budget handoff
// (#901) reads it: the brief's contract data plus, when one was recorded,
// its result. A registered brief with no result and no cancellation tomb
// ended unfinished; a tombstoned brief was deliberately cancelled; a brief
// that ended in failure recorded no result (#941).
type BriefHandoffEntry struct {
	ID        string
	Role      string
	Objective string
	Decisions []Decision
	Result    *BriefResult
	Cancelled bool
	Failed    bool
}

// HandoffEntries snapshots the ledger in registration order for the budget
// handoff renderer (#901). It reads the same state the checkpoint and the
// soft-stop wait read; it advances nothing.
func (r *BriefRegistry) HandoffEntries() []BriefHandoffEntry {
	r.mu.Lock()
	defer r.mu.Unlock()
	entries := make([]BriefHandoffEntry, 0, len(r.order))
	for _, id := range r.order {
		brief := r.briefs[id]
		_, tomb := r.tombs[id]
		_, term := r.terminal[id]
		entry := BriefHandoffEntry{ID: brief.ID, Role: brief.Role, Objective: brief.Objective, Decisions: brief.Decisions, Cancelled: tomb}
		if result, ok := r.results[id]; ok {
			entry.Result = &result
		} else {
			// A tomb wins: cancelling an in-flight brief also ends tomb+terminal
			// when its work unit returns, and the ledger keeps no order between flags.
			entry.Failed = term && !tomb
		}
		entries = append(entries, entry)
	}
	return entries
}

// Register records a new brief. A duplicate ID is rejected without any
// worker contact.
func (r *BriefRegistry) Register(brief Brief) (Brief, error) {
	if err := brief.Validate(); err != nil {
		return Brief{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.briefs[brief.ID]; ok {
		return Brief{}, fmt.Errorf("%w: %s", ErrDuplicateBrief, brief.ID)
	}
	r.briefs[brief.ID] = brief
	r.order = append(r.order, brief.ID)
	return brief, nil
}

// Cancel tombstones a registered brief and reports whether a worker
// operation for it may still be live (the caller reconciles that operation).
func (r *BriefRegistry) Cancel(briefID string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.briefs[briefID]; !ok {
		return false, fmt.Errorf("%w: %s", ErrBriefUnknown, briefID)
	}
	r.tombs[briefID] = struct{}{}
	return true, nil
}

// Cancelled reports whether a brief ID is tombstoned.
func (r *BriefRegistry) Cancelled(briefID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.tombs[briefID]
	return ok
}

// settledStateBlock renders the brief's settled state — the decisions the
// delegate applies exactly and the files it owns — inside briefText. The
// pinned brief is the settled state's only carrier: compaction never
// digests pinned messages, so a re-derived decision would mean the delegate
// ignored its task, not that summarization lost it. Only a brief has
// settled state.
func settledStateBlock(brief Brief) string {
	var b strings.Builder
	if len(brief.Decisions) > 0 {
		b.WriteString("\nSettled decisions (apply exactly, do not re-derive):")
		for _, d := range brief.Decisions {
			fmt.Fprintf(&b, "\n- %s: %s", d.Summary, d.Value)
		}
	}
	if len(brief.OwnedFiles) > 0 {
		b.WriteString("\nOwned files: " + strings.Join(brief.OwnedFiles, ", "))
	}
	return b.String()
}

// BriefIDs returns every registered brief ID in registration order.
func (r *BriefRegistry) BriefIDs() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.order...)
}

// CompletedBriefs renders the durable checkpoint record (§7): every brief
// with a recorded result, in registration order. The summary is the untrusted
// outcome text retained for recovery; the commit is the integration commit
// whose publication the broker confirmed. It is exactly the existing
// Checkpoint shape — plan plus ordered completedBriefs — with no new fields.
func (r *BriefRegistry) CompletedBriefs() []courierv1alpha1.Brief {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []courierv1alpha1.Brief
	for _, id := range r.order {
		if result, ok := r.results[id]; ok {
			out = append(out, courierv1alpha1.Brief{ID: id, Summary: result.Summary, Commit: result.Commit})
		}
	}
	return out
}

// SeedCompleted restores the briefs a resumed run inherited from a durable
// checkpoint (#934). Each seeded brief is spent, not in flight: its ID is
// registered, its result is recorded, and the ledger holds no work of it —
// so the run's own checkpoints keep the earlier work and a re-dispatch of a
// seeded ID is refused as the duplicate it is. The checkpoint carries a
// brief's identity, outcome, and commit, not its contract, so the seeded
// entry holds that identity alone.
func (r *BriefRegistry) SeedCompleted(checkpoint *courierv1alpha1.Checkpoint) {
	if checkpoint == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, brief := range checkpoint.CompletedBriefs {
		id := strings.TrimSpace(brief.ID)
		if id == "" {
			continue
		}
		if _, ok := r.briefs[id]; ok {
			continue
		}
		r.briefs[id] = Brief{ID: id}
		r.order = append(r.order, id)
		r.results[id] = BriefResult{BriefID: id, Summary: brief.Summary, Commit: brief.Commit}
		r.terminal[id] = struct{}{}
	}
}

// newOpID mints a fresh operation ID: unique within the run across retries
// and pod restarts, single URL path segment, carrying the kind and the brief
// it belongs to (empty for coordinator-level work).
func newOpID(kind, briefID string) string {
	nonce := make([]byte, 8)
	if _, err := rand.Read(nonce); err != nil {
		panic("harness: entropy unavailable")
	}
	if briefID == "" {
		return fmt.Sprintf("%s.%s", kind, hex.EncodeToString(nonce))
	}
	return fmt.Sprintf("%s.%s.%s", kind, briefID, hex.EncodeToString(nonce))
}
