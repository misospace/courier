package harness

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/misospace/courier/internal/protocol"
)

// maxTrackedReceipts bounds how many check receipts the registry retains.
// The bound is a memory bound on control-side bookkeeping, not a work limit:
// evicted keys simply re-dispatch on their next request.
const maxTrackedReceipts = 32

// checkReceipt is the tracked record of one completed check dispatch. The
// tails are exactly the bounded tails the worker returned — they are never
// truncated further and never grown here.
type checkReceipt struct {
	opID       string
	command    string
	tip        string
	envDigest  string
	gen        uint64
	status     string
	exitCode   int
	stdoutTail string
	stderrTail string
}

// reusable reports whether a repeat request at the same state key may be
// served from this receipt without re-executing. Only a completed run is
// reusable (completedRun): a cancelled dispatch and a run that never
// produced an exit status stay recorded for observability, and a repeat
// request at their key is a miss that reruns. A completed run with a
// nonzero exit code is reusable — an unchanged failing suite is reprinted,
// never rerun, and never presented as passing.
func (r *checkReceipt) reusable() bool {
	return completedRun(r.status, r.exitCode)
}

// completedRun reports whether a worker result records an invocation that
// ran to completion and produced its own exit status. The worker reports a
// nonzero exit as ResultFailed (protocol runTask), so a failing exit is a
// completed run and real evidence, not a dispatch failure. ResultFailed
// carrying the sentinel exit code -1 — never started, killed by a signal,
// or rejected before execution — is the shape that is not evidence: the
// run produced no exit status of its own. A completion downgraded to
// ResultFailed over an unreadable artifact keeps its real exit status and
// stays evidence: the command ran, and a stored receipt must yield to it.
// Cancellation is never evidence.
func completedRun(status string, exitCode int) bool {
	switch status {
	case protocol.ResultCompleted:
		return true
	case protocol.ResultFailed:
		// A real exit status is 0..255; -1 is the worker's sentinel for a
		// run that never produced one.
		return exitCode >= 0
	default:
		return false
	}
}

// checkEntry holds one state key's tracked check: an in-flight dispatch
// signals completion by closing done, and the receipt lands just before the
// close. A nil receipt on a closed entry means the dispatch never produced a
// result.
type checkEntry struct {
	key     string
	receipt *checkReceipt
	done    chan struct{}
}

// checkOutcome is one recorded check's terminal status, its exit code, and
// the integration tip the check ran against.
type checkOutcome struct {
	status   string
	exitCode int
	tip      string
}

// outcomes returns the registry's recorded check outcomes for one integration
// tip, in dispatch order: the status and exit code every check that ran
// against that tip recorded. A check that ran against another tip validated
// another state, so it is not an outcome for this one. A dispatch that never
// produced a result contributes no outcome — it never ran to an exit status,
// so it is neither a completed run nor a pass.
func (r *checkRegistry) outcomes(tip string) []checkOutcome {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]checkOutcome, 0, len(r.order))
	for _, key := range r.order {
		entry, ok := r.entries[key]
		if !ok || entry.receipt == nil || entry.receipt.tip != tip {
			continue
		}
		out = append(out, checkOutcome{status: entry.receipt.status, exitCode: entry.receipt.exitCode, tip: entry.receipt.tip})
	}
	return out
}

// checkRegistry tracks check receipts by state key. The registry is what
// makes concurrent runCheck calls safe: the first caller at a key installs
// the active entry before dispatching, so every other caller with the same
// key waits on its done channel instead of dispatching a second operation.
// The registry is coordinator-memory-only by design: receipts are scoped to
// the coordinator incarnation, and a relaunched incarnation has no session
// memory of earlier requests plus a fresh generation counter, so a
// cross-restart receipt could never be soundly served (see checkStateKey).
type checkRegistry struct {
	mu      sync.Mutex
	order   []string
	entries map[string]*checkEntry
	// waitHook, when non-nil, receives one value when a claim returns
	// claimActive — the caller is committed to waiting on that entry's
	// done channel. Test-only observability of the in-flight-sharing
	// window; the send never blocks, so a test that stops receiving
	// cannot deadlock the registry's callers.
	waitHook chan string
}

func newCheckRegistry() *checkRegistry {
	return &checkRegistry{entries: make(map[string]*checkEntry)}
}

// claimOutcome classifies what a claim found at a state key.
type claimOutcome int

const (
	// claimReuse: a reusable terminal receipt exists at the key.
	claimReuse claimOutcome = iota
	// claimActive: a dispatch is in flight at the key; wait on its done.
	claimActive
	// claimFresh: no reusable receipt and no in-flight dispatch; the caller
	// owns the installed active entry and must dispatch.
	claimFresh
)

// claim classifies the key and, on a miss, installs a fresh active entry.
// A terminal entry whose receipt is not reusable (cancelled, worker-failed,
// or a failed launch with no receipt) is replaced: the new active entry
// takes the key, and any waiter still holding the old entry serves the old
// receipt. A forced claim (an explicit invalidation of the stored receipt)
// treats a terminal entry the same way — a receipt the caller doubted is
// replaced even when it was reusable, and if the forced dispatch then fails
// to launch, no receipt remains and the next request reruns, exactly like
// missing evidence. An in-flight dispatch is still waited on, so a duplicate
// launch never happens.
func (r *checkRegistry) claim(key string, force bool) (*checkEntry, claimOutcome) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if entry, ok := r.entries[key]; ok {
		select {
		case <-entry.done:
			if !force && entry.receipt != nil && entry.receipt.reusable() {
				return entry, claimReuse
			}
		default:
			if r.waitHook != nil {
				select {
				case r.waitHook <- key:
				default:
				}
			}
			return entry, claimActive
		}
	}
	entry := &checkEntry{key: key, done: make(chan struct{})}
	r.install(key, entry)
	return entry, claimFresh
}

// invalidate drops the terminal entry at the key, if any, so the next claim
// dispatches fresh. It is the concrete-concern invalidation path: fresher
// evidence exists or the stored receipt is no longer trusted. An in-flight
// entry is left alone — its dispatch is real evidence in progress, and
// dropping it would strand its waiters.
func (r *checkRegistry) invalidate(key string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.entries[key]
	if !ok {
		return
	}
	select {
	case <-entry.done:
		delete(r.entries, key)
		r.dropOrder(key)
	default:
	}
}

// complete records the entry's terminal outcome and closes its done channel,
// waking every waiter. A nil receipt records a failed launch. The registry
// is then bounded: when the map holds more entries than the receipt cap, the
// oldest terminal entries are evicted — never an active one, whose dispatch
// a waiter is still relying on.
func (r *checkRegistry) complete(entry *checkEntry, receipt *checkReceipt) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry.receipt = receipt
	close(entry.done)
	for len(r.entries) > maxTrackedReceipts {
		evicted := false
		for _, key := range r.order {
			candidate := r.entries[key]
			if candidate == entry {
				continue
			}
			select {
			case <-candidate.done:
				delete(r.entries, key)
				r.dropOrder(key)
				evicted = true
			default:
			}
			if evicted {
				break
			}
		}
		if !evicted {
			break
		}
	}
}

// install puts the entry at the key, recency-ordered: a replaced key moves to
// the end of the ordering slice, so eviction always removes the least
// recently tracked terminal entry.
func (r *checkRegistry) install(key string, entry *checkEntry) {
	if _, ok := r.entries[key]; ok {
		r.dropOrder(key)
	}
	r.entries[key] = entry
	r.order = append(r.order, key)
}

func (r *checkRegistry) dropOrder(key string) {
	for i, candidate := range r.order {
		if candidate == key {
			r.order = append(r.order[:i], r.order[i+1:]...)
			return
		}
	}
}

// runCheck executes one tracked check on the sandbox worker. The check's
// identity at the registry is the exact command bytes together with the
// snapshot tip — the workspace state it ran against. Each receipt also
// records the snapshot generation it ran against, and the serve-time guard
// refuses receipts from an older generation: any coordinator-driven
// workspace mutation is witnessed by a materialization bump, so an
// intervening materialization means the workspace no longer holds the state
// the receipt describes. An identical command with no materialization since
// the receipt's run serves the saved receipt without a second dispatch. Like
// runShell this is coordinator-only, binds to the synthetic "control" work
// unit, and dispatches over the signed protocol onto the untrusted worker.
func (c *Coordinator) runCheck(ctx context.Context, call ToolCall, briefID string, result ToolResult) ToolResult {
	if c.worker == nil {
		result.IsError = true
		result.Content = noticeNoWorker
		return result
	}
	if briefID == "" {
		briefID = "control"
	}
	var args struct {
		Command string `json:"command"`
		Refresh bool   `json:"refresh"`
	}
	if err := json.Unmarshal([]byte(call.Arguments), &args); err != nil || strings.TrimSpace(args.Command) == "" {
		result.IsError = true
		result.Content = noticeCheckArgs
		return result
	}
	if strings.ContainsRune(args.Command, '\x00') {
		// An embedded NUL byte cannot survive the exec boundary: the
		// argument would reach sh truncated at the NUL, so the program
		// executed would not be the one this identity records.
		result.IsError = true
		result.Content = noticeCheckNUL
		return result
	}
	// Rendering the snapshot is non-destructive: it re-renders the bundle
	// from the integration head and answers its tip, uploading and unpacking
	// nothing. The registry claim below strictly precedes the destructive
	// materialization, so a caller that joins an in-flight equivalent check
	// performs no upload-unpack and cannot reset the workspace the running
	// check validates.
	snap, err := c.renderSnapshot(ctx)
	if err != nil {
		result.IsError = true
		result.Content = safeToolError(err)
		return result
	}
	// The identity is the exact command bytes because the task runs as
	// `sh -c <command>`: no tokenization can witness what sh will execute,
	// and a quote-resolved form aliases distinct programs — `echo "$HOME"`
	// and `echo '$HOME'` tokenize alike but expand differently. Exact
	// bytes plus state is the complete identity; any future canonical form
	// must prove semantic equivalence, not merely collapse formatting.
	command := args.Command
	key := checkStateKey(command, snap.Tip)

	// A forced request is the concrete-concern invalidation path (#635): the
	// caller doubts the stored receipt, so it is ignored and replaced by a
	// fresh dispatch. An in-flight dispatch is still shared — a concern
	// never justifies a duplicate launch.
	//
	// The loop serves or replaces: a reusable terminal receipt is served
	// only while the snapshot generation is unchanged, and a completed
	// in-flight dispatch is served only under the same guard; a stale
	// receipt is force-re-claimed (replacing the stale terminal entry, or
	// joining an in-flight replacement) until a servable outcome or a
	// fresh claim is reached.
	entry, outcome := c.checks.claim(key, args.Refresh)
	for {
		switch outcome {
		case claimReuse:
			// Serve-time generation guard: the receipt recorded the
			// snapshot generation it ran against. If any materialization
			// has run since — an intervening control shell, delegate
			// materialization, or other check dispatch — the shared
			// workspace was reset and re-established, so worker-side
			// mutation from the receipt's era was wiped and the
			// workspace no longer holds the state the receipt describes.
			// A receipt from an older generation describes a state that
			// no longer exists; re-claim with force to replace the
			// stale terminal entry.
			//
			// The writes the completed check itself left behind are
			// different: they exist without a generation bump, but no
			// evidence can observe them. The reuse path executes
			// nothing, and every later evidence producer dispatches only
			// after the materialization that resets the workspace first,
			// so the writes cannot reach a later dispatch's observation.
			// A fresh dispatch at this key would itself re-materialize
			// before running, so a served receipt describes exactly what
			// a fresh dispatch would have measured; the only
			// nondeterminism reuse inherits is the command's own, the
			// same class any test cache carries. A coordinator that
			// doubts a receipt anyway has refresh:true.
			//
			// The two-step re-claim is safe even though each claim takes
			// the registry mutex independently: a non-forced claim cannot
			// displace a terminal reusable entry, so the entry observed
			// in the first claim is necessarily the one the forced claim
			// replaces — no concurrent claim can interpose a different
			// terminal entry between the two steps — and concurrent
			// forced claimants share the resulting in-flight entry, so a
			// duplicate launch never happens.
			//
			// The environment needs no separate guard: it is settled by
			// the same materialization that bumps the generation, so
			// generation equality implies environment equality. The
			// receipt's envDigest stays recorded for observability.
			if entry.receipt.gen == c.currentSnapshotGen() {
				return renderCheckResult(entry.receipt, false, result)
			}
		case claimActive:
			select {
			case <-entry.done:
			case <-ctx.Done():
				result.IsError = true
				result.Content = safeToolError(ctx.Err())
				return result
			}
			if entry.receipt == nil {
				// The winner's dispatch never produced a result; its own
				// tool result already carries the sanitized failure. Serve
				// a fixed error here rather than dispatching a second
				// operation.
				result.IsError = true
				result.Content = noticeCheckLaunchFailed
				return result
			}
			// The same generation guard applies to a served wait: the
			// state diverged mid-flight — a materialization ran while this
			// check was in flight — so the landed receipt describes a
			// state that no longer exists and rerunning is the sound
			// answer.
			if entry.receipt.gen == c.currentSnapshotGen() {
				return renderCheckResult(entry.receipt, false, result)
			}
		default:
			// claimFresh: this caller owns the key's active entry. Only
			// now — after the claim — run the destructive
			// materialization: every other caller at this key has either
			// joined the in-flight entry or been served the receipt, so
			// none of them can re-materialize the workspace while this
			// check executes against it.
			if err := c.materializeSnapshot(ctx, briefID, snap); err != nil {
				// A failed launch leaves no receipt: the next request at
				// this key reruns, exactly like missing evidence.
				c.checks.complete(entry, nil)
				result.IsError = true
				result.Content = safeToolError(err)
				return result
			}
			// Capture the state this dispatch runs against immediately
			// after the materialization that produced it: the generation
			// and the applied environment are settled by that
			// materialization, and recording them here — not after the
			// await — keeps the receipt's identity exactly what the run
			// started from.
			env := c.currentBootstrapEnv()
			gen := c.currentSnapshotGen()
			task := protocol.Task{Command: []string{"sh", "-c", args.Command}, Env: env}
			opID := newOpID("check", briefID)
			workerResult, err := c.dispatchAndAwait(ctx, opID, briefID, task)
			if err != nil {
				c.checks.complete(entry, nil)
				result.IsError = true
				result.Content = safeToolError(err)
				return result
			}
			receipt := &checkReceipt{
				opID:       opID,
				command:    command,
				tip:        snap.Tip,
				envDigest:  bootstrapEnvDigest(env),
				gen:        gen,
				status:     workerResult.Status,
				exitCode:   workerResult.ExitCode,
				stdoutTail: workerResult.StdoutTail,
				stderrTail: workerResult.StderrTail,
			}
			c.checks.complete(entry, receipt)
			return renderCheckResult(receipt, true, result)
		}
		entry, outcome = c.checks.claim(key, true)
	}
}

// renderCheckResult renders a receipt as the tool result. IsError follows the
// receipt: a nonzero exit code, or any terminal status other than a verified
// completion, is never presented as passing.
func renderCheckResult(receipt *checkReceipt, fresh bool, result ToolResult) ToolResult {
	var b strings.Builder
	verb := "reused"
	if fresh {
		verb = "fresh"
	}
	if receipt.exitCode != 0 || receipt.status != protocol.ResultCompleted {
		result.IsError = true
	}
	fmt.Fprintf(&b, "check receipt: %s op=%s exit=%d\n", verb, receipt.opID, receipt.exitCode)
	if receipt.status != protocol.ResultCompleted {
		fmt.Fprintf(&b, "status: %s\n", receipt.status)
	}
	if receipt.stdoutTail != "" {
		b.WriteString("stdout:\n" + receipt.stdoutTail + "\n")
	}
	if receipt.stderrTail != "" {
		b.WriteString("stderr:\n" + receipt.stderrTail + "\n")
	}
	result.Content = b.String()
	return result
}

// bootstrapEnvDigest digests the applied bootstrap environment delta in a
// canonical (sorted, NUL-joined) form, so a delta that changes in content or
// order invalidates every tracked receipt.
func bootstrapEnvDigest(env []string) string {
	sorted := append([]string(nil), env...)
	sort.Strings(sorted)
	return digestOf(strings.Join(sorted, "\x00"))
}

// checkStateKey digests the check's registry identity: the exact command
// bytes and the snapshot tip. Commands are keyed verbatim because the worker
// executes them through `sh -c`: only identical bytes guarantee an identical
// program, so no two spellings ever share a receipt. The NUL join is
// collision-free as written because tip is a hex digest that cannot carry
// one; a command carrying a NUL is rejected before the key is built.
//
// The full receipt identity needs one more coordinate than the key holds:
// the applied bootstrap environment. That environment is settled only by the
// destructive snapshot materialization that also produces the workspace, so
// keying on it pre-materialization would force every caller, including a
// joining waiter, to re-materialize the workspace underneath the in-flight
// check. Instead each receipt records the environment digest (for
// observability) and the snapshot generation it ran against, and the
// serve-time guard in runCheck refuses receipts from an older generation:
// every coordinator-driven workspace mutation is witnessed by a generation
// bump at the materialization that precedes or opens the mutating flow — a
// control shell or fresh check materializes per run, and a delegate brief
// materializes once for its whole epoch. "No materialization since the
// receipt's run" is therefore exactly "the workspace still holds the state
// the receipt describes". The keystone is that checks are coordinator-only
// and the coordinator pump is serial: a delegate epoch can never overlap a
// check receipt's lifetime, so no receipt exists inside an epoch whose
// mutations it does not describe. Generation equality implies environment
// equality, because the environment is settled by the same materialization
// that bumps the generation.
//
// The workspace half of the identity is sound because the workspace a check
// runs against is a pure function of the tip on the materialization path —
// a worktree change that does not change the tip cannot exist on the
// materialized workspace, because worker-side edits never survive the next
// unpack, and every relevant change reaches the workspace through artifact
// integration, which advances the tip. Re-materializations at an unchanged
// tip are what the generation guard exists for: they wipe worker-side
// mutation the tip does not capture, so a receipt from before such a
// materialization is refused even at the same tip.
//
// The completed check's own writes are the one worker-side mutation a
// generation bump does not witness, and they need no witness: no evidence
// can observe them, because the reuse path executes nothing and every later
// evidence producer materializes (and so wipes them) before its dispatch. A
// fresh dispatch at the same key would itself re-materialize before
// running, so a served receipt describes exactly what a fresh dispatch
// would have measured; the only nondeterminism reuse inherits is the
// command's own, the same class any test cache carries.
//
// Receipts are scoped to the coordinator incarnation, and persistence
// across incarnations would be unservable by construction, not merely
// unimplemented: a relaunched incarnation starts a fresh generation
// counter, has no session memory of any earlier request, and must
// materialize before its first dispatch, so a pre-restart receipt would be
// refused by the generation guard even if it had been persisted — the
// workspace it describes no longer exists. The receipt's durability is its
// bounded record over the incarnation's lifetime, not a cross-restart
// surface.
//
// The claim-ordering guarantee: the registry claim strictly precedes the
// destructive snapshot materialization in runCheck, so a caller that joins
// an in-flight equivalent check performs no upload-unpack and cannot mutate
// the workspace the running check validates.
//
// The dispatch carries no working directory and the worker runs every task in
// its fixed sanitized workspace root (protocol.WorkerConfig.WorkspaceDir), so
// cwd is a per-worker constant and the command-plus-state identity is
// complete as stands. If a cwd surface is ever added to the check tool or to
// protocol.Task, it must become part of this key — otherwise the same command
// string from a different directory would reuse a stale receipt. The same
// applies to any future surface that mutates undeclared worker-side state
// outside the workspace root: such state is worker-ephemeral, never part of
// the dispatched snapshot, and a receipt identity cannot vouch for it.
func checkStateKey(command, tip string) string {
	return digestOf(command + "\x00" + tip)
}

// digestOf is the canonical SHA-256 hex digest for registry keys.
func digestOf(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}
