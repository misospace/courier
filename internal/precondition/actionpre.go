// Package precondition computes the digest that binds a guarded operator
// action to the target state its caller confirmed. The console mints the
// token over the read model's projection of a run and re-checks it at submit
// time; the operator action API recomputes it over the authoritative run
// object before writing the request annotation. Both sides feed the same four
// canonical values — phase, restart count, head, and phase-entry stamp — so a
// token confirmed at one boundary is the token checked at the other.
//
// Two token generations exist. The legacy attempt token is the digest of those
// four attempt values alone: it detects a run whose attempt state moved on,
// but it cannot tell one request from another, so a delayed duplicate of a
// superseded request still satisfies it. The versioned lineage token binds the
// same four attempt values to the lineage of the request the confirmation was
// prepared against, so a delayed duplicate cannot re-arm or clobber a newer
// request for the same attempt.
//
// The generations are negotiated by the token's own shape, not by a flag: a
// lineage token carries the LineageTokenPrefix, and a caller that sends no
// versioned token is on the legacy wire, whose behavior is exactly what it
// was before lineage binding existed. A request is therefore never refused for
// a precondition the caller could not have known to send.
//
// A token is a change detector, not a credential: every input is a value the
// operator already sees on the confirmation page, and the action API's own
// guards (phase eligibility, fencing, idempotency) still decide every
// request.
package precondition

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
	"time"
)

// The action verbs the lineage digest is domain-separated over. They name the
// operator action API's verbs, so the same request ID under two actions yields
// two lineages.
const (
	ActionRetry    = "retry"
	ActionSoftStop = "soft-stop"
)

// LineageTokenPrefix marks a versioned, lineage-bound precondition token. A
// token carrying it is checked against the run's attempt state bound to the
// action's current request lineage; a token without it is the legacy attempt
// token and keeps the attempt-state-only check.
const LineageTokenPrefix = "v2:"

// PreconditionVersion is the wire generation the lineage-bound token belongs
// to. The operator action API reports it from its capabilities endpoint: a
// reported version at or above this number means the API understands the
// versioned token, and a sender may mint one; a lower, absent, or failed report
// keeps the sender on the legacy wire. The read API and the action API are
// separate services, so each answers its own capability independently.
const PreconditionVersion = 2

// The digest domains. Each keeps its digest bytes disjoint from the others', so
// no lineage can be mistaken for an attempt token and no lineage token for an
// attempt token.
const (
	lineageDomain      = "courier/lineage/v1"
	lineageTokenDomain = "courier/precondition/v2"
)

// Token is the hex-encoded SHA-256 digest of the four canonical values,
// NUL-joined in a fixed order. Callers must pass the same canonical form on
// both sides: the phase and head as projected strings, the restart count as
// recorded, and the phase-entry stamp as its JSON rendering — empty when the
// run records none, matching the omitted wire field.
//
// This is the legacy attempt token. It binds an action to the attempt state
// its caller reviewed and is what the wire carried before lineage binding
// existed; a caller that still sends it gets the attempt-state-only check.
func Token(phase string, restarts int, headSHA string, phaseEnteredAt string) string {
	sum := sha256.Sum256([]byte(phase + "\x00" + strconv.Itoa(restarts) + "\x00" + headSHA + "\x00" + phaseEnteredAt))
	return hex.EncodeToString(sum[:])
}

// Lineage is the opaque lineage identifier of one request: the hex-encoded
// SHA-256 digest of the action and the request ID, domain-separated so the
// same ID under two actions yields two lineages.
//
// It never returns the raw request ID, and it is never empty: a request that
// does not exist yet still has the lineage of "no request", which is what a
// confirmation prepared before any request exists binds to.
func Lineage(action, requestID string) string {
	sum := sha256.Sum256([]byte(lineageDomain + "\x00" + action + "\x00" + requestID))
	return hex.EncodeToString(sum[:])
}

// LineageWithGeneration binds a lineage to one acceptance occurrence: with an
// empty generation it is exactly Lineage; otherwise it hashes the generation
// under a distinct marker, so re-accepting the same request ID yields a
// different lineage.
func LineageWithGeneration(action, requestID, generation string) string {
	if generation == "" {
		return Lineage(action, requestID)
	}
	sum := sha256.Sum256([]byte(lineageDomain + "\x00" + action + "\x00" + requestID + "\x00gen:" + generation))
	return hex.EncodeToString(sum[:])
}

// LineageToken is the versioned precondition digest: the four canonical
// attempt values plus the request's lineage, hashed under a versioned domain
// and prefixed so the action API can tell it from a legacy attempt token.
//
// The lineage is what makes a delayed duplicate of a superseded request
// fail: the same attempt state under a newer request's lineage is a different
// token, so the older confirmation no longer satisfies the check.
func LineageToken(phase string, restarts int, headSHA, phaseEnteredAt, lineage string) string {
	sum := sha256.Sum256([]byte(lineageTokenDomain + "\x00" + phase + "\x00" + strconv.Itoa(restarts) + "\x00" + headSHA + "\x00" + phaseEnteredAt + "\x00" + lineage))
	return LineageTokenPrefix + hex.EncodeToString(sum[:])
}

// IsLineageToken reports whether a token is a versioned lineage-bound token.
// A caller that sends one is asking for the lineage-bound check; a caller that
// sends none is on the legacy wire.
func IsLineageToken(token string) bool {
	return strings.HasPrefix(token, LineageTokenPrefix)
}

// EncodeAcceptedRequest renders a last-accepted annotation value: the
// acceptance instant, then the request ID. The stamp orders this memory
// against the controller-retained status ID, whose own stamp records when
// the controller observed the live annotation: without a stamp on both
// sides, a kubectl write observed by the controller cannot be ordered
// against an API acceptance, and one memory would always outrank the other
// regardless of which write was newer. The first '#' separates the stamp
// from the ID, so an ID may itself contain '#'.
func EncodeAcceptedRequest(requestID string, at time.Time) string {
	return at.UTC().Format(time.RFC3339Nano) + "#" + requestID
}

// EncodeAcceptedRequestWithSequence renders a last-accepted annotation value
// carrying the resource version of the read that supplied the write: the
// sequence is the primary ordering key against the retained memory's
// sequence, with the stamp as fallback for values that carry no sequence.
// The sequence rides on the stamp as `+s<seq>`: a UTC RFC3339Nano stamp
// never contains '+', so no legacy ID can be mistaken for a sequenced value.
func EncodeAcceptedRequestWithSequence(requestID string, at time.Time, sequence string) string {
	if sequence == "" {
		return EncodeAcceptedRequest(requestID, at)
	}
	return at.UTC().Format(time.RFC3339Nano) + "+s" + sequence + "#" + requestID
}

// DecodeStamp parses a retained status stamp. It carries sub-second
// precision, unlike metav1.Time's second-precision serialization, so a
// retained observation can be ordered against a stamped acceptance made
// within the same second. An absent or malformed stamp is unstamped.
func DecodeStamp(value string) (time.Time, bool) {
	at, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return time.Time{}, false
	}
	return at.UTC(), true
}

// EncodeStamp renders a retained status stamp at sub-second precision.
func EncodeStamp(at time.Time) string {
	return at.UTC().Format(time.RFC3339Nano)
}

// DecodeAcceptedRequest parses a last-accepted annotation value. A stamped
// value yields its ID and stamp; a plain value written before stamping
// existed yields the value itself with a zero stamp, which the ordering
// below treats as unstamped rather than as an instant.
func DecodeAcceptedRequest(value string) (string, time.Time, bool) {
	id, at, stamped, _, _ := DecodeAcceptedRequestSequence(value)
	return id, at, stamped
}

// DecodeAcceptedRequestSequence parses a last-accepted annotation value,
// including the sequenced form `stamp+s<seq>#id`. A `+s<seq>` suffix on the
// stamp (never present in a UTC RFC3339Nano stamp) marks a sequenced
// value; otherwise the value is the legacy `stamp#id` form, so an ID
// containing '#' round-trips. A malformed stamp makes the whole value an
// unstamped ID.
func DecodeAcceptedRequestSequence(value string) (id string, at time.Time, stamped bool, sequence string, sequencePresent bool) {
	stamp, rest, ok := strings.Cut(value, "#")
	if !ok {
		return value, time.Time{}, false, "", false
	}
	if base, seq, ok := strings.Cut(stamp, "+s"); ok {
		if _, err := strconv.ParseUint(seq, 10, 64); err == nil {
			if parsed, err := time.Parse(time.RFC3339Nano, base); err == nil {
				return rest, parsed.UTC(), true, seq, true
			}
		}
	}
	parsed, err := time.Parse(time.RFC3339Nano, stamp)
	if err != nil {
		return value, time.Time{}, false, "", false
	}
	return rest, parsed.UTC(), true, "", false
}

// OccurrenceGeneration binds a resolved request ID to the latest write
// sequence known for it. When at least one memory names the resolved ID,
// the higher of the two memories' sequences wins: a later observation or
// acceptance of a different ID carries a higher sequence than the original
// acceptance of the resolved ID, so restoring the resolved ID afterwards
// yields a different generation instead of resurrecting its original
// lineage. Unsequenced or absent sequences contribute nothing; when no
// memory names the resolved ID there is no occurrence to bind, and the
// caller falls back to the ID-only lineage.
func OccurrenceGeneration(acceptedID, acceptedSeq, retainedID, retainedSeq, resolvedID string) string {
	if resolvedID == "" || (acceptedID != resolvedID && retainedID != resolvedID) {
		return ""
	}
	acceptedNum, acceptedErr := strconv.ParseUint(acceptedSeq, 10, 64)
	retainedNum, retainedErr := strconv.ParseUint(retainedSeq, 10, 64)
	// Both memories sequenced: the higher sequence names the latest write
	// known for either ID, so it distinguishes the resolved occurrence
	// from any earlier one.
	if acceptedErr == nil && retainedErr == nil {
		if acceptedNum > retainedNum {
			return acceptedSeq
		}
		return retainedSeq
	}
	// Only one memory sequenced: trust it only when it names the resolved
	// ID. An unsequenced memory cannot be ordered against it, so a
	// sequenced memory naming another ID proves nothing about this one.
	if acceptedErr == nil && acceptedID == resolvedID {
		return acceptedSeq
	}
	if retainedErr == nil && retainedID == resolvedID {
		return retainedSeq
	}
	return ""
}

// NewerRequestIDSequenced orders two memories by write sequence when both
// carry one: a committed write's read resource version strictly orders
// against any later committed write's. Equal or single sequences fall back
// to the stamp ordering in NewerRequestID.
func NewerRequestIDSequenced(accepted, retained, acceptedSeq, retainedSeq string, acceptedAt, retainedAt time.Time, acceptedStamped, retainedStamped bool) string {
	if accepted == "" || retained == "" {
		return NewerRequestID(accepted, retained, acceptedAt, retainedAt, acceptedStamped, retainedStamped)
	}
	acceptedNum, acceptedErr := strconv.ParseUint(acceptedSeq, 10, 64)
	retainedNum, retainedErr := strconv.ParseUint(retainedSeq, 10, 64)
	if acceptedErr == nil && retainedErr == nil && acceptedNum != retainedNum {
		if acceptedNum > retainedNum {
			return accepted
		}
		return retained
	}
	return NewerRequestID(accepted, retained, acceptedAt, retainedAt, acceptedStamped, retainedStamped)
}

// NewerRequestID names the current request from two stamped memories: the
// last-accepted annotation and the controller-retained status ID. The
// later stamp wins. When exactly one memory is stamped, it wins over an
// unstamped one, which can only predate stamping. With neither stamped,
// the accepted annotation keeps its historical precedence, so values
// written before stamping behave exactly as before. A tie between two
// stamps prefers the retained ID: an observation proves a live value
// existed at that instant. An empty ID never wins.
func NewerRequestID(accepted, retained string, acceptedAt, retainedAt time.Time, acceptedStamped, retainedStamped bool) string {
	switch {
	case accepted == "":
		return retained
	case retained == "":
		return accepted
	case acceptedStamped && !retainedStamped:
		return accepted
	case retainedStamped && !acceptedStamped:
		return retained
	case acceptedStamped && retainedStamped:
		if retainedAt.After(acceptedAt) || retainedAt.Equal(acceptedAt) {
			return retained
		}
		return accepted
	default:
		return accepted
	}
}
