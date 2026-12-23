// Package precondition computes the digest that binds a guarded operator
// action to the target state its caller confirmed. The console mints the
// token over the read model's projection of a run and re-checks it at submit
// time; the operator action API recomputes it over the authoritative run
// object before writing the request annotation. Both sides feed the same four
// canonical values — phase, restart count, head, and phase-entry stamp — so a
// token confirmed at one boundary is the token checked at the other.
//
// The token is a change detector, not a credential: every input is a value
// the operator already sees on the confirmation page, and the action API's
// own guards (phase eligibility, fencing, idempotency) still decide every
// request.
package precondition

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
)

// Token is the hex-encoded SHA-256 digest of the four canonical values,
// NUL-joined in a fixed order. Callers must pass the same canonical form on
// both sides: the phase and head as projected strings, the restart count as
// recorded, and the phase-entry stamp as its JSON rendering — empty when the
// run records none, matching the omitted wire field.
func Token(phase string, restarts int, headSHA string, phaseEnteredAt string) string {
	sum := sha256.Sum256([]byte(phase + "\x00" + strconv.Itoa(restarts) + "\x00" + headSHA + "\x00" + phaseEnteredAt))
	return hex.EncodeToString(sum[:])
}
