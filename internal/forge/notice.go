package forge

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
)

// StatusNoticeTypeReviewerFollowUp is the one trusted status-notice type a
// no-change settlement may exempt from its newer-feedback fence (#1206): the
// controller's bounded reviewer follow-up, the single production write Courier
// makes inside the settlement lifecycle itself. Every other Courier write — a
// needs-decision or external-blocker notice, a coverage handoff comment, a
// notice from another run or attempt — carries its own obligation or belongs to
// another context, and stays participant feedback however well it is marked.
const StatusNoticeTypeReviewerFollowUp = "reviewer-followup"

// statusNoticeMarkerKey is the marker's scope word: every trusted status
// notice carries it after CourierNoticeMarkerPrefix, so the executor's
// identity marker (a bare hex digest) and any ordinary comment never parse as
// one.
const statusNoticeMarkerKey = "status"

// StatusNoticeBinding is the structured identity of one Courier status notice:
// its type, the run, repository, and pull request it belongs to, the head
// commit it was published against, the generation that produced it, and a
// digest of the body that follows its marker line. A consumer verifies a
// notice against the context it holds by matching every field, so a marker
// text — forgeable on its own — never proves anything by shape alone.
type StatusNoticeBinding struct {
	// Type is the notice's scope word from the StatusNoticeType* vocabulary.
	Type string
	// RunID is the CoderRun name the notice was produced for.
	RunID string
	// Repo is the owner/repository the notice belongs to.
	Repo string
	// Ref is the issue/PR reference the notice targets.
	Ref int
	// Head is the PR head commit the notice was published against.
	Head string
	// At is the producing generation's identity, rendered RFC3339 UTC by the
	// producer from its own durable record.
	At string
	// Digest is the hex sha256 of the body that follows the marker line, so a
	// consumer can prove the body is the one the producer wrote, unchanged.
	Digest string
}

// StatusNoticeMarkerLine renders a status notice's exact first line. The
// fields are written in the fixed order ParseStatusNoticeBinding requires;
// every value is machine text and never a secret, so the marker survives
// redaction unchanged.
func StatusNoticeMarkerLine(binding StatusNoticeBinding) string {
	return CourierNoticeMarkerPrefix + statusNoticeMarkerKey +
		" type=" + binding.Type +
		" run=" + binding.RunID +
		" repo=" + binding.Repo +
		" pr=" + strconv.Itoa(binding.Ref) +
		" head=" + binding.Head +
		" at=" + binding.At +
		" digest=" + binding.Digest +
		" -->"
}

// ParseStatusNoticeBinding reports the structured identity a comment body's
// first-line marker carries. ok is false unless the first line is a Courier
// status notice marker with exactly the seven fixed-order fields — type, run,
// repo, pr, head, at, digest — each with a non-empty value, a reference of at
// least one in canonical decimal form, and a digest of exactly 64 lowercase
// hex characters. A malformed marker, a marker that is not the exact first
// line, the executor's bare-digest notice marker, or an ordinary comment all
// fail closed.
func ParseStatusNoticeBinding(body string) (StatusNoticeBinding, bool) {
	line, _, _ := strings.Cut(body, "\n")
	line = strings.TrimSuffix(line, "\r")
	prefix := CourierNoticeMarkerPrefix + statusNoticeMarkerKey + " "
	if !strings.HasPrefix(line, prefix) || !strings.HasSuffix(line, " -->") {
		return StatusNoticeBinding{}, false
	}
	payload := strings.TrimSuffix(strings.TrimPrefix(line, prefix), " -->")
	fields := strings.Split(payload, " ")
	if len(fields) != 7 {
		return StatusNoticeBinding{}, false
	}
	keys := [7]string{"type", "run", "repo", "pr", "head", "at", "digest"}
	values := [7]string{}
	for i, field := range fields {
		key, value, ok := strings.Cut(field, "=")
		if !ok || key != keys[i] || value == "" {
			return StatusNoticeBinding{}, false
		}
		values[i] = value
	}
	ref, err := strconv.Atoi(values[3])
	// The canonical decimal form is the only form a producer writes; a
	// zero-padded or signed spelling is not the binding this contract defines.
	if err != nil || ref < 1 || strconv.Itoa(ref) != values[3] {
		return StatusNoticeBinding{}, false
	}
	if !isLowercaseHexDigest(values[6]) {
		return StatusNoticeBinding{}, false
	}
	return StatusNoticeBinding{
		Type:   values[0],
		RunID:  values[1],
		Repo:   values[2],
		Ref:    ref,
		Head:   values[4],
		At:     values[5],
		Digest: values[6],
	}, true
}

// StatusNoticeDigest is the hex sha256 a producer records for the body that
// follows a notice's marker line.
func StatusNoticeDigest(body string) string {
	sum := sha256.Sum256([]byte(body))
	return hex.EncodeToString(sum[:])
}

// StatusNoticeBodyDigest reports the digest of the body that follows a notice
// body's marker line, so a consumer proves the body is the one the producer
// wrote. Everything after the marker line's first line break is the payload,
// byte for byte: an edited body digests differently and can never pass for the
// published notice.
func StatusNoticeBodyDigest(body string) string {
	_, payload, _ := strings.Cut(body, "\n")
	return StatusNoticeDigest(payload)
}

func isLowercaseHexDigest(value string) bool {
	if len(value) != 64 {
		return false
	}
	for _, r := range value {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}
