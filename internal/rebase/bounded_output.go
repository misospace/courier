package rebase

import "bytes"

// The capture bounds of the tool output a rebase attempt runs: the excess
// past a cap is discarded, and only the retained bytes are parsed or quoted.
const (
	maxBuildOutputBytes = 4 << 20
	maxToolStderrBytes  = 1 << 20
)

// cappedBuffer holds at most limit bytes and discards the rest, so one tool
// invocation cannot make the process hold its output without limit.
type cappedBuffer struct {
	buffer   bytes.Buffer
	limit    int
	overflow bool
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	if b.overflow {
		return len(p), nil
	}
	if b.buffer.Len()+len(p) > b.limit {
		if room := b.limit - b.buffer.Len(); room > 0 {
			b.buffer.Write(p[:room])
		}
		b.overflow = true
		return len(p), nil
	}
	return b.buffer.Write(p)
}

// Bytes returns the retained bytes.
func (b *cappedBuffer) Bytes() []byte { return b.buffer.Bytes() }

// String returns the retained bytes as a string.
func (b *cappedBuffer) String() string { return b.buffer.String() }
