package operatorapi

import (
	"math"
	"sync"
	"time"
)

// rateLimiter is a token bucket bounding one listener's action rate: tokens
// accrue at a fixed rate up to a burst capacity, and each admitted request
// takes one token. It is the temporal companion to the concurrency budget,
// which caps in-flight work but not the rate of serial requests.
type rateLimiter struct {
	mu       sync.Mutex
	tokens   float64
	capacity float64
	refill   float64
	last     time.Time
	now      func() time.Time
}

func newRateLimiter(perSecond float64, burst int, now func() time.Time) *rateLimiter {
	return &rateLimiter{
		tokens:   float64(burst),
		capacity: float64(burst),
		refill:   perSecond,
		last:     now(),
		now:      now,
	}
}

// allow takes one token when the bucket holds one and reports true; an empty
// bucket sheds the request without waiting, so a stalled caller never queues
// behind the cluster round trips.
func (l *rateLimiter) allow() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.tokens = math.Min(l.capacity, l.tokens+now.Sub(l.last).Seconds()*l.refill)
	l.last = now
	if l.tokens < 1 {
		return false
	}
	l.tokens--
	return true
}
