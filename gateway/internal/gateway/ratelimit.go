package gateway

import (
	"sync"
	"time"
)

// maxBuckets caps limiter memory; beyond it idle buckets are evicted early.
const maxBuckets = 100_000

// rateLimiter is a per-key token bucket: rate tokens/s, up to burst.
type rateLimiter struct {
	mu      sync.Mutex
	rate    float64
	burst   float64
	buckets map[string]*bucket
}

type bucket struct {
	tokens float64
	last   time.Time
}

func newRateLimiter(rate, burst float64) *rateLimiter {
	return &rateLimiter{rate: rate, burst: burst, buckets: make(map[string]*bucket)}
}

func (l *rateLimiter) allow(key string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.buckets[key]
	if b == nil {
		if len(l.buckets) >= maxBuckets {
			l.gcLocked(now, time.Second)
		}
		b = &bucket{tokens: l.burst, last: now}
		l.buckets[key] = b
	}
	b.tokens = min(l.burst, b.tokens+now.Sub(b.last).Seconds()*l.rate)
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// gc forgets buckets that have been idle long enough to be full again.
func (l *rateLimiter) gc(now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.gcLocked(now, time.Duration(l.burst/l.rate*float64(time.Second)))
}

func (l *rateLimiter) gcLocked(now time.Time, idle time.Duration) {
	for k, b := range l.buckets {
		if now.Sub(b.last) >= idle {
			delete(l.buckets, k)
		}
	}
}

// volumeBudget is a single token bucket measured in lots: every visitor order
// spends its quantity. It bounds how much of the book visitors can sweep per
// second, all of them together, whatever their addresses.
type volumeBudget struct {
	mu          sync.Mutex
	rate, burst float64
	tokens      float64
	last        time.Time
}

func newVolumeBudget(rate, burst float64) *volumeBudget {
	return &volumeBudget{rate: rate, burst: burst, tokens: burst}
}

func (b *volumeBudget) take(n float64, now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.last.IsZero() {
		b.tokens = min(b.burst, b.tokens+now.Sub(b.last).Seconds()*b.rate)
	}
	b.last = now
	if b.tokens < n {
		return false
	}
	b.tokens -= n
	return true
}
