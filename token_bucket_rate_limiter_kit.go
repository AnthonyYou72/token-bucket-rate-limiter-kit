// Package tokenbucketrateLimiterKit implements a token bucket rate limiter.
//
// A token bucket allows bursts up to a fixed capacity while enforcing an
// average rate over time. Tokens are added at a constant rate; each operation
// removes one token. If no tokens are available, the operation is denied.
//
// The limiter is not safe for concurrent use. Callers that need concurrency
// must synchronize access themselves.
package tokenbucketrateLimiterKit

import (
	"errors"
	"math"
	"time"
)

// ErrNoTokens is returned by Allow when the bucket does not have enough tokens.
var ErrNoTokens = errors.New("token bucket: no tokens available")

// Limiter is a token bucket rate limiter.
//
// Tokens are added at a rate of `rate` tokens per second, up to a maximum of
// `burst` tokens. The zero value is not usable; use NewLimiter.
type Limiter struct {
	rate       float64
	burst      float64
	tokens     float64
	lastUpdate time.Time
	now        func() time.Time
}

// NewLimiter creates a Limiter that adds `rate` tokens per second and holds at
// most `burst` tokens.
//
// The initial bucket is full. `rate` must be positive and `burst` must be at
// least 1. The `now` function is used for all time calculations; pass a fake
// clock in tests to make them deterministic. If `now` is nil, time.Now is used.
func NewLimiter(rate float64, burst int, now func() time.Time) (*Limiter, error) {
	if rate <= 0 {
		return nil, errors.New("token bucket: rate must be positive")
	}
	if burst < 1 {
		return nil, errors.New("token bucket: burst must be at least 1")
	}
	if now == nil {
		now = time.Now
	}
	return &Limiter{
		rate:       rate,
		burst:      float64(burst),
		tokens:     float64(burst),
		lastUpdate: now(),
		now:        now,
	}, nil
}

// Allow reports whether one token is available and consumes it if so.
//
// It returns nil when the operation is allowed, or ErrNoTokens when the bucket
// is empty. The check and consumption are atomic with respect to the limiter's
// internal state.
func (l *Limiter) Allow() error {
	return l.AllowN(1)
}

// AllowN reports whether n tokens are available and consumes them if so.
//
// It returns nil when the operation is allowed, or ErrNoTokens when the bucket
// has fewer than n tokens. n must be positive; if n is not positive, AllowN
// returns an error.
func (l *Limiter) AllowN(n int) error {
	if n <= 0 {
		return errors.New("token bucket: n must be positive")
	}
	l.refill()
	need := float64(n)
	if l.tokens < need {
		return ErrNoTokens
	}
	l.tokens -= need
	return nil
}

// Tokens returns the current number of whole tokens in the bucket.
//
// The value is rounded down to the nearest integer. This is a snapshot; the
// bucket continues to refill over time.
func (l *Limiter) Tokens() int {
	l.refill()
	return int(math.Floor(l.tokens))
}

// refill adds tokens based on elapsed time since the last update.
//
// It is called before every operation that observes or modifies the bucket.
// The token count is capped at burst so that idle buckets do not accumulate
// unbounded credit.
func (l *Limiter) refill() {
	now := l.now()
	elapsed := now.Sub(l.lastUpdate).Seconds()
	if elapsed <= 0 {
		return
	}
	l.tokens = math.Min(l.burst, l.tokens+elapsed*l.rate)
	l.lastUpdate = now
}
