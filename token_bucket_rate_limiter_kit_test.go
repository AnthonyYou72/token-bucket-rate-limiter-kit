package tokenbucketrateLimiterKit

import (
	"errors"
	"math"
	"testing"
	"time"
)

// fakeClock is a deterministic clock for tests.
type fakeClock struct {
	t time.Time
}

func (c *fakeClock) Now() time.Time {
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.t = c.t.Add(d)
}

func newTestLimiter(t *testing.T, rate float64, burst int) (*Limiter, *fakeClock) {
	t.Helper()
	clock := &fakeClock{t: time.Unix(0, 0)}
	lim, err := NewLimiter(rate, burst, clock.Now)
	if err != nil {
		t.Fatalf("NewLimiter: %v", err)
	}
	return lim, clock
}

func TestNewLimiterRejectsInvalidRate(t *testing.T) {
	_, err := NewLimiter(0, 1, nil)
	if err == nil {
		t.Fatal("expected error for rate 0")
	}
	_, err = NewLimiter(-1, 1, nil)
	if err == nil {
		t.Fatal("expected error for negative rate")
	}
}

func TestNewLimiterRejectsInvalidBurst(t *testing.T) {
	_, err := NewLimiter(1, 0, nil)
	if err == nil {
		t.Fatal("expected error for burst 0")
	}
	_, err = NewLimiter(1, -5, nil)
	if err == nil {
		t.Fatal("expected error for negative burst")
	}
}

func TestNewLimiterStartsWithFullBucket(t *testing.T) {
	lim, _ := newTestLimiter(t, 1, 5)
	if got := lim.Tokens(); got != 5 {
		t.Fatalf("Tokens() = %d, want 5", got)
	}
}

func TestAllowConsumesOneToken(t *testing.T) {
	lim, _ := newTestLimiter(t, 1, 3)
	if err := lim.Allow(); err != nil {
		t.Fatalf("Allow() = %v, want nil", err)
	}
	if got := lim.Tokens(); got != 2 {
		t.Fatalf("Tokens() after one Allow = %d, want 2", got)
	}
}

func TestAllowRejectsWhenEmpty(t *testing.T) {
	lim, _ := newTestLimiter(t, 1, 2)
	if err := lim.Allow(); err != nil {
		t.Fatalf("first Allow() = %v, want nil", err)
	}
	if err := lim.Allow(); err != nil {
		t.Fatalf("second Allow() = %v, want nil", err)
	}
	if err := lim.Allow(); !errors.Is(err, ErrNoTokens) {
		t.Fatalf("third Allow() = %v, want ErrNoTokens", err)
	}
}

func TestAllowNRejectsNonPositive(t *testing.T) {
	lim, _ := newTestLimiter(t, 1, 5)
	if err := lim.AllowN(0); err == nil {
		t.Fatal("AllowN(0) = nil, want error")
	}
	if err := lim.AllowN(-1); err == nil {
		t.Fatal("AllowN(-1) = nil, want error")
	}
}

func TestAllowNConsumesMultipleTokens(t *testing.T) {
	lim, _ := newTestLimiter(t, 1, 5)
	if err := lim.AllowN(3); err != nil {
		t.Fatalf("AllowN(3) = %v, want nil", err)
	}
	if got := lim.Tokens(); got != 2 {
		t.Fatalf("Tokens() after AllowN(3) = %d, want 2", got)
	}
}

func TestAllowNRejectsWhenInsufficient(t *testing.T) {
	lim, _ := newTestLimiter(t, 1, 3)
	if err := lim.AllowN(2); err != nil {
		t.Fatalf("AllowN(2) = %v, want nil", err)
	}
	if err := lim.AllowN(2); !errors.Is(err, ErrNoTokens) {
		t.Fatalf("AllowN(2) with 1 token = %v, want ErrNoTokens", err)
	}
	// The failed call must not consume the remaining token.
	if got := lim.Tokens(); got != 1 {
		t.Fatalf("Tokens() after failed AllowN = %d, want 1", got)
	}
}

func TestRefillAddsTokensOverTime(t *testing.T) {
	lim, clock := newTestLimiter(t, 2, 5)
	if err := lim.AllowN(5); err != nil {
		t.Fatalf("AllowN(5) = %v, want nil", err)
	}
	clock.Advance(500 * time.Millisecond)
	// 2 tokens/sec * 0.5 sec = 1 token.
	if got := lim.Tokens(); got != 1 {
		t.Fatalf("Tokens() after 0.5s = %d, want 1", got)
	}
}

func TestRefillCapsAtBurst(t *testing.T) {
	lim, clock := newTestLimiter(t, 10, 3)
	if err := lim.AllowN(3); err != nil {
		t.Fatalf("AllowN(3) = %v, want nil", err)
	}
	clock.Advance(10 * time.Second)
	// Even after a long idle period, the bucket holds at most 3 tokens.
	if got := lim.Tokens(); got != 3 {
		t.Fatalf("Tokens() after long idle = %d, want 3", got)
	}
}

func TestRefillDoesNotGoBackwards(t *testing.T) {
	lim, clock := newTestLimiter(t, 1, 2)
	if err := lim.Allow(); err != nil {
		t.Fatalf("Allow() = %v, want nil", err)
	}
	// Move the clock backwards; the limiter must not lose tokens or panic.
	clock.Advance(-time.Second)
	if got := lim.Tokens(); got != 1 {
		t.Fatalf("Tokens() after backwards clock = %d, want 1", got)
	}
}

func TestFractionalTokensAccumulate(t *testing.T) {
	lim, clock := newTestLimiter(t, 1, 2)
	if err := lim.AllowN(2); err != nil {
		t.Fatalf("AllowN(2) = %v, want nil", err)
	}
	clock.Advance(1500 * time.Millisecond)
	// 1.5 tokens have accumulated, but Tokens() floors to 1.
	if got := lim.Tokens(); got != 1 {
		t.Fatalf("Tokens() after 1.5s = %d, want 1", got)
	}
	// Allow() needs a whole token, so it succeeds and leaves 0.5 tokens.
	if err := lim.Allow(); err != nil {
		t.Fatalf("Allow() with 1.5 tokens = %v, want nil", err)
	}
	if got := lim.Tokens(); got != 0 {
		t.Fatalf("Tokens() after consuming = %d, want 0", got)
	}
}

func TestAllowNExactBoundary(t *testing.T) {
	lim, _ := newTestLimiter(t, 1, 4)
	if err := lim.AllowN(4); err != nil {
		t.Fatalf("AllowN(4) = %v, want nil", err)
	}
	if err := lim.Allow(); !errors.Is(err, ErrNoTokens) {
		t.Fatalf("Allow() after exact drain = %v, want ErrNoTokens", err)
	}
}

func TestTokensIsRoundedDown(t *testing.T) {
	lim, clock := newTestLimiter(t, 1, 10)
	if err := lim.AllowN(10); err != nil {
		t.Fatalf("AllowN(10) = %v, want nil", err)
	}
	clock.Advance(999 * time.Millisecond)
	if got := lim.Tokens(); got != 0 {
		t.Fatalf("Tokens() after 0.999s = %d, want 0", got)
	}
	clock.Advance(1 * time.Millisecond)
	if got := lim.Tokens(); got != 1 {
		t.Fatalf("Tokens() after 1.000s = %d, want 1", got)
	}
}

func TestRateIsRespectedOverManyOperations(t *testing.T) {
	lim, clock := newTestLimiter(t, 100, 1)
	allowed := 0
	for i := 0; i < 1000; i++ {
		if err := lim.Allow(); err == nil {
			allowed++
		}
		clock.Advance(10 * time.Millisecond)
	}
	// 1000 iterations * 10ms = 10s at 100 tokens/s = 1000 tokens plus the
	// initial burst token. The limiter should allow every operation.
	if allowed != 1000 {
		t.Fatalf("allowed = %d, want 1000", allowed)
	}
}

func TestRefillFloatTolerance(t *testing.T) {
	lim, clock := newTestLimiter(t, 0.5, 10)
	if err := lim.AllowN(10); err != nil {
		t.Fatalf("AllowN(10) = %v, want nil", err)
	}
	clock.Advance(3 * time.Second)
	// 0.5 tokens/sec * 3 sec = 1.5 tokens, floored to 1.
	got := float64(lim.Tokens())
	want := 1.0
	if math.Abs(got-want) > 1e-9 {
		t.Fatalf("Tokens() = %v, want %v", got, want)
	}
}
