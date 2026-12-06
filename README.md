# token-bucket-rate-limiter-kit

A token bucket rate limiter for Go that enforces an average rate while allowing short bursts.

```go
package main

import (
	"fmt"
	"time"

	tokenbucketrateLimiterKit "github.com/example/token-bucket-rate-limiter-kit"
)

func main() {
	// 5 tokens per second, burst of 10.
	lim, err := tokenbucketrateLimiterKit.NewLimiter(5, 10, nil)
	if err != nil {
		panic(err)
	}

	if err := lim.Allow(); err != nil {
		fmt.Println("rate limited:", err)
		return
	}
	fmt.Println("allowed; tokens left:", lim.Tokens())
}
```

## Why this library exists

Most rate limiters either allow a fixed number of operations per window (which
lets a caller bunch all of them at the start of the window) or enforce a strict
minimum interval between operations (which forbids legitimate bursts). A token
bucket gives you both: a long-run average rate and a bounded burst.

The trade-off is that the bucket holds fractional tokens internally. `Tokens()`
rounds down to the nearest integer because callers almost always want to reason
about whole operations, but that means a bucket with 0.9 tokens reports 0 even
though it has accumulated credit. If you need to observe the fraction, either
call `AllowN` and check the error, or expose the raw float yourself.

## API

- `NewLimiter(rate float64, burst int, now func() time.Time) (*Limiter, error)` —
  creates a limiter. `rate` is tokens per second, `burst` is the maximum bucket
  size. Pass `nil` for `now` to use `time.Now`; pass a fake clock in tests.
- `(*Limiter).Allow() error` — consumes one token, or returns `ErrNoTokens`.
- `(*Limiter).AllowN(n int) error` — consumes `n` tokens, or returns
  `ErrNoTokens`. Returns an error if `n` is not positive.
- `(*Limiter).Tokens() int` — current whole tokens in the bucket.
- `ErrNoTokens` — sentinel error returned when the bucket is empty.

## The awkward edge

The bucket refills continuously, not on a tick. That means an operation that
arrives 1.5 seconds after the last one sees 1.5 tokens of credit, not 1. The
integer `Tokens()` view hides this until you cross a whole-token boundary, so a
caller that polls `Tokens()` and expects it to jump by exactly `rate` each
second will be surprised. The tests pin this behaviour down: tokens accumulate
fractionally, `Tokens()` floors, and `Allow` consumes exactly one whole token.

`Limiter` is not safe for concurrent use. Wrap it in a mutex if multiple
goroutines share one.
