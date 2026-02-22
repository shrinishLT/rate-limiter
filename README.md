# rate-limiter

An in-memory, thread-safe rate limiter for Go using the **sliding window log** algorithm.

Each key (user ID, API key, IP address, etc.) gets an independent request budget. The limiter tracks timestamps of allowed requests within a rolling window and rejects new requests once the budget is exhausted. Budgets replenish automatically — once old timestamps age past the window, those slots free up without any manual intervention.

## Install

```bash
go get github.com/shrinishLT/rate-limiter
```

## Core Library Usage

```go
package main

import (
    "fmt"
    "time"

    ratelimiter "github.com/shrinishLT/rate-limiter"
)

func main() {
    // Allow 100 requests per minute per key.
    rl := ratelimiter.NewRateLimiter(100, time.Minute)
    defer rl.Stop() // stop the background cleanup goroutine

    key := "user-42"

    if rl.Allow(key) {
        fmt.Println("request allowed")
    } else {
        fmt.Println("rate limited")
    }

    fmt.Println("remaining:", rl.Remaining(key))

    // Budgets auto-replenish as old requests age out of the window.
    // Reset is only needed for manual overrides (e.g. admin unblock).
    // rl.Reset(key)
}
```

## HTTP Middleware

The package includes middleware compatible with the standard `net/http` handler chain.

```go
package main

import (
    "net/http"
    "time"

    ratelimiter "github.com/shrinishLT/rate-limiter"
)

func main() {
    rl := ratelimiter.NewRateLimiter(60, time.Minute)
    defer rl.Stop()

    mux := http.NewServeMux()
    mux.HandleFunc("/api/data", func(w http.ResponseWriter, r *http.Request) {
        w.Write([]byte("OK"))
    })

    // Rate limit by API key header.
    wrapped := ratelimiter.Middleware(rl, ratelimiter.KeyByHeader("X-API-Key"))(mux)

    // Or rate limit by IP:
    // wrapped := ratelimiter.Middleware(rl, ratelimiter.KeyByIP())(mux)

    // Or use a custom key function:
    // wrapped := ratelimiter.Middleware(rl, func(r *http.Request) string {
    //     return r.Header.Get("Authorization")
    // })(mux)

    http.ListenAndServe(":8080", wrapped)
}
```

The middleware sets standard rate-limit headers on every response:

| Header | Description |
|---|---|
| `X-RateLimit-Limit` | Maximum requests allowed per window |
| `X-RateLimit-Remaining` | Requests remaining in the current window |
| `X-RateLimit-Window` | Window size in seconds |
| `X-RateLimit-Reset` | Unix timestamp when the oldest active request expires |
| `Retry-After` | Seconds until a slot opens (only on 429 responses) |

## API

| Function / Method | Description |
|---|---|
| `NewRateLimiter(limit, window, ...Option)` | Create a new rate limiter; panics if limit < 0 or window <= 0 |
| `WithClock(func() time.Time)` | Option to override the time source (useful for testing) |
| `Allow(key string) bool` | Check and consume one request; returns `true` if allowed |
| `AllowWithInfo(key) (bool, int, time.Time)` | Like Allow but also returns remaining budget and reset time atomically |
| `Remaining(key string) int` | Peek at remaining budget without consuming a request |
| `Limit() int` | Returns the configured maximum requests per window |
| `Window() time.Duration` | Returns the configured window duration |
| `Reset(key string)` | Manually clear a key's history (admin override — not needed for normal operation since budgets auto-replenish) |
| `Stop()` | Stop the background cleanup goroutine |
| `Middleware(rl, keyFn) func(http.Handler) http.Handler` | Wrap an HTTP handler with rate limiting (JSON 429 response) |
| `KeyByIP()` | Key extractor using `RemoteAddr` (port stripped) |
| `KeyByHeader(name)` | Key extractor using an HTTP header value |
| `HeaderRateLimit*`, `HeaderRetryAfter` | Exported constants for standard rate-limit header names |
| `ErrorResponse` | Struct type for the JSON 429 response body |

## Algorithm

**Sliding window log**: each key maintains a sorted list of request timestamps. On each `Allow` call:

1. Remove all timestamps older than `window` from now
2. If `count >= limit` &rarr; reject
3. Otherwise &rarr; allow and record the timestamp

This avoids the burst-at-boundary problem of fixed windows. Because old timestamps are pruned on every call, budgets **replenish automatically** as time passes — there is no fixed reset moment. If a user exhausts their limit, they simply wait for their oldest requests to age out of the window.

A background goroutine periodically evicts keys with no active timestamps to prevent memory growth from short-lived clients.

### Why Sliding Window Log over Fixed Window?

**Fixed window** divides time into discrete buckets (e.g. 12:00–12:01, 12:01–12:02). The problem: a user can send N requests at 12:00:59 and N more at 12:01:00 — 2N requests in 2 seconds while technically respecting "N per minute" in each bucket.

```
Fixed window (limit=5):
  |-----window 1-----|-----window 2-----|
  ·····         ●●●●●|●●●●●              ← 10 requests in 2 seconds, all allowed
```

**Sliding window log** tracks exact timestamps in a rolling window anchored to "now". There are no boundary edges to exploit — at any point in time, only N requests are allowed in the preceding minute.

```
Sliding window (limit=5):
  now-60s                              now
  |================window==============|
  ●  ●    ●      ●        ●           ← 5 in window → next request denied
```

We chose the sliding window log because it gives exact enforcement with no burst loopholes. The cost is O(N) memory per key (one timestamp per request in the window), versus O(1) for a fixed window counter. For typical rate limits (hundreds of req/min/key), this is negligible.

| Approach | Accuracy | Memory/key | Burst-at-boundary |
|---|---|---|---|
| Fixed window | Approximate | O(1) | Yes |
| Sliding window counter | Approximate | O(1) | Reduced, not eliminated |
| **Sliding window log** | **Exact** | **O(N)** | **No** |

## Running Tests

```bash
go test ./... -v           # all tests
go test ./... -race        # race detector
go vet ./...               # static analysis
go test ./... -bench .     # benchmarks
```
