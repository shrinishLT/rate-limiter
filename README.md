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

### Trade-offs

Each request stores a `time.Time` (24 bytes). At high request volumes (e.g. 10k req/min/key), this is ~240KB per key. For use cases where memory per key matters more than per-request precision, a counter-based sliding window (fixed + proportional previous window) uses O(1) memory per key and may be more appropriate.

## Running Tests

```bash
go test ./... -v           # all tests
go test ./... -race        # race detector
go vet ./...               # static analysis
go test ./... -bench .     # benchmarks
```
