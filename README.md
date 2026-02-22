# rate-limiter

An in-memory, thread-safe rate limiter for Go using the **sliding window log** algorithm.

Each key (user ID, API key, IP address, etc.) gets an independent request budget. The limiter tracks timestamps of allowed requests within a rolling window and rejects new requests once the budget is exhausted.

## Install

```bash
go get github.com/shrinishv/rate-limiter
```

## Core Library Usage

```go
package main

import (
    "fmt"
    "time"

    ratelimiter "github.com/shrinishv/rate-limiter"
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

    // Reset a key's budget (e.g. after a ban is lifted).
    rl.Reset(key)
}
```

## HTTP Middleware

The package includes middleware compatible with the standard `net/http` handler chain.

```go
package main

import (
    "net/http"
    "time"

    ratelimiter "github.com/shrinishv/rate-limiter"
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
| `Retry-After` | Seconds to wait (only on 429 responses) |

## API

| Function / Method | Description |
|---|---|
| `NewRateLimiter(limit int, window time.Duration)` | Create a new rate limiter |
| `Allow(key string) bool` | Check and consume one request; returns `true` if allowed |
| `Remaining(key string) int` | Peek at remaining budget without consuming a request |
| `Reset(key string)` | Clear a key's history, restoring its full budget |
| `Stop()` | Stop the background cleanup goroutine |
| `Middleware(rl, keyFn) func(http.Handler) http.Handler` | Wrap an HTTP handler with rate limiting |
| `KeyByIP()` | Key extractor using `RemoteAddr` |
| `KeyByHeader(name)` | Key extractor using an HTTP header value |

## Algorithm

**Sliding window log**: each key maintains a sorted list of request timestamps. On each `Allow` call:

1. Remove all timestamps older than `window` from now
2. If `count >= limit` &rarr; reject
3. Otherwise &rarr; allow and record the timestamp

This avoids the burst-at-boundary problem of fixed windows. A background goroutine periodically evicts keys with no active timestamps to prevent memory growth from short-lived clients.

## Running Tests

```bash
go test ./... -v       # all tests
go test ./... -race    # race detector
go vet ./...           # static analysis
```
