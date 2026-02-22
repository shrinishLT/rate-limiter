package ratelimiter

import (
	"fmt"
	"net"
	"net/http"
	"strconv"
	"time"
)

// KeyFunc extracts a rate-limiting key from an HTTP request.
// Common choices: remote IP, an API key header, or an auth token claim.
type KeyFunc func(r *http.Request) string

// KeyByIP returns a KeyFunc that uses the request's IP address as the key.
// It strips the port from RemoteAddr so that all connections from the same
// IP share one rate-limit bucket.
func KeyByIP() KeyFunc {
	return func(r *http.Request) string {
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			return r.RemoteAddr // fallback if no port present
		}
		return host
	}
}

// KeyByHeader returns a KeyFunc that uses the value of the given
// HTTP header as the key. If the header is missing, all such requests
// share a single bucket keyed by the empty string.
func KeyByHeader(header string) KeyFunc {
	return func(r *http.Request) string {
		return r.Header.Get(header)
	}
}

// Middleware returns an [http.Handler] that rate-limits requests
// using the provided [RateLimiter] and key extraction function.
//
// Allowed requests are passed through to next. Rejected requests
// receive a 429 Too Many Requests JSON response with a Retry-After header.
//
// Rate-limit headers are set on every response:
//   - X-RateLimit-Limit: maximum requests per window
//   - X-RateLimit-Remaining: requests remaining (computed atomically with Allow)
//   - X-RateLimit-Window: window size in seconds
//   - X-RateLimit-Reset: Unix timestamp when the oldest active request expires
//   - Retry-After: seconds to wait (only on 429 responses)
func Middleware(rl *RateLimiter, keyFn KeyFunc) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := keyFn(r)

			allowed, remaining, resetAt := rl.AllowWithInfo(key)

			w.Header().Set("X-RateLimit-Limit", strconv.Itoa(rl.limit))
			w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(remaining))
			w.Header().Set("X-RateLimit-Window", strconv.Itoa(int(rl.window/time.Second)))
			if !resetAt.IsZero() {
				w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(resetAt.Unix(), 10))
			}

			if !allowed {
				retryAfter := int(time.Until(resetAt).Seconds()) + 1
				if retryAfter < 1 {
					retryAfter = 1
				}
				w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusTooManyRequests)
				fmt.Fprintf(w, `{"error":"rate limit exceeded"}`)
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}
