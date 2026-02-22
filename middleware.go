package ratelimiter

import (
	"net/http"
	"strconv"
	"time"
)

// KeyFunc extracts a rate-limiting key from an HTTP request.
// Common choices: remote IP, an API key header, or an auth token claim.
type KeyFunc func(r *http.Request) string

// KeyByIP returns a KeyFunc that uses the request's RemoteAddr as the key.
func KeyByIP() KeyFunc {
	return func(r *http.Request) string {
		return r.RemoteAddr
	}
}

// KeyByHeader returns a KeyFunc that uses the value of the given
// HTTP header as the key.
func KeyByHeader(header string) KeyFunc {
	return func(r *http.Request) string {
		return r.Header.Get(header)
	}
}

// Middleware returns an [http.Handler] that rate-limits requests
// using the provided [RateLimiter] and key extraction function.
//
// Allowed requests are passed through to next. Rejected requests
// receive a 429 Too Many Requests response with a Retry-After header.
func Middleware(rl *RateLimiter, keyFn KeyFunc) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := keyFn(r)

			if !rl.Allow(key) {
				retryAfter := int(rl.window.Seconds())
				if retryAfter < 1 {
					retryAfter = 1
				}
				w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
				w.Header().Set("X-RateLimit-Limit", strconv.Itoa(rl.limit))
				w.Header().Set("X-RateLimit-Remaining", "0")
				http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
				return
			}

			remaining := rl.Remaining(key)
			w.Header().Set("X-RateLimit-Limit", strconv.Itoa(rl.limit))
			w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(remaining))
			w.Header().Set("X-RateLimit-Window", strconv.Itoa(int(rl.window/time.Second)))
			next.ServeHTTP(w, r)
		})
	}
}
