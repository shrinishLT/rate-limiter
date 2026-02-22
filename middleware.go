package ratelimiter

import (
	"encoding/json"
	"net"
	"net/http"
	"strconv"
	"time"
)

// Standard rate-limit HTTP headers.
const (
	HeaderRateLimitLimit     = "X-RateLimit-Limit"
	HeaderRateLimitRemaining = "X-RateLimit-Remaining"
	HeaderRateLimitWindow    = "X-RateLimit-Window"
	HeaderRateLimitReset     = "X-RateLimit-Reset"
	HeaderRetryAfter         = "Retry-After"
)

// ErrRateLimitExceeded is the error message returned in 429 responses.
const ErrRateLimitExceeded = "rate limit exceeded"

// ErrorResponse is the JSON body returned on 429 Too Many Requests.
type ErrorResponse struct {
	Error string `json:"error"`
}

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
//   - X-RateLimit-Window: window size in seconds (truncated, not rounded)
//   - X-RateLimit-Reset: Unix timestamp when the oldest active request expires
//   - Retry-After: seconds to wait (only on 429 responses)
func Middleware(rl *RateLimiter, keyFn KeyFunc) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := keyFn(r)

			allowed, remaining, resetAt := rl.AllowWithInfo(key)

			w.Header().Set(HeaderRateLimitLimit, strconv.Itoa(rl.Limit()))
			w.Header().Set(HeaderRateLimitRemaining, strconv.Itoa(remaining))
			// Truncates sub-second windows to 0; callers needing sub-second
			// precision should read the Window() accessor directly.
			w.Header().Set(HeaderRateLimitWindow, strconv.Itoa(int(rl.Window()/time.Second)))
			if !resetAt.IsZero() {
				w.Header().Set(HeaderRateLimitReset, strconv.FormatInt(resetAt.Unix(), 10))
			}

			if !allowed {
				// +1 to round up — the slot opens fractionally before the next whole second.
				retryAfter := int(resetAt.Sub(rl.now()).Seconds()) + 1
				if retryAfter < 1 {
					retryAfter = 1
				}
				w.Header().Set(HeaderRetryAfter, strconv.Itoa(retryAfter))
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusTooManyRequests)
				_ = json.NewEncoder(w).Encode(ErrorResponse{Error: ErrRateLimitExceeded})
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}
