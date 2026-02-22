package ratelimiter

import (
	"encoding/json"
	"net"
	"net/http"
	"strconv"
	"time"
)

// Rate-limit HTTP headers.
const (
	HeaderRateLimitLimit     = "X-RateLimit-Limit"
	HeaderRateLimitRemaining = "X-RateLimit-Remaining"
	HeaderRateLimitWindow    = "X-RateLimit-Window"
	HeaderRateLimitReset     = "X-RateLimit-Reset"
	HeaderRetryAfter         = "Retry-After"
)

// ErrRateLimitExceeded is the error message in 429 responses.
const ErrRateLimitExceeded = "rate limit exceeded"

// ErrorResponse is the JSON body for 429 responses.
type ErrorResponse struct {
	Error string `json:"error"`
}

// KeyFunc extracts a rate-limiting key from an HTTP request.
type KeyFunc func(r *http.Request) string

// KeyByIP keys by IP address, stripping the port from RemoteAddr.
func KeyByIP() KeyFunc {
	return func(r *http.Request) string {
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			return r.RemoteAddr
		}
		return host
	}
}

// KeyByHeader keys by the given HTTP header value.
// Missing headers fall back to the empty string.
func KeyByHeader(header string) KeyFunc {
	return func(r *http.Request) string {
		return r.Header.Get(header)
	}
}

// Middleware rate-limits requests and returns 429 JSON when exceeded.
// Sets X-RateLimit-{Limit,Remaining,Window,Reset} and Retry-After headers.
func Middleware(rl *RateLimiter, keyFn KeyFunc) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := keyFn(r)

			allowed, remaining, resetAt := rl.AllowWithInfo(key)

			w.Header().Set(HeaderRateLimitLimit, strconv.Itoa(rl.Limit()))
			w.Header().Set(HeaderRateLimitRemaining, strconv.Itoa(remaining))
			w.Header().Set(HeaderRateLimitWindow, strconv.Itoa(int(rl.Window()/time.Second)))
			if !resetAt.IsZero() {
				w.Header().Set(HeaderRateLimitReset, strconv.FormatInt(resetAt.Unix(), 10))
			}

			if !allowed {
				retryAfter := int(resetAt.Sub(rl.now()).Seconds()) + 1 // +1 to round up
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
