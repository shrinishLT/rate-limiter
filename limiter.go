package ratelimiter

import (
	"sync"
	"time"
)

type clientWindow struct {
	timestamps []time.Time
}

// RateLimiter implements a sliding window log rate limiter.
// It tracks request timestamps per key and allows at most
// `limit` requests within any rolling `window` duration.
type RateLimiter struct {
	limit   int
	window  time.Duration
	mu      sync.Mutex
	clients map[string]*clientWindow
}

// NewRateLimiter creates a rate limiter that allows up to limit
// requests per window duration for each distinct key.
func NewRateLimiter(limit int, window time.Duration) *RateLimiter {
	return &RateLimiter{
		limit:   limit,
		window:  window,
		clients: make(map[string]*clientWindow),
	}
}

// Allow reports whether a request for the given key should be permitted.
// It returns true if the request is within the rate limit, false otherwise.
func (rl *RateLimiter) Allow(key string) bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	now := time.Now()
	cutoff := now.Add(-rl.window)

	cw, ok := rl.clients[key]
	if !ok {
		cw = &clientWindow{}
		rl.clients[key] = cw
	}

	// Prune timestamps older than the window.
	// Timestamps are appended in order, so find the first valid index.
	i := 0
	for i < len(cw.timestamps) && cw.timestamps[i].Before(cutoff) {
		i++
	}
	cw.timestamps = cw.timestamps[i:]

	if len(cw.timestamps) >= rl.limit {
		return false
	}

	cw.timestamps = append(cw.timestamps, now)
	return true
}
