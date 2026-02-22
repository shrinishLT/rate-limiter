// Package ratelimiter provides an in-memory, thread-safe rate limiter
// using the sliding window log algorithm.
//
// Each key (user, API key, IP, etc.) gets an independent request budget.
// The limiter tracks timestamps of allowed requests and rejects new ones
// once the budget is exhausted within the rolling window.
package ratelimiter

import (
	"sync"
	"time"
)

type clientWindow struct {
	timestamps []time.Time
}

// prune removes timestamps older than cutoff and re-allocates the slice
// to release memory held by expired entries.
func (cw *clientWindow) prune(cutoff time.Time) {
	i := 0
	for i < len(cw.timestamps) && cw.timestamps[i].Before(cutoff) {
		i++
	}
	if i == 0 {
		return
	}
	// Copy to a new slice so the old backing array can be GC'd.
	remaining := len(cw.timestamps) - i
	fresh := make([]time.Time, remaining, remaining)
	copy(fresh, cw.timestamps[i:])
	cw.timestamps = fresh
}

// RateLimiter implements a sliding window log rate limiter.
//
// It is safe for concurrent use by multiple goroutines.
// A single mutex serializes access to the internal map and all
// per-key state. This is simple and correct for in-memory use;
// for very high concurrency on many distinct keys, consider
// sharding or per-key locks.
type RateLimiter struct {
	limit   int
	window  time.Duration
	mu      sync.Mutex
	clients map[string]*clientWindow

	// cleanup goroutine lifecycle
	stopOnce sync.Once
	stopCh   chan struct{}
}

// NewRateLimiter creates a rate limiter that allows up to limit requests
// per window duration for each distinct key.
//
// A background goroutine periodically evicts keys that have had no
// activity within the window. Call [RateLimiter.Stop] to release
// resources when the limiter is no longer needed.
func NewRateLimiter(limit int, window time.Duration) *RateLimiter {
	rl := &RateLimiter{
		limit:   limit,
		window:  window,
		clients: make(map[string]*clientWindow),
		stopCh:  make(chan struct{}),
	}
	go rl.cleanup()
	return rl
}

// Allow reports whether a request for the given key is permitted.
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

	cw.prune(cutoff)

	if len(cw.timestamps) >= rl.limit {
		return false
	}

	cw.timestamps = append(cw.timestamps, now)
	return true
}

// Remaining returns the number of requests the key can still make
// within the current window. It does not consume a request.
func (rl *RateLimiter) Remaining(key string) int {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	cw, ok := rl.clients[key]
	if !ok {
		return rl.limit
	}

	cutoff := time.Now().Add(-rl.window)
	cw.prune(cutoff)

	r := rl.limit - len(cw.timestamps)
	if r < 0 {
		return 0
	}
	return r
}

// Reset clears all recorded timestamps for the given key,
// immediately restoring its full request budget.
func (rl *RateLimiter) Reset(key string) {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	delete(rl.clients, key)
}

// Stop terminates the background cleanup goroutine.
// It is safe to call multiple times.
func (rl *RateLimiter) Stop() {
	rl.stopOnce.Do(func() { close(rl.stopCh) })
}

// cleanup periodically removes map entries for keys with no active
// timestamps, preventing unbounded memory growth from short-lived clients.
func (rl *RateLimiter) cleanup() {
	ticker := time.NewTicker(rl.window)
	defer ticker.Stop()

	for {
		select {
		case <-rl.stopCh:
			return
		case <-ticker.C:
			rl.mu.Lock()
			cutoff := time.Now().Add(-rl.window)
			for key, cw := range rl.clients {
				cw.prune(cutoff)
				if len(cw.timestamps) == 0 {
					delete(rl.clients, key)
				}
			}
			rl.mu.Unlock()
		}
	}
}
