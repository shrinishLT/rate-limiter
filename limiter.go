// Package ratelimiter provides an in-memory, thread-safe rate limiter
// using the sliding window log algorithm.
//
// Each key (user, API key, IP, etc.) gets an independent request budget.
// The limiter tracks timestamps of allowed requests and rejects new ones
// once the budget is exhausted within the rolling window. Budgets replenish
// automatically as old timestamps age out
package ratelimiter

import (
	"sort"
	"sync"
	"time"
)

type clientWindow struct {
	timestamps []time.Time
}

// prune removes timestamps older than cutoff using binary search (O(log n))
// and re-allocates the slice to release memory held by expired entries.
func (cw *clientWindow) prune(cutoff time.Time) {
	i := sort.Search(len(cw.timestamps), func(j int) bool {
		return !cw.timestamps[j].Before(cutoff)
	})
	if i == 0 {
		return
	}
	remaining := len(cw.timestamps) - i
	fresh := make([]time.Time, remaining)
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
	now     func() time.Time // injectable clock; defaults to time.Now

	// cleanup goroutine lifecycle
	stopOnce sync.Once
	stopCh   chan struct{}
}

// NewRateLimiter creates a rate limiter that allows up to limit requests
// per window duration for each distinct key.
func NewRateLimiter(limit int, window time.Duration) *RateLimiter {
	if limit < 0 {
		panic("ratelimiter: limit must be non-negative")
	}
	if window <= 0 {
		panic("ratelimiter: window must be positive")
	}

	rl := &RateLimiter{
		limit:   limit,
		window:  window,
		clients: make(map[string]*clientWindow),
		now:     time.Now,
		stopCh:  make(chan struct{}),
	}
	go rl.cleanup()
	return rl
}

// Allow reports whether a request for the given key is permitted.
// It returns true if the request is within the rate limit, false otherwise.
//
// Allow still functions correctly after [RateLimiter.Stop] is called;
// only the background cleanup of stale entries is disabled.
func (rl *RateLimiter) Allow(key string) bool {
	allowed, _, _ := rl.allowWithInfo(key)
	return allowed
}

// allowWithInfo is the core logic: prune, check, append — all under one lock.
// Returns whether the request was allowed, the remaining budget, and the time
// at which the oldest active timestamp expires (zero if no active timestamps).
// Used by middleware to avoid a TOCTOU race between Allow and Remaining.
func (rl *RateLimiter) allowWithInfo(key string) (allowed bool, remaining int, resetAt time.Time) {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	now := rl.now()
	cutoff := now.Add(-rl.window)

	cw, ok := rl.clients[key]
	if !ok {
		cw = &clientWindow{}
		rl.clients[key] = cw
	}

	cw.prune(cutoff)

	if len(cw.timestamps) >= rl.limit {
		if len(cw.timestamps) > 0 {
			resetAt = cw.timestamps[0].Add(rl.window)
		}
		return false, 0, resetAt
	}

	cw.timestamps = append(cw.timestamps, now)
	remaining = rl.limit - len(cw.timestamps)
	if len(cw.timestamps) > 0 {
		resetAt = cw.timestamps[0].Add(rl.window)
	}
	return true, remaining, resetAt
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

	cutoff := rl.now().Add(-rl.window)
	cw.prune(cutoff)

	return rl.limit - len(cw.timestamps)
}

// Reset clears all recorded timestamps for the given key,
// immediately restoring its full request budget.
// This is an admin override — not needed for normal operation
// since budgets replenish automatically as the window slides.
func (rl *RateLimiter) Reset(key string) {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	delete(rl.clients, key)
}

// Stop terminates the background cleanup goroutine.
// It is safe to call multiple times. The limiter remains functional
// after Stop, but stale entries will no longer be evicted automatically.
func (rl *RateLimiter) Stop() {
	rl.stopOnce.Do(func() { close(rl.stopCh) })
}

// cleanup periodically removes map entries for keys with no active
// timestamps, preventing unbounded memory growth from short-lived clients.
// The interval is capped at 1 minute so that long windows (e.g. 24h)
// don't delay eviction excessively.
func (rl *RateLimiter) cleanup() {
	interval := rl.window
	if interval > time.Minute {
		interval = time.Minute
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-rl.stopCh:
			return
		case <-ticker.C:
			rl.mu.Lock()
			cutoff := rl.now().Add(-rl.window)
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
