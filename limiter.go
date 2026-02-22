// Package ratelimiter provides an in-memory, thread-safe rate limiter
// using the sliding window log algorithm.
//
// Each key (user, API key, IP, etc.) gets an independent request budget.
// The limiter tracks timestamps of allowed requests and rejects new ones
// once the budget is exhausted within the rolling window. Budgets replenish
// automatically as old timestamps age out.
package ratelimiter

import (
	"sort"
	"sync"
	"time"
)

// Cleanup goroutine interval bounds. The interval is clamped to this range
// so tiny windows don't cause aggressive ticking and long windows don't
// delay eviction excessively.
const (
	minCleanupInterval = time.Second
	maxCleanupInterval = time.Minute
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

// Option configures a [RateLimiter]. Pass options to [NewRateLimiter].
type Option func(*RateLimiter)

// WithClock overrides the time source used by the rate limiter.
// The provided function must be safe for concurrent use.
// This is primarily useful for testing with a fake clock.
func WithClock(clock func() time.Time) Option {
	return func(rl *RateLimiter) {
		rl.now = clock
	}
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
	now     func() time.Time

	// cleanup goroutine lifecycle
	stopOnce sync.Once
	stopCh   chan struct{}
}

// NewRateLimiter creates a rate limiter that allows up to limit requests
// per window duration for each distinct key.
//
// It panics if limit is negative or window is not positive.
//
// A background goroutine periodically evicts keys that have had no
// activity within the window. Call [RateLimiter.Stop] to release
// resources when the limiter is no longer needed.
func NewRateLimiter(limit int, window time.Duration, opts ...Option) *RateLimiter {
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
	for _, opt := range opts {
		opt(rl)
	}
	go rl.cleanup()
	return rl
}

// Limit returns the maximum number of requests allowed per window.
func (rl *RateLimiter) Limit() int { return rl.limit }

// Window returns the sliding window duration.
func (rl *RateLimiter) Window() time.Duration { return rl.window }

// Allow reports whether a request for the given key is permitted.
// It returns true if the request is within the rate limit, false otherwise.
//
// Allow still functions correctly after [RateLimiter.Stop] is called;
// only the background cleanup of stale entries is disabled.
func (rl *RateLimiter) Allow(key string) bool {
	allowed, _, _ := rl.AllowWithInfo(key)
	return allowed
}

// AllowWithInfo is like [RateLimiter.Allow] but additionally returns the
// remaining request budget and the time at which the oldest active request
// expires. All three values are computed atomically under a single lock,
// avoiding a TOCTOU race between separate Allow and Remaining calls.
//
// resetAt is the zero value if there are no active timestamps for the key.
func (rl *RateLimiter) AllowWithInfo(key string) (allowed bool, remaining int, resetAt time.Time) {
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
	resetAt = cw.timestamps[0].Add(rl.window)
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
func (rl *RateLimiter) cleanup() {
	interval := rl.window
	if interval > maxCleanupInterval {
		interval = maxCleanupInterval
	}
	if interval < minCleanupInterval {
		interval = minCleanupInterval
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
