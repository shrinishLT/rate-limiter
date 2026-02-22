// Package ratelimiter provides an in-memory, thread-safe sliding window log rate limiter.
package ratelimiter

import (
	"sort"
	"sync"
	"time"
)

// Cleanup interval bounds.
const (
	minCleanupInterval = time.Second
	maxCleanupInterval = time.Minute
)

type clientWindow struct {
	timestamps []time.Time
}

// prune removes expired timestamps via binary search, re-allocating to free memory.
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

// Option configures a [RateLimiter].
type Option func(*RateLimiter)

// WithClock overrides the time source. Must be safe for concurrent use.
func WithClock(clock func() time.Time) Option {
	return func(rl *RateLimiter) {
		rl.now = clock
	}
}

// RateLimiter tracks per-key request timestamps and enforces a budget
// of limit requests per rolling window. Safe for concurrent use.
type RateLimiter struct {
	limit   int
	window  time.Duration
	mu      sync.Mutex
	clients map[string]*clientWindow
	now     func() time.Time

	stopOnce sync.Once
	stopCh   chan struct{}
}

// NewRateLimiter creates a rate limiter allowing limit requests per window per key.
// Panics if limit < 0 or window <= 0. Call [RateLimiter.Stop] when done.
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

// Limit returns the max requests allowed per window.
func (rl *RateLimiter) Limit() int { return rl.limit }

// Window returns the sliding window duration.
func (rl *RateLimiter) Window() time.Duration { return rl.window }

// Allow returns true if the request is within the rate limit.
// Still works after [RateLimiter.Stop]; only cleanup is disabled.
func (rl *RateLimiter) Allow(key string) bool {
	allowed, _, _ := rl.AllowWithInfo(key)
	return allowed
}

// AllowWithInfo is like [RateLimiter.Allow] but also returns remaining budget
// and the reset time atomically. resetAt is zero if no timestamps exist.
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

// Remaining returns the key's remaining budget without consuming a request.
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

// Reset clears a key's timestamps, restoring its full budget immediately.
func (rl *RateLimiter) Reset(key string) {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	delete(rl.clients, key)
}

// Stop terminates the background cleanup goroutine. Safe to call multiple times.
func (rl *RateLimiter) Stop() {
	rl.stopOnce.Do(func() { close(rl.stopCh) })
}

// cleanup evicts idle keys periodically to prevent unbounded memory growth.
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
