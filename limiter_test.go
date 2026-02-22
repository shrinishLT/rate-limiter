package ratelimiter

import (
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// testEpoch is the base time used across fake-clock tests.
var testEpoch = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

// testClock provides a mutex-protected fake clock safe for concurrent use
// by both the test goroutine and the background cleanup goroutine.
type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestClock(t time.Time) *testClock {
	return &testClock{now: t}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestBasicAllowDeny(t *testing.T) {
	rl := NewRateLimiter(5, time.Minute)
	defer rl.Stop()

	for i := range 5 {
		if !rl.Allow("user1") {
			t.Fatalf("request %d should be allowed", i+1)
		}
	}

	if rl.Allow("user1") {
		t.Fatal("request 6 should be denied")
	}
}

func TestPerUserIsolation(t *testing.T) {
	rl := NewRateLimiter(2, time.Minute)
	defer rl.Stop()

	rl.Allow("A")
	rl.Allow("A")
	if rl.Allow("A") {
		t.Fatal("user A should be rate limited")
	}

	if !rl.Allow("B") {
		t.Fatal("user B should be allowed")
	}
}

func TestWindowExpiry(t *testing.T) {
	clock := newTestClock(testEpoch)
	rl := NewRateLimiter(2, time.Minute, WithClock(clock.Now))
	defer rl.Stop()

	rl.Allow("k")
	rl.Allow("k")
	if rl.Allow("k") {
		t.Fatal("should be denied within window")
	}

	// Advance past the window — requests auto-replenish.
	clock.Advance(61 * time.Second)

	if !rl.Allow("k") {
		t.Fatal("should be allowed after window expires")
	}
}

func TestWindowPartialExpiry(t *testing.T) {
	clock := newTestClock(testEpoch)
	rl := NewRateLimiter(2, time.Minute, WithClock(clock.Now))
	defer rl.Stop()

	rl.Allow("k") // t=0s
	clock.Advance(30 * time.Second)
	rl.Allow("k") // t=30s

	if rl.Allow("k") {
		t.Fatal("should be denied at t=30s")
	}

	// Advance to t=61s — first request expires, second still active.
	clock.Advance(31 * time.Second)

	if !rl.Allow("k") {
		t.Fatal("should allow one more after first request expired")
	}
	if rl.Allow("k") {
		t.Fatal("should deny — two active requests again")
	}
}

func TestConcurrentSameKey(t *testing.T) {
	const limit = 100
	rl := NewRateLimiter(limit, time.Minute)
	defer rl.Stop()

	var wg sync.WaitGroup
	var allowed atomic.Int64

	goroutines := 50
	requestsPerGoroutine := 10 // 50*10 = 500 total attempts

	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range requestsPerGoroutine {
				if rl.Allow("shared") {
					allowed.Add(1)
				}
			}
		}()
	}

	wg.Wait()

	got := allowed.Load()
	if got != int64(limit) {
		t.Fatalf("expected exactly %d allowed, got %d", limit, got)
	}
}

func TestConcurrentMultipleKeys(t *testing.T) {
	const limit = 10
	rl := NewRateLimiter(limit, time.Minute)
	defer rl.Stop()

	var wg sync.WaitGroup
	keys := 20

	for i := range keys {
		wg.Add(1)
		go func(key string) {
			defer wg.Done()
			var allowed int
			for range limit + 5 {
				if rl.Allow(key) {
					allowed++
				}
			}
			if allowed != limit {
				t.Errorf("key %s: expected %d allowed, got %d", key, limit, allowed)
			}
		}(fmt.Sprintf("key-%d", i))
	}

	wg.Wait()
}

func TestConcurrentAllowAndReset(t *testing.T) {
	rl := NewRateLimiter(5, time.Minute)
	defer rl.Stop()

	var wg sync.WaitGroup

	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				rl.Allow("key")
			}
		}()
	}

	for range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				rl.Reset("key")
			}
		}()
	}

	wg.Wait()
}

func TestZeroLimit(t *testing.T) {
	rl := NewRateLimiter(0, time.Minute)
	defer rl.Stop()

	if rl.Allow("anyone") {
		t.Fatal("zero limit should reject all requests")
	}
}

func TestSingleRequestLimit(t *testing.T) {
	rl := NewRateLimiter(1, time.Minute)
	defer rl.Stop()

	if !rl.Allow("user") {
		t.Fatal("first request should be allowed")
	}
	if rl.Allow("user") {
		t.Fatal("second request should be denied")
	}
}

func TestEmptyKey(t *testing.T) {
	rl := NewRateLimiter(2, time.Minute)
	defer rl.Stop()

	if !rl.Allow("") {
		t.Fatal("empty key first request should be allowed")
	}
	if !rl.Allow("") {
		t.Fatal("empty key second request should be allowed")
	}
	if rl.Allow("") {
		t.Fatal("empty key third request should be denied")
	}
}

func TestRemaining(t *testing.T) {
	rl := NewRateLimiter(3, time.Minute)
	defer rl.Stop()

	if got := rl.Remaining("x"); got != 3 {
		t.Fatalf("expected 3 remaining, got %d", got)
	}

	rl.Allow("x")
	if got := rl.Remaining("x"); got != 2 {
		t.Fatalf("expected 2 remaining, got %d", got)
	}

	rl.Allow("x")
	rl.Allow("x")
	if got := rl.Remaining("x"); got != 0 {
		t.Fatalf("expected 0 remaining, got %d", got)
	}
}

func TestRemainingReplenishes(t *testing.T) {
	clock := newTestClock(testEpoch)
	rl := NewRateLimiter(2, time.Minute, WithClock(clock.Now))
	defer rl.Stop()

	rl.Allow("k")
	rl.Allow("k")
	if got := rl.Remaining("k"); got != 0 {
		t.Fatalf("expected 0 remaining, got %d", got)
	}

	clock.Advance(61 * time.Second)

	if got := rl.Remaining("k"); got != 2 {
		t.Fatalf("expected 2 remaining after window, got %d", got)
	}
}

func TestAllowWithInfoReturnsResetAt(t *testing.T) {
	clock := newTestClock(testEpoch)
	rl := NewRateLimiter(2, time.Minute, WithClock(clock.Now))
	defer rl.Stop()

	allowed, remaining, resetAt := rl.AllowWithInfo("k")
	if !allowed || remaining != 1 {
		t.Fatalf("first call: allowed=%v remaining=%d", allowed, remaining)
	}
	// resetAt should be first timestamp + window = t=0 + 1min
	expectedReset := testEpoch.Add(time.Minute)
	if !resetAt.Equal(expectedReset) {
		t.Fatalf("expected resetAt=%v, got %v", expectedReset, resetAt)
	}

	clock.Advance(10 * time.Second)
	allowed, remaining, resetAt = rl.AllowWithInfo("k")
	if !allowed || remaining != 0 {
		t.Fatalf("second call: allowed=%v remaining=%d", allowed, remaining)
	}
	// resetAt still references the oldest timestamp (t=0) + window
	if !resetAt.Equal(expectedReset) {
		t.Fatalf("expected resetAt=%v, got %v", expectedReset, resetAt)
	}

	// Third call: denied
	allowed, remaining, resetAt = rl.AllowWithInfo("k")
	if allowed || remaining != 0 {
		t.Fatalf("third call: allowed=%v remaining=%d", allowed, remaining)
	}
	if !resetAt.Equal(expectedReset) {
		t.Fatalf("expected resetAt=%v, got %v", expectedReset, resetAt)
	}
}

func TestLimitAndWindowAccessors(t *testing.T) {
	rl := NewRateLimiter(42, 5*time.Minute)
	defer rl.Stop()

	if got := rl.Limit(); got != 42 {
		t.Fatalf("expected Limit()=42, got %d", got)
	}
	if got := rl.Window(); got != 5*time.Minute {
		t.Fatalf("expected Window()=5m, got %v", got)
	}
}

func TestReset(t *testing.T) {
	rl := NewRateLimiter(2, time.Minute)
	defer rl.Stop()

	rl.Allow("user")
	rl.Allow("user")
	if rl.Allow("user") {
		t.Fatal("should be denied before reset")
	}

	rl.Reset("user")

	if !rl.Allow("user") {
		t.Fatal("should be allowed after reset")
	}
}

func TestStopIsIdempotent(t *testing.T) {
	rl := NewRateLimiter(5, time.Minute)
	rl.Stop()
	rl.Stop() // must not panic
}

func TestAllowAfterStop(t *testing.T) {
	rl := NewRateLimiter(2, time.Minute)
	rl.Stop()

	if !rl.Allow("key") {
		t.Fatal("Allow should still work after Stop")
	}
	if !rl.Allow("key") {
		t.Fatal("second Allow should still work after Stop")
	}
	if rl.Allow("key") {
		t.Fatal("third Allow should be denied — rate limit still enforced after Stop")
	}
}

func TestNewRateLimiterPanicsOnNegativeLimit(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic for negative limit")
		}
	}()
	NewRateLimiter(-1, time.Minute)
}

func TestNewRateLimiterPanicsOnZeroWindow(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic for zero window")
		}
	}()
	NewRateLimiter(10, 0)
}

func TestNewRateLimiterPanicsOnNegativeWindow(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic for negative window")
		}
	}()
	NewRateLimiter(10, -time.Second)
}

// Benchmarks use fixed limits to measure steady-state performance,
// not unbounded slice growth.

func BenchmarkAllowSteadyState(b *testing.B) {
	// After 1000 allowed requests the rest are denied (fast path).
	// This measures realistic mixed throughput for a single key.
	rl := NewRateLimiter(1000, time.Minute)
	defer rl.Stop()

	for range b.N {
		rl.Allow("key")
	}
}

func BenchmarkAllowDenied(b *testing.B) {
	rl := NewRateLimiter(1, time.Minute)
	defer rl.Stop()
	rl.Allow("key") // exhaust budget

	b.ResetTimer()
	for range b.N {
		rl.Allow("key")
	}
}

func BenchmarkAllowParallelContention(b *testing.B) {
	// Fixed limit; measures mutex contention across goroutines on a single key.
	rl := NewRateLimiter(1000, time.Minute)
	defer rl.Stop()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			rl.Allow("key")
		}
	})
}

func BenchmarkAllowDistinctKeys(b *testing.B) {
	rl := NewRateLimiter(10, time.Minute)
	defer rl.Stop()

	keys := make([]string, b.N)
	for i := range b.N {
		keys[i] = strconv.Itoa(i)
	}

	b.ResetTimer()
	for i := range b.N {
		rl.Allow(keys[i])
	}
}
