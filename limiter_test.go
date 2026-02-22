package ratelimiter

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBasicAllowDeny(t *testing.T) {
	rl := NewRateLimiter(5, time.Minute)

	for i := 0; i < 5; i++ {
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

	// Exhaust user A's limit.
	rl.Allow("A")
	rl.Allow("A")
	if rl.Allow("A") {
		t.Fatal("user A should be rate limited")
	}

	// User B should be unaffected.
	if !rl.Allow("B") {
		t.Fatal("user B should be allowed")
	}
}

func TestWindowExpiry(t *testing.T) {
	// Use a very short window so the test runs fast.
	rl := NewRateLimiter(2, 50*time.Millisecond)

	rl.Allow("k")
	rl.Allow("k")
	if rl.Allow("k") {
		t.Fatal("should be denied before window expires")
	}

	// Wait for the window to pass.
	time.Sleep(60 * time.Millisecond)

	if !rl.Allow("k") {
		t.Fatal("should be allowed after window expires")
	}
}

func TestConcurrentSameKey(t *testing.T) {
	const limit = 100
	rl := NewRateLimiter(limit, time.Minute)

	var wg sync.WaitGroup
	var allowed atomic.Int64

	goroutines := 50
	requestsPerGoroutine := 10 // 50*10 = 500 total attempts

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < requestsPerGoroutine; j++ {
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

	var wg sync.WaitGroup
	keys := 20

	for i := 0; i < keys; i++ {
		wg.Add(1)
		go func(key string) {
			defer wg.Done()
			var allowed int
			for j := 0; j < limit+5; j++ {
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

func TestZeroLimit(t *testing.T) {
	rl := NewRateLimiter(0, time.Minute)

	if rl.Allow("anyone") {
		t.Fatal("zero limit should reject all requests")
	}
}

func TestSingleRequestLimit(t *testing.T) {
	rl := NewRateLimiter(1, time.Minute)

	if !rl.Allow("user") {
		t.Fatal("first request should be allowed")
	}
	if rl.Allow("user") {
		t.Fatal("second request should be denied")
	}
}

func TestEmptyKey(t *testing.T) {
	rl := NewRateLimiter(2, time.Minute)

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
