package ratelimiter

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"
)

func TestMiddlewareAllowsRequests(t *testing.T) {
	clock := newTestClock(testEpoch)
	rl := NewRateLimiter(2, time.Minute, WithClock(clock.Now))
	defer rl.Stop()

	handler := Middleware(rl, KeyByHeader("X-API-Key"))(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-API-Key", "test-key")

	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
	if got := rr.Header().Get(HeaderRateLimitLimit); got != "2" {
		t.Fatalf("expected %s=2, got %s", HeaderRateLimitLimit, got)
	}
	if got := rr.Header().Get(HeaderRateLimitRemaining); got != "1" {
		t.Fatalf("expected %s=1, got %s", HeaderRateLimitRemaining, got)
	}

	// resetAt = first timestamp (testEpoch) + 1min window
	expectedReset := testEpoch.Add(time.Minute)
	gotReset := rr.Header().Get(HeaderRateLimitReset)
	if gotReset != strconv.FormatInt(expectedReset.Unix(), 10) {
		t.Fatalf("expected %s=%d, got %s", HeaderRateLimitReset, expectedReset.Unix(), gotReset)
	}
}

func TestMiddlewareRejects(t *testing.T) {
	clock := newTestClock(testEpoch)
	rl := NewRateLimiter(1, time.Minute, WithClock(clock.Now))
	defer rl.Stop()

	handler := Middleware(rl, KeyByIP())(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	)

	req := httptest.NewRequest(http.MethodGet, "/", nil)

	// First request: allowed.
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("first request: expected 200, got %d", rr.Code)
	}

	// Advance 10s so Retry-After is predictable.
	clock.Advance(10 * time.Second)

	// Second request: rate limited.
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	if rr.Code != http.StatusTooManyRequests {
		t.Fatalf("second request: expected 429, got %d", rr.Code)
	}
	if got := rr.Header().Get(HeaderRetryAfter); got != "51" {
		// resetAt = epoch + 1min, now = epoch + 10s, diff = 50s, +1 rounding = 51
		t.Fatalf("expected %s=51, got %s", HeaderRetryAfter, got)
	}
	if got := rr.Header().Get(HeaderRateLimitRemaining); got != "0" {
		t.Fatalf("expected %s=0, got %s", HeaderRateLimitRemaining, got)
	}
	if got := rr.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("expected Content-Type=application/json, got %s", got)
	}

	// Verify JSON body is well-formed.
	var errResp ErrorResponse
	if err := json.NewDecoder(rr.Body).Decode(&errResp); err != nil {
		t.Fatalf("failed to decode JSON body: %v", err)
	}
	if errResp.Error != ErrRateLimitExceeded {
		t.Fatalf("expected error=%q, got %q", ErrRateLimitExceeded, errResp.Error)
	}
}

func TestMiddlewareIsolatesKeys(t *testing.T) {
	rl := NewRateLimiter(1, time.Minute)
	defer rl.Stop()

	handler := Middleware(rl, KeyByHeader("X-API-Key"))(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	)

	// Exhaust key-A.
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-API-Key", "key-A")
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("key-A first: expected 200, got %d", rr.Code)
	}

	// key-A rejected.
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	if rr.Code != http.StatusTooManyRequests {
		t.Fatalf("key-A second: expected 429, got %d", rr.Code)
	}

	// key-B still allowed.
	req2 := httptest.NewRequest(http.MethodGet, "/", nil)
	req2.Header.Set("X-API-Key", "key-B")
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, req2)
	if rr.Code != http.StatusOK {
		t.Fatalf("key-B first: expected 200, got %d", rr.Code)
	}
}

func TestMiddlewareMissingHeader(t *testing.T) {
	rl := NewRateLimiter(1, time.Minute)
	defer rl.Stop()

	handler := Middleware(rl, KeyByHeader("X-API-Key"))(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	)

	// No X-API-Key header — all such requests share the "" bucket.
	req := httptest.NewRequest(http.MethodGet, "/", nil)

	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("first missing-key request: expected 200, got %d", rr.Code)
	}

	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	if rr.Code != http.StatusTooManyRequests {
		t.Fatalf("second missing-key request: expected 429, got %d", rr.Code)
	}
}

func TestKeyByIPStripsPort(t *testing.T) {
	keyFn := KeyByIP()

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = "192.168.1.1:54321"

	got := keyFn(req)
	if got != "192.168.1.1" {
		t.Fatalf("expected 192.168.1.1, got %s", got)
	}
}

func TestKeyByIPv6(t *testing.T) {
	keyFn := KeyByIP()

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = "[::1]:8080"

	got := keyFn(req)
	if got != "::1" {
		t.Fatalf("expected ::1, got %s", got)
	}
}

func TestKeyByIPNoPort(t *testing.T) {
	keyFn := KeyByIP()

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = "192.168.1.1"

	got := keyFn(req)
	if got != "192.168.1.1" {
		t.Fatalf("expected 192.168.1.1, got %s", got)
	}
}
