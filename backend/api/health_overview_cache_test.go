package api

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type overviewCacheResult struct {
	value any
	err   error
}

// Done is observed only after get has registered or joined an inflight call.
type overviewObservedContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (ctx *overviewObservedContext) Done() <-chan struct{} {
	ctx.once.Do(func() { close(ctx.waiting) })
	return ctx.Context.Done()
}

func overviewObserve(ctx context.Context) *overviewObservedContext {
	return &overviewObservedContext{Context: ctx, waiting: make(chan struct{})}
}

func overviewWait(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for cache operation")
	}
}

func overviewResult(t *testing.T, ch <-chan overviewCacheResult) overviewCacheResult {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for cache result")
		return overviewCacheResult{}
	}
}

func overviewAsync(cache *healthOverviewCache, ctx context.Context, key string, loader func() (any, error)) <-chan overviewCacheResult {
	result := make(chan overviewCacheResult, 1)
	go func() {
		value, err := cache.get(ctx, key, loader)
		result <- overviewCacheResult{value, err}
	}()
	return result
}

func overviewValue(value any) func() (any, error) {
	return func() (any, error) { return value, nil }
}

func TestHealthOverviewCacheHitBypassesSlowMiss(t *testing.T) {
	cache := &healthOverviewCache{}
	if _, err := cache.get(context.Background(), "hot", overviewValue("cached")); err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	slow := overviewAsync(cache, context.Background(), "slow", func() (any, error) {
		close(started)
		<-release
		return "slow", nil
	})
	overviewWait(t, started)
	hit := overviewAsync(cache, context.Background(), "hot", overviewValue("incorrect"))
	if result := overviewResult(t, hit); result.err != nil || result.value != "cached" {
		t.Fatalf("hit = %+v", result)
	}
	releaseOnce.Do(func() { close(release) })
	if result := overviewResult(t, slow); result.err != nil || result.value != "slow" {
		t.Fatalf("slow result = %+v", result)
	}
}

func TestHealthOverviewCacheSameKeyDedup(t *testing.T) {
	cache := &healthOverviewCache{}
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	loader := func() (any, error) {
		calls.Add(1)
		close(started)
		<-release
		return "shared", nil
	}
	leader := overviewAsync(cache, context.Background(), "key", loader)
	overviewWait(t, started)
	followers := make([]<-chan overviewCacheResult, 12)
	for i := range followers {
		ctx := overviewObserve(context.Background())
		followers[i] = overviewAsync(cache, ctx, "key", loader)
		overviewWait(t, ctx.waiting)
	}
	close(release)
	for _, resultCh := range append(followers, leader) {
		if result := overviewResult(t, resultCh); result.err != nil || result.value != "shared" {
			t.Fatalf("shared result = %+v", result)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("loader calls = %d", calls.Load())
	}
}

func TestHealthOverviewCacheColdConcurrencyOne(t *testing.T) {
	cache := &healthOverviewCache{}
	entered := make(chan struct{}, 16)
	release := make(chan struct{})
	var active, maximum atomic.Int32
	loader := func() (any, error) {
		n := active.Add(1)
		for old := maximum.Load(); n > old; old = maximum.Load() {
			if maximum.CompareAndSwap(old, n) {
				break
			}
		}
		entered <- struct{}{}
		<-release
		active.Add(-1)
		return "ok", nil
	}
	results := []<-chan overviewCacheResult{overviewAsync(cache, context.Background(), "first", loader)}
	overviewWait(t, entered)
	for i := 0; i < 12; i++ {
		ctx := overviewObserve(context.Background())
		results = append(results, overviewAsync(cache, ctx, fmt.Sprint(i), loader))
		overviewWait(t, ctx.waiting)
	}
	close(release)
	for _, resultCh := range results {
		if result := overviewResult(t, resultCh); result.err != nil {
			t.Fatal(result.err)
		}
	}
	if maximum.Load() != 1 {
		t.Fatalf("max cold concurrency = %d", maximum.Load())
	}
}

func TestHealthOverviewCacheCancellation(t *testing.T) {
	cache := &healthOverviewCache{}
	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	defer cancelLeader()
	started := make(chan struct{})
	leader := overviewAsync(cache, leaderCtx, "key", func() (any, error) {
		close(started)
		<-leaderCtx.Done()
		return nil, leaderCtx.Err()
	})
	overviewWait(t, started)

	followerCtx, cancelFollower := context.WithCancel(context.Background())
	followerObserved := overviewObserve(followerCtx)
	follower := overviewAsync(cache, followerObserved, "key", overviewValue("wrong"))
	overviewWait(t, followerObserved.waiting)
	cancelFollower()
	if result := overviewResult(t, follower); !errors.Is(result.err, context.Canceled) {
		t.Fatalf("follower = %+v", result)
	}

	queuedCtx, cancelQueued := context.WithCancel(context.Background())
	queuedObserved := overviewObserve(queuedCtx)
	var queuedCalls atomic.Int32
	queued := overviewAsync(cache, queuedObserved, "queued", func() (any, error) {
		queuedCalls.Add(1)
		return "wrong", nil
	})
	overviewWait(t, queuedObserved.waiting)
	cancelQueued()
	if result := overviewResult(t, queued); !errors.Is(result.err, context.Canceled) {
		t.Fatalf("queued = %+v", result)
	}
	if queuedCalls.Load() != 0 {
		t.Fatal("canceled queued loader ran")
	}

	remainingCtx := overviewObserve(context.Background())
	remaining := overviewAsync(cache, remainingCtx, "key", overviewValue("retry"))
	overviewWait(t, remainingCtx.waiting)
	cancelLeader()
	if result := overviewResult(t, leader); !errors.Is(result.err, context.Canceled) {
		t.Fatalf("leader cancellation = %+v", result)
	}
	if result := overviewResult(t, remaining); result.err != nil || result.value != "retry" {
		t.Fatalf("live follower retry = %+v", result)
	}
	for _, key := range []string{"key", "queued"} {
		if value, err := cache.get(context.Background(), key, overviewValue("retry")); err != nil || value != "retry" {
			t.Fatalf("retry = %v, %v", value, err)
		}
	}
	if _, err := cache.get(leaderCtx, "key", overviewValue("wrong")); !errors.Is(err, context.Canceled) {
		t.Fatalf("already canceled hit = %v", err)
	}
}

func TestHealthOverviewCacheFollowerRetryPolicy(t *testing.T) {
	businessErr := errors.New("database failed")
	for _, tc := range []struct {
		name  string
		err   error
		retry bool
	}{
		{"canceled", fmt.Errorf("query: %w", context.Canceled), true},
		{"deadline", fmt.Errorf("query: %w", context.DeadlineExceeded), true},
		{"business", businessErr, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := &healthOverviewCache{}
			started, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			defer releaseOnce.Do(func() { close(release) })
			leader := overviewAsync(cache, context.Background(), "key", func() (any, error) {
				close(started)
				<-release
				return nil, tc.err
			})
			overviewWait(t, started)
			var calls atomic.Int32
			followers := make([]<-chan overviewCacheResult, 8)
			for i := range followers {
				ctx := overviewObserve(context.Background())
				followers[i] = overviewAsync(cache, ctx, "key", func() (any, error) {
					calls.Add(1)
					return "rebuilt", nil
				})
				overviewWait(t, ctx.waiting)
			}
			releaseOnce.Do(func() { close(release) })
			if result := overviewResult(t, leader); !errors.Is(result.err, tc.err) {
				t.Fatalf("leader = %+v", result)
			}
			for _, ch := range followers {
				result := overviewResult(t, ch)
				if tc.retry {
					if result.err != nil || result.value != "rebuilt" {
						t.Fatalf("retry = %+v", result)
					}
				} else if !errors.Is(result.err, tc.err) {
					t.Fatalf("business error = %+v", result)
				}
			}
			wantCalls := int32(0)
			if tc.retry {
				wantCalls = 1
			}
			if calls.Load() != wantCalls {
				t.Fatalf("retry loader calls = %d, want %d", calls.Load(), wantCalls)
			}
			cache.mu.Lock()
			defer cache.mu.Unlock()
			if len(cache.inflight) != 0 || len(cache.gate) != 0 {
				t.Fatal("retry left inflight or DB slot occupied")
			}
		})
	}
}

func TestHealthOverviewCacheExpiredAndErrorRetries(t *testing.T) {
	cache := &healthOverviewCache{entries: map[string]healthOverviewCacheEntry{
		"expired": {expiresAt: time.Now().Add(-time.Second), payload: "old"},
		"unused":  {expiresAt: time.Now().Add(-time.Second), payload: "old"},
	}}
	before := time.Now()
	if value, err := cache.get(context.Background(), "expired", overviewValue("new")); err != nil || value != "new" {
		t.Fatalf("expired retry = %v, %v", value, err)
	}
	cache.mu.Lock()
	expiresAt := cache.entries["expired"].expiresAt
	_, stale := cache.entries["unused"]
	cache.mu.Unlock()
	if stale {
		t.Fatal("expired entry was not pruned")
	}
	if expiresAt.Before(before.Add(35*time.Second)) || expiresAt.After(time.Now().Add(35*time.Second)) {
		t.Fatalf("unexpected TTL: %v", expiresAt)
	}
	failure := errors.New("database failed")
	for i := 0; i < 2; i++ {
		if _, err := cache.get(context.Background(), "error", func() (any, error) { return nil, failure }); !errors.Is(err, failure) {
			t.Fatalf("error = %v", err)
		}
	}
	if value, err := cache.get(context.Background(), "error", overviewValue("recovered")); err != nil || value != "recovered" {
		t.Fatalf("error retry = %v, %v", value, err)
	}
}

func TestHealthOverviewCacheCapacity(t *testing.T) {
	cache := &healthOverviewCache{}
	for i := 0; i < healthOverviewCacheMaxEntries+20; i++ {
		if _, err := cache.get(context.Background(), fmt.Sprint(i), overviewValue(i)); err != nil {
			t.Fatal(err)
		}
		cache.mu.Lock()
		if i == 0 {
			entry := cache.entries["0"]
			entry.expiresAt = entry.expiresAt.Add(-10 * time.Second)
			cache.entries["0"] = entry
		}
		size := len(cache.entries)
		cache.mu.Unlock()
		if size > healthOverviewCacheMaxEntries {
			t.Fatalf("cache size = %d", size)
		}
	}
	if len(cache.entries) != healthOverviewCacheMaxEntries {
		t.Fatalf("cache size = %d", len(cache.entries))
	}
	if _, ok := cache.entries["0"]; ok {
		t.Fatal("oldest entry was not evicted")
	}
}

func TestHealthOverviewCachePanicCleanup(t *testing.T) {
	cache := &healthOverviewCache{}
	started, release, recovered := make(chan struct{}), make(chan struct{}), make(chan any, 1)
	go func() {
		defer func() { recovered <- recover() }()
		_, _ = cache.get(context.Background(), "panic", func() (any, error) {
			close(started)
			<-release
			panic("loader panic")
		})
	}()
	overviewWait(t, started)
	ctx := overviewObserve(context.Background())
	follower := overviewAsync(cache, ctx, "panic", overviewValue("wrong"))
	overviewWait(t, ctx.waiting)
	queuedCtx := overviewObserve(context.Background())
	queued := overviewAsync(cache, queuedCtx, "other", overviewValue("other"))
	overviewWait(t, queuedCtx.waiting)
	close(release)
	select {
	case value := <-recovered:
		if value != "loader panic" {
			t.Fatalf("panic = %v", value)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("panic did not unwind")
	}
	if result := overviewResult(t, follower); !errors.Is(result.err, errHealthOverviewLoaderAborted) {
		t.Fatalf("panic follower = %+v", result)
	}
	if result := overviewResult(t, queued); result.err != nil || result.value != "other" {
		t.Fatalf("gate cleanup = %+v", result)
	}
	if result := overviewResult(t, overviewAsync(cache, context.Background(), "panic", overviewValue("retry"))); result.err != nil || result.value != "retry" {
		t.Fatalf("panic retry = %+v", result)
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if len(cache.inflight) != 0 || len(cache.gate) != 0 {
		t.Fatal("inflight or DB slot leaked")
	}
}
