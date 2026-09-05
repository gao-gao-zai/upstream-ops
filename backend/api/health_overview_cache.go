package api

import (
	"context"
	"errors"
	"sync"
	"time"
)

const (
	healthOverviewCacheTTL        = 35 * time.Second
	healthOverviewCacheMaxEntries = 128
)

var errHealthOverviewLoaderAborted = errors.New("health overview loader aborted")

type healthOverviewCacheEntry struct {
	expiresAt time.Time
	payload   any
}

type healthOverviewFlight struct {
	done    chan struct{}
	payload any
	err     error
}

type healthOverviewCache struct {
	mu       sync.Mutex
	entries  map[string]healthOverviewCacheEntry
	inflight map[string]*healthOverviewFlight
	gate     chan struct{}
}

func (cache *healthOverviewCache) get(ctx context.Context, key string, loader func() (any, error)) (any, error) {
	var flight *healthOverviewFlight
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		cache.mu.Lock()
		if cache.entries == nil {
			cache.entries = make(map[string]healthOverviewCacheEntry)
		}
		if cache.inflight == nil {
			cache.inflight = make(map[string]*healthOverviewFlight)
		}
		if cache.gate == nil {
			cache.gate = make(chan struct{}, 1)
		}
		now := time.Now()
		cache.pruneLocked(now)
		if entry, ok := cache.entries[key]; ok {
			cache.mu.Unlock()
			return entry.payload, nil
		}
		if flight, ok := cache.inflight[key]; ok {
			cache.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-flight.done:
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				if errors.Is(flight.err, context.Canceled) || errors.Is(flight.err, context.DeadlineExceeded) {
					continue
				}
				return flight.payload, flight.err
			}
		}
		flight = &healthOverviewFlight{done: make(chan struct{}), err: errHealthOverviewLoaderAborted}
		cache.inflight[key] = flight
		cache.mu.Unlock()
		break
	}

	// Keep ownership in this goroutine so panic propagates to HTTP recovery,
	// while every exit still publishes completion and releases the DB slot.
	acquired := false
	defer func() {
		if acquired {
			<-cache.gate
		}
		cache.mu.Lock()
		defer cache.mu.Unlock()
		if flight.err == nil {
			now := time.Now()
			cache.pruneLocked(now)
			if len(cache.entries) >= healthOverviewCacheMaxEntries {
				var oldestKey string
				var oldest time.Time
				for candidate, entry := range cache.entries {
					if oldest.IsZero() || entry.expiresAt.Before(oldest) {
						oldestKey, oldest = candidate, entry.expiresAt
					}
				}
				delete(cache.entries, oldestKey)
			}
			cache.entries[key] = healthOverviewCacheEntry{expiresAt: now.Add(healthOverviewCacheTTL), payload: flight.payload}
		}
		delete(cache.inflight, key)
		close(flight.done)
	}()

	select {
	case <-ctx.Done():
		flight.err = ctx.Err()
		return nil, flight.err
	case cache.gate <- struct{}{}:
		acquired = true
	}
	if err := ctx.Err(); err != nil {
		flight.err = err
		return nil, err
	}
	flight.payload, flight.err = loader()
	if err := ctx.Err(); err != nil {
		flight.payload, flight.err = nil, err
	}
	return flight.payload, flight.err
}

func (cache *healthOverviewCache) pruneLocked(now time.Time) {
	for key, entry := range cache.entries {
		if !now.Before(entry.expiresAt) {
			delete(cache.entries, key)
		}
	}
}
