package channel

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
)

const apiKeyCacheTTL = 30 * time.Minute

type apiKeyCacheID struct {
	ChannelID uint
	KeyID     int64
}

type apiKeyCacheEntry struct {
	Value        string
	ExpiresAt    time.Time
	Version      uint64
	ChannelEpoch uint64
}

func (s *Service) cachedAPIKey(
	ctx context.Context,
	channel *storage.Channel,
	resolved *connector.Channel,
	keyID int64,
) (string, uint64, error) {
	cacheID := apiKeyCacheID{ChannelID: channel.ID, KeyID: keyID}
	if entry, ok := s.loadAPIKeyCache(cacheID); ok {
		return entry.Value, entry.Version, nil
	}

	lock := s.apiKeyLock(cacheID)
	lock.Lock()
	defer lock.Unlock()
	if entry, ok := s.loadAPIKeyCache(cacheID); ok {
		return entry.Value, entry.Version, nil
	}

	conn, session, err := s.prepareAPIKeyReveal(ctx, channel, resolved)
	if err != nil {
		return "", 0, err
	}
	key, version, err := s.revealAndCacheAPIKey(ctx, channel, resolved, conn, session, cacheID)
	if err != nil {
		return "", 0, err
	}
	return key, version, nil
}

func (s *Service) refreshAPIKeyAfterAuthFailure(
	ctx context.Context,
	channel *storage.Channel,
	resolved *connector.Channel,
	keyID int64,
	failedVersion uint64,
) (string, error) {
	cacheID := apiKeyCacheID{ChannelID: channel.ID, KeyID: keyID}
	lock := s.apiKeyLock(cacheID)
	lock.Lock()
	defer lock.Unlock()

	if entry, ok := s.loadAPIKeyCache(cacheID); ok && entry.Version != failedVersion {
		return entry.Value, nil
	}
	s.apiKeyCache.Delete(cacheID)

	conn, session, err := s.prepareAPIKeyReveal(ctx, channel, resolved)
	if err != nil {
		return "", err
	}
	key, _, err := s.revealAndCacheAPIKey(ctx, channel, resolved, conn, session, cacheID)
	return key, err
}

func (s *Service) prepareAPIKeyReveal(
	ctx context.Context,
	channel *storage.Channel,
	resolved *connector.Channel,
) (connector.Connector, *connector.AuthSession, error) {
	conn, err := connector.For(resolved.Type)
	if err != nil {
		return nil, nil, err
	}
	s.applyHTTPConfig(conn)
	applyProxy(conn, resolved)
	session, err := s.EnsureSession(ctx, channel, resolved, conn)
	if err != nil {
		return nil, nil, err
	}
	return conn, session, nil
}

func (s *Service) revealAndCacheAPIKey(
	ctx context.Context,
	channel *storage.Channel,
	resolved *connector.Channel,
	conn connector.Connector,
	session *connector.AuthSession,
	cacheID apiKeyCacheID,
) (string, uint64, error) {
	epoch := s.apiKeyEpoch(channel.ID).Load()
	key, err := conn.RevealAPIKey(ctx, resolved, session, cacheID.KeyID)
	if err != nil {
		return "", 0, err
	}
	version := s.apiKeySerial.Add(1)
	entry := apiKeyCacheEntry{
		Value:        key,
		ExpiresAt:    time.Now().Add(apiKeyCacheTTL),
		Version:      version,
		ChannelEpoch: epoch,
	}
	s.storeAPIKeyCache(cacheID, entry)
	return key, version, nil
}

func (s *Service) storeAPIKeyCache(cacheID apiKeyCacheID, entry apiKeyCacheEntry) {
	s.apiKeyCache.Store(cacheID, entry)
	s.scheduleAPIKeyExpiry(cacheID, entry.Version, entry.ExpiresAt)
}

func (s *Service) scheduleAPIKeyExpiry(cacheID apiKeyCacheID, version uint64, expiresAt time.Time) {
	delay := time.Until(expiresAt)
	if delay < 0 {
		delay = 0
	}
	time.AfterFunc(delay, func() {
		raw, ok := s.apiKeyCache.Load(cacheID)
		if !ok {
			return
		}
		entry, ok := raw.(apiKeyCacheEntry)
		if !ok || entry.Version != version {
			return
		}
		if remaining := time.Until(entry.ExpiresAt); remaining > 0 {
			s.scheduleAPIKeyExpiry(cacheID, version, entry.ExpiresAt)
			return
		}
		s.apiKeyCache.CompareAndDelete(cacheID, raw)
	})
}

func (s *Service) loadAPIKeyCache(cacheID apiKeyCacheID) (apiKeyCacheEntry, bool) {
	raw, ok := s.apiKeyCache.Load(cacheID)
	if !ok {
		return apiKeyCacheEntry{}, false
	}
	entry, ok := raw.(apiKeyCacheEntry)
	if !ok || entry.Value == "" || time.Now().After(entry.ExpiresAt) ||
		entry.ChannelEpoch != s.apiKeyEpoch(cacheID.ChannelID).Load() {
		s.apiKeyCache.Delete(cacheID)
		return apiKeyCacheEntry{}, false
	}
	return entry, true
}

func (s *Service) apiKeyLock(cacheID apiKeyCacheID) *sync.Mutex {
	value, _ := s.apiKeyLocks.LoadOrStore(cacheID, &sync.Mutex{})
	return value.(*sync.Mutex)
}

func (s *Service) apiKeyEpoch(channelID uint) *atomic.Uint64 {
	value, _ := s.apiKeyEpochs.LoadOrStore(channelID, &atomic.Uint64{})
	return value.(*atomic.Uint64)
}

func (s *Service) InvalidateAPIKey(channelID uint, keyID int64) {
	cacheID := apiKeyCacheID{ChannelID: channelID, KeyID: keyID}
	lock := s.apiKeyLock(cacheID)
	lock.Lock()
	s.apiKeyCache.Delete(cacheID)
	lock.Unlock()
}

func (s *Service) InvalidateAPIKeyCache(channelID uint) {
	s.apiKeyEpoch(channelID).Add(1)
	s.apiKeyCache.Range(func(rawID, _ any) bool {
		cacheID, ok := rawID.(apiKeyCacheID)
		if ok && cacheID.ChannelID == channelID {
			s.apiKeyCache.Delete(cacheID)
		}
		return true
	})
}
