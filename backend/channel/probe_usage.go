package channel

import (
	"context"
	"errors"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
)

var errProbeAccountChanged = errors.New("探测费用采集账号已变更")

// Check ownership before authentication. An unsupported batch must not perform
// a redundant login or trigger the fallback after a failed supplier request.
func (s *Service) probeUsageConnector(ctx context.Context, id uint, version string, batch bool) (*connector.Channel, connector.Connector, *connector.AuthSession, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, err
	}
	if id == 0 || version == "" {
		return nil, nil, nil, errProbeAccountChanged
	}
	account, err := s.Channels.FindByID(id)
	if err != nil {
		return nil, nil, nil, err
	}
	if storage.ProbeAccountVersion(account) != version {
		return nil, nil, nil, errProbeAccountChanged
	}
	conn, err := connector.For(connector.ChannelType(account.Type))
	if err != nil {
		return nil, nil, nil, err
	}
	if _, ok := conn.(connector.ProbeUsageBatchProvider); batch && !ok {
		return nil, nil, nil, connector.ErrProbeUsageBatchUnsupported
	}
	resolved, session, err := s.openConnectorSession(ctx, account, conn)
	if errors.Is(err, errSessionAccountChanged) {
		return nil, nil, nil, errProbeAccountChanged
	}
	if err != nil {
		return nil, nil, nil, err
	}
	// A credential replacement may have completed while CheckAuth was blocked.
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, err
	}
	current, err := s.Channels.FindByID(id)
	if err != nil {
		return nil, nil, nil, err
	}
	if storage.ProbeAccountVersion(current) != version {
		return nil, nil, nil, errProbeAccountChanged
	}
	return resolved, conn, session, nil
}

func (s *Service) GetProbeUsageByKey(ctx context.Context, channelID uint, query connector.ProbeUsageQuery) (map[int64]*connector.MarginUsageResult, error) {
	if len(query.KeyIDs) == 0 || !query.End.After(query.Start) {
		return nil, errors.New("探测费用查询范围无效")
	}
	for _, id := range query.KeyIDs {
		if id <= 0 {
			return nil, errors.New("探测费用 Key 无效")
		}
	}
	ch, conn, session, err := s.probeUsageConnector(ctx, channelID, query.AccountVersion, true)
	if err != nil {
		return nil, err
	}
	return conn.(connector.ProbeUsageBatchProvider).GetProbeUsageByKey(ctx, ch, session, query)
}

// GetProbeUsageForKey keeps per-key suppliers on their existing usage API
// while enforcing the same account snapshot as the batch path.
func (s *Service) GetProbeUsageForKey(ctx context.Context, channelID uint, version string, query connector.MarginUsageQuery) (*connector.MarginUsageResult, error) {
	if query.KeyID <= 0 || !query.End.After(query.Start) {
		return nil, errors.New("探测费用查询范围无效")
	}
	ch, conn, session, err := s.probeUsageConnector(ctx, channelID, version, false)
	if err != nil {
		return nil, err
	}
	provider, ok := conn.(connector.MarginUsageProvider)
	if !ok {
		return nil, errors.New("当前上游不支持毛利用量采集")
	}
	return provider.GetMarginUsage(ctx, ch, session, query)
}
