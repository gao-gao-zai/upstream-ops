package channel

import (
	"context"
	"errors"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
)

// GetMarginUsageByKey shares the account version checks around authentication
// with probe accounting. Only a billing provider can supply this evidence.
func (s *Service) GetMarginUsageByKey(ctx context.Context, account uint, version string, start, end time.Time, ids []int64) (map[int64]*connector.MarginUsageResult, error) {
	if len(ids) == 0 || !end.After(start) {
		return nil, errors.New("毛利查询范围无效")
	}
	for _, id := range ids {
		if id <= 0 {
			return nil, errors.New("毛利查询 Key 无效")
		}
	}
	ch, conn, session, err := s.probeUsageConnector(ctx, account, version, false)
	if err != nil {
		return nil, err
	}
	provider, ok := conn.(connector.MarginUsageBatchProvider)
	if !ok {
		return nil, errors.New("当前上游不支持按账户采集毛利用量")
	}
	return provider.GetMarginUsageByKey(ctx, ch, session, start, end, ids)
}
