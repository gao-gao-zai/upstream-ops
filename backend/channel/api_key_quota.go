package channel

import (
	"context"
	"errors"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
)

// APIKeyQuotaUnit returns a verified scale for a finite key-creation budget.
// This performs no login, balance refresh, token reveal or mutation.
func (s *Service) APIKeyQuotaUnit(ctx context.Context, channelID uint) (float64, error) {
	account, err := s.Channels.FindByID(channelID)
	if err != nil {
		return 0, err
	}
	if account.Type == storage.ChannelTypeSub2API {
		return 1, nil
	}
	resolved, err := s.Resolve(ctx, account)
	if err != nil {
		return 0, errors.New("无法读取上游额度单位配置")
	}
	conn, err := connector.For(resolved.Type)
	if err != nil {
		return 0, err
	}
	s.applyHTTPConfig(conn)
	applyProxy(conn, resolved)
	reader, ok := conn.(interface {
		APIKeyQuotaUnit(context.Context, *connector.Channel) (float64, error)
	})
	if !ok {
		return 0, errors.New("当前上游不支持核对额度单位")
	}
	return reader.APIKeyQuotaUnit(ctx, resolved)
}
