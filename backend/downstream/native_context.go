package downstream

import (
	"context"
	"errors"
	"net/url"
	"strconv"
	"time"

	"gorm.io/gorm"
)

type NativeChannelContext struct {
	DownstreamID uint          `json:"-"`
	Channel      RemoteChannel `json:"channel"`
	ObservedAt   time.Time     `json:"observed_at"`
}

// Only inspect this local channel; never scan every gateway channel or fall
// back to the remote adapter. Key reconciliation uses the existing authorized
// observation inventory and private comparison, without provider requests.
func (s *Service) NativeChannelContext(ctx context.Context, channelID int64) (*NativeChannelContext, error) {
	return s.nativeChannelContext(ctx, channelID, true)
}

// NativeChannelContextReadOnly compares current private host keys with the
// existing inventory without reconciling or persisting association rows.
func (s *Service) NativeChannelContextReadOnly(ctx context.Context, channelID int64) (*NativeChannelContext, error) {
	return s.nativeChannelContext(ctx, channelID, false)
}

func (s *Service) nativeChannelContext(ctx context.Context, channelID int64, persist bool) (*NativeChannelContext, error) {
	if s.native == nil || channelID <= 0 || channelID > 2147483647 {
		return nil, errors.New("本地渠道信息不可用")
	}
	item, err := s.nativeItem(true)
	if err != nil {
		return nil, err
	}
	page, err := s.native.Snapshot(ctx, url.Values{"after_id": {strconv.FormatInt(channelID-1, 10)}, "limit": {"1"}})
	if err != nil {
		return nil, errors.New("本地渠道读取不可用")
	}
	if page == nil || len(page.Channels) != 1 || page.Channels[0].ID != channelID {
		return nil, gorm.ErrRecordNotFound
	}
	raw := page.Channels[0]
	channels := []RemoteChannel{(remoteChannelRaw{ID: raw.ID, Name: raw.Name, Type: raw.Type, Status: raw.Status, Models: raw.Models, Priority: raw.Priority, Weight: raw.Weight, Group: raw.Group, Balance: raw.Balance}).toRemoteChannel()}
	binding, err := s.items.KeyBinding(ctx, item.ID, channelID)
	if err == nil {
		channels[0].Binding = binding
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, errors.New("渠道绑定读取不可用")
	}
	attachDownstreamGroupRatios(channels, page.GroupRatios)
	if err := s.resolveNativeKeys(ctx, channels, persist); err != nil {
		if channels[0].NativeBinding {
			channels[0].Binding, channels[0].NativeBinding = nil, false
		}
		channels[0].NativeAssociationStatus = "unavailable"
		channels[0].NativeKeyDiagnostics = nil
		channels[0].NativeAssociations = nil
		channels[0].NativeCostAssociations = nil
	}
	return &NativeChannelContext{DownstreamID: item.ID, Channel: channels[0], ObservedAt: time.Now().UTC()}, nil
}
