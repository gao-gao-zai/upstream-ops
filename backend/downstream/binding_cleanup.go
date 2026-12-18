package downstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

type OrphanBinding struct {
	storage.DownstreamKeyBinding
	CleanupVersion string `json:"cleanup_version"`
}

type BindingCleanupResult struct {
	Deleted       bool `json:"deleted"`
	OrphanCleanup bool `json:"orphan_cleanup"`
}

// bindingInventory requires a complete authoritative inventory. A failed page,
// malformed response or inconsistent total can never turn into deletion evidence.
func (s *Service) bindingInventory(ctx context.Context) (*storage.Downstream, map[int64]bool, error) {
	ids := map[int64]bool{}
	if s.native != nil {
		item, err := s.nativeItem(false)
		if err != nil {
			return nil, nil, err
		}
		inventory, err := s.NativeInventory(ctx)
		if err != nil {
			return nil, nil, err
		}
		for _, channel := range inventory.Channels {
			ids[channel.ID] = true
		}
		return item, ids, nil
	}
	item, token, err := s.credentials()
	if err != nil {
		return nil, nil, err
	}
	total := -1
	for page := 1; page <= 100000; page++ {
		body, err := s.get(ctx, item.SiteURL+"/api/channel/?p="+strconv.Itoa(page)+"&page_size=100", item.UserID, token)
		if err != nil {
			return nil, nil, fmt.Errorf("读取完整下游渠道列表失败: %w", err)
		}
		var response struct {
			Data *struct {
				Items []remoteChannelRaw `json:"items"`
				Total *int               `json:"total"`
			} `json:"data"`
		}
		if json.Unmarshal(body, &response) != nil || response.Data == nil || response.Data.Total == nil || *response.Data.Total < 0 {
			return nil, nil, errors.New("下游渠道列表不完整，不能判定渠道已删除")
		}
		if total >= 0 && total != *response.Data.Total {
			return nil, nil, errors.New("下游渠道列表在读取期间变化，请重新检查")
		}
		total = *response.Data.Total
		for _, channel := range response.Data.Items {
			if channel.ID <= 0 || ids[channel.ID] {
				return nil, nil, errors.New("下游渠道列表包含无效或重复记录")
			}
			ids[channel.ID] = true
		}
		if len(ids) == total {
			return item, ids, nil
		}
		if len(ids) > total || len(response.Data.Items) == 0 {
			return nil, nil, errors.New("下游渠道列表不完整，不能判定渠道已删除")
		}
	}
	return nil, nil, errors.New("下游渠道列表超过安全读取范围")
}

func (s *Service) ListOrphanBindings(ctx context.Context) ([]OrphanBinding, error) {
	item, ids, err := s.bindingInventory(ctx)
	if err != nil {
		return nil, err
	}
	bindings, err := s.items.ListKeyBindings(item.ID)
	if err != nil {
		return nil, err
	}
	result := make([]OrphanBinding, 0)
	for _, binding := range bindings {
		if !ids[binding.DownstreamChannelID] {
			result = append(result, OrphanBinding{DownstreamKeyBinding: binding, CleanupVersion: storage.NativeRelayBindingVersion(binding)})
		}
	}
	return result, nil
}

func (s *Service) UnbindChannelWithVersion(ctx context.Context, channelID int64, expectedVersion, actor string) (*BindingCleanupResult, error) {
	if channelID <= 0 {
		return nil, errors.New("下游渠道 ID 无效")
	}
	item, ids, err := s.bindingInventory(ctx)
	if err != nil {
		return nil, err
	}
	result := &BindingCleanupResult{OrphanCleanup: !ids[channelID]}
	binding, err := s.items.KeyBinding(ctx, item.ID, channelID)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return result, nil
	}
	if err != nil {
		return nil, err
	}
	version := storage.NativeRelayBindingVersion(*binding)
	if expectedVersion != "" && expectedVersion != version {
		return nil, storage.ErrKeyBindingChanged
	}
	if result.OrphanCleanup && expectedVersion == "" {
		return nil, storage.ErrKeyBindingChanged
	}
	if ids[channelID] {
		// Existing native channels still require the native key-control workflow.
		if s.native != nil {
			return nil, ErrNativeWriteNotReady
		}
		_, token, err := s.credentials()
		if err != nil {
			return nil, err
		}
		payload, err := json.Marshal(map[string]any{"id": channelID, "key": ""})
		if err != nil {
			return nil, err
		}
		if _, err := s.request(ctx, http.MethodPut, item.SiteURL+"/api/channel/", item.UserID, token, payload); err != nil {
			return nil, fmt.Errorf("清空下游渠道 Key 失败: %w", err)
		}
	}
	result.Deleted, err = s.items.DeleteKeyBindingWithAudit(ctx, item.ID, channelID, version, actor, result.OrphanCleanup)
	if err != nil {
		return nil, err
	}
	if result.Deleted {
		s.publish(ctx, eventbus.Event{
			Type: "downstream.channel.unbound", Source: "downstream", AggregateType: "downstream_channel", AggregateID: fmt.Sprint(channelID),
			Summary: "上下游渠道绑定已解除", Data: map[string]any{"downstream_id": item.ID, "downstream_channel_id": channelID, "orphan_cleanup": result.OrphanCleanup, "supplier_key_deleted": false},
		})
	}
	return result, nil
}
