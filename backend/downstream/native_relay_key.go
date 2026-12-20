package downstream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/google/uuid"
	"gorm.io/gorm"
)

type NativeRelayKeyChoice struct {
	SlotLabel   string                     `json:"slot_label,omitempty"`
	AccountName string                     `json:"account_name"`
	KeyName     string                     `json:"key_name"`
	GroupName   string                     `json:"group_name"`
	Ratio       float64                    `json:"ratio"`
	Command     nativedata.RelayKeyCommand `json:"command"`
}
type NativeRelayKeyView struct {
	ChannelID   int64                  `json:"channel_id"`
	Choices     []NativeRelayKeyChoice `json:"choices"`
	PendingBody string                 `json:"pending_body,omitempty"`
	Pending     bool                   `json:"pending"`
	Reason      string                 `json:"reason,omitempty"`
}

func (s *Service) RelayKeyControlsReady() bool {
	_, controller := s.native.(nativedata.RelayKeyController)
	_, matcher := s.native.(nativedata.KeyMatcher)
	return s.nativeRelayKeys && controller && matcher && s.nativeKeys != nil
}

// This bounded preview reads current host metadata and cached inventory only.
// It neither fetches supplier credentials nor reconciles legacy associations.
func (s *Service) NativeRelayKeyChoices(ctx context.Context, channelID int64, actor string) (*NativeRelayKeyView, error) {
	if !s.RelayKeyControlsReady() || channelID <= 0 || channelID > 2147483647 {
		return nil, ErrNativeWriteNotReady
	}
	if _, err := s.nativeItem(false); err != nil {
		return nil, err
	}
	view := &NativeRelayKeyView{ChannelID: channelID, Choices: []NativeRelayKeyChoice{}}
	body, pending, err := s.nativeKeys.PendingRelayKey(ctx, s.nativeID, channelID, actor)
	if err != nil {
		return nil, err
	}
	view.Pending, view.PendingBody = pending, body
	if pending {
		view.Reason = "该渠道有待恢复命令，请原操作人重新验证并核对结果"
		return view, nil
	}
	if _, err := s.nativeItem(true); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := s.lockNativeAssociation(ctx); err != nil {
		return nil, err
	}
	defer s.nativeMatchMu.Unlock()
	binding, err := s.items.KeyBinding(ctx, s.nativeID, channelID)
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, err
	}
	bindingVersion := ""
	if err == nil {
		bindingVersion = storage.NativeRelayBindingVersion(*binding)
	}
	page, err := s.native.Snapshot(ctx, url.Values{"after_id": {strconv.FormatInt(channelID-1, 10)}, "limit": {"1"}})
	if err != nil {
		return nil, err
	}
	if page == nil || len(page.Channels) != 1 || page.Channels[0].ID != channelID || page.Channels[0].Status != 1 || !nativeConfigurationVersionValid(page.Channels[0].ConfigurationVersion) {
		return nil, errors.New("渠道已停用、移除或配置不可用")
	}
	material := s.cipher.NativeFingerprintKey()
	epoch := nativedata.FingerprintEpoch(material)
	candidates, inventory, accounts, err := s.nativeKeyCandidates(ctx, epoch)
	if err != nil {
		return nil, err
	}
	matches, err := s.native.(nativedata.KeyMatcher).MatchKeys(ctx, nativedata.KeyMatchRequest{ChannelIDs: []int64{channelID}, Epoch: epoch, Material: nativedata.MatchMaterial(material), Candidates: candidates})
	if err != nil {
		return nil, err
	}
	if matches == nil || len(matches.Channels) != 1 || matches.Channels[0].ChannelID != channelID || !nativeConfigurationVersionValid(matches.Channels[0].SourceVersion) {
		return nil, errors.New("当前渠道比对不可用")
	}
	match := matches.Channels[0]
	if (!match.SingleKey || bindingVersion != "") && !s.nativeRelayKeySlots {
		view.Reason = "宿主尚未提供多 Key 或旧绑定联动能力，请升级后重试"
		return view, nil
	}
	if match.Reason != "" || len(match.Keys) == 0 || len(match.Keys) > 500 || (match.SingleKey && len(match.Keys) != 1) || (!match.SingleKey && bindingVersion != "") {
		view.Reason = "渠道凭据或旧多 Key 绑定需要在 NewAPI 渠道编辑器中处理"
		return view, nil
	}
	for _, key := range match.Keys {
		if !nativeConfigurationVersionValid(key.Fingerprint) {
			view.Reason = "结构化或不完整凭据请使用 NewAPI 渠道编辑器"
			return view, nil
		}
	}
	if len(candidates)*len(match.Keys) > 1000 {
		view.Reason = "替换候选过多，请使用 NewAPI 渠道编辑器"
		return view, nil
	}
	blocked, err := s.nativeKeys.RelayKeyBlocked(ctx, s.nativeID, channelID)
	if err != nil {
		return nil, err
	}
	for _, candidate := range candidates {
		if !slices.Contains(match.CompatibleCandidateIDs, candidate.ID) {
			continue
		}
		item := inventory[candidate.ID]
		if slices.ContainsFunc(match.Keys, func(key nativedata.KeyMatch) bool { return key.Fingerprint == item.Fingerprint }) {
			continue
		}
		if blocked[[2]int64{int64(item.ChannelID), item.KeyID}] {
			continue
		}
		expires := time.Now().UTC().Add(5 * time.Minute)
		if expires.After(item.ValidUntil) {
			expires = item.ValidUntil
		}
		endpoint := accounts[item.ChannelID].SiteURL
		if nativedata.RelayEndpoint(endpoint) != match.Endpoint {
			endpoint = match.Endpoint
		}
		command := nativedata.RelayKeyCommand{CommandID: uuid.NewString(), ChannelID: channelID, CandidateID: item.ID, UpstreamChannelID: item.ChannelID, UpstreamKeyID: item.KeyID, ExpectedVersion: match.SourceVersion, ExpectedConfigurationVersion: page.Channels[0].ConfigurationVersion, InventoryVersion: storage.NativeRelayInventoryVersion(item), TargetDigest: nativedata.RelayKeyTargetDigest(material, item.Fingerprint), Epoch: epoch, Endpoint: endpoint, ExpiresAt: expires}
		command.BindingVersion = bindingVersion
		for index, key := range match.Keys {
			label := ""
			if !match.SingleKey {
				command.ReplaceDigest = nativedata.RelayKeyTargetDigest(material, key.Fingerprint)
				command.CommandID = uuid.NewString()
				label = "Key " + strconv.Itoa(index+1)
				if !key.Active {
					label += "（已禁用）"
				}
			}
			view.Choices = append(view.Choices, NativeRelayKeyChoice{SlotLabel: label, AccountName: accounts[item.ChannelID].Name, KeyName: item.KeyName, GroupName: item.GroupName, Ratio: item.Ratio, Command: command})
		}
	}
	if len(view.Choices) == 0 {
		view.Reason = "没有同一上游地址的有效替换候选，请先使用原流程刷新密钥记录"
	}
	return view, nil
}

func decodeNativeRelayKey(body []byte, actor string) (nativedata.RelayKeyCommand, error) {
	var command nativedata.RelayKeyCommand
	id, err := strconv.ParseInt(strings.TrimPrefix(actor, "newapi:"), 10, 64)
	if err != nil || id <= 0 || actor != "newapi:"+strconv.FormatInt(id, 10) || len(body) == 0 || len(body) > 32768 {
		return command, errors.New("无效操作身份或命令")
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&command) != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return command, errors.New("无效替换命令")
	}
	parsed, err := uuid.Parse(command.CommandID)
	if err != nil || parsed.String() != command.CommandID || command.ChannelID <= 0 || command.ChannelID > 2147483647 || command.CandidateID == 0 || command.UpstreamChannelID == 0 || command.UpstreamKeyID <= 0 || command.ExpiresAt.IsZero() || command.Endpoint == "" || len(command.Endpoint) > 2048 || !utf8.ValidString(command.Reason) || strings.TrimSpace(command.Reason) == "" || command.Reason != strings.TrimSpace(command.Reason) || len(command.Reason) > 2000 {
		return command, errors.New("请重新读取候选并填写原因")
	}
	for _, version := range []string{command.ExpectedVersion, command.ExpectedConfigurationVersion, command.InventoryVersion, command.TargetDigest, command.Epoch} {
		if !nativeConfigurationVersionValid(version) {
			return command, errors.New("命令版本无效")
		}
	}
	for _, version := range []string{command.ReplaceDigest, command.BindingVersion} {
		if version != "" && !nativeConfigurationVersionValid(version) {
			return command, errors.New("替换目标或绑定版本无效")
		}
	}
	return command, nil
}

func (s *Service) ValidateNativeRelayKey(ctx context.Context, actor string, body []byte) (nativedata.RelayKeyCommand, error) {
	command, err := decodeNativeRelayKey(body, actor)
	if err != nil {
		return command, err
	}
	if !command.ExpiresAt.After(time.Now()) || command.ExpiresAt.After(time.Now().Add(5*time.Minute)) {
		return command, errors.New("替换确认已过期")
	}
	view, err := s.NativeRelayKeyChoices(ctx, command.ChannelID, actor)
	if err != nil {
		return command, err
	}
	for _, choice := range view.Choices {
		if command.ExpiresAt.After(choice.Command.ExpiresAt) {
			continue
		}
		expected := choice.Command
		expected.CommandID, expected.Reason, expected.ExpiresAt = command.CommandID, command.Reason, command.ExpiresAt
		if expected == command {
			return command, nil
		}
	}
	return command, errors.New("渠道、候选或原命令已变化，请恢复原命令或重新读取")
}

// ErrRelayKeyNotRegistered is only safe to report before supplier access and
// after an independent read confirms that this exact command has no receipt.
var ErrRelayKeyNotRegistered = errors.New("替换命令未登记")

// ErrRelayKeyReceiptNotFound describes only the current read. An earlier
// submission may still be in flight, so recovery must not resubmit it.
var ErrRelayKeyReceiptNotFound = errors.New("暂未查到原命令记录，请稍后重试恢复")

func (s *Service) relayKeyReservationError(ctx context.Context, actor string, body []byte, command nativedata.RelayKeyCommand, cause error) error {
	saved, err := s.nativeKeys.RelayKeyReceipt(ctx, s.nativeID, actor, string(body), command)
	if err != nil || saved != nil {
		return cause
	}
	return errors.Join(ErrRelayKeyNotRegistered, cause)
}

func (s *Service) ApplyNativeRelayKey(ctx context.Context, actor string, body []byte, recover bool, reveal func(context.Context, uint, int64) (string, error)) (*nativedata.RelayKeyResult, error) {
	if !s.RelayKeyControlsReady() {
		return nil, ErrNativeWriteNotReady
	}
	command, err := decodeNativeRelayKey(body, actor)
	if err != nil {
		return nil, err
	}
	if _, err := s.nativeItem(false); err != nil {
		return nil, err
	}
	saved, err := s.nativeKeys.RelayKeyReceipt(ctx, s.nativeID, actor, string(body), command)
	if err != nil {
		return nil, err
	}
	if recover {
		if saved == nil {
			return nil, ErrRelayKeyReceiptNotFound
		}
		// Recovery always consults the host, even for a completed journal. This
		// refreshes verification/cache status without replaying supplier actions.
		result, err := s.native.(nativedata.RelayKeyController).ApplyRelayKey(ctx, body, "", "")
		if err != nil {
			return nil, err
		}
		if err := s.nativeKeys.FinishRelayKey(ctx, s.nativeID, actor, string(body), command, result); err != nil {
			return nil, err
		}
		return result, nil
	}
	if saved != nil {
		return nil, errors.New("原命令已保留，请恢复结果，不能重复执行")
	}
	if reveal == nil {
		return nil, s.relayKeyReservationError(ctx, actor, body, command, errors.New("上游密钥服务不可用"))
	}
	command, err = s.ValidateNativeRelayKey(ctx, actor, body)
	if err != nil {
		return nil, s.relayKeyReservationError(ctx, actor, body, command, err)
	}
	if err := s.nativeKeys.ReserveRelayKey(ctx, s.nativeID, actor, string(body), command); err != nil {
		return nil, s.relayKeyReservationError(ctx, actor, body, command, err)
	}
	key, err := reveal(ctx, command.UpstreamChannelID, command.UpstreamKeyID)
	if err != nil {
		return nil, errors.New("获取密钥未完成，请恢复原命令核对结果")
	}
	material := s.cipher.NativeFingerprintKey()
	if !nativedata.FullRelayKey(key) || nativedata.RelayKeyTargetDigest(material, nativedata.Fingerprint(material, key)) != command.TargetDigest {
		return nil, errors.New("密钥身份已变化，请恢复原命令")
	}
	// Revalidate supplier metadata after reveal; observation timestamps may renew,
	// but account/credential/group/ratio identity must remain unchanged.
	item, err := s.nativeKeys.Find(ctx, command.UpstreamChannelID, command.UpstreamKeyID, command.Epoch)
	if err != nil || !item.ValidUntil.After(time.Now()) || storage.NativeRelayInventoryVersion(*item) != command.InventoryVersion {
		return nil, errors.New("候选已变化，请恢复原命令")
	}
	account, err := s.nativeKeys.Account(ctx, command.UpstreamChannelID)
	if err != nil || storage.NativeAccountVersion(account) != item.AccountVersion || !storage.NativeRelayEndpointAllowed(account, command.Endpoint) {
		return nil, errors.New("上游账号已变化，请恢复原命令")
	}
	if _, err := s.nativeItem(true); err != nil {
		return nil, errors.New("下游已变化，请恢复原命令")
	}
	eligible, err := s.nativeKeys.RelayKeyEligible(ctx, s.nativeID, command.ChannelID, command.UpstreamChannelID, command.UpstreamKeyID)
	if err != nil || !eligible {
		return nil, errors.New("目标 Key 已被占用或设为探测专用，请恢复原命令")
	}
	binding, bindingErr := s.items.KeyBinding(ctx, s.nativeID, command.ChannelID)
	if (command.BindingVersion == "" && !errors.Is(bindingErr, gorm.ErrRecordNotFound)) || (command.BindingVersion != "" && (bindingErr != nil || storage.NativeRelayBindingVersion(*binding) != command.BindingVersion)) {
		return nil, errors.New("旧绑定已变化，请恢复原命令")
	}
	result, err := s.native.(nativedata.RelayKeyController).ApplyRelayKey(ctx, body, key, nativedata.MatchMaterial(material))
	if err != nil {
		return nil, err
	}
	if err := s.nativeKeys.FinishRelayKey(ctx, s.nativeID, actor, string(body), command, result); err != nil {
		return nil, errors.New("结果记录未完成，请恢复原命令")
	}
	return result, nil
}
