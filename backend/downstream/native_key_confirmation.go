package downstream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/google/uuid"
)

type NativeAssociationCommand struct {
	CommandID       string `json:"command_id"`
	AssociationID   uint   `json:"association_id"`
	CandidateID     uint   `json:"candidate_id"`
	ExpectedVersion string `json:"expected_version"`
	Operation       string `json:"operation"`
	Reason          string `json:"reason"`
}

type NativeAssociationChoice struct {
	UpstreamChannelID   uint                     `json:"upstream_channel_id"`
	UpstreamChannelName string                   `json:"upstream_channel_name"`
	KeyName             string                   `json:"key_name"`
	GroupName           string                   `json:"group_name"`
	Ratio               float64                  `json:"ratio"`
	Command             NativeAssociationCommand `json:"command"`
}

type NativeAssociationEntry struct {
	Association storage.NativeKeyAssociation `json:"association"`
	Choices     []NativeAssociationChoice    `json:"choices"`
	Clear       *NativeAssociationCommand    `json:"clear,omitempty"`
}

type NativeAssociationView struct {
	ChannelID   int64                    `json:"channel_id"`
	ChannelName string                   `json:"channel_name"`
	Entries     []NativeAssociationEntry `json:"entries"`
}

// Proposals contain cached metadata and opaque state bindings, never keys or
// fingerprints. Selection requires an allowed endpoint and exact provider/key matches.
func (s *Service) NativeAssociationChoices(ctx context.Context, channelID int64) (*NativeAssociationView, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	value, err := s.NativeChannelContext(ctx, channelID)
	if err != nil {
		return nil, err
	}
	if value.Channel.Binding != nil && !value.Channel.NativeBinding {
		return nil, errors.New("已有旧绑定，请先处理旧绑定")
	}
	if err := s.lockNativeAssociation(ctx); err != nil {
		return nil, err
	}
	defer s.nativeMatchMu.Unlock()
	matcher, ok := s.native.(nativedata.KeyMatcher)
	if !ok || s.nativeKeys == nil {
		return nil, errors.New("本地密钥比对不可用")
	}
	// The earlier context observation may have yielded to a background scan.
	// Once this request owns the lock, initialize/reconcile this channel before
	// preparing a human proposal. Background scans retain their skip behavior.
	if err := s.reconcileNativeKeysLocked(ctx, []RemoteChannel{value.Channel}, matcher); err != nil {
		return nil, err
	}
	rows, match, inventory, accounts, err := s.nativeAssociationState(ctx, channelID)
	if err != nil {
		return nil, err
	}
	view := &NativeAssociationView{ChannelID: channelID, ChannelName: value.Channel.Name, Entries: []NativeAssociationEntry{}}
	for _, row := range rows {
		public := row
		if public.Reason == "manual_matched" {
			public.Reason = "matched"
			public.Manual = true
		}
		entry := NativeAssociationEntry{Association: public, Choices: []NativeAssociationChoice{}}
		for _, key := range match.Keys {
			if row.Fingerprint == "" || key.Fingerprint != row.Fingerprint || (key.Reason != "matched" && key.Reason != "candidate_conflict") {
				continue
			}
			ids := append([]uint{}, key.CandidateIDs...)
			if key.CandidateID != 0 && !slices.Contains(ids, key.CandidateID) {
				ids = append(ids, key.CandidateID)
			}
			for _, id := range ids {
				item, ok := inventory[id]
				if !ok || item.Fingerprint != row.Fingerprint {
					continue
				}
				command := NativeAssociationCommand{CommandID: uuid.NewString(), AssociationID: row.ID, CandidateID: id, Operation: "confirm"}
				command.ExpectedVersion = s.nativeAssociationVersion(channelID, rows, match.SourceVersion, &item, command.Operation)
				entry.Choices = append(entry.Choices, NativeAssociationChoice{UpstreamChannelID: item.ChannelID, UpstreamChannelName: accounts[item.ChannelID].Name, KeyName: item.KeyName, GroupName: item.GroupName, Ratio: item.Ratio, Command: command})
			}
		}
		if row.Reason == "manual_matched" {
			entry.Clear = &NativeAssociationCommand{CommandID: uuid.NewString(), AssociationID: row.ID, Operation: "clear", ExpectedVersion: s.nativeAssociationVersion(channelID, rows, match.SourceVersion, nil, "clear")}
		}
		view.Entries = append(view.Entries, entry)
	}
	return view, nil
}

func (s *Service) lockNativeAssociation(ctx context.Context) error {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.nativeMatchMu.TryLock() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (s *Service) nativeAssociationState(ctx context.Context, channelID int64) ([]storage.NativeKeyAssociation, nativedata.ChannelKeyMatches, map[uint]storage.NativeKeyInventory, map[uint]*storage.Channel, error) {
	var empty nativedata.ChannelKeyMatches
	matcher, ok := s.native.(nativedata.KeyMatcher)
	if !ok || s.nativeKeys == nil {
		return nil, empty, nil, nil, errors.New("本地密钥比对不可用")
	}
	material := s.cipher.NativeFingerprintKey()
	candidates, inventory, accounts, err := s.nativeKeyCandidates(ctx, nativedata.FingerprintEpoch(material))
	if err != nil {
		return nil, empty, nil, nil, err
	}
	page, err := matcher.MatchKeys(ctx, nativedata.KeyMatchRequest{ChannelIDs: []int64{channelID}, Epoch: nativedata.FingerprintEpoch(material), Material: nativedata.MatchMaterial(material), Candidates: candidates})
	if err != nil {
		return nil, empty, nil, nil, err
	}
	if page == nil || len(page.Channels) != 1 || page.Channels[0].ChannelID != channelID || len(page.Channels[0].SourceVersion) != 64 {
		return nil, empty, nil, nil, errors.New("渠道状态已变化")
	}
	if page.Channels[0].Reason != "" {
		return nil, empty, nil, nil, errors.New("当前渠道密钥形式不支持人工确认")
	}
	rows, err := s.nativeKeys.Current(ctx, s.nativeID, channelID)
	return rows, page.Channels[0], inventory, accounts, err
}

func (s *Service) nativeAssociationVersion(channelID int64, rows []storage.NativeKeyAssociation, source string, item *storage.NativeKeyInventory, operation string) string {
	// Public JSON hides the private fields, so include them explicitly.
	private := []any{}
	for _, row := range rows {
		private = append(private, []any{row.ID, row.Epoch, row.Fingerprint, row.SourceVersion, row.CredentialVersion, row.RechargeMultiplier, row.RechargeMode, row.UpstreamChannelID, row.UpstreamKeyID, row.Active, row.Reason, row.ValidUntil})
	}
	version := ""
	if item != nil {
		metadata, _ := json.Marshal([]any{storage.NativeInventoryVersion(*item), manualAssociationVersion(source, *item), item.ValidUntil, item.MetadataReady})
		version = string(metadata)
	}
	raw, _ := json.Marshal([]any{s.nativeID, channelID, source, private, version, operation})
	return nativedata.Fingerprint(s.cipher.NativeFingerprintKey(), string(raw))
}

func (s *Service) ApplyNativeAssociation(ctx context.Context, channelID int64, actor string, body []byte) (*storage.NativeAssociationResult, error) {
	if channelID <= 0 || channelID > 2147483647 || s.nativeKeys == nil || len(body) > 32768 {
		return nil, errors.New("无效归属确认")
	}
	id, err := strconv.ParseInt(strings.TrimPrefix(actor, "newapi:"), 10, 64)
	if err != nil || id <= 0 || actor != "newapi:"+strconv.FormatInt(id, 10) {
		return nil, errors.New("无效操作身份")
	}
	if _, err = s.nativeItem(true); err != nil {
		return nil, err
	}
	var command NativeAssociationCommand
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&command) != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return nil, errors.New("无效归属确认请求")
	}
	parsed, err := uuid.Parse(command.CommandID)
	if err != nil || parsed.String() != command.CommandID || command.AssociationID == 0 || len(command.ExpectedVersion) != 64 || !utf8.ValidString(command.Reason) || len(command.Reason) > 2000 || strings.TrimSpace(command.Reason) == "" || (command.Operation != "confirm" && command.Operation != "clear") || (command.Operation == "confirm" && command.CandidateID == 0) || (command.Operation == "clear" && command.CandidateID != 0) {
		return nil, errors.New("请重新读取归属候选并填写确认原因")
	}
	if saved, err := s.nativeKeys.ManualReceipt(ctx, actor, s.nativeID, channelID, command.CommandID, string(body)); err != nil || saved != nil {
		return saved, err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := s.lockNativeAssociation(ctx); err != nil {
		return nil, err
	}
	defer s.nativeMatchMu.Unlock()
	current, match, inventory, accounts, err := s.nativeAssociationState(ctx, channelID)
	if err != nil {
		return nil, err
	}
	var selected *storage.NativeKeyInventory
	if command.Operation == "confirm" {
		item, ok := inventory[command.CandidateID]
		if !ok {
			return nil, errors.New("上游密钥记录已过期")
		}
		selected = &item
	}
	if command.ExpectedVersion != s.nativeAssociationVersion(channelID, current, match.SourceVersion, selected, command.Operation) {
		return nil, errors.New("渠道或候选已变化，请重新读取")
	}
	index := -1
	for i, row := range current {
		if row.ID == command.AssociationID {
			index = i
		}
	}
	if index < 0 {
		return nil, errors.New("关联记录已变化")
	}
	rows := append([]storage.NativeKeyAssociation{}, current...)
	if command.Operation == "confirm" {
		allowed := false
		for _, key := range match.Keys {
			if key.Fingerprint == current[index].Fingerprint && selected.Fingerprint == key.Fingerprint && (key.Reason == "matched" || key.Reason == "candidate_conflict") && (key.CandidateID == selected.ID || slices.Contains(key.CandidateIDs, selected.ID)) {
				allowed = true
			}
		}
		if !allowed {
			return nil, errors.New("该候选不匹配当前渠道密钥")
		}
		row := &rows[index]
		row.UpstreamChannelID = selected.ChannelID
		row.UpstreamKeyID = selected.KeyID
		row.UpstreamChannelName = accounts[selected.ChannelID].Name
		row.UpstreamKeyName = selected.KeyName
		row.GroupName = selected.GroupName
		row.Ratio = selected.Ratio
		row.RechargeMultiplier = accounts[selected.ChannelID].RechargeMultiplier
		row.RechargeMode = accounts[selected.ChannelID].RechargeMultiplierMode
		row.Reason = "manual_matched"
		row.SourceVersion = manualAssociationVersion(match.SourceVersion, *selected)
		until := selected.ValidUntil
		row.ValidUntil = &until
	} else {
		if current[index].Reason != "manual_matched" {
			return nil, errors.New("当前归属不是人工确认")
		}
		automatic := s.nativeAssociationRows(match, nativedata.FingerprintEpoch(s.cipher.NativeFingerprintKey()), inventory, accounts, nil)
		if len(automatic) != len(rows) {
			return nil, errors.New("渠道密钥已变化")
		}
		rows[index] = automatic[index]
	}
	// Recheck gateway configuration immediately before the local transaction.
	_, latest, _, _, err := s.nativeAssociationState(ctx, channelID)
	if err != nil || latest.SourceVersion != match.SourceVersion {
		return nil, errors.New("渠道已变化，请重新读取")
	}
	return s.nativeKeys.Confirm(ctx, s.nativeID, channelID, current, rows, actor, command.CommandID, string(body), command.Reason, command.Operation, command.AssociationID, selected)
}
