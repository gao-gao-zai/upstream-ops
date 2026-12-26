package nativedata

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type KeyCandidate struct {
	ID             uint     `json:"id"`
	Provider       string   `json:"provider"`
	Endpoint       string   `json:"endpoint"`
	RelayEndpoints []string `json:"relay_endpoints,omitempty"`
	Fingerprint    string   `json:"fingerprint"`
}
type KeyMatchRequest struct {
	CostEvidenceV1 bool           `json:"cost_evidence_v1,omitempty"`
	ChannelIDs     []int64        `json:"channel_ids"`
	Epoch          string         `json:"epoch"`
	Material       string         `json:"material"`
	Candidates     []KeyCandidate `json:"candidates"`
}
type KeyMatch struct {
	Fingerprint  string `json:"fingerprint"`
	CandidateID  uint   `json:"candidate_id"`
	CandidateIDs []uint `json:"candidate_ids,omitempty"`
	Active       bool   `json:"active"`
	Reason       string `json:"reason"`
}
type ChannelKeyMatches struct {
	CostCandidateID        uint       `json:"cost_candidate_id_v1,omitempty"`
	CostChannelType        int        `json:"cost_channel_type_v1,omitempty"`
	Endpoint               string     `json:"endpoint,omitempty"`
	CredentialVersion      string     `json:"credential_version,omitempty"`
	ChannelID              int64      `json:"channel_id"`
	SourceVersion          string     `json:"source_version"`
	Reason                 string     `json:"reason"`
	Keys                   []KeyMatch `json:"keys"`
	SingleKey              bool       `json:"single_key"`
	CompatibleCandidateIDs []uint     `json:"compatible_candidate_ids,omitempty"`
}

// CostOnly is an accounting observation, never a routing/key-control grant.
const CostOnly = "cost_only_v1"

type RelayKeyIdentity struct {
	AliasFingerprint  string    `json:"alias_fingerprint_v1,omitempty"`
	Scope             string    `json:"scope,omitempty"`
	ChannelID         int64     `json:"channel_id"`
	SelectedAt        time.Time `json:"selected_at"`
	Epoch             string    `json:"epoch"`
	Fingerprint       string    `json:"fingerprint"`
	CredentialVersion string    `json:"credential_version"`
}

type RelayKeyCommand struct {
	CommandID                    string    `json:"command_id"`
	ChannelID                    int64     `json:"channel_id"`
	CandidateID                  uint      `json:"candidate_id"`
	UpstreamChannelID            uint      `json:"upstream_channel_id"`
	UpstreamKeyID                int64     `json:"upstream_key_id"`
	ExpectedVersion              string    `json:"expected_version"`
	ExpectedConfigurationVersion string    `json:"expected_configuration_version"`
	InventoryVersion             string    `json:"inventory_version"`
	TargetDigest                 string    `json:"target_digest"`
	Epoch                        string    `json:"epoch"`
	Endpoint                     string    `json:"endpoint"`
	ExpiresAt                    time.Time `json:"expires_at"`
	Reason                       string    `json:"reason"`
	ReplaceDigest                string    `json:"replace_digest,omitempty"`
	BindingVersion               string    `json:"binding_version,omitempty"`
}
type RelayKeyResult struct {
	CommandID   string `json:"command_id"`
	Committed   bool   `json:"committed"`
	Replayed    bool   `json:"replayed"`
	Verified    bool   `json:"verified"`
	CacheSynced bool   `json:"cache_synced"`
	Revision    int64  `json:"revision"`
	Version     string `json:"version"`
}
type RelayKeyController interface {
	ApplyRelayKey(context.Context, []byte, string, string) (*RelayKeyResult, error)
}

func RelayKeyTargetDigest(material [32]byte, fingerprint string) string {
	return Fingerprint(material, "upstreamops/native-relay-key-control/v1\x00"+fingerprint)
}

func (c *Client) ApplyRelayKey(ctx context.Context, command []byte, key, material string) (*RelayKeyResult, error) {
	grant, _ := ctx.Value(controlGrantKey{}).(string)
	if len(grant) != 43 || len(command) == 0 || len(command) > 32768 {
		return nil, errors.New("替换 Key 缺少本次安全验证")
	}
	// A string envelope preserves the exact confirmed bytes, including whitespace.
	body, err := json.Marshal(map[string]string{"command_body": string(command), "key": key, "material": material})
	if err != nil || len(body) > 65536 {
		return nil, errors.New("替换 Key 请求无效")
	}
	var result RelayKeyResult
	if err := c.automationRequest(ctx, http.MethodPatch, "control/relay-key", body, c.capability, grant, &result); err != nil {
		return nil, errors.New("替换 Key 被拒绝或结果尚未确认，请恢复原命令")
	}
	if result.CommandID == "" {
		return nil, errors.New("替换 Key 回执无效")
	}
	return &result, nil
}

type KeyMatchPage struct {
	Channels []ChannelKeyMatches `json:"channels"`
}
type KeyMatcher interface {
	MatchKeys(context.Context, KeyMatchRequest) (*KeyMatchPage, error)
}

func Fingerprint(material [32]byte, key string) string {
	h := hmac.New(sha256.New, material[:])
	_, _ = h.Write([]byte(key))
	return hex.EncodeToString(h.Sum(nil))
}
func FingerprintEpoch(material [32]byte) string {
	sum := sha256.Sum256(material[:])
	return hex.EncodeToString(sum[:])
}

// FullRelayKey intentionally rejects masked/structured/ambiguous credentials.
func FullRelayKey(key string) bool {
	if len(key) < 16 || len(key) > 16384 || strings.ContainsAny(key, "*…{[\"\\") || strings.Contains(key, "...") {
		return false
	}
	for _, c := range key {
		if c < 33 || c > 126 {
			return false
		}
	}
	return true
}

func (c *Client) MatchKeys(ctx context.Context, input KeyMatchRequest) (*KeyMatchPage, error) {
	if c.matchCapability == "" {
		return nil, errors.New("native key matching unavailable")
	}
	body, err := json.Marshal(input)
	if err != nil || len(body) > 16<<20 {
		return nil, errors.New("invalid key match request")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://native"+Prefix+"key-matches", bytes.NewReader(body))
	if err != nil {
		return nil, errors.New("invalid key match request")
	}
	req.Header.Set("Authorization", "Bearer "+c.matchCapability)
	req.Header.Set("Content-Type", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return nil, errors.New("native key matching unavailable")
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, errors.New("native key matching rejected")
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, MaxResponseBytes+1))
	if err != nil || len(raw) > MaxResponseBytes {
		return nil, errors.New("native key response unavailable")
	}
	var out KeyMatchPage
	if json.Unmarshal(raw, &out) != nil {
		return nil, errors.New("invalid native key response")
	}
	return &out, nil
}

func MatchMaterial(material [32]byte) string {
	return base64.RawURLEncoding.EncodeToString(material[:])
}

// RelayEndpoint preserves the deployment path; /v1 is a different endpoint.
// Keep this identity contract aligned with the host's NativeRelayEndpoint.
func RelayEndpoint(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.RawPath != "" || strings.ContainsAny(u.Path, "\\") {
		return ""
	}
	for segment := range strings.SplitSeq(u.Path, "/") {
		if segment == "." || segment == ".." {
			return ""
		}
	}
	u.Scheme, u.Host, u.Path = strings.ToLower(u.Scheme), strings.ToLower(u.Host), strings.TrimRight(u.Path, "/")
	return u.String()
}
