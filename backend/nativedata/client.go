// Package nativedata implements the versioned private reverse socket contract
// with separate data, matching, event and routing capabilities. It never holds
// a gateway administrator token or database DSN.
package nativedata

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"time"
)

const Prefix = "/internal/upstreamops/v1/"
const MaxResponseBytes = 8 << 20

type Bootstrap struct {
	Origin               string   `json:"origin,omitempty"`
	Gateways             []string `json:"gateways,omitempty"`
	TLSCert              string   `json:"tls_cert,omitempty"`
	TLSKey               string   `json:"tls_key,omitempty"`
	TLSCA                string   `json:"tls_ca,omitempty"`
	PeerName             string   `json:"peer_name,omitempty"`
	Version              int      `json:"version"`
	Socket               string   `json:"socket"`
	Capability           string   `json:"capability"`
	MatchCapability      string   `json:"match_capability,omitempty"`
	EventCapability      string   `json:"event_capability,omitempty"`
	AutomationCapability string   `json:"automation_capability,omitempty"`
	NotifyCapability     string   `json:"notify_capability,omitempty"`
	Cluster              bool     `json:"cluster,omitempty"`
}
type Capabilities struct {
	RelayIdentityEpoch           string `json:"relay_identity_epoch,omitempty"`
	RelayKeyControls             bool   `json:"relay_key_controls"`
	RelayKeySlotControls         bool   `json:"relay_key_slot_controls"`
	ProtocolVersion              int    `json:"protocol_version"`
	SiteURL                      string `json:"site_url"`
	Version                      string `json:"version"`
	LocalReads                   bool   `json:"local_reads"`
	LogIdentity                  bool   `json:"log_identity"`
	LogDatabase                  string `json:"log_database"`
	ConsumeLogsEnabled           bool   `json:"consume_logs_enabled"`
	LocalWrites                  bool   `json:"local_writes"`
	PricingAutomation            bool   `json:"pricing_automation"`
	RoutingAutomation            bool   `json:"routing_automation"`
	TemporaryGroupRatioControls  bool   `json:"temporary_group_ratio_controls"`
	StrategyPricingControls      bool   `json:"strategy_pricing_controls"`
	GroupRatioControls           bool   `json:"group_ratio_controls"`
	ChannelControls              bool   `json:"channel_controls"`
	ChannelConfigurationVersions bool   `json:"channel_configuration_versions"`
	LogEventsEnabled             bool   `json:"log_events_enabled"`
}
type Channel struct {
	ID                   int64   `json:"id"`
	Name                 string  `json:"name"`
	Type                 int     `json:"type"`
	Status               int     `json:"status"`
	Priority             int     `json:"priority"`
	Weight               int     `json:"weight"`
	Group                string  `json:"group"`
	Models               string  `json:"models"`
	Balance              float64 `json:"balance"`
	ConfigurationVersion string  `json:"configuration_version"`
}
type Snapshot struct {
	Channels         []Channel          `json:"channels"`
	NextAfterID      int64              `json:"next_after_id"`
	GroupRatios      map[string]float64 `json:"group_ratios"`
	MonitoringGroups []string           `json:"monitoring_groups"`
}
type Pricing struct {
	QuotaPerUnit float64            `json:"quota_per_unit"`
	GroupRatios  map[string]float64 `json:"group_ratios"`
}
type Log struct {
	BillingBasis      string            `json:"billing_basis,omitempty"`
	BilledGroupRatio  *float64          `json:"billed_group_ratio,omitempty"`
	RelayKeyIdentity  *RelayKeyIdentity `json:"relay_key_identity,omitempty"`
	ExclusionIdentity *RelayKeyIdentity `json:"exclusion_identity,omitempty"`
	CostIdentity      *RelayKeyIdentity `json:"cost_identity_v1,omitempty"`
	ID                int64             `json:"id"`
	UserID            int64             `json:"user_id"`
	CreatedAt         int64             `json:"created_at"`
	Type              int               `json:"type"`
	ChannelID         int64             `json:"channel_id"`
	Group             string            `json:"group"`
	ModelName         string            `json:"model_name"`
	RequestID         string            `json:"request_id"`
	Quota             int64             `json:"quota"`
	PromptTokens      int64             `json:"prompt_tokens"`
	CompletionTokens  int64             `json:"completion_tokens"`
	CacheTokens       int64             `json:"cache_tokens"`
	FirstTokenMS      *int64            `json:"first_token_ms"`
	TotalLatencyMS    *int64            `json:"total_latency_ms"`
	StatusCode        int               `json:"status_code"`
	ErrorClass        string            `json:"error_class,omitempty"`
	HealthOutcome     string            `json:"health_outcome,omitempty"`
	GenerationMS      *int64            `json:"generation_ms,omitempty"`
	TextMetrics       bool              `json:"text_metrics"`
}
type LogPage struct {
	Items       []Log `json:"items"`
	NextAfterID int64 `json:"next_after_id"`
}
type Analytics struct {
	Users struct {
		Total        int64 `json:"total"`
		Active       int64 `json:"active"`
		BalanceQuota int64 `json:"balance_quota"`
		UsedQuota    int64 `json:"used_quota"`
	} `json:"users"`
	Channels struct {
		Total   int64 `json:"total"`
		Enabled int64 `json:"enabled"`
	} `json:"channels"`
	PeriodConsumedQuota int64   `json:"period_consumed_quota"`
	QuotaPerUnit        float64 `json:"quota_per_unit"`
}

type Reader interface {
	Capabilities(context.Context) (*Capabilities, error)
	Snapshot(context.Context, url.Values) (*Snapshot, error)
	Pricing(context.Context) (*Pricing, error)
	Logs(context.Context, url.Values) (*LogPage, error)
	Analytics(context.Context, url.Values) (*Analytics, error)
}
type Client struct {
	network              *networkClient
	cluster              bool
	http                 *http.Client
	capability           string
	matchCapability      string
	automationCapability string
	eventCapability      string
	notifyCapability     string
	transport            *http.Transport
}

func New(input Bootstrap) (*Client, error) {
	// The notification capability only pushes upstream notification events; the
	// host issues it separately from the data and control capabilities.
	if input.NotifyCapability != "" {
		value, err := base64.RawURLEncoding.Strict().DecodeString(input.NotifyCapability)
		if err != nil || len(value) != 32 || base64.RawURLEncoding.EncodeToString(value) != input.NotifyCapability || input.NotifyCapability == input.Capability || input.NotifyCapability == input.MatchCapability || input.NotifyCapability == input.EventCapability || input.NotifyCapability == input.AutomationCapability {
			return nil, errors.New("invalid native notify bootstrap")
		}
	}
	if input.AutomationCapability != "" {
		value, err := base64.RawURLEncoding.Strict().DecodeString(input.AutomationCapability)
		if err != nil || len(value) != 32 || base64.RawURLEncoding.EncodeToString(value) != input.AutomationCapability || input.AutomationCapability == input.Capability || input.AutomationCapability == input.EventCapability || input.AutomationCapability == input.MatchCapability {
			return nil, errors.New("invalid native automation bootstrap")
		}
	}
	if input.EventCapability != "" {
		decoded, err := base64.RawURLEncoding.Strict().DecodeString(input.EventCapability)
		if err != nil || len(decoded) != 32 || base64.RawURLEncoding.EncodeToString(decoded) != input.EventCapability || input.EventCapability == input.Capability || input.EventCapability == input.MatchCapability {
			return nil, errors.New("invalid native event bootstrap")
		}
	}
	if input.MatchCapability != "" {
		decoded, err := base64.RawURLEncoding.Strict().DecodeString(input.MatchCapability)
		if err != nil || len(decoded) != 32 || base64.RawURLEncoding.EncodeToString(decoded) != input.MatchCapability || input.MatchCapability == input.Capability {
			return nil, errors.New("invalid native key bootstrap")
		}
	}
	decoded, err := base64.RawURLEncoding.Strict().DecodeString(input.Capability)
	if input.Version != 1 || (input.Origin == "" && !filepath.IsAbs(input.Socket)) || err != nil || len(decoded) != 32 || base64.RawURLEncoding.EncodeToString(decoded) != input.Capability {
		return nil, errors.New("invalid native data bootstrap")
	}
	if input.Origin != "" {
		return newNetworkClient(input)
	}
	transport := &http.Transport{MaxIdleConns: 4, MaxIdleConnsPerHost: 4, IdleConnTimeout: 15 * time.Second, ResponseHeaderTimeout: 10 * time.Second,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{Timeout: 2 * time.Second}).DialContext(ctx, "unix", input.Socket)
		}}
	return &Client{cluster: input.Cluster, automationCapability: input.AutomationCapability, capability: input.Capability, matchCapability: input.MatchCapability, eventCapability: input.EventCapability, notifyCapability: input.NotifyCapability, transport: transport, http: &http.Client{Transport: transport, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("native data redirect rejected") }}}, nil
}

func (c *Client) ClusterEnabled() bool { return c.cluster }

// The host checks the current database lease, never a cached worker flag.
func (c *Client) CheckLease(ctx context.Context) error {
	timeout := 3 * time.Second
	if c.network != nil {
		timeout = 6 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	_, err := c.Capabilities(ctx)
	return err
}
func (c *Client) Close() {
	if c.network != nil {
		c.network.close()
	}
	c.transport.CloseIdleConnections()
}
func (c *Client) read(ctx context.Context, endpoint string, q url.Values, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://native"+Prefix+endpoint+"?"+q.Encode(), nil)
	if err != nil {
		return errors.New("invalid native data request")
	}
	req.Header.Set("Authorization", "Bearer "+c.capability)
	res, err := c.http.Do(req)
	if err != nil {
		return errors.New("native data unavailable")
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		// Endpoint is one of the fixed read operations below. Never log the
		// request URL, capability, query parameters or gateway response.
		return fmt.Errorf("native data request rejected (%s, HTTP %d)", endpoint, res.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, MaxResponseBytes+1))
	if err != nil || len(body) > MaxResponseBytes {
		return errors.New("native data response unavailable")
	}
	if err := json.Unmarshal(body, out); err != nil {
		return errors.New("invalid native data response")
	}
	return nil
}
func (c *Client) Capabilities(ctx context.Context) (*Capabilities, error) {
	out := &Capabilities{}
	err := c.read(ctx, "capabilities", nil, out)
	if err == nil && (out.ProtocolVersion != 1 || !out.LocalReads) {
		err = errors.New("native data protocol unsupported")
	}
	return out, err
}
func (c *Client) Snapshot(ctx context.Context, q url.Values) (*Snapshot, error) {
	out := &Snapshot{}
	err := c.read(ctx, "snapshot", q, out)
	return out, err
}
func (c *Client) Pricing(ctx context.Context) (*Pricing, error) {
	out := &Pricing{}
	err := c.read(ctx, "pricing", nil, out)
	if err == nil && out.QuotaPerUnit <= 0 {
		err = errors.New("invalid native quota unit")
	}
	return out, err
}
func (c *Client) Logs(ctx context.Context, q url.Values) (*LogPage, error) {
	out := &LogPage{}
	err := c.read(ctx, "logs", q, out)
	return out, err
}
func (c *Client) Analytics(ctx context.Context, q url.Values) (*Analytics, error) {
	out := &Analytics{}
	err := c.read(ctx, "analytics", q, out)
	if err == nil && out.QuotaPerUnit <= 0 {
		err = errors.New("invalid native quota unit")
	}
	return out, err
}
