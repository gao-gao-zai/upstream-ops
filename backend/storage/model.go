package storage

import "time"

// ChannelType 上游渠道类型。
type ChannelType string

const (
	ChannelTypeNewAPI  ChannelType = "newapi"
	ChannelTypeSub2API ChannelType = "sub2api"
)

// CredentialMode 渠道凭据模式：
//   - password: 经典模式，存账号 + 密码，由 Connector 走完整登录流程
//   - token:    跳过登录，存用户已有的 cookie / access_token，直接构造 AuthSession
//
// token 模式不依赖打码 / 不会自动续期，token 失效时表现为 last_error 显示鉴权失败。
type CredentialMode string

const (
	CredentialModePassword CredentialMode = "password"
	CredentialModeToken    CredentialMode = "token"
)

// Channel 上游渠道账号。Password / Turnstile API key 等敏感字段都加密保存。
//
// 注意：会话凭据（access_token / refresh_token / cookie / csrf）单独存放在 AuthSession 表。
//
// CredentialMode + PasswordCipher 的语义重载：
//   - password 模式（默认）：Username + PasswordCipher 存账号密码，由 Connector.Login 用
//   - token    模式：PasswordCipher 存 JSON blob（NewAPI: {cookie,user_id} / Sub2API: {access_token,refresh_token}），
//     channel.Service 解析后直接构造 AuthSession，跳过 Login。Username 字段在 token 模式下保留
//     用户填写的备注（一般是邮箱），仅做展示。
//
// 复用 PasswordCipher 而不新增 TokenCipher 是为了让现有的 GORM 行 / 加密路径 / 迁移流程零变动。
type Channel struct {
	ID                     uint           `gorm:"primaryKey" json:"id"`
	Name                   string         `gorm:"size:128;not null;uniqueIndex" json:"name"`
	Type                   ChannelType    `gorm:"size:32;not null;index" json:"type"`
	SiteURL                string         `gorm:"size:512;not null" json:"site_url"`
	RelayURLs              []string       `gorm:"type:text;serializer:json" json:"relay_urls"`
	Username               string         `gorm:"size:256;not null" json:"username"`
	SortOrder              int            `gorm:"not null;default:1" json:"sort_order"`
	PasswordCipher         string         `gorm:"size:4096;not null" json:"-"`
	CredentialMode         CredentialMode `gorm:"size:16;not null;default:'password'" json:"credential_mode"`
	ProbeIdentityEpoch     uint           `gorm:"not null;default:0" json:"-"`
	LoginExtraParams       string         `gorm:"type:text" json:"login_extra_params"`
	CaptchaType            string         `gorm:"size:32;not null;default:'turnstile'" json:"captcha_type"`
	TurnstileEnabled       bool           `gorm:"default:false" json:"turnstile_enabled"`
	IgnoreAnnouncements    bool           `gorm:"default:false" json:"ignore_announcements"`
	SubscriptionEnabled    bool           `gorm:"default:false" json:"subscription_enabled"`
	CatfkURL               string         `gorm:"size:512" json:"catfk_url"`
	CatfkContact           string         `gorm:"size:256" json:"catfk_contact"`
	ProxyEnabled           bool           `gorm:"default:false" json:"proxy_enabled"`
	CaptchaConfigID        *uint          `json:"captcha_config_id,omitempty"`
	BalanceThreshold       float64        `gorm:"default:0" json:"balance_threshold"`
	RechargeMultiplier     *float64       `json:"recharge_multiplier,omitempty"`
	RechargeMultiplierMode string         `gorm:"size:16;not null;default:'divide'" json:"recharge_multiplier_mode"`
	MonitorEnabled         bool           `gorm:"default:true" json:"monitor_enabled"`

	// 最近一次采集结果（聚合视图，便于列表页直接展示）
	LastBalance   *float64   `json:"last_balance,omitempty"`
	LastBalanceAt *time.Time `json:"last_balance_at,omitempty"`
	TodayCost     *float64   `json:"today_cost,omitempty"`
	TotalCost     *float64   `json:"total_cost,omitempty"`
	LastError     string     `gorm:"type:text" json:"last_error,omitempty"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

func (Channel) TableName() string { return "channels" }

// AuthSession 渠道登录后保存的凭据，按 ChannelID 一对一关联。
// *Cipher 字段都用 AES-GCM 加密；UserID 是上游账号 ID 字符串（非敏感），明文存放。
type AuthSession struct {
	ChannelID          uint       `gorm:"primaryKey" json:"channel_id"`
	UserID             string     `gorm:"size:64" json:"user_id,omitempty"`
	AccessTokenCipher  string     `gorm:"type:text" json:"-"`
	RefreshTokenCipher string     `gorm:"type:text" json:"-"`
	CookieCipher       string     `gorm:"type:text" json:"-"`
	CSRFTokenCipher    string     `gorm:"size:1024" json:"-"`
	UserAgent          string     `gorm:"size:512" json:"-"`
	ExpiresAt          *time.Time `json:"expires_at,omitempty"`
	LastLoginAt        *time.Time `json:"last_login_at,omitempty"`
	UpdatedAt          time.Time  `json:"updated_at"`
}

func (AuthSession) TableName() string { return "auth_sessions" }

// CaptchaProviderType 打码平台类型。
type CaptchaProviderType string

const (
	CaptchaCapSolver   CaptchaProviderType = "capsolver"
	CaptchaTwoCaptcha  CaptchaProviderType = "2captcha"
	CaptchaAntiCaptcha CaptchaProviderType = "anticaptcha"
	CaptchaYesCaptcha  CaptchaProviderType = "yescaptcha"
	CaptchaFlareSolver CaptchaProviderType = "flaresolverr"
)

// CaptchaConfig 打码平台配置。APIKeyCipher 加密保存，Extra 存放各平台差异化 JSON。
type CaptchaConfig struct {
	ID           uint                `gorm:"primaryKey" json:"id"`
	Name         string              `gorm:"size:128;not null;uniqueIndex" json:"name"`
	Type         CaptchaProviderType `gorm:"size:32;not null;index" json:"type"`
	APIKeyCipher string              `gorm:"size:1024" json:"-"`
	Endpoint     string              `gorm:"size:512" json:"endpoint,omitempty"`
	Extra        string              `gorm:"type:text" json:"extra,omitempty"`
	Enabled      bool                `gorm:"default:true" json:"enabled"`
	ProxyEnabled bool                `gorm:"default:false" json:"proxy_enabled"`
	LastBalance  *float64            `json:"last_balance,omitempty"`
	BalanceUnit  string              `gorm:"size:32" json:"balance_unit,omitempty"`
	BalanceAt    *time.Time          `json:"balance_at,omitempty"`
	BalanceError string              `gorm:"type:text" json:"balance_error,omitempty"`
	CreatedAt    time.Time           `json:"created_at"`
	UpdatedAt    time.Time           `json:"updated_at"`
}

func (CaptchaConfig) TableName() string { return "captcha_configs" }

// RateSnapshot 渠道当前观察到的模型 / 分组倍率快照。Sub2API 按稳定 GroupID 关联，
// 不提供分组 ID 的上游按 (channel_id, model_name) 兼容关联。
// 实际的"变化历史"在 RateChangeLog；此表只保存当前状态。
type RateSnapshot struct {
	ID              uint     `gorm:"primaryKey" json:"id"`
	ChannelID       uint     `gorm:"not null;index:idx_rate_chan_model;uniqueIndex:idx_rate_chan_group" json:"channel_id"`
	GroupID         *int64   `gorm:"uniqueIndex:idx_rate_chan_group" json:"group_id,omitempty"`
	ModelName       string   `gorm:"size:256;not null;index:idx_rate_chan_model" json:"model_name"`
	Description     string   `gorm:"size:512" json:"description,omitempty"`
	Ratio           float64  `gorm:"not null" json:"ratio"`
	InitialRatio    *float64 `json:"initial_ratio,omitempty"`
	CompletionRatio float64  `json:"completion_ratio"`
	KeyCount        int      `gorm:"not null;default:0" json:"key_count"`

	FirstSeenAt time.Time `json:"first_seen_at"`
	LastSeenAt  time.Time `json:"last_seen_at"`
}

func (RateSnapshot) TableName() string { return "rate_snapshots" }

// RateChangeLog 倍率变化历史。每次扫描发现差异时写入一行。
type RateChangeLog struct {
	ID                 uint      `gorm:"primaryKey" json:"id"`
	ChannelID          uint      `gorm:"not null;index" json:"channel_id"`
	GroupID            *int64    `gorm:"index" json:"group_id,omitempty"`
	ModelName          string    `gorm:"size:256;not null;index" json:"model_name"`
	InitialRatio       *float64  `json:"-"`
	OldRatio           *float64  `json:"old_ratio,omitempty"`
	NewRatio           float64   `gorm:"not null" json:"new_ratio"`
	OldCompletionRatio *float64  `json:"old_completion_ratio,omitempty"`
	NewCompletionRatio float64   `json:"new_completion_ratio"`
	ChangedAt          time.Time `gorm:"not null;index" json:"changed_at"`
}

func (RateChangeLog) TableName() string { return "rate_change_logs" }

// DownstreamChannelBinding records the current relationship between an
// upstream rate group and a channel in the configured downstream NewAPI.
type DownstreamChannelBinding struct {
	ID                    uint   `gorm:"primaryKey" json:"id"`
	DownstreamID          uint   `gorm:"not null;default:1;index;uniqueIndex:idx_downstream_binding" json:"downstream_id"`
	ChannelID             uint   `gorm:"not null;index;uniqueIndex:idx_downstream_binding" json:"channel_id"`
	GroupName             string `gorm:"size:256;not null;index;uniqueIndex:idx_downstream_binding" json:"group_name"`
	DownstreamChannelID   int64  `gorm:"not null;uniqueIndex:idx_downstream_binding" json:"downstream_channel_id"`
	DownstreamChannelName string `gorm:"size:256;not null" json:"downstream_channel_name"`
	DownstreamGroups      string `gorm:"type:text" json:"-"`
	Active                bool   `gorm:"not null;default:true;index" json:"active"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

func (DownstreamChannelBinding) TableName() string { return "downstream_channel_bindings" }

// DownstreamKeyBinding records which upstream API key is managed by a
// downstream NewAPI channel. A downstream channel has at most one binding;
// the same upstream key may be reused by any number of downstream channels.
type DownstreamKeyBinding struct {
	ID                        uint     `gorm:"primaryKey" json:"id"`
	DownstreamID              uint     `gorm:"not null;index;uniqueIndex:idx_downstream_key_binding" json:"downstream_id"`
	DownstreamChannelID       int64    `gorm:"not null;uniqueIndex:idx_downstream_key_binding" json:"downstream_channel_id"`
	DownstreamChannelName     string   `gorm:"size:256;not null" json:"downstream_channel_name"`
	DownstreamGroups          string   `gorm:"type:text" json:"-"`
	DownstreamPriority        int      `json:"downstream_priority"`
	DownstreamWeight          int      `json:"downstream_weight"`
	UpstreamChannelID         uint     `gorm:"not null;index" json:"upstream_channel_id"`
	UpstreamChannelName       string   `gorm:"size:128;not null" json:"upstream_channel_name"`
	UpstreamKeyID             int64    `gorm:"not null;index" json:"upstream_key_id"`
	UpstreamKeyName           string   `gorm:"size:256;not null" json:"upstream_key_name"`
	UpstreamKeyStatus         string   `gorm:"size:32;not null" json:"upstream_key_status"`
	UpstreamGroupID           *int64   `gorm:"index" json:"upstream_group_id,omitempty"`
	UpstreamKeyGroup          string   `gorm:"size:256" json:"upstream_key_group,omitempty"`
	UpstreamGroupDescription  string   `gorm:"size:512" json:"upstream_group_description,omitempty"`
	UpstreamRatio             float64  `gorm:"not null;default:0" json:"upstream_ratio"`
	UpstreamRatioOverride     *float64 `json:"upstream_ratio_override,omitempty"`
	UpstreamRatioOverrideMode string   `gorm:"size:32;not null;default:''" json:"upstream_ratio_override_mode,omitempty"`
	UpstreamRatioOverrideBase *float64 `json:"upstream_ratio_override_base,omitempty"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

func (DownstreamKeyBinding) TableName() string { return "downstream_key_bindings" }

// Downstream is the singleton NewAPI instance managed by this installation.
// AccessTokenCipher stores the NewAPI system access token encrypted at rest.
type Downstream struct {
	ID                uint   `gorm:"primaryKey" json:"id"`
	Name              string `gorm:"size:128;not null" json:"name"`
	Type              string `gorm:"size:32;not null;default:'newapi'" json:"type"`
	SiteURL           string `gorm:"size:512;not null" json:"site_url"`
	UserID            string `gorm:"size:64;not null" json:"user_id"`
	AccessTokenCipher string `gorm:"type:text;not null" json:"-"`
	Enabled           bool   `gorm:"not null" json:"enabled"`
	ExcludedUserIDs   string `gorm:"size:2048;not null;default:'[]'" json:"-"`

	ExcludePeriodConsumed bool `gorm:"not null;default:false" json:"exclude_period_consumed"`
	ExcludeTotalBalance   bool `gorm:"not null;default:false" json:"exclude_total_balance"`
	ExcludeTotalConsumed  bool `gorm:"not null;default:false" json:"exclude_total_consumed"`
	ExcludeMargin         bool `gorm:"not null;default:false" json:"exclude_margin"`

	RemoteVersion string     `gorm:"size:64" json:"remote_version,omitempty"`
	RemoteRole    int        `json:"remote_role,omitempty"`
	LastTestAt    *time.Time `json:"last_test_at,omitempty"`
	LastError     string     `gorm:"type:text" json:"last_error,omitempty"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

func (Downstream) TableName() string { return "downstreams" }

// TemporaryGroupRatio tracks a temporary NewAPI GroupRatio override.
// One row is retained per downstream group so the latest terminal state remains
// inspectable while only status=active rows are evaluated by the monitor.
type TemporaryGroupRatio struct {
	NativeLeaseID         string     `gorm:"-" json:"native_lease_id,omitempty"`
	NativeAuthorizedUntil *time.Time `gorm:"-" json:"native_authorized_until,omitempty"`
	ID                    uint       `gorm:"primaryKey" json:"id"`
	DownstreamID          uint       `gorm:"not null;uniqueIndex:idx_temporary_group_ratio" json:"downstream_id"`
	GroupName             string     `gorm:"size:191;not null;uniqueIndex:idx_temporary_group_ratio" json:"group"`

	OriginalRatio   float64    `gorm:"not null" json:"original_ratio"`
	TemporaryRatio  float64    `gorm:"not null" json:"temporary_ratio"`
	MarginThreshold *float64   `json:"margin_threshold,omitempty"`
	ExpiresAt       *time.Time `json:"expires_at,omitempty"`

	Status         string     `gorm:"size:32;not null;index" json:"status"`
	EndReason      string     `gorm:"size:64;not null;default:''" json:"end_reason,omitempty"`
	AppliedAt      time.Time  `gorm:"not null" json:"applied_at"`
	LastCheckedAt  *time.Time `json:"last_checked_at,omitempty"`
	LastMarginRate *float64   `json:"last_margin_rate,omitempty"`
	EndedAt        *time.Time `json:"ended_at,omitempty"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

func (TemporaryGroupRatio) TableName() string { return "temporary_group_ratios" }

type MarginQuality string

const (
	MarginQualityExact              MarginQuality = "exact"
	MarginQualityEstimated          MarginQuality = "estimated"
	MarginQualityBackfilledEstimate MarginQuality = "backfilled_estimate"
	MarginQualityIncomplete         MarginQuality = "incomplete"
	MarginQualityUnavailable        MarginQuality = "unavailable"
)

type MarginPriceSnapshot struct {
	ID                 uint       `gorm:"primaryKey" json:"id"`
	SourceType         string     `gorm:"size:32;not null;index:idx_margin_price_source" json:"source_type"`
	SourceID           uint       `gorm:"not null;index:idx_margin_price_source" json:"source_id"`
	QuotaPerUnit       float64    `gorm:"not null;default:500000" json:"quota_per_unit"`
	GroupRatiosJSON    string     `gorm:"type:text;not null" json:"-"`
	RechargeMultiplier *float64   `json:"recharge_multiplier,omitempty"`
	RechargeMode       string     `gorm:"size:16" json:"recharge_mode,omitempty"`
	EffectiveFrom      time.Time  `gorm:"not null;index" json:"effective_from"`
	EffectiveTo        *time.Time `gorm:"index" json:"effective_to,omitempty"`
	CreatedAt          time.Time  `json:"created_at"`
}

func (MarginPriceSnapshot) TableName() string { return "margin_price_snapshots" }

type MarginBindingSnapshot struct {
	ID                    uint       `gorm:"primaryKey" json:"id"`
	DownstreamID          uint       `gorm:"not null;index" json:"downstream_id"`
	DownstreamChannelID   int64      `gorm:"not null;index" json:"downstream_channel_id"`
	DownstreamChannelName string     `gorm:"size:256;not null" json:"downstream_channel_name"`
	UpstreamChannelID     uint       `gorm:"not null;index" json:"upstream_channel_id"`
	UpstreamChannelName   string     `gorm:"size:128;not null" json:"upstream_channel_name"`
	UpstreamKeyID         int64      `gorm:"not null;index" json:"upstream_key_id"`
	UpstreamKeyName       string     `gorm:"size:256;not null" json:"upstream_key_name"`
	UpstreamGroupID       *int64     `gorm:"index" json:"upstream_group_id,omitempty"`
	UpstreamGroup         string     `gorm:"size:256" json:"upstream_group,omitempty"`
	EffectiveFrom         time.Time  `gorm:"not null;index" json:"effective_from"`
	EffectiveTo           *time.Time `gorm:"index" json:"effective_to,omitempty"`
	CreatedAt             time.Time  `json:"created_at"`
}

func (MarginBindingSnapshot) TableName() string { return "margin_binding_snapshots" }

type MarginKeyUsageSnapshot struct {
	ID                uint      `gorm:"primaryKey" json:"id"`
	UpstreamChannelID uint      `gorm:"not null;uniqueIndex:idx_margin_key_usage" json:"upstream_channel_id"`
	UpstreamKeyID     int64     `gorm:"not null;uniqueIndex:idx_margin_key_usage" json:"upstream_key_id"`
	CumulativeUsage   float64   `gorm:"not null" json:"cumulative_usage"`
	SampledAt         time.Time `gorm:"not null;uniqueIndex:idx_margin_key_usage;index" json:"sampled_at"`
}

func (MarginKeyUsageSnapshot) TableName() string { return "margin_key_usage_snapshots" }

// The quote belongs to a key-hour and is repeated verbatim on every
// allocated dimension. Never sum the copies or expose the private join.
type MarginAuditQuote struct {
	Basis      string  `json:"basis"`
	Dimensions int     `json:"dimensions"`
	Requests   int     `json:"requests"`
	Charges    int     `json:"charges"`
	Expected   float64 `json:"expected"`
}

const MarginAuditLag = 90 * time.Minute

type MarginFact struct {
	ID                    uint          `gorm:"primaryKey" json:"id"`
	BucketStart           time.Time     `gorm:"not null;uniqueIndex:idx_margin_fact_dimension;index;index:idx_margin_facts_downstream_bucket,priority:2" json:"bucket_start"`
	BucketEnd             time.Time     `gorm:"not null;index" json:"bucket_end"`
	DownstreamID          uint          `gorm:"not null;uniqueIndex:idx_margin_fact_dimension;index:idx_margin_facts_downstream_bucket,priority:1" json:"downstream_id"`
	DownstreamChannelID   int64         `gorm:"not null;uniqueIndex:idx_margin_fact_dimension" json:"downstream_channel_id"`
	DownstreamChannelName string        `gorm:"size:256" json:"downstream_channel_name"`
	DownstreamGroup       string        `gorm:"size:256;uniqueIndex:idx_margin_fact_dimension" json:"downstream_group"`
	ModelName             string        `gorm:"size:256;uniqueIndex:idx_margin_fact_dimension" json:"model_name"`
	UpstreamChannelID     uint          `gorm:"not null;uniqueIndex:idx_margin_fact_dimension" json:"upstream_channel_id"`
	UpstreamChannelName   string        `gorm:"size:128" json:"upstream_channel_name"`
	UpstreamKeyID         int64         `gorm:"not null;uniqueIndex:idx_margin_fact_dimension" json:"upstream_key_id"`
	UpstreamKeyName       string        `gorm:"size:256" json:"upstream_key_name"`
	Revenue               float64       `gorm:"not null" json:"revenue"`
	Cost                  float64       `gorm:"not null" json:"cost"`
	ExpectedRevenue       float64       `gorm:"not null" json:"expected_revenue"`
	ExpectedCost          float64       `gorm:"not null" json:"expected_cost"`
	DownstreamQuota       float64       `gorm:"not null" json:"downstream_quota"`
	UpstreamQuota         float64       `gorm:"not null" json:"upstream_quota"`
	PromptTokens          int64         `gorm:"not null" json:"prompt_tokens"`
	CompletionTokens      int64         `gorm:"not null" json:"completion_tokens"`
	CacheTokens           int64         `gorm:"not null" json:"cache_tokens"`
	Quality               MarginQuality `gorm:"size:32;not null;index" json:"quality"`
	SettlementStatus      string        `gorm:"size:24;not null;index" json:"settlement_status"`
	CalculationVersion    int           `gorm:"not null;default:1" json:"calculation_version"`
	UpdatedAt             time.Time     `json:"updated_at"`
	CreatedAt             time.Time     `json:"created_at"`

	AuditQuote *MarginAuditQuote `gorm:"type:text;serializer:json" json:"-"`

	// Replacement hints only. An unreadable bill must not erase an earlier
	// receipt, but a mature review can positively contradict that receipt.
	CostEvidenceContradicted bool `gorm:"-" json:"-"`
	CostReviewRequests       int  `gorm:"-" json:"-"`
}

func (MarginFact) TableName() string { return "margin_facts" }

type MarginJobState struct {
	Name          string     `gorm:"primaryKey;size:64" json:"name"`
	Status        string     `gorm:"size:24;not null" json:"status"`
	Progress      float64    `gorm:"not null;default:0" json:"progress"`
	StartedAt     *time.Time `json:"started_at,omitempty"`
	FinishedAt    *time.Time `json:"finished_at,omitempty"`
	LastSuccessAt *time.Time `json:"last_success_at,omitempty"`
	LastError     string     `gorm:"type:text" json:"last_error,omitempty"`
	UpdatedAt     time.Time  `json:"updated_at"`
}

func (MarginJobState) TableName() string { return "margin_job_states" }

type HealthState string

const (
	HealthStateHealthy   HealthState = "healthy"
	HealthStateDegraded  HealthState = "degraded"
	HealthStateOpen      HealthState = "open"
	HealthStateHalfOpen  HealthState = "half_open"
	HealthStateUnknown   HealthState = "unknown"
	HealthStateManualOff HealthState = "manual_off"
)

const (
	HealthProbeConcurrencyMin       = 1
	HealthProbeConcurrencyMax       = 10
	DefaultHealthProbeConcurrency   = 3
	HealthProbeTimeoutSecondsMin    = 5
	HealthProbeTimeoutSecondsMax    = 120
	DefaultHealthProbeTimeout       = 30
	HealthCollectTimeoutSecondsMin  = 60
	HealthCollectTimeoutSecondsMax  = 900
	DefaultHealthCollectTimeout     = 300
	HealthBackfillIntervalMin       = 10
	HealthBackfillIntervalMax       = 3600
	DefaultBackfillHealthyInterval  = 120
	DefaultBackfillDegradedInterval = 30
	DefaultBackfillOpenInterval     = 60
	DefaultBackfillHalfOpenInterval = 15
	DefaultBackfillUnknownInterval  = 30
)

type HealthSettings struct {
	ID                              uint                  `gorm:"primaryKey" json:"id"`
	BackfillDelaySeconds            int                   `gorm:"not null;default:90" json:"backfill_delay_seconds"`
	BackfillIntervalHealthySeconds  int                   `gorm:"not null;default:120" json:"backfill_interval_healthy_seconds"`
	BackfillIntervalDegradedSeconds int                   `gorm:"not null;default:30" json:"backfill_interval_degraded_seconds"`
	BackfillIntervalOpenSeconds     int                   `gorm:"not null;default:60" json:"backfill_interval_open_seconds"`
	BackfillIntervalHalfOpenSeconds int                   `gorm:"not null;default:15" json:"backfill_interval_half_open_seconds"`
	BackfillIntervalUnknownSeconds  int                   `gorm:"not null;default:30" json:"backfill_interval_unknown_seconds"`
	StaleAfterSeconds               int                   `gorm:"not null;default:300" json:"stale_after_seconds"`
	AvailabilityDegraded            float64               `gorm:"not null;default:0.95" json:"availability_degraded"`
	AvailabilityOpen                float64               `gorm:"not null;default:0.8" json:"availability_open"`
	TTFTDegradedMS                  int64                 `gorm:"not null;default:8000" json:"ttft_degraded_ms"`
	PollIntervalSeconds             int                   `gorm:"not null;default:30" json:"poll_interval_seconds"`
	ProbeConcurrency                int                   `gorm:"not null;default:3" json:"probe_concurrency"`
	ProbeTimeoutSeconds             int                   `gorm:"not null;default:30" json:"probe_timeout_seconds"`
	CollectTimeoutSeconds           int                   `gorm:"not null;default:300" json:"collect_timeout_seconds"`
	ThresholdsJSON                  string                `gorm:"type:text;not null" json:"-"`
	Thresholds                      HealthThresholdPolicy `gorm:"-" json:"thresholds"`
	PolicyVersion                   uint                  `gorm:"not null;default:1" json:"policy_version"`
}

func (HealthSettings) TableName() string { return "health_settings" }

type HealthTargetOverrides struct {
	BackfillDelaySeconds *int     `json:"backfill_delay_seconds,omitempty"`
	StaleAfterSeconds    *int     `json:"stale_after_seconds,omitempty"`
	AvailabilityDegraded *float64 `json:"availability_degraded,omitempty"`
	AvailabilityOpen     *float64 `json:"availability_open,omitempty"`
	TTFTDegradedMS       *int64   `json:"ttft_degraded_ms,omitempty"`
	PollIntervalSeconds  *int     `json:"poll_interval_seconds,omitempty"`
}

type HealthProbePlan struct {
	MaxOutputTokens     int       `gorm:"not null;default:64" json:"max_output_tokens"`
	ReasoningEffort     string    `gorm:"size:16;not null;default:auto" json:"reasoning_effort"`
	ID                  uint      `gorm:"primaryKey" json:"id"`
	Name                string    `gorm:"size:128;not null" json:"name"`
	Enabled             bool      `gorm:"not null;index" json:"enabled"`
	ProbeOnly           bool      `gorm:"not null;default:false;index" json:"probe_only"`
	UpstreamChannelID   uint      `gorm:"not null;index" json:"upstream_channel_id"`
	UpstreamChannelName string    `gorm:"size:128" json:"upstream_channel_name,omitempty"`
	UpstreamKeyID       int64     `gorm:"not null;index" json:"upstream_key_id"`
	UpstreamKeyName     string    `gorm:"size:256" json:"upstream_key_name,omitempty"`
	Model               string    `gorm:"size:256;not null" json:"model"`
	APIFormat           string    `gorm:"size:32;not null" json:"api_format"`
	CreatedAt           time.Time `json:"created_at"`
	UpdatedAt           time.Time `json:"updated_at"`
	RestoreValidated    bool      `gorm:"-" json:"-"`
	ValidatedGroupKey   string    `gorm:"-" json:"-"`
	ValidatedGroupName  string    `gorm:"-" json:"-"`
}

func (HealthProbePlan) TableName() string { return "health_probe_plans" }

// HealthProbeKey retains a probe key's identity independently of its plan.
// It deliberately never stores plaintext credentials or provider responses.
type HealthProbeKey struct {
	ID                uint       `gorm:"primaryKey" json:"id"`
	OperationID       *string    `gorm:"size:64;uniqueIndex" json:"operation_id,omitempty"`
	RequestVersion    string     `gorm:"size:64" json:"-"`
	AccountVersion    string     `gorm:"size:64" json:"-"`
	KeyRef            *string    `gorm:"size:96;uniqueIndex" json:"-"`
	UpstreamChannelID uint       `gorm:"not null;index" json:"upstream_channel_id"`
	UpstreamKeyID     int64      `gorm:"not null;index" json:"upstream_key_id"`
	Name              string     `gorm:"size:256;not null" json:"name"`
	GroupKey          string     `gorm:"size:256" json:"group_key"`
	GroupName         string     `gorm:"size:256" json:"group_name"`
	Source            string     `gorm:"size:16;not null" json:"source"`
	State             string     `gorm:"size:32;not null;index" json:"state"`
	Budget            float64    `gorm:"not null" json:"budget"`
	QuotaPerUnit      float64    `gorm:"not null" json:"quota_per_unit"`
	ProbePlanID       *uint      `gorm:"index" json:"probe_plan_id,omitempty"`
	LastDemandAt      *time.Time `json:"last_demand_at,omitempty"`
	ReleasedAt        *time.Time `json:"released_at,omitempty"`
	CreatedAt         time.Time  `json:"created_at"`
	UpdatedAt         time.Time  `json:"updated_at"`
}

func (HealthProbeKey) TableName() string { return "health_probe_keys" }

// Assignment intervals preserve ownership when a plan replaces or releases a key.
type HealthProbeKeyAssignment struct {
	ID         uint       `gorm:"primaryKey"`
	ProbeKeyID uint       `gorm:"not null;index"`
	PlanID     uint       `gorm:"not null;index"`
	ValidFrom  time.Time  `gorm:"not null;index"`
	ValidUntil *time.Time `gorm:"index"`
}

func (HealthProbeKeyAssignment) TableName() string { return "health_probe_key_assignments" }

// HealthTarget is the durable monitoring identity for a downstream channel.
// Snapshot fields preserve history after a binding or remote channel is removed.
type HealthTarget struct {
	// Populated from the assigned plan for this collection only.
	ProbeMaxOutputTokens         int                    `gorm:"-" json:"-"`
	ProbeReasoningEffort         string                 `gorm:"-" json:"-"`
	ID                           uint                   `gorm:"primaryKey" json:"id"`
	DownstreamID                 uint                   `gorm:"not null;uniqueIndex:idx_health_target_remote" json:"downstream_id"`
	DownstreamChannelID          int64                  `gorm:"not null;uniqueIndex:idx_health_target_remote;index" json:"downstream_channel_id"`
	Name                         string                 `gorm:"size:256;not null" json:"name"`
	DownstreamGroups             string                 `gorm:"type:text" json:"-"`
	RemoteStatus                 int                    `gorm:"not null;default:0" json:"remote_status"`
	Enabled                      bool                   `gorm:"not null;default:false;index" json:"enabled"`
	BackfillDelaySeconds         int                    `gorm:"not null;default:90" json:"backfill_delay_seconds"`
	StaleAfterSeconds            int                    `gorm:"not null;default:300" json:"stale_after_seconds"`
	AvailabilityDegraded         float64                `gorm:"not null;default:0.95" json:"availability_degraded"`
	AvailabilityOpen             float64                `gorm:"not null;default:0.8" json:"availability_open"`
	TTFTDegradedMS               int64                  `gorm:"not null;default:8000" json:"ttft_degraded_ms"`
	PollIntervalSeconds          int                    `gorm:"not null;default:30" json:"poll_interval_seconds"`
	BackfillDelaySecondsOverride *int                   `gorm:"default:null" json:"backfill_delay_seconds_override,omitempty"`
	StaleAfterSecondsOverride    *int                   `gorm:"default:null" json:"stale_after_seconds_override,omitempty"`
	AvailabilityDegradedOverride *float64               `gorm:"default:null" json:"availability_degraded_override,omitempty"`
	AvailabilityOpenOverride     *float64               `gorm:"default:null" json:"availability_open_override,omitempty"`
	TTFTDegradedMSOverride       *int64                 `gorm:"default:null" json:"ttft_degraded_ms_override,omitempty"`
	PollIntervalSecondsOverride  *int                   `gorm:"default:null" json:"poll_interval_seconds_override,omitempty"`
	ThresholdOverridesJSON       string                 `gorm:"type:text;not null" json:"-"`
	ThresholdOverrides           *HealthThresholdPolicy `gorm:"-" json:"threshold_overrides,omitempty"`
	EffectiveThresholds          HealthThresholdPolicy  `gorm:"-" json:"effective_thresholds"`
	StrategyHealthyStatesJSON    string                 `gorm:"type:text;not null" json:"-"`
	StrategyHealthyStates        []HealthState          `gorm:"-" json:"strategy_healthy_states"`
	ProbePlanID                  *uint                  `gorm:"default:null;index" json:"probe_plan_id,omitempty"`
	// Keep opt-in assignments invisible to older continuous-probe workers.
	DemandProbePlanID            *uint                  `gorm:"default:null;index" json:"demand_probe_plan_id,omitempty"`
	DemandProbeGroup             string                 `gorm:"size:256;not null;default:''" json:"demand_probe_group,omitempty"`
	AutoBackfillEnabled          bool                   `gorm:"not null;default:false;index" json:"auto_backfill_enabled"`
	BackfillModel                string                 `gorm:"size:256;not null;default:''" json:"backfill_model"`
	BackfillAPIFormat            string                 `gorm:"size:32;not null;default:''" json:"backfill_api_format"`
	BackfillProbeGroup           string                 `gorm:"size:128;not null;default:'';index" json:"backfill_probe_group"`
	UpstreamChannelID            uint                   `gorm:"not null;default:0;index" json:"upstream_channel_id"`
	UpstreamChannelName          string                 `gorm:"size:128" json:"upstream_channel_name,omitempty"`
	UpstreamKeyID                int64                  `gorm:"not null;default:0;index" json:"upstream_key_id"`
	UpstreamKeyName              string                 `gorm:"size:256" json:"upstream_key_name,omitempty"`
	UpstreamGroup                string                 `gorm:"size:256" json:"upstream_group,omitempty"`
	LastSeenAt                   time.Time              `gorm:"not null;index" json:"last_seen_at"`
	LastCollectedAt              *time.Time             `gorm:"index" json:"last_collected_at,omitempty"`
	RetiredAt                    *time.Time             `gorm:"index" json:"retired_at,omitempty"`
	CreatedAt                    time.Time              `json:"created_at"`
	UpdatedAt                    time.Time              `json:"updated_at"`
}

func (HealthTarget) TableName() string { return "health_targets" }

type HealthObservation struct {
	ID                  uint       `gorm:"primaryKey" json:"id"`
	TargetID            uint       `gorm:"not null;index;index:idx_health_observation_target_started,priority:1;index:idx_health_observation_target_source_started,priority:1;index:idx_health_observation_recovery_failure,priority:1;uniqueIndex:idx_health_observation_source" json:"target_id"`
	Source              string     `gorm:"size:24;not null;index;index:idx_health_observation_target_source_started,priority:2;index:idx_health_observation_pending,priority:1;index:idx_health_observation_pending_due,priority:1;index:idx_health_observation_pending_v2,priority:1;index:idx_health_observation_source_started,priority:1;index:idx_health_observation_recovery_failure,priority:2;index:idx_health_observation_recovery_probe,priority:2;index:idx_health_observation_probe_started,priority:1;uniqueIndex:idx_health_observation_source" json:"source"`
	SourceRecordID      string     `gorm:"size:128;not null;uniqueIndex:idx_health_observation_source" json:"source_record_id"`
	RequestID           string     `gorm:"size:128;index" json:"request_id,omitempty"`
	ProbeRequestID      string     `gorm:"size:128;index:idx_health_observation_probe_request" json:"probe_request_id,omitempty"`
	ProbePlanID         *uint      `gorm:"default:null;index:idx_health_observation_probe_plan" json:"probe_plan_id,omitempty"`
	DownstreamChannelID int64      `gorm:"not null;index" json:"downstream_channel_id"`
	DownstreamGroup     string     `gorm:"size:256;index" json:"downstream_group,omitempty"`
	UpstreamChannelID   uint       `gorm:"not null;default:0;index" json:"upstream_channel_id"`
	UpstreamKeyID       int64      `gorm:"not null;default:0;index" json:"upstream_key_id"`
	UpstreamRecordID    int64      `gorm:"not null;default:0;index" json:"upstream_record_id,omitempty"`
	ChannelName         string     `gorm:"size:256;not null" json:"channel_name"`
	ModelName           string     `gorm:"size:256;index" json:"model_name,omitempty"`
	Success             bool       `gorm:"not null;index;index:idx_health_observation_recovery_failure,priority:3" json:"success"`
	StatusCode          int        `gorm:"not null;default:0" json:"status_code,omitempty"`
	ErrorClass          string     `gorm:"size:64;index" json:"error_class,omitempty"`
	FailureOrigin       string     `gorm:"size:32;index" json:"failure_origin,omitempty"`
	ErrorMessage        string     `gorm:"type:text" json:"error_message,omitempty"`
	StartedAt           time.Time  `gorm:"not null;index;index:idx_health_observation_target_started,priority:2;index:idx_health_observation_target_source_started,priority:3;index:idx_health_observation_pending,priority:3;index:idx_health_observation_pending_due,priority:4;index:idx_health_observation_pending_v2,priority:4;index:idx_health_observation_source_started,priority:2;index:idx_health_observation_recovery_failure,priority:4;index:idx_health_observation_recovery_probe,priority:4;index:idx_health_observation_probe_started,priority:3" json:"started_at"`
	FirstTokenMS        *int64     `json:"first_token_ms,omitempty"`
	TotalLatencyMS      *int64     `json:"total_latency_ms,omitempty"`
	OutputDurationMS    *int64     `json:"output_duration_ms,omitempty"`
	PromptTokens        *int64     `json:"prompt_tokens,omitempty"`
	CompletionTokens    *int64     `json:"completion_tokens,omitempty"`
	CacheTokens         *int64     `json:"cache_tokens,omitempty"`
	OutputTPS           *float64   `json:"output_tps,omitempty"`
	OutputTPSEstimated  bool       `gorm:"not null;default:false" json:"output_tps_estimated"`
	ReconcileStatus     string     `gorm:"size:24;not null;default:'complete';index;index:idx_health_observation_pending,priority:2;index:idx_health_observation_pending_due,priority:2;index:idx_health_observation_pending_v2,priority:2" json:"reconcile_status"`
	ReconcileAttempts   int        `gorm:"not null;default:0;index:idx_health_observation_pending_due,priority:3;index:idx_health_observation_pending_v2,priority:3" json:"reconcile_attempts"`
	MatchConfidence     string     `gorm:"size:24;index:idx_health_observation_recovery_probe,priority:3;index:idx_health_observation_probe_started,priority:2" json:"match_confidence,omitempty"`
	ReconciledAt        *time.Time `json:"reconciled_at,omitempty"`
	CollectedAt         time.Time  `gorm:"not null;index" json:"collected_at"`
	CreatedAt           time.Time  `json:"created_at"`
	UpdatedAt           time.Time  `json:"updated_at"`
}

func (HealthObservation) TableName() string { return "health_observations" }

type HealthProbeUsageRecord struct {
	ID                uint      `gorm:"primaryKey" json:"id"`
	UsageKey          string    `gorm:"size:192;not null;uniqueIndex" json:"usage_key"`
	ProbePlanID       *uint     `gorm:"index;index:idx_health_probe_usage_used_plan,priority:2" json:"probe_plan_id,omitempty"`
	UpstreamChannelID uint      `gorm:"not null;index" json:"upstream_channel_id"`
	UpstreamKeyID     int64     `gorm:"not null;index" json:"upstream_key_id"`
	UpstreamRecordID  int64     `gorm:"not null;index" json:"upstream_record_id"`
	ModelName         string    `gorm:"size:256;index" json:"model_name,omitempty"`
	GroupName         string    `gorm:"size:256;index" json:"group_name,omitempty"`
	Quota             float64   `gorm:"not null" json:"quota"`
	QuotaPerUnit      float64   `gorm:"not null" json:"quota_per_unit"`
	ActualCost        float64   `gorm:"not null" json:"actual_cost"`
	PromptTokens      int64     `gorm:"not null" json:"prompt_tokens"`
	CompletionTokens  int64     `gorm:"not null" json:"completion_tokens"`
	CacheTokens       int64     `gorm:"not null" json:"cache_tokens"`
	UsedAt            time.Time `gorm:"not null;index;index:idx_health_probe_usage_used_plan,priority:1" json:"used_at"`
	CollectedAt       time.Time `gorm:"not null;index" json:"collected_at"`
	CreatedAt         time.Time `json:"created_at"`
	UpdatedAt         time.Time `json:"updated_at"`
}

func (HealthProbeUsageRecord) TableName() string { return "health_probe_usage_records" }

type HealthSnapshot struct {
	TargetID                 uint        `gorm:"primaryKey" json:"target_id"`
	State                    HealthState `gorm:"size:24;not null;index" json:"state"`
	Reason                   string      `gorm:"size:512" json:"reason,omitempty"`
	StateSince               time.Time   `gorm:"not null" json:"state_since"`
	PendingState             HealthState `gorm:"size:24;not null;default:''" json:"pending_state,omitempty"`
	PendingSince             *time.Time  `json:"pending_since,omitempty"`
	PendingReason            string      `gorm:"size:512" json:"pending_reason,omitempty"`
	PolicyVersion            uint        `gorm:"not null;default:1" json:"policy_version"`
	Availability             *float64    `json:"availability,omitempty"`
	ConservativeAvailability *float64    `json:"conservative_availability,omitempty"`
	RequestCount             int         `gorm:"not null;default:0" json:"request_count"`
	SuccessCount             int         `gorm:"not null;default:0" json:"success_count"`
	FailureCount             int         `gorm:"not null;default:0" json:"failure_count"`
	TTFTP50MS                *int64      `json:"ttft_p50_ms,omitempty"`
	TTFTP95MS                *int64      `json:"ttft_p95_ms,omitempty"`
	LatencyP50MS             *int64      `json:"latency_p50_ms,omitempty"`
	LatencyP95MS             *int64      `json:"latency_p95_ms,omitempty"`
	OutputTPSP50             *float64    `json:"output_tps_p50,omitempty"`
	OutputTPSP95             *float64    `json:"output_tps_p95,omitempty"`
	DownstreamCount          int         `gorm:"not null;default:0" json:"downstream_count"`
	UpstreamCount            int         `gorm:"not null;default:0" json:"upstream_count"`
	ObservedAt               *time.Time  `json:"observed_at,omitempty"`
	WindowStart              time.Time   `gorm:"not null" json:"window_start"`
	WindowEnd                time.Time   `gorm:"not null" json:"window_end"`
	EvaluatedAt              time.Time   `gorm:"not null;index" json:"evaluated_at"`
}

func (HealthSnapshot) TableName() string { return "health_snapshots" }

type HealthStateTransition struct {
	ID        uint        `gorm:"primaryKey" json:"id"`
	TargetID  uint        `gorm:"not null;index;index:idx_health_transition_target_changed,priority:1" json:"target_id"`
	FromState HealthState `gorm:"size:24;not null" json:"from_state"`
	ToState   HealthState `gorm:"size:24;not null;index" json:"to_state"`
	Reason    string      `gorm:"size:512" json:"reason,omitempty"`
	ChangedAt time.Time   `gorm:"not null;index;index:idx_health_transition_target_changed,priority:2" json:"changed_at"`
}

func (HealthStateTransition) TableName() string { return "health_state_transitions" }

type StrategyGroupPriceControl struct {
	DecisionV2               bool     `json:"decision_v2,omitempty"`
	TargetDeadband           *float64 `json:"target_deadband,omitempty"`
	RaiseWindowMinutes       *int     `json:"raise_window_minutes,omitempty"`
	LowerWindowMinutes       *int     `json:"lower_window_minutes,omitempty"`
	LowerStableWindowMinutes *int     `json:"lower_stable_window_minutes,omitempty"`
	MinRevenue               *float64 `json:"min_revenue,omitempty"`
	AutoRaisePrice           *bool    `json:"auto_raise_price,omitempty"`
	AutoLowerPrice           *bool    `json:"auto_lower_price,omitempty"`
}

// StrategyPolicy controls recommendation generation and action-level automation.
// Channel health is read from the health snapshots and acts as a candidate and
// execution gate; profitability remains an independent hard constraint.
type StrategyPolicy struct {
	ID                       uint                                 `gorm:"primaryKey" json:"id"`
	Name                     string                               `gorm:"size:128;not null" json:"name"`
	Enabled                  bool                                 `gorm:"not null;default:true" json:"enabled"`
	Mode                     string                               `gorm:"size:16;not null;default:'recommend'" json:"mode"`
	TargetMargin             float64                              `gorm:"not null;default:0.15" json:"target_margin"`
	BandLow                  float64                              `gorm:"not null;default:0.13" json:"band_low"`
	BandHigh                 float64                              `gorm:"not null;default:0.17" json:"band_high"`
	HardFloor                float64                              `gorm:"not null;default:0.1" json:"hard_floor"`
	PriceControlMode         string                               `gorm:"size:16;not null;default:'band'" json:"price_control_mode"`
	TargetDeadband           float64                              `gorm:"not null;default:0.01" json:"target_deadband"`
	RaiseWindowMinutes       int                                  `gorm:"not null;default:1440" json:"raise_window_minutes"`
	LowerWindowMinutes       int                                  `gorm:"not null;default:60" json:"lower_window_minutes"`
	LowerStableWindowMinutes int                                  `gorm:"not null;default:1440" json:"lower_stable_window_minutes"`
	LowerConfirmations       int                                  `gorm:"not null;default:1" json:"lower_confirmations"`
	MinRatioChangePct        float64                              `gorm:"not null;default:0" json:"min_ratio_change_pct"`
	RaiseCooldownMinutes     int                                  `gorm:"not null;default:30" json:"raise_cooldown_minutes"`
	LowerCooldownMinutes     int                                  `gorm:"not null;default:30" json:"lower_cooldown_minutes"`
	RaiseMinCoverage         float64                              `gorm:"not null;default:0" json:"raise_min_coverage"`
	LowerMinCoverage         float64                              `gorm:"not null;default:0" json:"lower_min_coverage"`
	MinRevenue               float64                              `gorm:"not null;default:0" json:"min_revenue"`
	DailyMaxRaisePct         float64                              `gorm:"not null;default:0" json:"daily_max_raise_pct"`
	DailyMaxLowerPct         float64                              `gorm:"not null;default:0" json:"daily_max_lower_pct"`
	MaxConsecutiveRaises     int                                  `gorm:"not null;default:0" json:"max_consecutive_raises"`
	MaxConsecutiveLowers     int                                  `gorm:"not null;default:0" json:"max_consecutive_lowers"`
	ConsecutiveResetMinutes  int                                  `gorm:"not null;default:1440" json:"consecutive_reset_minutes"`
	RaiseToLowerLockMinutes  int                                  `gorm:"not null;default:0" json:"raise_to_lower_lock_minutes"`
	LowerToRaiseLockMinutes  int                                  `gorm:"not null;default:0" json:"lower_to_raise_lock_minutes"`
	EmergencyRaiseEnabled    bool                                 `gorm:"not null;default:false" json:"emergency_raise_enabled"`
	EmergencyMargin          float64                              `gorm:"not null;default:0.08" json:"emergency_margin"`
	EmergencyMaxRaisePct     float64                              `gorm:"not null;default:0.05" json:"emergency_max_raise_pct"`
	MaxPrimaryShare          float64                              `gorm:"not null;default:0.7" json:"max_primary_share"`
	MinPrimaryChannels       int                                  `gorm:"not null;default:2" json:"min_primary_channels"`
	MaxRaisePct              float64                              `gorm:"not null;default:0.05" json:"max_raise_pct"`
	MaxLowerPct              float64                              `gorm:"not null;default:0.02" json:"max_lower_pct"`
	PriceGain                float64                              `gorm:"not null;default:0.4" json:"price_gain"`
	RatioPrecision           int                                  `gorm:"not null;default:4" json:"ratio_precision"`
	AutoWeight               bool                                 `gorm:"not null;default:true" json:"auto_weight"`
	AutoPriority             bool                                 `gorm:"not null;default:false" json:"auto_priority"`
	EnforceModelCoverage     bool                                 `gorm:"not null;default:true" json:"enforce_model_coverage"`
	AutoHealthFailover       bool                                 `gorm:"not null;default:false" json:"auto_health_failover"`
	AutoAllowHalfOpenSource  bool                                 `gorm:"not null;default:false" json:"auto_allow_half_open_source"`
	AutoAllowUnknownSource   bool                                 `gorm:"not null;default:false" json:"auto_allow_unknown_source"`
	AutoAllowDegradedTarget  bool                                 `gorm:"not null;default:false" json:"auto_allow_degraded_target"`
	AutoAllowHalfOpenTarget  bool                                 `gorm:"not null;default:false" json:"auto_allow_half_open_target"`
	AutoAllowUnknownTarget   bool                                 `gorm:"not null;default:false" json:"auto_allow_unknown_target"`
	AutoMinCostConfidence    string                               `gorm:"size:16;not null;default:'high'" json:"auto_min_cost_confidence"`
	AutoRaisePrice           bool                                 `gorm:"not null;default:false" json:"auto_raise_price"`
	AutoLowerPrice           bool                                 `gorm:"not null;default:false" json:"auto_lower_price"`
	CooldownMinutes          int                                  `gorm:"not null;default:30" json:"cooldown_minutes"`
	EventTriggersJSON        string                               `gorm:"type:text;not null" json:"-"`
	EventTriggers            []string                             `gorm:"-" json:"event_triggers"`
	GroupTargetMarginsJSON   string                               `gorm:"type:text;not null" json:"-"`
	GroupTargetMargins       map[string]float64                   `gorm:"-" json:"group_target_margins"`
	GroupBandLowsJSON        string                               `gorm:"type:text;not null" json:"-"`
	GroupBandLows            map[string]float64                   `gorm:"-" json:"group_band_lows"`
	GroupBandHighsJSON       string                               `gorm:"type:text;not null" json:"-"`
	GroupBandHighs           map[string]float64                   `gorm:"-" json:"group_band_highs"`
	GroupPriceControlsJSON   string                               `gorm:"type:text;not null" json:"-"`
	GroupPriceControls       map[string]StrategyGroupPriceControl `gorm:"-" json:"group_price_controls"`
	IgnoreChannelModels      bool                                 `gorm:"not null;default:false" json:"ignore_channel_models"`
	ModelExclusionsJSON      string                               `gorm:"type:text" json:"-"`
	ModelExclusions          map[string][]string                  `gorm:"-" json:"model_exclusions"`
	EventDebounceSecs        int                                  `gorm:"not null;default:30" json:"event_debounce_seconds"`
	Version                  int                                  `gorm:"not null;default:1" json:"version"`
	CreatedAt                time.Time                            `json:"created_at"`
	UpdatedAt                time.Time                            `json:"updated_at"`
}

func (StrategyPolicy) TableName() string { return "strategy_policies" }

type RecommendationPlan struct {
	ID             uint       `gorm:"primaryKey;index:idx_plan_created_id,priority:2" json:"id"`
	PolicyID       uint       `gorm:"not null;index" json:"policy_id"`
	Status         string     `gorm:"size:32;not null;index" json:"status"`
	Trigger        string     `gorm:"size:32;not null" json:"trigger"`
	PlannerVersion int        `gorm:"not null;default:1" json:"planner_version"`
	ObservationAt  time.Time  `gorm:"not null;index" json:"observation_at"`
	ValidUntil     time.Time  `gorm:"not null;index" json:"valid_until"`
	BaseStateHash  string     `gorm:"size:64;not null" json:"base_state_hash"`
	InputDigest    string     `gorm:"size:64;not null;index" json:"input_digest"`
	PlanDigest     string     `gorm:"size:64;not null;uniqueIndex" json:"plan_digest"`
	ExpectedMargin *float64   `json:"expected_margin,omitempty"`
	WorstMargin    *float64   `json:"worst_margin,omitempty"`
	Confidence     string     `gorm:"size:24;not null" json:"confidence"`
	SummaryJSON    string     `gorm:"type:text;not null" json:"-"`
	BlockedReason  string     `gorm:"type:text" json:"blocked_reason,omitempty"`
	ApprovedAt     *time.Time `json:"approved_at,omitempty"`
	ApprovedBy     string     `gorm:"size:128" json:"approved_by,omitempty"`
	ExecutedAt     *time.Time `json:"executed_at,omitempty"`
	CreatedAt      time.Time  `gorm:"index:idx_plan_created_id,priority:1" json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

func (RecommendationPlan) TableName() string { return "recommendation_plans" }

type RecommendationAction struct {
	ID                    uint       `gorm:"primaryKey" json:"id"`
	PlanID                uint       `gorm:"not null;index:idx_plan_action_sequence" json:"plan_id"`
	Sequence              int        `gorm:"not null;index:idx_plan_action_sequence" json:"sequence"`
	ExecutionGroup        string     `gorm:"size:64;not null;default:'';index" json:"execution_group,omitempty"`
	ActionType            string     `gorm:"size:32;not null;index;index:idx_ratio_action_history,priority:1" json:"action_type"`
	Status                string     `gorm:"size:32;not null;default:'pending';index;index:idx_ratio_action_history,priority:4" json:"status"`
	RiskLevel             int        `gorm:"not null" json:"risk_level"`
	ScopeType             string     `gorm:"size:32;not null;index:idx_ratio_action_history,priority:2" json:"scope_type"`
	ScopeID               string     `gorm:"size:128;not null;index:idx_ratio_action_history,priority:3" json:"scope_id"`
	ReasonCode            string     `gorm:"size:64;not null" json:"reason_code"`
	BeforeJSON            string     `gorm:"type:text;not null" json:"-"`
	AfterJSON             string     `gorm:"type:text;not null" json:"-"`
	ImpactJSON            string     `gorm:"type:text;not null" json:"-"`
	AutoEligible          bool       `gorm:"not null" json:"auto_eligible"`
	BlockedReason         string     `gorm:"type:text" json:"blocked_reason,omitempty"`
	ManualOverrideAllowed bool       `gorm:"not null;default:false" json:"manual_override_allowed"`
	ConfirmedAt           *time.Time `json:"confirmed_at,omitempty"`
	ConfirmedBy           string     `gorm:"size:128" json:"confirmed_by,omitempty"`
	ConfirmationReason    string     `gorm:"type:text" json:"confirmation_reason,omitempty"`
	ExecutedAt            *time.Time `gorm:"index:idx_ratio_action_history,priority:5" json:"executed_at,omitempty"`
	ExecutedBy            string     `gorm:"size:128" json:"executed_by,omitempty"`
	ExecutionRunID        *uint      `json:"execution_run_id,omitempty"`
	CreatedAt             time.Time  `json:"created_at"`
}

func (RecommendationAction) TableName() string { return "recommendation_actions" }

type StrategyScenarioResult struct {
	ID           uint      `gorm:"primaryKey" json:"id"`
	PlanID       uint      `gorm:"not null;index:idx_plan_scenario" json:"plan_id"`
	ScenarioCode string    `gorm:"size:64;not null;index:idx_plan_scenario" json:"scenario_code"`
	ScopeID      string    `gorm:"size:128;not null;index:idx_plan_scenario" json:"scope_id"`
	Passed       bool      `gorm:"not null" json:"passed"`
	Revenue      float64   `gorm:"not null" json:"revenue"`
	Cost         float64   `gorm:"not null" json:"cost"`
	Margin       *float64  `json:"margin,omitempty"`
	CoverageGap  string    `gorm:"type:text" json:"coverage_gap,omitempty"`
	ResultJSON   string    `gorm:"type:text;not null" json:"-"`
	CreatedAt    time.Time `json:"created_at"`
}

func (StrategyScenarioResult) TableName() string { return "strategy_scenario_results" }

type StrategyExecutionRun struct {
	ID                uint       `gorm:"primaryKey;index:idx_run_status_finished_id,priority:3" json:"id"`
	PlanID            uint       `gorm:"not null;index" json:"plan_id"`
	Status            string     `gorm:"size:32;not null;index;index:idx_run_status_finished_id,priority:1" json:"status"`
	StartedAt         time.Time  `gorm:"not null;index" json:"started_at"`
	FinishedAt        *time.Time `gorm:"index:idx_run_status_finished_id,priority:2" json:"finished_at,omitempty"`
	InitialStateHash  string     `gorm:"size:64;not null" json:"initial_state_hash"`
	FinalStateHash    string     `gorm:"size:64" json:"final_state_hash,omitempty"`
	ErrorMessage      string     `gorm:"type:text" json:"error_message,omitempty"`
	CompensationState string     `gorm:"size:32" json:"compensation_state,omitempty"`
	CreatedAt         time.Time  `json:"created_at"`
}

func (StrategyExecutionRun) TableName() string { return "strategy_execution_runs" }

type StrategyExecutionStep struct {
	ID           uint       `gorm:"primaryKey" json:"id"`
	RunID        uint       `gorm:"not null;index:idx_run_step_sequence" json:"run_id"`
	ActionID     uint       `gorm:"not null;index" json:"action_id"`
	Sequence     int        `gorm:"not null;index:idx_run_step_sequence" json:"sequence"`
	Status       string     `gorm:"size:32;not null" json:"status"`
	BeforeHash   string     `gorm:"size:64" json:"before_hash,omitempty"`
	AfterHash    string     `gorm:"size:64" json:"after_hash,omitempty"`
	BeforeJSON   string     `gorm:"type:text" json:"-"`
	AfterJSON    string     `gorm:"type:text" json:"-"`
	ErrorMessage string     `gorm:"type:text" json:"error_message,omitempty"`
	StartedAt    time.Time  `gorm:"not null" json:"started_at"`
	FinishedAt   *time.Time `json:"finished_at,omitempty"`
}

func (StrategyExecutionStep) TableName() string { return "strategy_execution_steps" }

// UpstreamAnnouncement 保存从上游渠道同步到的公告。
type UpstreamAnnouncement struct {
	ID              uint       `gorm:"primaryKey" json:"id"`
	ChannelID       uint       `gorm:"not null;uniqueIndex:idx_announcement_chan_source;index" json:"channel_id"`
	SourceKey       string     `gorm:"size:512;not null;uniqueIndex:idx_announcement_chan_source" json:"source_key"`
	Title           string     `gorm:"size:512" json:"title,omitempty"`
	Content         string     `gorm:"type:text;not null" json:"content"`
	Type            string     `gorm:"size:64" json:"type,omitempty"`
	Link            string     `gorm:"size:512" json:"link,omitempty"`
	PublishedAt     *time.Time `json:"published_at,omitempty"`
	SourceUpdatedAt *time.Time `json:"source_updated_at,omitempty"`
	FirstSeenAt     time.Time  `gorm:"not null;index" json:"first_seen_at"`
	CreatedAt       time.Time  `json:"created_at"`
	UpdatedAt       time.Time  `json:"updated_at"`
}

func (UpstreamAnnouncement) TableName() string { return "upstream_announcements" }

// BalanceSnapshot 周期性余额采样，用于图表展示。
type BalanceSnapshot struct {
	ID        uint      `gorm:"primaryKey" json:"id"`
	ChannelID uint      `gorm:"not null;index" json:"channel_id"`
	Balance   float64   `gorm:"not null" json:"balance"`
	SampledAt time.Time `gorm:"not null;index" json:"sampled_at"`
}

func (BalanceSnapshot) TableName() string { return "balance_snapshots" }

// CostSnapshot 周期性消费采样，用于图表展示。
type CostSnapshot struct {
	ID        uint      `gorm:"primaryKey" json:"id"`
	ChannelID uint      `gorm:"not null;index" json:"channel_id"`
	TodayCost float64   `gorm:"not null" json:"today_cost"`
	SampledAt time.Time `gorm:"not null;index" json:"sampled_at"`
}

func (CostSnapshot) TableName() string { return "cost_snapshots" }

// NotificationChannelType 通知渠道类型。第一版至少 telegram，其它预留。
type NotificationChannelType string

const (
	NotifyTelegram    NotificationChannelType = "telegram"
	NotifyWebhook     NotificationChannelType = "webhook"
	NotifyEmail       NotificationChannelType = "email"
	NotifyWecom       NotificationChannelType = "wecom"
	NotifyDingTalk    NotificationChannelType = "dingtalk"
	NotifyFeishu      NotificationChannelType = "feishu"
	NotifyServerChan3 NotificationChannelType = "serverchan3"
)

// NotificationChannel 通知渠道配置。ConfigCipher 加密保存 JSON 配置（含 token / webhook url / 密码等）。
//
// Subscriptions 是 JSON 数组，记录该渠道关心的上游、事件和分组过滤；为空 / "[]" 表示订阅一切。
// 非敏感数据，明文保存，方便 Dispatcher 直接读取过滤而不解密。
type NotificationChannel struct {
	ID            uint                    `gorm:"primaryKey" json:"id"`
	Name          string                  `gorm:"size:128;not null;uniqueIndex" json:"name"`
	Type          NotificationChannelType `gorm:"size:32;not null;index" json:"type"`
	ConfigCipher  string                  `gorm:"type:text;not null" json:"-"`
	Subscriptions string                  `gorm:"size:4096;not null;default:'[]'" json:"subscriptions"`
	GroupAlerts   string                  `gorm:"type:text" json:"group_alerts,omitempty"`
	Enabled       bool                    `gorm:"default:true" json:"enabled"`
	ProxyEnabled  bool                    `gorm:"default:false" json:"proxy_enabled"`
	CreatedAt     time.Time               `json:"created_at"`
	UpdatedAt     time.Time               `json:"updated_at"`
}

func (NotificationChannel) TableName() string { return "notification_channels" }

// NotificationEvent 系统内部触发的通知事件类型。
type NotificationEvent string

const (
	EventBalanceLow             NotificationEvent = "balance_low"
	EventRateChanged            NotificationEvent = "rate_changed"
	EventRateStructureChanged   NotificationEvent = "rate_structure_changed"
	EventRateAdded              NotificationEvent = "rate_added"
	EventRateRemoved            NotificationEvent = "rate_removed"
	EventAnnouncement           NotificationEvent = "announcement"
	EventLoginFailed            NotificationEvent = "login_failed"
	EventCaptchaFailed          NotificationEvent = "captcha_failed"
	EventMonitorFailed          NotificationEvent = "monitor_failed"
	EventSubscriptionDailyLow   NotificationEvent = "subscription_daily_remaining_low"
	EventSubscriptionWeeklyLow  NotificationEvent = "subscription_weekly_remaining_low"
	EventSubscriptionMonthlyLow NotificationEvent = "subscription_monthly_remaining_low"
	EventSubscriptionExpiring   NotificationEvent = "subscription_expiring"
)

// NotificationLog 通知发送记录。
type NotificationLog struct {
	ID                uint              `gorm:"primaryKey" json:"id"`
	ChannelID         uint              `gorm:"not null;index" json:"channel_id"`
	UpstreamChannelID uint              `gorm:"not null;default:0;index" json:"upstream_channel_id,omitempty"`
	Event             NotificationEvent `gorm:"size:64;not null;index" json:"event"`
	Subject           string            `gorm:"size:512;not null" json:"subject"`
	Body              string            `gorm:"type:text" json:"body"`
	Success           bool              `gorm:"not null" json:"success"`
	ErrorMessage      string            `gorm:"type:text" json:"error_message,omitempty"`
	SentAt            time.Time         `gorm:"not null;index" json:"sent_at"`
}

func (NotificationLog) TableName() string { return "notification_logs" }

// NotificationCooldown 跨重启持久化的通知冷却记录。
//
// 业务键 (ChannelID, Event)：标记某渠道某类事件最近一次发送时间。
// Dispatcher 在发送 cooldown-aware 事件（如 balance_low）前查这张表，
// 命中且未过 cooldown 就跳过。
//
// 不和 NotificationLog 合并是因为：
//   - NotificationLog 是审计/历史日志（用户可见、可清理）
//   - NotificationCooldown 是去抖控制平面（仅最新一条、原子 upsert）
//
// ChannelID 这里指的是**上游渠道**（storage.Channel），不是通知渠道。
type NotificationCooldown struct {
	ChannelID  uint              `gorm:"primaryKey" json:"channel_id"`
	Event      NotificationEvent `gorm:"primaryKey;size:64" json:"event"`
	LastSentAt time.Time         `gorm:"not null" json:"last_sent_at"`
	UpdatedAt  time.Time         `json:"updated_at"`
}

func (NotificationCooldown) TableName() string { return "notification_cooldowns" }

// MonitorJob 监控任务类型。
type MonitorJob string

const (
	MonitorJobLogin   MonitorJob = "login"
	MonitorJobBalance MonitorJob = "balance"
	MonitorJobRates   MonitorJob = "rates"
)

// MonitorLog 每次扫描 / 登录尝试的结果，便于诊断失败。
type MonitorLog struct {
	ID           uint       `gorm:"primaryKey" json:"id"`
	ChannelID    uint       `gorm:"not null;index" json:"channel_id"`
	Job          MonitorJob `gorm:"size:32;not null;index" json:"job"`
	Success      bool       `gorm:"not null" json:"success"`
	ErrorMessage string     `gorm:"type:text" json:"error_message,omitempty"`
	DurationMS   int64      `json:"duration_ms"`
	StartedAt    time.Time  `gorm:"not null;index" json:"started_at"`
	FinishedAt   time.Time  `json:"finished_at"`
}

func (MonitorLog) TableName() string { return "monitor_logs" }
