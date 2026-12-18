package agentwire

import "time"

// AgentIdentity is supplied by the host after live authorization. It is never
// accepted from the model or browser and is not a dashboard login session.
type AgentIdentity struct {
	UserID       int64    `json:"user_id"`
	RunID        int64    `json:"run_id"`
	SessionID    int64    `json:"session_id"`
	OwnerEpoch   int64    `json:"owner_epoch"`
	Permissions  []string `json:"permissions"`
	UpstreamIDs  []uint   `json:"upstream_ids"`
	AllUpstreams bool     `json:"all_upstreams"`
}

type AgentChannelContext struct {
	ChannelID       int64               `json:"channel_id"`
	Status          string              `json:"status"`
	RelationVersion string              `json:"relation_version,omitempty"`
	ObservedAt      time.Time           `json:"observed_at"`
	Account         *AgentAccount       `json:"account,omitempty"`
	Balance         *AgentBalanceSample `json:"balance,omitempty"`
}
type AgentAccount struct {
	ID       uint   `json:"id"`
	Name     string `json:"name"`
	Provider string `json:"provider"`
}
type AgentBalanceSample struct {
	Value           *float64   `json:"value"`
	Currency        string     `json:"currency"`
	SampledAt       *time.Time `json:"sampled_at"`
	SampledAtSource string     `json:"sampled_at_source"`
	AgeSeconds      *int64     `json:"age_seconds"`
	Stale           *bool      `json:"stale"`
}
type AgentHealthHistoryQuery struct {
	ChannelID int64    `json:"channel_id"`
	Start     int64    `json:"start"`
	End       int64    `json:"end"`
	View      string   `json:"view"`
	Kinds     []string `json:"kinds"`
	Include   []string `json:"include"`
	Limit     int      `json:"limit"`
}
type AgentHealthHistory struct {
	ChannelID  int64            `json:"channel_id"`
	Start      int64            `json:"start"`
	End        int64            `json:"end"`
	View       string           `json:"view"`
	Status     string           `json:"status"`
	Scope      string           `json:"scope"`
	ScanCapped bool             `json:"scan_capped"`
	Rows       []AgentHealthRow `json:"rows"`
}
type AgentHealthRow struct {
	ID           uint      `json:"id,omitempty"`
	At           time.Time `json:"at"`
	Kind         string    `json:"kind"`
	Success      *bool     `json:"success,omitempty"`
	StatusCode   *int      `json:"status_code,omitempty"`
	ErrorClass   string    `json:"error_class,omitempty"`
	ErrorSample  string    `json:"error_sample,omitempty"`
	FirstTokenMS *int64    `json:"first_token_ms,omitempty"`
	LatencyMS    *int64    `json:"latency_ms,omitempty"`
	FromState    string    `json:"from_state,omitempty"`
	ToState      string    `json:"to_state,omitempty"`
	RequestCount *int      `json:"request_count,omitempty"`
	SuccessCount *int      `json:"success_count,omitempty"`
	FailureCount *int      `json:"failure_count,omitempty"`
	UnknownCount *int      `json:"unknown_count,omitempty"`
	Availability *float64  `json:"availability,omitempty"`
}
type AgentBalanceTarget struct {
	ChannelID         int64     `json:"channel_id"`
	AccountID         uint      `json:"account_id"`
	RelationVersion   string    `json:"relation_version"`
	AccountVersion    string    `json:"account_version"`
	CredentialVersion string    `json:"credential_version"`
	ExpiresAt         time.Time `json:"expires_at"`
}
type AgentBalanceCommand struct {
	CommandID string             `json:"command_id"`
	ChannelID int64              `json:"channel_id"`
	Target    AgentBalanceTarget `json:"target"`
}
type AgentBalanceReceipt struct {
	CommandID  string     `json:"command_id"`
	ChannelID  int64      `json:"channel_id"`
	AccountID  uint       `json:"account_id"`
	Status     string     `json:"status"`
	Balance    *float64   `json:"balance"`
	Currency   string     `json:"currency"`
	SampledAt  *time.Time `json:"sampled_at"`
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at"`
	ErrorCode  string     `json:"error_code,omitempty"`
}
