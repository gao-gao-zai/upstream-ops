package externalapi

import (
	"time"

	"github.com/bejix/upstream-ops/backend/eventbus"
)

type SubscribeRequest struct {
	Op         string   `json:"op"`
	EventTypes []string `json:"event_types"`
	Sources    []string `json:"sources,omitempty"`
	Severities []string `json:"severities,omitempty"`
	Aggregate  *struct {
		Type string   `json:"type"`
		IDs  []string `json:"ids,omitempty"`
	} `json:"aggregate,omitempty"`
	AfterSequence uint64 `json:"after_sequence,omitempty"`
}

type ReadyMessage struct {
	Op               string `json:"op"`
	ConnectionID     string `json:"connection_id"`
	SubscriptionID   string `json:"subscription_id"`
	HeartbeatSeconds int    `json:"heartbeat_seconds"`
	HighWatermark    uint64 `json:"high_watermark"`
}

type EventMessage struct {
	Op       string        `json:"op"`
	Sequence uint64        `json:"sequence"`
	Event    ExternalEvent `json:"event"`
}

type HeartbeatMessage struct {
	Op           string    `json:"op"`
	SentAt       time.Time `json:"sent_at"`
	HighSequence uint64    `json:"high_sequence"`
}

type ErrorMessage struct {
	Op      string `json:"op"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

// ExternalEvent 是稳定的外部 DTO。它刻意不包含 Actor、IP、Trace、Correlation、
// Causation 和 Visibility，避免内部审计元数据通过外部订阅泄露。
type ExternalEvent struct {
	ID            string            `json:"id"`
	Type          string            `json:"type"`
	Version       int               `json:"version"`
	Source        string            `json:"source"`
	AggregateType string            `json:"aggregate_type,omitempty"`
	AggregateID   string            `json:"aggregate_id,omitempty"`
	OccurredAt    time.Time         `json:"occurred_at"`
	Severity      eventbus.Severity `json:"severity"`
	Summary       string            `json:"summary,omitempty"`
	Data          map[string]any    `json:"data,omitempty"`
}
