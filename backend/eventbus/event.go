package eventbus

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"time"
)

type Severity string

const (
	SeverityInfo     Severity = "info"
	SeverityWarning  Severity = "warning"
	SeverityError    Severity = "error"
	SeverityCritical Severity = "critical"
)

type Visibility string

const (
	VisibilityInternal Visibility = "internal"
	VisibilityAdmin    Visibility = "admin"
	VisibilityPublic   Visibility = "public"
)

type Actor struct {
	Type string `json:"type,omitempty"`
	ID   string `json:"id,omitempty"`
	IP   string `json:"ip,omitempty"`
}

type Event struct {
	Sequence      uint64         `json:"sequence"`
	ID            string         `json:"id"`
	Type          string         `json:"type"`
	Version       int            `json:"version"`
	Source        string         `json:"source"`
	AggregateType string         `json:"aggregate_type,omitempty"`
	AggregateID   string         `json:"aggregate_id,omitempty"`
	OccurredAt    time.Time      `json:"occurred_at"`
	Severity      Severity       `json:"severity"`
	Visibility    Visibility     `json:"visibility"`
	Actor         *Actor         `json:"actor,omitempty"`
	TraceID       string         `json:"trace_id,omitempty"`
	CorrelationID string         `json:"correlation_id,omitempty"`
	CausationID   string         `json:"causation_id,omitempty"`
	Summary       string         `json:"summary,omitempty"`
	Data          map[string]any `json:"data,omitempty"`
}

type Publisher interface {
	Publish(context.Context, Event) error
}

type NopPublisher struct{}

func (NopPublisher) Publish(context.Context, Event) error { return nil }

type contextMetadata struct {
	actor         *Actor
	traceID       string
	correlationID string
	causationID   string
}

type metadataKey struct{}

func WithMetadata(ctx context.Context, actor *Actor, traceID, correlationID, causationID string) context.Context {
	current := metadataFromContext(ctx)
	if actor != nil {
		current.actor = actor
	}
	if traceID != "" {
		current.traceID = traceID
	}
	if correlationID != "" {
		current.correlationID = correlationID
	}
	if causationID != "" {
		current.causationID = causationID
	}
	return context.WithValue(ctx, metadataKey{}, current)
}

func metadataFromContext(ctx context.Context) contextMetadata {
	if ctx == nil {
		return contextMetadata{}
	}
	value, _ := ctx.Value(metadataKey{}).(contextMetadata)
	return value
}

func normalize(event *Event, ctx context.Context) error {
	event.Type = strings.TrimSpace(event.Type)
	event.Source = strings.TrimSpace(event.Source)
	if event.Type == "" {
		return errors.New("event type is required")
	}
	if event.Source == "" {
		return errors.New("event source is required")
	}
	if event.ID == "" {
		event.ID = NewID()
	}
	if event.Version <= 0 {
		event.Version = 1
	}
	if event.OccurredAt.IsZero() {
		event.OccurredAt = time.Now()
	}
	switch event.Severity {
	case SeverityInfo, SeverityWarning, SeverityError, SeverityCritical:
	default:
		event.Severity = SeverityInfo
	}
	switch event.Visibility {
	case VisibilityInternal, VisibilityAdmin, VisibilityPublic:
	default:
		event.Visibility = VisibilityInternal
	}
	if event.Data == nil {
		event.Data = map[string]any{}
	}
	meta := metadataFromContext(ctx)
	if event.Actor == nil {
		event.Actor = meta.actor
	}
	if event.TraceID == "" {
		event.TraceID = meta.traceID
	}
	if event.CorrelationID == "" {
		event.CorrelationID = meta.correlationID
	}
	if event.CausationID == "" {
		event.CausationID = meta.causationID
	}
	return nil
}

// NewID 生成 UUID v4 形式的事件/追踪 ID，不引入额外依赖。
func NewID() string {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		sum := sha256.Sum256([]byte(time.Now().Format(time.RFC3339Nano)))
		copy(value[:], sum[:16])
	}
	value[6] = (value[6] & 0x0f) | 0x40
	value[8] = (value[8] & 0x3f) | 0x80
	var out [36]byte
	hex.Encode(out[0:8], value[0:4])
	out[8] = '-'
	hex.Encode(out[9:13], value[4:6])
	out[13] = '-'
	hex.Encode(out[14:18], value[6:8])
	out[18] = '-'
	hex.Encode(out[19:23], value[8:10])
	out[23] = '-'
	hex.Encode(out[24:36], value[10:16])
	return string(out[:])
}
