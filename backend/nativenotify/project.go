package nativenotify

import (
	"encoding/json"
	"math"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/storage"
)

// wireEvent is one event as the host receives it. Every field is a projection
// made here: an Ops error, summary, actor, upstream user id or address is
// never copied, whatever the source event carries.
type wireEvent struct {
	ID         string   `json:"id"`
	Sequence   int64    `json:"sequence"`
	Type       string   `json:"type"`
	OccurredAt int64    `json:"occurred_at"`
	Data       wireData `json:"data"`
}

type wireData struct {
	HealthCause         string `json:"health_cause,omitempty"`
	WindowSec           int64  `json:"window_sec,omitempty"`
	RequestCount        int64  `json:"request_count,omitempty"`
	FailureCount        int64  `json:"failure_count,omitempty"`
	TTFTP95MS           int64  `json:"ttft_p95_ms,omitempty"`
	TTFTLimitMS         int64  `json:"ttft_limit_ms,omitempty"`
	TTFTSamples         int64  `json:"ttft_samples,omitempty"`
	SlowSamples         int64  `json:"slow_samples,omitempty"`
	HoldSec             int64  `json:"hold_sec,omitempty"`
	TargetID            int64  `json:"target_id,omitempty"`
	UpstreamChannelID   int64  `json:"upstream_channel_id,omitempty"`
	NewAPIChannelID     int64  `json:"newapi_channel_id,omitempty"`
	DownstreamID        int64  `json:"downstream_id,omitempty"`
	DownstreamGroup     string `json:"downstream_group,omitempty"`
	GroupReason         string `json:"group_reason,omitempty"`
	ProbeOnly           bool   `json:"probe_only,omitempty"`
	RunID               int64  `json:"run_id,omitempty"`
	PlanID              int64  `json:"plan_id,omitempty"`
	ActionID            int64  `json:"action_id,omitempty"`
	Balance             *int64 `json:"balance,omitempty"`
	Threshold           *int64 `json:"threshold,omitempty"`
	FromSequence        int64  `json:"from_sequence,omitempty"`
	ThroughSequence     int64  `json:"through_sequence,omitempty"`
	Skipped             int64  `json:"skipped,omitempty"`
	OldestUnix          int64  `json:"oldest_unix,omitempty"`
	UpstreamChannelName string `json:"upstream_channel_name,omitempty"`
	From                string `json:"from,omitempty"`
	To                  string `json:"to,omitempty"`
	NotificationEvent   string `json:"notification_event,omitempty"`
	Job                 string `json:"job,omitempty"`
	ErrorClass          string `json:"error_class,omitempty"`
	Status              string `json:"status,omitempty"`
	Trigger             string `json:"trigger,omitempty"`
	Reason              string `json:"reason,omitempty"`
}

// Allowed values of the forwarded enum fields; anything else is omitted or,
// where the field decides the meaning, keeps the event from being forwarded.
var (
	healthCauses = map[string]string{
		"首字延迟 P95 达到降级阈值": "ttft",
		"主动探测连续首字延迟过高":    "probe_ttft",
		"可用率达到降级阈值":       "availability",
		"保守可用率达到故障阈值":     "conservative",
		"连续请求失败达到故障阈值":    "failures",
		"连续额度耗尽达到故障阈值":    "quota",
		"连续鉴权失败达到故障阈值":    "auth",
		"等待连续成功探测":        "waiting",
		"故障冷却中":           "cooldown",
		"恢复观察期间再次失败":      "relapse",
		"恢复后指标仍未达到健康阈值":   "insufficient",
		"出现失败样本，等待故障阈值确认": "partial",
		"健康数据已过期":         "stale",
	}
	healthStates  = []string{"healthy", "degraded", "open", "half_open", "unknown", "manual_off"}
	monitorJobs   = []string{"balance", "rates", "subscription"}
	scanJobs      = []string{"balance", "rates"}
	scheduledJobs = []string{"temporary_group_ratios", "health_collect", "health_probe_usage_collect", "strategy", "margin_collect", "margin_settle", "margin_backfill", "margin_reconcile"}
	runStatuses   = []string{"failed", "compensated", "cancelled", "verification_failed"}
	planTriggers  = []string{"event:upstream_rate", "event:channel_health", "event:channel_binding", "event:margin_data", "event:multiple"}
	// margin.sync.* names its jobs without the prefix the wrapping
	// scheduler.job.* uses; both must share one condition.
	marginJobs = map[string]string{"collect": "margin_collect", "settle": "margin_settle", "backfill": "margin_backfill", "reconcile": "margin_reconcile"}
)

var eventID = regexp.MustCompile(`^[A-Za-z0-9-]{1,36}$`)

const (
	maxChannelNameRunes = 64
	maxID               = 1<<31 - 1
	maxAmount           = 1 << 53
)

// ChannelReader looks up Ops upstream channel names; only the name is used.
type ChannelReader interface {
	FindByID(uint) (*storage.Channel, error)
}

// A monitor success can recover both the job and its channel login.
// Keep only keys actually changed, so rejection preserves earlier ACKs.
type filterChange struct {
	recovered []string
	reopened  []string
}

// projector filters Ops events and projects the forwarded ones. It is used by
// one goroutine in sequence order.
type projector struct {
	channels           ChannelReader
	nativeDownstreamID func() uint
	successes          map[string]bool
	undo               filterChange // owned by the current projection
}

func newProjector(channels ChannelReader, nativeDownstreamID func() uint) *projector {
	return &projector{channels: channels, nativeDownstreamID: nativeDownstreamID, successes: make(map[string]bool)}
}

// project returns the host event for an Ops event, or false when it is not
// forwarded.
func (p *projector) project(event eventbus.Event) (wireEvent, bool) {
	p.undo = filterChange{}
	if event.Sequence == 0 || event.Sequence > math.MaxInt64 || !eventID.MatchString(event.ID) {
		return wireEvent{}, false
	}
	data, ok := p.projectData(event)
	if !ok {
		return wireEvent{}, false
	}
	occurred := event.OccurredAt.Unix()
	if event.OccurredAt.IsZero() || occurred <= 0 {
		occurred = time.Now().Unix()
	}
	return wireEvent{ID: event.ID, Sequence: int64(event.Sequence), Type: event.Type, OccurredAt: occurred, Data: data}, true
}

func (p *projector) projectData(event eventbus.Event) (wireData, bool) {
	source := event.Data
	var data wireData
	channel := identifier(source["channel_id"])
	channelKey := strconv.FormatInt(channel, 10)
	withChannel := func() bool {
		if channel <= 0 {
			return false
		}
		data.UpstreamChannelID = channel
		data.UpstreamChannelName = p.channelName(channel)
		return true
	}
	switch event.Type {
	case "health.channel.state_changed", "health.channel.fault_confirmed", "health.channel.probe_missing", "health.channel.probe_resumed":
		data.TargetID = identifier(source["target_id"])
		data.HealthCause = healthCauses[text(source["reason"])]
		data.WindowSec = identifier(source["window_sec"])
		data.RequestCount = identifier(source["request_count"])
		data.FailureCount = identifier(source["failure_count"])
		data.TTFTP95MS = identifier(source["ttft_p95_ms"])
		data.TTFTLimitMS = identifier(source["ttft_limit_ms"])
		data.TTFTSamples = identifier(source["ttft_samples"])
		data.SlowSamples = identifier(source["slow_samples"])
		data.HoldSec = identifier(source["hold_sec"])
		data.From = enum(source["from"], healthStates)
		data.To = enum(source["to"], healthStates)
		if data.TargetID <= 0 || data.To == "" {
			return data, false
		}
		// The aggregate is a NewAPI channel only for the native downstream; a
		// foreign downstream's channel id means nothing to the host.
		if native := p.nativeDownstream(); native > 0 && identifier(source["downstream_id"]) == native {
			if value, err := strconv.ParseInt(event.AggregateID, 10, 64); err == nil && value > 0 && value <= maxID {
				data.NewAPIChannelID = value
			}
		}
		if upstream := identifier(source["upstream_channel_id"]); upstream > 0 {
			data.UpstreamChannelID = upstream
			data.UpstreamChannelName = p.channelName(upstream)
		}
		return data, true
	case "monitor.balance.threshold_crossed", "monitor.balance.recovered":
		data.Balance = amount(source["balance"])
		data.Threshold = amount(source["threshold"])
		return data, withChannel()
	case "channel.login.failed":
		data.ErrorClass = errorClass(source)
		if !withChannel() {
			return data, false
		}
		p.failed("login:" + channelKey)
		return data, true
	case "channel.login.succeeded", "channel.session.refreshed":
		return data, withChannel() && p.succeeded("login:"+channelKey)
	case "monitor.channel.failed":
		data.NotificationEvent = enum(source["notification_event"], []string{string(storage.EventLoginFailed), string(storage.EventMonitorFailed)})
		data.Job = enum(source["job"], monitorJobs)
		data.ErrorClass = errorClass(source)
		if data.NotificationEvent == "" || !withChannel() {
			return data, false
		}
		// The host opens exactly one condition based on notification_event.
		if data.NotificationEvent == string(storage.EventLoginFailed) {
			p.failed("login:" + channelKey)
		} else if data.Job != "" {
			p.failed("monitor:" + channelKey + ":" + data.Job)
		}
		return data, true
	case "monitor.channel.succeeded":
		data.Job = enum(source["job"], monitorJobs)
		return data, data.Job != "" && withChannel() && p.succeeded("login:"+channelKey, "monitor:"+channelKey+":"+data.Job)
	case "monitor.scan.failed":
		data.Job = enum(source["job"], scanJobs)
		data.ErrorClass = errorClass(source)
		if data.Job == "" {
			return data, false
		}
		p.failed("monitor_scan:" + data.Job)
		return data, true
	case "monitor.scan.completed":
		data.Job = enum(source["job"], scanJobs)
		return data, data.Job != "" && p.succeeded("monitor_scan:"+data.Job)
	case "downstream.connection.failed", "downstream.connection.succeeded":
		data.DownstreamID = identifier(source["downstream_id"])
		if event.Type == "downstream.connection.failed" {
			data.ErrorClass = errorClass(source)
		}
		return data, data.DownstreamID > 0
	case "strategy.execution.failed", "strategy.action.failed", "strategy.execution.completed":
		data.RunID = identifier(source["run_id"])
		data.PlanID = identifier(source["plan_id"])
		status := text(source["status"])
		switch event.Type {
		case "strategy.execution.completed":
			// Only a run that did not apply is a failure.
			if status == "" || status == "applied" {
				return data, false
			}
		case "strategy.action.failed":
			data.ActionID = identifier(source["action_id"])
			status = ""
		}
		if status != "" {
			data.Status = "other"
			if slices.Contains(runStatuses, status) {
				data.Status = status
			}
		}
		if event.Type != "strategy.execution.completed" {
			data.ErrorClass = errorClass(source)
		}
		return data, data.RunID > 0
	case "strategy.evaluation.failed":
		data.Trigger = "other"
		if trigger := text(source["trigger"]); slices.Contains(planTriggers, trigger) {
			data.Trigger = trigger
		}
		data.ErrorClass = errorClass(source)
		return data, true
	case "scheduler.job.failed", "margin.sync.failed", "scheduler.job.completed", "margin.sync.completed":
		job := text(source["job"])
		if strings.HasPrefix(event.Type, "margin.") {
			job = marginJobs[job]
		}
		if !slices.Contains(scheduledJobs, job) {
			return data, false
		}
		data.Job = job
		if strings.HasSuffix(event.Type, ".completed") {
			return data, p.succeeded("job:" + job)
		}
		data.ErrorClass = errorClass(source)
		p.failed("job:" + job)
		return data, true
	}
	return data, false
}

// forget resets the success filter after events it saw were dropped without
// reaching the host, so the next success of every key is forwarded again; the
// host ignores a recovery of a condition that is not open.
func (p *projector) forget() {
	clear(p.successes)
	p.undo = filterChange{}
}

// failed records a forwarded failure for the success filter.
func (p *projector) failed(key string) {
	if p.successes[key] {
		p.undo.reopened = append(p.undo.reopened, key)
		delete(p.successes, key)
	}
}

// succeeded reports whether a success is forwarded: after a forwarded failure,
// or for the first success since the forwarder started, which clears a
// condition an earlier process opened. Every other completion stays local.
func (p *projector) succeeded(keys ...string) bool {
	for _, key := range keys {
		if !p.successes[key] {
			p.undo.recovered = append(p.undo.recovered, key)
			p.successes[key] = true
		}
	}
	return len(p.undo.recovered) > 0
}

func (p *projector) nativeDownstream() int64 {
	if p.nativeDownstreamID == nil {
		return 0
	}
	value := p.nativeDownstreamID()
	if value > maxID {
		return 0
	}
	return int64(value)
}

func (p *projector) channelName(id int64) string {
	if p.channels == nil {
		return ""
	}
	channel, err := p.channels.FindByID(uint(id))
	if err != nil || channel == nil {
		return ""
	}
	name := strings.TrimSpace(channel.Name)
	if !utf8.ValidString(name) {
		return ""
	}
	if utf8.RuneCountInString(name) > maxChannelNameRunes {
		name = strings.TrimSpace(string([]rune(name)[:maxChannelNameRunes]))
	}
	return name
}

func errorClass(source map[string]any) string {
	return ClassifyError(text(source["error"]))
}

// Live events carry Go values (uint, int64, named string types), replayed ones
// carry decoded JSON (float64, string); both must project the same.

// integer returns an integral number of any numeric kind.
func integer(value any) (int64, bool) {
	switch number := value.(type) {
	case json.Number:
		if parsed, err := number.Int64(); err == nil {
			return parsed, true
		}
		parsed, err := number.Float64()
		if err != nil {
			return 0, false
		}
		value = parsed
	}
	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return reflected.Int(), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		if reflected.Uint() > math.MaxInt64 {
			return 0, false
		}
		return int64(reflected.Uint()), true
	case reflect.Float32, reflect.Float64:
		float := reflected.Float()
		if float != math.Trunc(float) || math.Abs(float) > maxAmount {
			return 0, false
		}
		return int64(float), true
	}
	return 0, false
}

// identifier returns an id in 1..2^31-1, or 0.
func identifier(value any) int64 {
	id, ok := integer(value)
	if !ok || id <= 0 || id > maxID {
		return 0
	}
	return id
}

// amount rounds a balance or threshold; nil when missing or out of range.
func amount(value any) *int64 {
	var float float64
	switch number := value.(type) {
	case json.Number:
		parsed, err := number.Float64()
		if err != nil {
			return nil
		}
		float = parsed
	default:
		reflected := reflect.ValueOf(value)
		switch reflected.Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			float = float64(reflected.Int())
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
			float = float64(reflected.Uint())
		case reflect.Float32, reflect.Float64:
			float = reflected.Float()
		default:
			return nil
		}
	}
	rounded := math.Round(float)
	if math.IsNaN(rounded) || math.Abs(rounded) > maxAmount {
		return nil
	}
	result := int64(rounded)
	return &result
}

// text returns the value of any string kind (storage.HealthState and friends
// included); other kinds are not text.
func text(value any) string {
	if value == nil {
		return ""
	}
	reflected := reflect.ValueOf(value)
	if reflected.Kind() != reflect.String {
		return ""
	}
	return reflected.String()
}

func enum(value any, allowed []string) string {
	if candidate := text(value); slices.Contains(allowed, candidate) {
		return candidate
	}
	return ""
}
