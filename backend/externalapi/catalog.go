package externalapi

import (
	"fmt"
	"sort"
	"strings"

	"github.com/bejix/upstream-ops/backend/eventbus"
)

type Definition struct {
	Type            string
	AllowedDataKeys []string
}

type Catalog struct {
	definitions map[string]Definition
	allowAll    bool
}

func DefaultCatalog() *Catalog {
	definitions := []Definition{
		{Type: "system.started", AllowedDataKeys: []string{"port", "mode"}},
		{Type: "system.shutdown"},
		{Type: "channel.created", AllowedDataKeys: []string{"channel_id", "name", "type", "site_url"}},
		{Type: "channel.updated", AllowedDataKeys: []string{"channel_id", "name", "type"}},
		{Type: "channel.recharge_multiplier_changed", AllowedDataKeys: []string{"channel_id", "recharge_multiplier", "mode"}},
		{Type: "channel.deleted", AllowedDataKeys: []string{"channel_id"}},
		{Type: "channel.login_info.cleared", AllowedDataKeys: []string{"channel_id", "credential_mode"}},
		{Type: "channel.session.refreshed", AllowedDataKeys: []string{"channel_id", "user_id"}},
		{Type: "channel.login.failed", AllowedDataKeys: []string{"channel_id", "error"}},
		{Type: "channel.login.succeeded", AllowedDataKeys: []string{"channel_id", "user_id"}},
		{Type: "channel.redeem.succeeded", AllowedDataKeys: []string{"channel_id"}},
		{Type: "channel.recharge.requested", AllowedDataKeys: []string{"channel_id"}},
		{Type: "channel.subscription.requested", AllowedDataKeys: []string{"channel_id"}},
		{Type: "channel.api_key.created", AllowedDataKeys: []string{"channel_id", "key_id", "name", "status", "group_id", "group_name"}},
		{Type: "channel.api_key.updated", AllowedDataKeys: []string{"channel_id", "key_id", "name", "status", "group_id", "group_name"}},
		{Type: "channel.api_key.deleted", AllowedDataKeys: []string{"channel_id", "key_id"}},
		{Type: "channel.api_key.revealed", AllowedDataKeys: []string{"channel_id", "key_id"}},
		{Type: "security.login.failed", AllowedDataKeys: []string{"username"}},
		{Type: "security.login.succeeded", AllowedDataKeys: []string{"username"}},
		{Type: "monitor.balance.threshold_crossed", AllowedDataKeys: []string{"channel_id", "balance", "threshold", "previous_balance"}},
		{Type: "monitor.balance.changed", AllowedDataKeys: []string{"channel_id", "channel_name", "balance", "sampled_at", "previous_balance"}},
		{Type: "monitor.balance.sampled", AllowedDataKeys: []string{"channel_id", "channel_name", "balance", "sampled_at", "previous_balance"}},
		{Type: "monitor.balance.recovered", AllowedDataKeys: []string{"channel_id", "balance", "threshold", "previous_balance"}},
		{Type: "monitor.rate.changed", AllowedDataKeys: []string{"channel_id", "changes"}},
		{Type: "monitor.rate.structure_changed", AllowedDataKeys: []string{"channel_id", "added", "removed"}},
		{Type: "monitor.announcement.detected", AllowedDataKeys: []string{"channel_id", "announcement_id", "source_key", "title", "type", "link"}},
		{Type: "monitor.channel.failed", AllowedDataKeys: []string{"channel_id", "notification_event", "job", "error"}},
		{Type: "monitor.channel.succeeded", AllowedDataKeys: []string{"channel_id", "job"}},
		{Type: "monitor.scan.failed", AllowedDataKeys: []string{"job", "error"}},
		{Type: "monitor.scan.completed", AllowedDataKeys: []string{"job", "channels", "failed", "duration_ms"}},
		{Type: "downstream.config.updated", AllowedDataKeys: []string{"downstream_id", "name", "site_url", "enabled"}},
		{Type: "downstream.connection.succeeded", AllowedDataKeys: []string{"downstream_id", "version", "role"}},
		{Type: "downstream.connection.failed", AllowedDataKeys: []string{"downstream_id", "error"}},
		{Type: "downstream.control.updated", AllowedDataKeys: []string{"downstream_channel_id", "priority", "weight"}},
		{Type: "downstream.group_ratio.updated", AllowedDataKeys: []string{"group", "ratio", "previous_ratio"}},
		{Type: "downstream.channel.bound", AllowedDataKeys: []string{"downstream_channel_id", "downstream_channel_name", "upstream_channel_id", "upstream_channel_name", "upstream_key_id"}},
		{Type: "downstream.channel.unbound", AllowedDataKeys: []string{"downstream_id", "downstream_channel_id"}},
		{Type: "downstream.binding.ratio_override_changed", AllowedDataKeys: []string{"downstream_id", "downstream_channel_id", "upstream_channel_id", "ratio", "mode"}},
		{Type: "margin.sync.started", AllowedDataKeys: []string{"job"}},
		{Type: "strategy.plan.generated", AllowedDataKeys: []string{"plan_id", "trigger", "status", "action_count", "valid_until"}},
		{Type: "strategy.policy.updated", AllowedDataKeys: []string{"version", "enabled", "mode", "enforce_model_coverage", "ignore_channel_models", "model_exclusions", "event_triggers", "event_debounce_seconds"}},
		{Type: "strategy.evaluation.triggered", AllowedDataKeys: []string{"trigger", "event_triggers", "cause_types"}},
		{Type: "strategy.evaluation.completed", AllowedDataKeys: []string{"trigger", "cause_types", "plan_id", "status"}},
		{Type: "strategy.evaluation.failed", AllowedDataKeys: []string{"trigger", "cause_types", "error"}},
		{Type: "strategy.action.confirmed", AllowedDataKeys: []string{"plan_id", "action_id", "actor", "reason", "blocked_reason"}},
		{Type: "strategy.plan.approved", AllowedDataKeys: []string{"plan_id", "actor"}},
		{Type: "strategy.plan.rejected", AllowedDataKeys: []string{"plan_id", "reason"}},
		{Type: "strategy.execution.started", AllowedDataKeys: []string{"run_id", "plan_id", "action_count"}},
		{Type: "strategy.action.started", AllowedDataKeys: []string{"run_id", "plan_id", "action_id", "action_type", "sequence"}},
		{Type: "strategy.execution.completed", AllowedDataKeys: []string{"run_id", "plan_id", "action_count", "status"}},
		{Type: "strategy.execution.failed", AllowedDataKeys: []string{"run_id", "plan_id", "error", "status"}},
		{Type: "strategy.action.succeeded", AllowedDataKeys: []string{"run_id", "plan_id", "action_id", "action_type", "sequence"}},
		{Type: "strategy.action.failed", AllowedDataKeys: []string{"run_id", "plan_id", "action_id", "error"}},
		{Type: "scheduler.job.completed", AllowedDataKeys: []string{"job", "duration_ms"}},
		{Type: "scheduler.job.failed", AllowedDataKeys: []string{"job", "error"}},
		{Type: "margin.sync.completed", AllowedDataKeys: []string{"job", "duration_ms"}},
		{Type: "margin.sync.failed", AllowedDataKeys: []string{"job", "error", "duration_ms"}},
		{Type: "external_api.authentication.failed"},
		{Type: "external_api.action.requested", AllowedDataKeys: []string{"client_id", "method", "path", "route", "scope", "request_id"}},
		{Type: "external_api.client.created", AllowedDataKeys: []string{"client_id", "name", "key_id"}},
		{Type: "external_api.client.revoked", AllowedDataKeys: []string{"client_id", "name", "key_id"}},
		{Type: "external_api.client.rotated", AllowedDataKeys: []string{"client_id", "name", "key_id"}},
		{Type: "external_api.client.connected", AllowedDataKeys: []string{"client_id", "connection_id"}},
		{Type: "external_api.client.disconnected", AllowedDataKeys: []string{"client_id", "connection_id"}},
		{Type: "external_api.client.subscribed", AllowedDataKeys: []string{"client_id", "connection_id", "subscription_id", "event_types", "after_sequence", "high_watermark"}},
		{Type: "external_api.replay_limit_exceeded", AllowedDataKeys: []string{"client_id", "after_sequence", "high_watermark"}},
		{Type: "external_api.slow_consumer", AllowedDataKeys: []string{"client_id", "connection_id"}},
	}
	values := make(map[string]Definition, len(definitions))
	for _, definition := range definitions {
		values[definition.Type] = definition
	}
	// 外部 API 不再按事件类型维护白名单。Definitions 仅用于向管理端展示当前
	// 已知事件，allowAll 使新事件类型无需修改 API 代码即可被订阅。
	return &Catalog{definitions: values, allowAll: true}
}

func (c *Catalog) Types() []string {
	items := make([]string, 0, len(c.definitions))
	for eventType := range c.definitions {
		items = append(items, eventType)
	}
	if c.allowAll {
		items = append(items, "*")
	}
	sort.Strings(items)
	return items
}

func (c *Catalog) Has(eventType string) bool {
	if c.allowAll {
		return strings.TrimSpace(eventType) != ""
	}
	_, ok := c.definitions[eventType]
	return ok
}

func (c *Catalog) Project(event eventbus.Event) (ExternalEvent, bool) {
	definition, ok := c.definitions[event.Type]
	if !ok && !c.allowAll {
		return ExternalEvent{}, false
	}
	// 事件类型开放订阅，但事件数据仍使用字段投影，避免把业务内部字段或
	// 未来新增的未审计字段直接暴露给外部程序。
	data := make(map[string]any, len(definition.AllowedDataKeys))
	for _, key := range definition.AllowedDataKeys {
		if value, exists := event.Data[key]; exists {
			data[key] = value
		}
	}
	return ExternalEvent{
		ID:            event.ID,
		Type:          event.Type,
		Version:       event.Version,
		Source:        event.Source,
		AggregateType: event.AggregateType,
		AggregateID:   event.AggregateID,
		OccurredAt:    event.OccurredAt,
		Severity:      event.Severity,
		Summary:       event.Summary,
		Data:          data,
	}, true
}

func validatePattern(pattern string) error {
	pattern = strings.TrimSpace(pattern)
	if pattern == "" {
		return fmt.Errorf("事件类型规则不能为空")
	}
	if pattern == "*" {
		return nil
	}
	if strings.ContainsAny(pattern, "?[]\\") {
		return fmt.Errorf("事件类型规则 %q 仅支持精确类型或末尾 *", pattern)
	}
	if strings.Count(pattern, "*") > 1 || (strings.Contains(pattern, "*") && !strings.HasSuffix(pattern, "*")) {
		return fmt.Errorf("事件类型规则 %q 仅支持末尾 *", pattern)
	}
	return nil
}

func matchPattern(pattern, value string) bool {
	pattern = strings.TrimSpace(pattern)
	if pattern == "*" {
		return true
	}
	if strings.HasSuffix(pattern, "*") {
		return strings.HasPrefix(value, strings.TrimSuffix(pattern, "*"))
	}
	return value == pattern
}

func matchesAnyPattern(patterns []string, value string) bool {
	for _, pattern := range patterns {
		if matchPattern(pattern, value) {
			return true
		}
	}
	return false
}
