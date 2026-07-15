package externalapi

import (
	"errors"
	"fmt"
	"strings"

	"github.com/bejix/upstream-ops/backend/eventbus"
)

type subscription struct {
	allowedTypes      map[string]struct{}
	typePatterns      []string
	allowAllTypes     bool
	requestSources    map[string]struct{}
	requestSeverities map[string]struct{}
	aggregateType     string
	aggregateIDs      map[string]struct{}
}

// buildSubscription applies only the current connection's requested filters.
// API credentials provide identity/scope; they do not carry event filters.

func buildSubscription(request SubscribeRequest, catalog *Catalog) (*subscription, error) {
	if request.Op != "subscribe" {
		return nil, errors.New("第一条消息必须是 subscribe")
	}
	if len(request.EventTypes) == 0 {
		return nil, errors.New("event_types 至少需要一个规则")
	}
	for _, pattern := range request.EventTypes {
		if err := validatePattern(pattern); err != nil {
			return nil, err
		}
	}

	value := &subscription{
		allowedTypes:      map[string]struct{}{},
		typePatterns:      append([]string(nil), request.EventTypes...),
		allowAllTypes:     catalog.allowAll,
		requestSources:    stringSet(request.Sources),
		requestSeverities: stringSet(request.Severities),
		aggregateIDs:      map[string]struct{}{},
	}
	if !catalog.allowAll {
		for _, eventType := range catalog.Types() {
			if matchesAnyPattern(request.EventTypes, eventType) {
				value.allowedTypes[eventType] = struct{}{}
			}
		}
		if len(value.allowedTypes) == 0 {
			return nil, errors.New("请求的事件类型不在外部 API 可导出范围内")
		}
	} else if len(value.typePatterns) == 0 {
		return nil, errors.New("请求的事件类型不在外部 API 可导出范围内")
	}
	for _, severity := range request.Severities {
		switch severity {
		case "info", "warning", "error", "critical":
		default:
			return nil, fmt.Errorf("无效 severity: %s", severity)
		}
	}
	if request.Aggregate != nil {
		value.aggregateType = strings.TrimSpace(request.Aggregate.Type)
		if value.aggregateType == "" {
			return nil, errors.New("aggregate.type 不能为空")
		}
		value.aggregateIDs = stringSet(request.Aggregate.IDs)
	}
	return value, nil
}

func (s *subscription) matches(event eventbus.Event) bool {
	if s.allowAllTypes {
		if !matchesAnyPattern(s.typePatterns, event.Type) {
			return false
		}
	} else {
		if _, ok := s.allowedTypes[event.Type]; !ok {
			return false
		}
	}
	if !matchesSet(s.requestSources, event.Source) {
		return false
	}
	severity := string(event.Severity)
	if !matchesSet(s.requestSeverities, severity) {
		return false
	}
	if s.aggregateType != "" && event.AggregateType != s.aggregateType {
		return false
	}
	if len(s.aggregateIDs) > 0 {
		if _, ok := s.aggregateIDs[event.AggregateID]; !ok {
			return false
		}
	}
	return true
}

func stringSet(values []string) map[string]struct{} {
	result := make(map[string]struct{}, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			result[value] = struct{}{}
		}
	}
	return result
}

// 空集合表示没有额外限制。
func matchesSet(values map[string]struct{}, target string) bool {
	if len(values) == 0 {
		return true
	}
	_, ok := values[target]
	return ok
}
