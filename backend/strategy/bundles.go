package strategy

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/bejix/upstream-ops/backend/storage"
)

type unionFind struct {
	parent []int
}

type executionSelection struct {
	actions       []storage.RecommendationAction
	confirmations []storage.RecommendationAction
}

func newUnionFind(size int) *unionFind {
	parent := make([]int, size)
	for index := range parent {
		parent[index] = index
	}
	return &unionFind{parent: parent}
}

func (u *unionFind) find(value int) int {
	if u.parent[value] != value {
		u.parent[value] = u.find(u.parent[value])
	}
	return u.parent[value]
}

func (u *unionFind) union(left, right int) {
	leftRoot, rightRoot := u.find(left), u.find(right)
	if leftRoot != rightRoot {
		u.parent[rightRoot] = leftRoot
	}
}

func assignPendingExecutionGroups(actions []pendingAction) []pendingAction {
	if len(actions) == 0 {
		return actions
	}
	resources := make([][]string, len(actions))
	for index := range actions {
		resources[index] = pendingActionResources(actions[index], index)
	}
	components := resourceComponents(resources)
	for _, indexes := range components {
		bundleResources := componentResources(resources, indexes)
		executionGroup := bundleID(bundleResources)
		blockReasons := []string{}
		manualOverrideAllowed := true
		for _, index := range indexes {
			action := actions[index]
			if action.actionType != "notify_only" && action.blockedReason == "" {
				continue
			}
			reason := strings.TrimSpace(action.blockedReason)
			if reason == "" {
				reason = strings.TrimSpace(action.reason)
			}
			if reason != "" && !containsString(blockReasons, reason) {
				blockReasons = append(blockReasons, reason)
			}
			if action.actionType == "notify_only" || !action.manualOverrideAllowed {
				manualOverrideAllowed = false
			}
		}
		for _, index := range indexes {
			actions[index].executionGroup = executionGroup
			if actions[index].impact == nil {
				actions[index].impact = map[string]any{}
			}
			actions[index].impact["execution_group"] = executionGroup
			actions[index].impact["affected_groups"] = append([]string(nil), actions[index].affectedGroups...)
			if len(actions[index].affectedChannels) > 0 {
				actions[index].impact["affected_channels"] = append([]int64(nil), actions[index].affectedChannels...)
			}
			if len(blockReasons) == 0 || actions[index].actionType == "notify_only" {
				continue
			}
			if actions[index].blockedReason == "" {
				actions[index].blockedReason = "关联动作被阻断：" + strings.Join(blockReasons, "；")
			}
			actions[index].autoEligible = false
			actions[index].manualOverrideAllowed = manualOverrideAllowed
		}
	}
	return actions
}

func normalizeRecommendationActions(actions []storage.RecommendationAction) []storage.RecommendationAction {
	if len(actions) == 0 {
		return actions
	}
	normalized := append([]storage.RecommendationAction(nil), actions...)
	resources := make([][]string, len(normalized))
	for index := range normalized {
		resources[index] = recommendationActionResources(normalized[index], index)
	}
	for _, indexes := range resourceComponents(resources) {
		executionGroup := existingOrDerivedExecutionGroup(normalized, resources, indexes)
		blockReasons := []string{}
		manualOverrideAllowed := true
		for _, index := range indexes {
			action := normalized[index]
			if action.ActionType != "notify_only" && (action.BlockedReason == "" || action.ConfirmedAt != nil) {
				continue
			}
			reason := strings.TrimSpace(action.BlockedReason)
			if reason == "" {
				reason = strings.TrimSpace(action.ReasonCode)
			}
			if reason != "" && !containsString(blockReasons, reason) {
				blockReasons = append(blockReasons, reason)
			}
			if action.ActionType == "notify_only" || !action.ManualOverrideAllowed {
				manualOverrideAllowed = false
			}
		}
		for _, index := range indexes {
			normalized[index].ExecutionGroup = executionGroup
			if len(blockReasons) == 0 || normalized[index].ActionType == "notify_only" || normalized[index].Status == "applied" {
				continue
			}
			if normalized[index].BlockedReason == "" {
				normalized[index].BlockedReason = "关联动作被阻断：" + strings.Join(blockReasons, "；")
			}
			normalized[index].AutoEligible = false
			normalized[index].ManualOverrideAllowed = manualOverrideAllowed
		}
	}
	return normalized
}

func recommendationActionBundles(actions []storage.RecommendationAction) [][]storage.RecommendationAction {
	byGroup := map[string][]storage.RecommendationAction{}
	order := []string{}
	for _, action := range actions {
		if _, exists := byGroup[action.ExecutionGroup]; !exists {
			order = append(order, action.ExecutionGroup)
		}
		byGroup[action.ExecutionGroup] = append(byGroup[action.ExecutionGroup], action)
	}
	out := make([][]storage.RecommendationAction, 0, len(order))
	for _, group := range order {
		bundle := byGroup[group]
		sort.SliceStable(bundle, func(i, j int) bool { return bundle[i].Sequence < bundle[j].Sequence })
		out = append(out, bundle)
	}
	return out
}

func existingOrDerivedExecutionGroup(actions []storage.RecommendationAction, resources [][]string, indexes []int) string {
	existing := []string{}
	for _, index := range indexes {
		if value := strings.TrimSpace(actions[index].ExecutionGroup); value != "" && !containsString(existing, value) {
			existing = append(existing, value)
		}
	}
	sort.Strings(existing)
	if len(existing) == 1 {
		return existing[0]
	}
	if len(existing) > 1 {
		return bundleID(append(componentResources(resources, indexes), existing...))
	}
	return bundleID(componentResources(resources, indexes))
}

func selectExecutionActions(actions []storage.RecommendationAction, actionID uint, confirmBlocked, automatic bool) (executionSelection, error) {
	normalized := normalizeRecommendationActions(actions)
	var target *storage.RecommendationAction
	if actionID != 0 {
		for index := range normalized {
			if normalized[index].ID == actionID {
				target = &normalized[index]
				break
			}
		}
		if target == nil {
			return executionSelection{}, fmt.Errorf("动作不存在")
		}
		if target.ActionType == "notify_only" {
			return executionSelection{}, fmt.Errorf("仅告警动作不能执行")
		}
		if target.Status == "applied" {
			return executionSelection{}, fmt.Errorf("该动作已经执行")
		}
		if confirmBlocked && target.BlockedReason == "" {
			return executionSelection{}, fmt.Errorf("该动作没有阻断，无需人工确认")
		}
	}

	selection := executionSelection{}
	for _, bundle := range recommendationActionBundles(normalized) {
		if target != nil && bundle[0].ExecutionGroup != target.ExecutionGroup {
			continue
		}
		pending := []storage.RecommendationAction{}
		blocked := []storage.RecommendationAction{}
		hasNotice := false
		allAutoEligible := true
		for _, action := range bundle {
			if action.ActionType == "notify_only" {
				hasNotice = true
				continue
			}
			if action.Status == "applied" {
				continue
			}
			pending = append(pending, action)
			if action.BlockedReason != "" && action.ConfirmedAt == nil {
				blocked = append(blocked, action)
			}
			if !action.AutoEligible {
				allAutoEligible = false
			}
		}
		if len(pending) == 0 {
			continue
		}
		switch {
		case automatic:
			if hasNotice || len(blocked) > 0 || !allAutoEligible {
				continue
			}
		case confirmBlocked:
			if hasNotice {
				return executionSelection{}, fmt.Errorf("策略组包含不可执行的告警动作")
			}
			if len(blocked) == 0 {
				return executionSelection{}, fmt.Errorf("该策略组没有待确认的阻断动作")
			}
			for _, action := range blocked {
				if !action.ManualOverrideAllowed {
					return executionSelection{}, fmt.Errorf("策略组动作 %d 触发不可覆盖的策略门禁：%s", action.ID, action.BlockedReason)
				}
			}
			selection.confirmations = append(selection.confirmations, blocked...)
		default:
			if hasNotice || len(blocked) > 0 {
				if target != nil {
					reason := "关联动作被策略门禁阻断"
					if len(blocked) > 0 && blocked[0].BlockedReason != "" {
						reason = blocked[0].BlockedReason
					}
					return executionSelection{}, fmt.Errorf("该动作所属原子策略组不能拆分执行：%s", reason)
				}
				continue
			}
		}
		selection.actions = append(selection.actions, pending...)
	}
	if len(selection.actions) == 0 {
		if automatic {
			return executionSelection{}, fmt.Errorf("计划没有可自动执行的完整策略组")
		}
		if actionID != 0 {
			return executionSelection{}, fmt.Errorf("该动作所属策略组不可执行")
		}
		return executionSelection{}, fmt.Errorf("计划没有可执行的完整策略组")
	}
	sort.SliceStable(selection.actions, func(i, j int) bool {
		return selection.actions[i].Sequence < selection.actions[j].Sequence
	})
	return selection, nil
}

func hasAutomaticExecution(actions []storage.RecommendationAction) bool {
	selection, err := selectExecutionActions(actions, 0, false, true)
	return err == nil && len(selection.actions) > 0
}

func recommendationActionGroups(action storage.RecommendationAction) []string {
	groups := []string{}
	impact := decodeMap(action.ImpactJSON)
	for _, key := range []string{"affected_groups", "groups"} {
		rawGroups, ok := impact[key].([]any)
		if !ok {
			continue
		}
		for _, raw := range rawGroups {
			if group := strings.TrimSpace(fmt.Sprint(raw)); group != "" {
				groups = append(groups, group)
			}
		}
		if len(groups) > 0 {
			break
		}
	}
	if len(groups) == 0 && (action.ActionType == "set_group_ratio" || action.ScopeType == "group") {
		if group := strings.TrimSpace(action.ScopeID); group != "" {
			groups = append(groups, group)
		}
	}
	return uniqueSortedStrings(groups)
}

func resourceComponents(resources [][]string) [][]int {
	sets := newUnionFind(len(resources))
	owners := map[string]int{}
	for index, values := range resources {
		for _, resource := range values {
			if previous, exists := owners[resource]; exists {
				sets.union(previous, index)
			} else {
				owners[resource] = index
			}
		}
	}
	byRoot := map[int][]int{}
	order := []int{}
	for index := range resources {
		root := sets.find(index)
		if _, exists := byRoot[root]; !exists {
			order = append(order, root)
		}
		byRoot[root] = append(byRoot[root], index)
	}
	out := make([][]int, 0, len(order))
	for _, root := range order {
		out = append(out, byRoot[root])
	}
	return out
}

func componentResources(resources [][]string, indexes []int) []string {
	unique := map[string]struct{}{}
	for _, index := range indexes {
		for _, resource := range resources[index] {
			unique[resource] = struct{}{}
		}
	}
	out := make([]string, 0, len(unique))
	for resource := range unique {
		out = append(out, resource)
	}
	sort.Strings(out)
	return out
}

func pendingActionResources(action pendingAction, index int) []string {
	resources := []string{}
	for _, group := range action.affectedGroups {
		if value := strings.TrimSpace(group); value != "" {
			resources = append(resources, "group:"+value)
		}
	}
	for _, channelID := range action.affectedChannels {
		if channelID > 0 {
			resources = append(resources, "channel:"+strconv.FormatInt(channelID, 10))
		}
	}
	if len(resources) == 0 {
		resources = append(resources, fmt.Sprintf("action:%d", index))
	}
	return uniqueSortedStrings(resources)
}

func recommendationActionResources(action storage.RecommendationAction, index int) []string {
	resources := []string{}
	if action.ExecutionGroup != "" {
		resources = append(resources, "execution-group:"+action.ExecutionGroup)
	}
	impact := decodeMap(action.ImpactJSON)
	if groups, ok := impact["affected_groups"].([]any); ok {
		for _, raw := range groups {
			if group := strings.TrimSpace(fmt.Sprint(raw)); group != "" {
				resources = append(resources, "group:"+group)
			}
		}
	} else if groups, ok := impact["groups"].([]any); ok {
		for _, raw := range groups {
			if group := strings.TrimSpace(fmt.Sprint(raw)); group != "" {
				resources = append(resources, "group:"+group)
			}
		}
	}
	switch action.ActionType {
	case "set_group_ratio":
		if group := strings.TrimSpace(action.ScopeID); group != "" {
			resources = append(resources, "group:"+group)
		}
	case "set_group_routing":
		values := decodeMap(action.AfterJSON)
		if channels, ok := values["channels"].([]any); ok {
			for _, raw := range channels {
				channel, ok := raw.(map[string]any)
				if !ok {
					continue
				}
				if id, valid := numberInt(channel["id"]); valid && id > 0 {
					resources = append(resources, "channel:"+strconv.Itoa(id))
				}
			}
		}
	case "set_priority", "set_weight":
		if id := strings.TrimSpace(action.ScopeID); id != "" {
			resources = append(resources, "channel:"+id)
		}
	case "notify_only":
		if action.ScopeType == "group" {
			resources = append(resources, "group:"+strings.TrimSpace(action.ScopeID))
		} else if action.ScopeType == "channel" {
			resources = append(resources, "channel:"+strings.TrimSpace(action.ScopeID))
		}
	}
	if len(resources) == 0 {
		resources = append(resources, fmt.Sprintf("action:%d", index))
	}
	return uniqueSortedStrings(resources)
}

func bundleID(resources []string) string {
	value := digest(resources)
	if len(value) > 16 {
		value = value[:16]
	}
	return "bundle-" + value
}

func uniqueSortedStrings(values []string) []string {
	unique := map[string]struct{}{}
	for _, value := range values {
		if value != "" {
			unique[value] = struct{}{}
		}
	}
	out := make([]string, 0, len(unique))
	for value := range unique {
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}
