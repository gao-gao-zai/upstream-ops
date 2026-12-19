package health

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/bejix/upstream-ops/backend/storage"
)

// Independent row-by-row reference for the compact production aggregation.
func aggregateProbeConsumption(
	rows []storage.HealthObservation,
	usageRows []storage.HealthProbeUsageRecord,
	plans []storage.HealthProbePlan,
) ProbeConsumptionOverview {
	planNames := make(map[uint]string, len(plans))
	for _, plan := range plans {
		planNames[plan.ID] = plan.Name
	}
	planStats := make(map[string]*ProbePlanConsumption)
	seen := make(map[string]struct{}, len(rows))
	result := ProbeConsumptionOverview{}
	for _, row := range rows {
		requestID := strings.TrimSpace(row.ProbeRequestID)
		if requestID == "" {
			result.LegacyObservationCount++
			continue
		}
		if _, ok := seen[requestID]; ok {
			continue
		}
		seen[requestID] = struct{}{}

		key := "unassigned"
		name := "未归属计划"
		if row.ProbePlanID != nil {
			key = strconv.FormatUint(uint64(*row.ProbePlanID), 10)
			name = strings.TrimSpace(planNames[*row.ProbePlanID])
			if name == "" {
				name = fmt.Sprintf("已删除计划 #%d", *row.ProbePlanID)
			}
		}
		if planStats[key] == nil {
			planStats[key] = &ProbePlanConsumption{
				ProbePlanID: row.ProbePlanID,
				Name:        name,
			}
		}
		stats := &planStats[key].ProbeConsumption
		for _, target := range []*ProbeConsumption{&result.Total, stats} {
			target.RequestCount++
			if row.Success {
				target.SuccessCount++
			}
			if row.PromptTokens != nil {
				target.PromptTokens += *row.PromptTokens
			}
			if row.CompletionTokens != nil {
				target.CompletionTokens += *row.CompletionTokens
			}
			if row.CacheTokens != nil {
				target.CacheTokens += *row.CacheTokens
			}
			target.TotalTokens = target.PromptTokens + target.CompletionTokens + target.CacheTokens
		}
	}
	for _, row := range usageRows {
		key := "unassigned"
		name := "未归属计划"
		if row.ProbePlanID != nil {
			key = strconv.FormatUint(uint64(*row.ProbePlanID), 10)
			name = strings.TrimSpace(planNames[*row.ProbePlanID])
			if name == "" {
				name = fmt.Sprintf("已删除计划 #%d", *row.ProbePlanID)
			}
		}
		if planStats[key] == nil {
			planStats[key] = &ProbePlanConsumption{
				ProbePlanID: row.ProbePlanID,
				Name:        name,
			}
		}
		for _, target := range []*ProbeConsumption{&result.Total, &planStats[key].ProbeConsumption} {
			target.UsageRecordCount++
			target.ActualCost += row.ActualCost
		}
	}
	result.Plans = make([]ProbePlanConsumption, 0, len(planStats))
	for _, item := range planStats {
		result.Plans = append(result.Plans, *item)
	}
	sort.Slice(result.Plans, func(i, j int) bool {
		if result.Plans[i].Name == result.Plans[j].Name {
			return probePlanConsumptionKey(result.Plans[i]) < probePlanConsumptionKey(result.Plans[j])
		}
		return result.Plans[i].Name < result.Plans[j].Name
	})
	return result
}
