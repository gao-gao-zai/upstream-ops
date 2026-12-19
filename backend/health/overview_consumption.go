package health

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
)

// Consumption is scoped by upstream account. It includes retries, fan-out
// and untargeted probes, so it cannot be derived from the verdict window.
// Charges are recorded independently by usage time, even without a probe row.
func loadProbeConsumption(repo *storage.Health, start, end time.Time) (ProbeConsumptionOverview, error) {
	rows, err := repo.ProbeConsumptionObservations(start, end)
	if err != nil {
		return ProbeConsumptionOverview{}, err
	}
	usageRows, err := repo.ProbeUsageAggregates(start, end)
	if err != nil {
		return ProbeConsumptionOverview{}, err
	}
	plans, err := repo.ListProbePlans()
	if err != nil {
		return ProbeConsumptionOverview{}, err
	}
	return aggregateProbeConsumptionAggregates(rows, usageRows, plans), nil
}

func aggregateProbeConsumptionAggregates(
	rows []storage.ProbeConsumptionObservation,
	usageRows []storage.ProbeUsageAggregateRow,
	plans []storage.HealthProbePlan,
) ProbeConsumptionOverview {
	planNames := make(map[uint]string, len(plans))
	for _, plan := range plans {
		planNames[plan.ID] = plan.Name
	}
	planStats := make(map[string]*ProbePlanConsumption)
	planFor := func(id *uint) *ProbeConsumption {
		key := "unassigned"
		if id != nil {
			key = strconv.FormatUint(uint64(*id), 10)
		}
		if planStats[key] == nil {
			name := "未归属计划"
			if id != nil {
				name = strings.TrimSpace(planNames[*id])
				if name == "" {
					name = fmt.Sprintf("已删除计划 #%d", *id)
				}
			}
			planStats[key] = &ProbePlanConsumption{ProbePlanID: id, Name: name}
		}
		return &planStats[key].ProbeConsumption
	}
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
		stats := planFor(row.ProbePlanID)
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
		for _, target := range []*ProbeConsumption{&result.Total, planFor(row.ProbePlanID)} {
			target.UsageRecordCount += row.UsageRecordCount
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

func probePlanConsumptionKey(item ProbePlanConsumption) uint {
	if item.ProbePlanID == nil {
		return 0
	}
	return *item.ProbePlanID
}
