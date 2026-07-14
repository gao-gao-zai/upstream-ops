package storage

import (
	"errors"
	"sort"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type Margins struct{ db *gorm.DB }

func NewMargins(db *gorm.DB) *Margins { return &Margins{db: db} }

func (r *Margins) ReplaceActiveBindingSnapshots(downstreamID uint, bindings []DownstreamKeyBinding, at time.Time) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		var active []MarginBindingSnapshot
		if err := tx.Where("downstream_id = ? AND effective_to IS NULL", downstreamID).
			Order("downstream_channel_id ASC").Find(&active).Error; err != nil {
			return err
		}
		sorted := append([]DownstreamKeyBinding(nil), bindings...)
		sort.Slice(sorted, func(i, j int) bool { return sorted[i].DownstreamChannelID < sorted[j].DownstreamChannelID })
		if bindingSnapshotsEqual(active, sorted) {
			return nil
		}
		if err := tx.Model(&MarginBindingSnapshot{}).
			Where("downstream_id = ? AND effective_to IS NULL", downstreamID).
			Update("effective_to", at).Error; err != nil {
			return err
		}
		for _, binding := range bindings {
			item := MarginBindingSnapshot{
				DownstreamID: downstreamID, DownstreamChannelID: binding.DownstreamChannelID,
				DownstreamChannelName: binding.DownstreamChannelName,
				UpstreamChannelID:     binding.UpstreamChannelID, UpstreamChannelName: binding.UpstreamChannelName,
				UpstreamKeyID: binding.UpstreamKeyID, UpstreamKeyName: binding.UpstreamKeyName,
				UpstreamGroupID: binding.UpstreamGroupID, UpstreamGroup: binding.UpstreamKeyGroup, EffectiveFrom: at,
			}
			if err := tx.Create(&item).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

func bindingSnapshotsEqual(active []MarginBindingSnapshot, bindings []DownstreamKeyBinding) bool {
	if len(active) != len(bindings) {
		return false
	}
	for i := range active {
		left, right := active[i], bindings[i]
		if left.DownstreamChannelID != right.DownstreamChannelID || left.DownstreamChannelName != right.DownstreamChannelName ||
			left.UpstreamChannelID != right.UpstreamChannelID || left.UpstreamKeyID != right.UpstreamKeyID ||
			left.UpstreamKeyName != right.UpstreamKeyName || !equalInt64Ptr(left.UpstreamGroupID, right.UpstreamGroupID) ||
			left.UpstreamGroup != right.UpstreamKeyGroup {
			return false
		}
	}
	return true
}

func equalInt64Ptr(left, right *int64) bool {
	return left == nil && right == nil || left != nil && right != nil && *left == *right
}

func (r *Margins) SavePriceSnapshot(snapshot *MarginPriceSnapshot) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		var current MarginPriceSnapshot
		err := tx.Where("source_type = ? AND source_id = ? AND effective_to IS NULL", snapshot.SourceType, snapshot.SourceID).
			Order("effective_from DESC").First(&current).Error
		if err == nil && current.QuotaPerUnit == snapshot.QuotaPerUnit && current.GroupRatiosJSON == snapshot.GroupRatiosJSON &&
			current.RechargeMode == snapshot.RechargeMode && equalFloatPtr(current.RechargeMultiplier, snapshot.RechargeMultiplier) {
			return nil
		}
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if err == nil {
			if err := tx.Model(&current).Update("effective_to", snapshot.EffectiveFrom).Error; err != nil {
				return err
			}
		}
		return tx.Create(snapshot).Error
	})
}

func equalFloatPtr(a, b *float64) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func (r *Margins) ActivePriceSnapshot(sourceType string, sourceID uint) (*MarginPriceSnapshot, error) {
	var item MarginPriceSnapshot
	err := r.db.Where("source_type = ? AND source_id = ? AND effective_to IS NULL", sourceType, sourceID).
		Order("effective_from DESC").First(&item).Error
	return &item, err
}

func (r *Margins) AppendKeyUsage(snapshot *MarginKeyUsageSnapshot) error {
	return r.db.Clauses(clause.OnConflict{DoNothing: true}).Create(snapshot).Error
}

func (r *Margins) KeyUsageAround(upstreamChannelID uint, upstreamKeyID int64, start, end time.Time) (*MarginKeyUsageSnapshot, *MarginKeyUsageSnapshot, error) {
	var before, after MarginKeyUsageSnapshot
	errBefore := r.db.Where("upstream_channel_id = ? AND upstream_key_id = ? AND sampled_at <= ?", upstreamChannelID, upstreamKeyID, start).
		Order("sampled_at DESC").First(&before).Error
	errAfter := r.db.Where("upstream_channel_id = ? AND upstream_key_id = ? AND sampled_at >= ?", upstreamChannelID, upstreamKeyID, end).
		Order("sampled_at ASC").First(&after).Error
	if errBefore != nil && !errors.Is(errBefore, gorm.ErrRecordNotFound) {
		return nil, nil, errBefore
	}
	if errAfter != nil && !errors.Is(errAfter, gorm.ErrRecordNotFound) {
		return nil, nil, errAfter
	}
	var left, right *MarginKeyUsageSnapshot
	if errBefore == nil {
		left = &before
	}
	if errAfter == nil {
		right = &after
	}
	return left, right, nil
}

func (r *Margins) UpsertFacts(facts []MarginFact) error {
	if len(facts) == 0 {
		return nil
	}
	return r.db.Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "bucket_start"}, {Name: "downstream_id"}, {Name: "downstream_channel_id"}, {Name: "downstream_group"}, {Name: "model_name"}, {Name: "upstream_channel_id"}, {Name: "upstream_key_id"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"bucket_end", "downstream_channel_name", "upstream_channel_name", "upstream_key_name",
			"revenue", "cost", "expected_revenue", "expected_cost", "downstream_quota", "upstream_quota",
			"prompt_tokens", "completion_tokens", "cache_tokens", "quality", "settlement_status",
			"calculation_version", "updated_at",
		}),
	}).Create(&facts).Error
}

func (r *Margins) DeleteFactsForBucket(downstreamID uint, start, end time.Time) error {
	return r.db.Where("downstream_id = ? AND bucket_start >= ? AND bucket_start < ?", downstreamID, start, end).
		Delete(&MarginFact{}).Error
}

func (r *Margins) ListFacts(downstreamID uint, start, end time.Time) ([]MarginFact, error) {
	var list []MarginFact
	err := r.db.Where("downstream_id = ? AND bucket_start >= ? AND bucket_start < ?", downstreamID, start, end).
		Order("bucket_start ASC, downstream_channel_name ASC, downstream_group ASC, model_name ASC").Find(&list).Error
	return list, err
}

func (r *Margins) SaveJob(state *MarginJobState) error {
	return r.db.Save(state).Error
}

func (r *Margins) Job(name string) (*MarginJobState, error) {
	var item MarginJobState
	err := r.db.Where("name = ?", name).First(&item).Error
	return &item, err
}

func (r *Margins) ListJobs() ([]MarginJobState, error) {
	var list []MarginJobState
	err := r.db.Order("name ASC").Find(&list).Error
	return list, err
}

func (r *Margins) DeleteFactsBefore(cutoff time.Time) (int64, error) {
	res := r.db.Where("bucket_start < ?", cutoff).Delete(&MarginFact{})
	return res.RowsAffected, res.Error
}

type MarginAggregate struct {
	Revenue            float64       `json:"revenue"`
	Cost               *float64      `json:"cost"`
	GrossProfit        *float64      `json:"gross_profit"`
	GrossMarginRate    *float64      `json:"gross_margin_rate"`
	ExpectedRevenue    float64       `json:"expected_revenue"`
	ExpectedCost       float64       `json:"expected_cost"`
	ExpectedMarginRate *float64      `json:"expected_gross_margin_rate"`
	VariancePP         *float64      `json:"variance_pp"`
	CoverageRate       float64       `json:"coverage_rate"`
	Quality            MarginQuality `json:"quality"`
	SettlementStatus   string        `json:"settlement_status"`
	UpdatedAt          time.Time     `json:"updated_at"`
}

func AggregateMargins(facts []MarginFact) MarginAggregate {
	result := MarginAggregate{Quality: MarginQualityUnavailable, SettlementStatus: "settled"}
	coveredRevenue := 0.0
	coveredCost := 0.0
	qualities := make([]MarginQuality, 0, len(facts))
	for _, fact := range facts {
		result.Revenue += fact.Revenue
		result.ExpectedRevenue += fact.ExpectedRevenue
		result.ExpectedCost += fact.ExpectedCost
		if fact.Quality == MarginQualityExact || fact.Quality == MarginQualityEstimated || fact.Quality == MarginQualityBackfilledEstimate {
			coveredRevenue += fact.Revenue
			coveredCost += fact.Cost
		}
		qualities = append(qualities, fact.Quality)
		if fact.SettlementStatus != "settled" {
			result.SettlementStatus = fact.SettlementStatus
		}
		if fact.UpdatedAt.After(result.UpdatedAt) {
			result.UpdatedAt = fact.UpdatedAt
		}
	}
	if result.Revenue > 0 {
		result.CoverageRate = coveredRevenue / result.Revenue
	}
	if coveredRevenue > 0 {
		result.Cost = &coveredCost
		grossProfit := coveredRevenue - coveredCost
		result.GrossProfit = &grossProfit
		value := grossProfit / coveredRevenue
		result.GrossMarginRate = &value
	}
	if result.ExpectedRevenue > 0 {
		value := (result.ExpectedRevenue - result.ExpectedCost) / result.ExpectedRevenue
		result.ExpectedMarginRate = &value
	}
	if result.GrossMarginRate != nil && result.ExpectedMarginRate != nil {
		value := (*result.GrossMarginRate - *result.ExpectedMarginRate) * 100
		result.VariancePP = &value
	}
	result.Quality = worstMarginQuality(qualities)
	return result
}

func worstMarginQuality(values []MarginQuality) MarginQuality {
	rank := map[MarginQuality]int{
		MarginQualityExact: 0, MarginQualityEstimated: 1, MarginQualityBackfilledEstimate: 2,
		MarginQualityIncomplete: 3, MarginQualityUnavailable: 4,
	}
	if len(values) == 0 {
		return MarginQualityUnavailable
	}
	worst := values[0]
	for _, value := range values[1:] {
		if rank[value] > rank[worst] {
			worst = value
		}
	}
	return worst
}

func SortMarginFactsForStableOutput(facts []MarginFact) {
	sort.SliceStable(facts, func(i, j int) bool {
		left := strings.Join([]string{facts[i].DownstreamChannelName, facts[i].DownstreamGroup, facts[i].ModelName}, "\x00")
		right := strings.Join([]string{facts[j].DownstreamChannelName, facts[j].DownstreamGroup, facts[j].ModelName}, "\x00")
		return left < right
	})
}
