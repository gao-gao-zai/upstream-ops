package storage

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// A mixed supplier hour also marks its proportionally allocated token
// rows. The bill is still reportable, but cannot calibrate those rows.
const (
	NativeRatioCalculation    = 2
	NativeNonRatioCalculation = 3

	// Only the reporting queries below include this quality. Keep the
	// execution/temporary-price whitelist in AggregateMargins unchanged.
	MarginQualityCostOnly MarginQuality = "cost_only_exact"
)

// Never confirm a declared rate against its own backfill or a prorated
// counter. Only compare bills covering the same revenue as the quote.
func (fact MarginFact) CanCalibrateRate() bool {
	switch fact.CalculationVersion {
	case NativeNonRatioCalculation:
		return false
	case NativeRatioCalculation:
		return fact.Quality == MarginQualityExact && sameMarginRevenue(fact.Revenue, fact.ExpectedRevenue)
	case 0, 1:
		return true // preserve the standalone settlement contract
	default:
		return false
	}
}

type Margins struct {
	db          *gorm.DB
	nativeScope *NativeReadScope
}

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
	if r.db.Dialector.Name() == "sqlite" {
		// SQLite orders timestamps as text. Match the collector's historical
		// time.Now() location even when importing a sample in another zone.
		snapshot.SampledAt = snapshot.SampledAt.Local()
	}
	return r.db.Clauses(clause.OnConflict{DoNothing: true}).Create(snapshot).Error
}

// KeyUsageWindow returns the ordered samples inside the window and the closest
// sample on either side if the boundary itself was not sampled. Keep both index
// lookups in the same statement so a concurrent collection cannot split a read.
func (r *Margins) KeyUsageWindow(upstreamChannelID uint, upstreamKeyID int64, start, end time.Time) ([]MarginKeyUsageSnapshot, error) {
	if r.db.Dialector.Name() == "sqlite" {
		start, end = start.Local(), end.Local()
	}
	key := func() *gorm.DB {
		return r.db.Model(&MarginKeyUsageSnapshot{}).
			Where("upstream_channel_id = ? AND upstream_key_id = ?", upstreamChannelID, upstreamKeyID)
	}
	left := key().Select("MAX(sampled_at)").Where("sampled_at <= ?", start)
	right := key().Select("MIN(sampled_at)").Where("sampled_at >= ?", end)
	var samples []MarginKeyUsageSnapshot
	err := key().Where("sampled_at BETWEEN COALESCE((?), ?) AND COALESCE((?), ?)", left, start, right, end).
		Order("sampled_at ASC").Find(&samples).Error
	return samples, err
}

func (r *Margins) KeyUsageAround(upstreamChannelID uint, upstreamKeyID int64, start, end time.Time) (*MarginKeyUsageSnapshot, *MarginKeyUsageSnapshot, error) {
	if r.db.Dialector.Name() == "sqlite" {
		start, end = start.Local(), end.Local()
	}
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
			"calculation_version", "audit_quote", "updated_at",
		}),
	}).Create(&facts).Error
}

func (r *Margins) DeleteFactsForBucket(downstreamID uint, start, end time.Time) error {
	return r.db.Where("downstream_id = ? AND bucket_start >= ? AND bucket_start < ?", downstreamID, start, end).
		Delete(&MarginFact{}).Error
}

// ReplaceStandaloneFacts replaces the entire window, including settled v1
// hours. Only native settlement treats those hours as immutable imports.
func (r *Margins) ReplaceStandaloneFacts(downstreamID uint, start, end time.Time, facts []MarginFact) error {
	for _, fact := range facts {
		if fact.DownstreamID != downstreamID || fact.BucketStart.Before(start) || !fact.BucketStart.Before(end) {
			return errors.New("结算记录超出替换范围")
		}
	}
	return r.db.Transaction(func(tx *gorm.DB) error {
		repo := NewMargins(tx)
		if err := repo.DeleteFactsForBucket(downstreamID, start, end); err != nil {
			return err
		}
		return repo.UpsertFacts(facts)
	})
}

// Native recomputation replaces a full hourly window atomically. Failed writes
// preserve previously visible facts, including their coverage information.
func (r *Margins) ReplaceFacts(downstreamID uint, start, end time.Time, facts []MarginFact) error {
	return r.ReplaceNativeFacts(downstreamID, start, end, end, facts)
}

// readThrough is the actual extent of the local request log scan. An
// overlapping short settlement cannot retract a mature audit. A later full
// read can legitimately discover a disqualifying cross-hour request.
func (r *Margins) ReplaceNativeFacts(downstreamID uint, start, end, readThrough time.Time, facts []MarginFact) error {
	for _, fact := range facts {
		if fact.DownstreamID != downstreamID || fact.BucketStart.Before(start) || !fact.BucketStart.Before(end) {
			return errors.New("结算记录超出替换范围")
		}
	}
	return r.db.Transaction(func(tx *gorm.DB) error {
		repo := NewMargins(tx)
		previous, err := repo.ListFacts(downstreamID, start, end)
		if err != nil {
			return err
		}
		filtered := protectNativeBills(previous, facts, time.Now().Add(-NativeLogRetention), readThrough)
		if err := repo.DeleteFactsForBucket(downstreamID, start, end); err != nil {
			return err
		}
		return repo.UpsertFacts(filtered)
	})
}

type billHour struct {
	hour, key int64
	account   uint
}

func nativeBill(row MarginFact) billHour {
	return billHour{row.BucketStart.Unix(), row.UpstreamKeyID, row.UpstreamChannelID}
}

// A supplier bill is allocated across the whole key-hour. Never splice one
// old allocation into a revised bill. If ownership or revenue has moved, even
// merging two key-hours risks counting the same income twice: keep that hour.
func protectNativeBills(previous, next []MarginFact, retainedFrom, readThrough time.Time) []MarginFact {
	if len(previous) == 0 {
		return next
	}
	type dimension struct {
		bill         billHour
		channel      int64
		group, model string
	}
	index := func(row MarginFact) dimension {
		return dimension{nativeBill(row), row.DownstreamChannelID, row.DownstreamGroup, row.ModelName}
	}
	type revision struct {
		remaining               int
		oldCost, newCost        float64
		changed, keep, complete bool
		revokeCostOnly          bool
		reviewRequests          int
	}
	incoming := make(map[dimension]*MarginFact, len(next))
	revisions := map[billHour]*revision{}
	for i := range next {
		d := index(next[i])
		incoming[d] = &next[i]
		if revisions[d.bill] == nil {
			revisions[d.bill] = &revision{}
		}
		r := revisions[d.bill]
		r.remaining++
		r.newCost += next[i].Cost
		if next[i].Quality == MarginQualityIncomplete && next[i].CostReviewRequests > 0 &&
			next[i].SettlementStatus == "settled" && !readThrough.Before(next[i].BucketEnd.Add(MarginAuditLag)) {
			r.revokeCostOnly = r.revokeCostOnly || next[i].CostEvidenceContradicted
			r.reviewRequests = next[i].CostReviewRequests
		}
		q := next[i].AuditQuote
		r.complete = q != nil && q.Requests == q.Charges
	}
	keepHour := map[int64]bool{}
	for i, old := range previous {
		d := index(old)
		k := d.bill
		r := revisions[k]
		if r != nil {
			r.remaining--
		}
		if old.SettlementStatus != "settled" {
			continue
		}
		exact := old.Quality == MarginQualityExact || old.Quality == MarginQualityCostOnly
		covered := exact || old.Quality == MarginQualityEstimated || old.Quality == MarginQualityBackfilledEstimate
		if old.CalculationVersion == 1 || covered && old.BucketEnd.Before(retainedFrom) {
			keepHour[k.hour] = true
			continue
		}
		if !covered {
			continue
		}
		f := incoming[d]
		if old.Quality == MarginQualityCostOnly && r != nil &&
			(r.revokeCostOnly || old.AuditQuote != nil && r.reviewRequests > old.AuditQuote.Requests) {
			// Revoke every allocation, even if an unrelated key forces
			// retention of the old revenue dimensions for this hour.
			old.Quality, old.Cost, old.UpstreamQuota, old.AuditQuote = MarginQualityIncomplete, 0, 0, nil
			old.ExpectedCost, old.ExpectedRevenue = 0, 0
			previous[i] = old
			if f == nil || f.DownstreamQuota < old.DownstreamQuota {
				keepHour[k.hour] = true
			}
			continue
		}
		if f == nil || f.DownstreamQuota < old.DownstreamQuota {
			keepHour[k.hour] = true
			continue
		}
		if f.DownstreamQuota != old.DownstreamQuota || f.Revenue != old.Revenue {
			r.changed = true
		}
		if exact {
			r.oldCost += old.Cost
		}
		if f.SettlementStatus != "settled" || worstMarginQuality([]MarginQuality{old.Quality, f.Quality}) != old.Quality ||
			exact && old.Cost > 0 && f.Cost == 0 ||
			old.Quality == MarginQualityCostOnly && f.Quality != MarginQualityCostOnly ||
			old.AuditQuote != nil && (f.AuditQuote == nil && readThrough.Before(old.BucketEnd.Add(MarginAuditLag)) ||
				f.AuditQuote != nil && f.AuditQuote.Charges < old.AuditQuote.Charges) {
			r.keep = true
		}
	}
	for k, r := range revisions {
		// A first-pass bill has no comparable count yet. Do not let a
		// partial reread silently lower its total, even after reallocation.
		if !r.complete && r.newCost < r.oldCost && !sameMarginRevenue(r.oldCost, r.newCost) {
			r.keep = true
		}
		if r.keep && (r.changed || r.remaining != 0) {
			keepHour[k.hour] = true
		}
	}
	keep := func(row MarginFact) bool {
		k := nativeBill(row)
		return keepHour[k.hour] || revisions[k] != nil && revisions[k].keep
	}
	filtered := make([]MarginFact, 0, len(next))
	for _, row := range next {
		if !keep(row) {
			filtered = append(filtered, row)
		}
	}
	for _, row := range previous {
		if keep(row) {
			filtered = append(filtered, row)
		}
	}
	return filtered
}

func (r *Margins) ListFacts(downstreamID uint, start, end time.Time) ([]MarginFact, error) {
	var list []MarginFact
	err := r.db.Where("downstream_id = ? AND bucket_start >= ? AND bucket_start < ?", downstreamID, start, end).
		Order("bucket_start ASC, downstream_channel_name ASC, downstream_group ASC, model_name ASC").Find(&list).Error
	return list, err
}

func (r *Margins) ListFactsForDimension(downstreamID uint, scope, id string, start, end time.Time) ([]MarginFact, error) {
	var list []MarginFact
	query := r.nativeScope.facts(r.db).Where("downstream_id = ? AND bucket_start >= ? AND bucket_start < ?", downstreamID, start, end)
	switch scope {
	case "group":
		query = query.Where("downstream_group = ?", id)
	case "channel":
		query = query.Where("downstream_channel_id = ?", id)
	default:
		return nil, fmt.Errorf("unsupported margin detail scope %q", scope)
	}
	err := query.Order("bucket_start ASC, downstream_channel_name ASC, downstream_group ASC, model_name ASC").Find(&list).Error
	return list, err
}

// MarginAggregateRow contains narrow database aggregate columns so endpoints
// do not load every margin fact into the application.
type MarginAggregateRow struct {
	Key             string  `gorm:"column:aggregate_key"`
	Name            string  `gorm:"column:aggregate_name"`
	Revenue         float64 `gorm:"column:revenue"`
	ExpectedRevenue float64 `gorm:"column:expected_revenue"`
	ExpectedCost    float64 `gorm:"column:expected_cost"`
	CoveredRevenue  float64 `gorm:"column:covered_revenue"`
	CoveredCost     float64 `gorm:"column:covered_cost"`
	QualityRank     int     `gorm:"column:quality_rank"`
	Pending         int     `gorm:"column:pending"`
	UpdatedAt       string  `gorm:"column:updated_at"`
}

func marginAggregateMetricsSelect(db *gorm.DB) string {
	cast := "CHAR"
	if db.Dialector.Name() == "postgres" {
		cast = "TEXT"
	}
	return fmt.Sprintf(`COALESCE(SUM(revenue), 0) AS revenue,
		COALESCE(SUM(expected_revenue), 0) AS expected_revenue,
		COALESCE(SUM(expected_cost), 0) AS expected_cost,
		COALESCE(SUM(CASE WHEN quality IN ('exact', 'cost_only_exact', 'estimated', 'backfilled_estimate') THEN revenue ELSE 0 END), 0) AS covered_revenue,
		COALESCE(SUM(CASE WHEN quality IN ('exact', 'cost_only_exact', 'estimated', 'backfilled_estimate') THEN cost ELSE 0 END), 0) AS covered_cost,
		COALESCE(MAX(CASE quality WHEN 'exact' THEN 0 WHEN 'cost_only_exact' THEN 0 WHEN 'estimated' THEN 1 WHEN 'backfilled_estimate' THEN 2 WHEN 'incomplete' THEN 3 ELSE 4 END), 4) AS quality_rank,
		COALESCE(MAX(CASE WHEN settlement_status <> 'settled' THEN 1 ELSE 0 END), 0) AS pending,
		CAST(MAX(updated_at) AS %s) AS updated_at`, cast)
}

func marginAggregateSelect(db *gorm.DB, keyExpr, nameExpr string) string {
	return fmt.Sprintf("%s AS aggregate_key, %s AS aggregate_name, %s", keyExpr, nameExpr, marginAggregateMetricsSelect(db))
}
func (r *Margins) aggregateFacts(downstreamID uint, start, end time.Time, keyExpr, nameExpr, groupExpr string) ([]MarginAggregateRow, error) {
	var rows []MarginAggregateRow
	query := r.nativeScope.facts(r.db.Model(&MarginFact{})).
		Select(marginAggregateSelect(r.db, keyExpr, nameExpr)).
		Where("downstream_id = ? AND bucket_start >= ? AND bucket_start < ?", downstreamID, start, end)
	if groupExpr != "" {
		query = query.Group(groupExpr).Order("aggregate_name ASC")
	}
	if err := query.Scan(&rows).Error; err != nil {
		return nil, err
	}
	return rows, nil
}

type MarginBucketAggregateRow struct {
	BucketStart     time.Time `gorm:"column:bucket_start"`
	Revenue         float64   `gorm:"column:revenue"`
	ExpectedRevenue float64   `gorm:"column:expected_revenue"`
	ExpectedCost    float64   `gorm:"column:expected_cost"`
	CoveredRevenue  float64   `gorm:"column:covered_revenue"`
	CoveredCost     float64   `gorm:"column:covered_cost"`
	QualityRank     int       `gorm:"column:quality_rank"`
	Pending         int       `gorm:"column:pending"`
	UpdatedAt       string    `gorm:"column:updated_at"`
}

func (r *Margins) AggregateFactsByBucket(downstreamID uint, start, end time.Time) ([]MarginBucketAggregateRow, error) {
	var rows []MarginBucketAggregateRow
	err := r.nativeScope.facts(r.db.Model(&MarginFact{})).
		Select("bucket_start, "+marginAggregateMetricsSelect(r.db)).
		Where("downstream_id = ? AND bucket_start >= ? AND bucket_start < ?", downstreamID, start, end).
		Group("bucket_start").
		Order("bucket_start ASC").Scan(&rows).Error
	return rows, err
}
func (r *Margins) AggregateFacts(downstreamID uint, start, end time.Time) (MarginAggregateRow, error) {
	rows, err := r.aggregateFacts(downstreamID, start, end, "''", "''", "")
	if err != nil {
		return MarginAggregateRow{}, err
	}
	if len(rows) == 0 {
		return MarginAggregateRow{}, nil
	}
	return rows[0], nil
}

func (r *Margins) AggregateFactsByGroup(downstreamID uint, start, end time.Time) ([]MarginAggregateRow, error) {
	return r.aggregateFacts(downstreamID, start, end, "downstream_group", "downstream_group", "downstream_group")
}

func (r *Margins) AggregateFactsByChannel(downstreamID uint, start, end time.Time) ([]MarginAggregateRow, error) {
	cast := "CHAR"
	if r.db.Dialector.Name() == "postgres" {
		cast = "TEXT"
	}
	return r.aggregateFacts(downstreamID, start, end, "CAST(downstream_channel_id AS "+cast+")", "MAX(downstream_channel_name)", "downstream_channel_id")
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
	// Samples 是纳入成本统计的明细行数（质量可定价且预期成本为正）。
	// 覆盖率衡量的是“多少收入被覆盖”，而不是“有多少条观测”：2 行 exact
	// 记录的覆盖率是 1.0。因此样本充分性必须单独暴露，供置信度判定使用。
	Samples int `json:"samples"`
	// Buckets 是这些观测跨越的不同小时分桶数。
	Buckets int `json:"buckets"`
	// Dispersion 是分桶间“实际成本/预期成本”的变异系数；观测越稳定越小。
	// 该值随流量在模型间迁移而剧烈摆动，是区分“成本水平”与“流量结构
	// 产物”的关键指标。
	Dispersion float64 `json:"dispersion"`
}

func parseMarginAggregateTime(value string) time.Time {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}
	}
	for _, layout := range []string{
		time.RFC3339Nano,
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
	} {
		if parsed, err := time.ParseInLocation(layout, value, time.Local); err == nil {
			return parsed
		}
	}
	return time.Time{}
}

// A variance between different request populations is not a reconciliation.
func sameMarginRevenue(total, covered float64) bool {
	return total > 0 && math.Abs(total-covered) <= 1e-10*total
}

func MarginAggregateFromRow(row MarginAggregateRow) MarginAggregate {
	result := MarginAggregate{
		Revenue: row.Revenue, ExpectedRevenue: row.ExpectedRevenue, ExpectedCost: row.ExpectedCost,
		UpdatedAt: parseMarginAggregateTime(row.UpdatedAt), SettlementStatus: "settled",
	}
	if row.Pending > 0 {
		result.SettlementStatus = "pending"
	}
	if row.Revenue > 0 {
		result.CoverageRate = row.CoveredRevenue / row.Revenue
	}
	if row.CoveredRevenue > 0 {
		cost := row.CoveredCost
		result.Cost = &cost
		profit := row.CoveredRevenue - row.CoveredCost
		result.GrossProfit = &profit
		margin := profit / row.CoveredRevenue
		result.GrossMarginRate = &margin
	}
	if row.ExpectedRevenue > 0 {
		margin := (row.ExpectedRevenue - row.ExpectedCost) / row.ExpectedRevenue
		result.ExpectedMarginRate = &margin
	}
	if result.GrossMarginRate != nil && result.ExpectedMarginRate != nil && sameMarginRevenue(result.Revenue, result.ExpectedRevenue) && sameMarginRevenue(result.Revenue, row.CoveredRevenue) {
		variance := (*result.GrossMarginRate - *result.ExpectedMarginRate) * 100
		result.VariancePP = &variance
	}
	quality := []MarginQuality{MarginQualityExact, MarginQualityEstimated, MarginQualityBackfilledEstimate, MarginQualityIncomplete, MarginQualityUnavailable}
	if row.QualityRank >= 0 && row.QualityRank < len(quality) {
		result.Quality = quality[row.QualityRank]
	} else {
		result.Quality = MarginQualityUnavailable
	}
	return result
}

func CombineMarginAggregates(left, right MarginAggregate) MarginAggregate {
	row := func(value MarginAggregate) MarginAggregateRow {
		result := MarginAggregateRow{
			Revenue: value.Revenue, ExpectedRevenue: value.ExpectedRevenue, ExpectedCost: value.ExpectedCost,
			QualityRank: 4, Pending: 0, UpdatedAt: value.UpdatedAt.Format(time.RFC3339Nano),
		}
		if value.Cost != nil && value.GrossProfit != nil {
			result.CoveredCost = *value.Cost
			result.CoveredRevenue = *value.Cost + *value.GrossProfit
		}
		switch value.Quality {
		case MarginQualityExact:
			result.QualityRank = 0
		case MarginQualityEstimated:
			result.QualityRank = 1
		case MarginQualityBackfilledEstimate:
			result.QualityRank = 2
		case MarginQualityIncomplete:
			result.QualityRank = 3
		}
		if value.SettlementStatus != "settled" {
			result.Pending = 1
		}
		return result
	}
	leftRow, rightRow := row(left), row(right)
	if rightRow.QualityRank > leftRow.QualityRank {
		leftRow.QualityRank = rightRow.QualityRank
	}
	if rightRow.Pending > leftRow.Pending {
		leftRow.Pending = rightRow.Pending
	}
	leftRow.Revenue += rightRow.Revenue
	leftRow.ExpectedRevenue += rightRow.ExpectedRevenue
	leftRow.ExpectedCost += rightRow.ExpectedCost
	leftRow.CoveredRevenue += rightRow.CoveredRevenue
	leftRow.CoveredCost += rightRow.CoveredCost
	if parseMarginAggregateTime(rightRow.UpdatedAt).After(parseMarginAggregateTime(leftRow.UpdatedAt)) {
		leftRow.UpdatedAt = rightRow.UpdatedAt
	}
	return MarginAggregateFromRow(leftRow)
}

func AggregateMargins(facts []MarginFact) MarginAggregate {
	result := MarginAggregate{Quality: MarginQualityUnavailable, SettlementStatus: "settled"}
	coveredRevenue := 0.0
	coveredCost := 0.0
	qualities := make([]MarginQuality, 0, len(facts))
	hours := map[int64]struct{}{}
	bucketActual := map[int64]float64{}
	bucketExpected := map[int64]float64{}
	for _, fact := range facts {
		result.Revenue += fact.Revenue
		result.ExpectedRevenue += fact.ExpectedRevenue
		result.ExpectedCost += fact.ExpectedCost
		if fact.Quality == MarginQualityExact || fact.Quality == MarginQualityEstimated || fact.Quality == MarginQualityBackfilledEstimate {
			coveredRevenue += fact.Revenue
			coveredCost += fact.Cost
			// 与 strategy 包的成本基准门禁口径保持一致：只有质量可定价、
			// 预期成本为正、且已实现成本已回传的行才计入样本充分性与稳定性。
			//
			// 排除“成本为 0 但有收入”的行至关重要：它们是**成本尚未回传**，
			// 不是“成本极低”。实盘中这类行占比很高（Plus 组 24 小时内 exact
			// 72 行中有 15 行、占该组收入 34%），其 variance 恒为 0，会把
			// 分桶方差往下拽，让分组看起来异常便宜，伪造出可降价的证据。
			if fact.CanCalibrateRate() && fact.ExpectedCost > 0 && !(fact.Cost <= 0 && fact.Revenue > 0) {
				result.Samples++
				bucket := fact.BucketStart.Unix() / 3600
				hours[bucket] = struct{}{}
				bucketActual[bucket] += fact.Cost
				bucketExpected[bucket] += fact.ExpectedCost
			}
		}
		if fact.Quality == MarginQualityCostOnly {
			qualities = append(qualities, MarginQualityIncomplete)
		} else {
			qualities = append(qualities, fact.Quality)
		}
		if fact.SettlementStatus != "settled" {
			result.SettlementStatus = fact.SettlementStatus
		}
		if fact.UpdatedAt.After(result.UpdatedAt) {
			result.UpdatedAt = fact.UpdatedAt
		}
	}
	result.Buckets = len(hours)
	result.Dispersion = marginBucketDispersion(bucketActual, bucketExpected)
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
	if result.GrossMarginRate != nil && result.ExpectedMarginRate != nil && sameMarginRevenue(result.Revenue, result.ExpectedRevenue) && sameMarginRevenue(result.Revenue, coveredRevenue) {
		value := (*result.GrossMarginRate - *result.ExpectedMarginRate) * 100
		result.VariancePP = &value
	}
	result.Quality = worstMarginQuality(qualities)
	return result
}

// marginBucketDispersion 计算分桶间“实际成本/预期成本”的**成本加权**变异系数。
//
// 加权是必要的：未加权的算法会被经济上可忽略的极小分桶主导。实盘实测
// （24 小时窗口）GrokHeavy 未加权 1.679、加权仅 0.339——差值几乎全部来自
// 两个噪音桶（收入 0.0034 却方差 13.26）。加权后指标回答的是“钱主要花在
// 什么成本水平上”，这才是有定价意义的稳定性。
//
// 分桶数不足 2 时返回 +Inf：单个分桶无法提供任何稳定性信息，因此必须
// 被当作“不稳定”处理，而不是当作“稳定”。这一点直接决定了置信度判定，
// 也防止 1 个分桶就撑起 high。
func marginBucketDispersion(actual, expected map[int64]float64) float64 {
	if len(expected) < 2 {
		return math.Inf(1)
	}
	values := make([]float64, 0, len(expected))
	weights := make([]float64, 0, len(expected))
	totalWeight := 0.0
	for bucket, exp := range expected {
		if exp <= 0 {
			continue
		}
		values = append(values, actual[bucket]/exp)
		weights = append(weights, exp)
		totalWeight += exp
	}
	if len(values) < 2 || totalWeight <= 0 {
		return math.Inf(1)
	}
	mean := 0.0
	for index, value := range values {
		mean += weights[index] / totalWeight * value
	}
	if mean <= 0 {
		return math.Inf(1)
	}
	variance := 0.0
	for index, value := range values {
		delta := value - mean
		variance += weights[index] / totalWeight * delta * delta
	}
	return math.Sqrt(variance) / mean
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
