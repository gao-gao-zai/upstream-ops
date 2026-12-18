package margin

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

const calculationVersion = 1

var shanghai = loadLocation()

func loadLocation() *time.Location {
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		return time.FixedZone("Asia/Shanghai", 8*60*60)
	}
	return loc
}

type downstreamSource interface {
	Get() (*storage.Downstream, error)
	MarginPricing(ctx context.Context) (*downstream.MarginPricing, error)
	MarginLogs(ctx context.Context, start, end time.Time) ([]downstream.MarginLog, error)
	ListChannels(ctx context.Context) ([]downstream.RemoteChannel, error)
}

type upstreamUsageSource interface {
	GetMarginUsage(ctx context.Context, channelID uint, query connector.MarginUsageQuery) (*connector.MarginUsageResult, error)
}

type Service struct {
	repo        *storage.Margins
	downRepo    *storage.Downstreams
	downstream  downstreamSource
	channels    *storage.Channels
	rates       *storage.Rates
	upstream    upstreamUsageSource
	log         *slog.Logger
	events      eventbus.Publisher
	mu          sync.Mutex
	nativeScope *storage.NativeReadScope
}

func NewService(repo *storage.Margins, downRepo *storage.Downstreams, downstreamSvc downstreamSource, channels *storage.Channels, rates *storage.Rates, upstream upstreamUsageSource, log *slog.Logger) *Service {
	return &Service{repo: repo, downRepo: downRepo, downstream: downstreamSvc, channels: channels, rates: rates, upstream: upstream, log: log}
}

func (s *Service) SetEventPublisher(p eventbus.Publisher) {
	if p == nil {
		s.events = eventbus.NopPublisher{}
		return
	}
	s.events = p
}

func (s *Service) publish(ctx context.Context, event eventbus.Event) {
	if s.events != nil {
		_ = s.events.Publish(ctx, event)
	}
}

func (s *Service) Collect(ctx context.Context) error {
	return s.runJob(ctx, "collect", func() error {
		item, err := s.downstream.Get()
		if err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			return err
		}
		if !item.Enabled {
			return nil
		}
		now := time.Now()
		pricing, err := s.downstream.MarginPricing(ctx)
		if err != nil {
			return err
		}
		ratioJSON, _ := json.Marshal(pricing.GroupRatios)
		if err := s.repo.SavePriceSnapshot(&storage.MarginPriceSnapshot{
			SourceType: "downstream", SourceID: item.ID, QuotaPerUnit: pricing.QuotaPerUnit,
			GroupRatiosJSON: string(ratioJSON), EffectiveFrom: now,
		}); err != nil {
			return err
		}
		bindings, err := s.downRepo.ListKeyBindings(item.ID)
		if err != nil {
			return err
		}
		remoteChannels, err := s.downstream.ListChannels(ctx)
		if s.nativeEnabled() {
			if err != nil {
				return err
			}
			bindings = nativeCollectionBindings(item.ID, remoteChannels)
		}
		if err != nil {
			s.log.Warn("collect downstream channel routing failed", "err", err)
		} else {
			byRemoteChannel := make(map[int64]downstream.RemoteChannel, len(remoteChannels))
			for _, channel := range remoteChannels {
				byRemoteChannel[channel.ID] = channel
			}
			for i := range bindings {
				if channel, ok := byRemoteChannel[bindings[i].DownstreamChannelID]; ok {
					groups := channel.Groups
					if len(groups) == 0 && strings.TrimSpace(channel.Group) != "" {
						groups = []string{channel.Group}
					}
					rawGroups, _ := json.Marshal(groups)
					if s.nativeEnabled() {
						bindings[i].DownstreamGroups = string(rawGroups)
						bindings[i].DownstreamPriority = channel.Priority
						bindings[i].DownstreamWeight = channel.Weight
					} else if err := s.downRepo.UpdateKeyBindingRouting(item.ID, channel.ID, string(rawGroups), channel.Priority, channel.Weight); err != nil {
						s.log.Warn("save downstream channel routing failed", "channel", channel.Name, "err", err)
					} else {
						bindings[i].DownstreamGroups = string(rawGroups)
						bindings[i].DownstreamPriority = channel.Priority
						bindings[i].DownstreamWeight = channel.Weight
					}
				}
			}
		}
		if !s.nativeEnabled() {
			if err := s.repo.ReplaceActiveBindingSnapshots(item.ID, bindings, now); err != nil {
				return err
			}
		}

		seenChannels := make(map[uint]struct{})
		for _, binding := range bindings {
			channel, err := s.channels.FindByID(binding.UpstreamChannelID)
			if err != nil {
				continue
			}
			usage, err := s.upstream.GetMarginUsage(ctx, channel.ID, connector.MarginUsageQuery{Start: now.Add(-time.Minute), End: now, KeyID: binding.UpstreamKeyID})
			if err != nil {
				s.log.Warn("collect margin key usage failed", "channel", channel.Name, "key", binding.UpstreamKeyName, "err", err)
				continue
			}
			if usage == nil {
				continue
			}
			if usage.CumulativeUsage != nil {
				value := connector.ApplyRechargeMultiplier(*usage.CumulativeUsage, channel.RechargeMultiplier, channel.RechargeMultiplierMode)
				_ = s.repo.AppendKeyUsage(&storage.MarginKeyUsageSnapshot{
					UpstreamChannelID: channel.ID, UpstreamKeyID: binding.UpstreamKeyID,
					CumulativeUsage: value, SampledAt: now,
				})
			}
			if _, ok := seenChannels[channel.ID]; ok {
				continue
			}
			seenChannels[channel.ID] = struct{}{}
			rateRows, _ := s.rates.ListByChannel(channel.ID)
			ratios := make(map[string]float64, len(rateRows))
			for _, row := range rateRows {
				ratios[row.ModelName] = row.Ratio
			}
			raw, _ := json.Marshal(ratios)
			qpu := usage.QuotaPerUnit
			if qpu <= 0 {
				qpu = 1
			}
			_ = s.repo.SavePriceSnapshot(&storage.MarginPriceSnapshot{
				SourceType: "upstream", SourceID: channel.ID, QuotaPerUnit: qpu,
				GroupRatiosJSON: string(raw), RechargeMultiplier: channel.RechargeMultiplier,
				RechargeMode: channel.RechargeMultiplierMode, EffectiveFrom: now,
			})
		}
		return nil
	})
}

func (s *Service) Settle(ctx context.Context, start, end time.Time, backfill bool) error {
	name := "settle"
	if backfill {
		name = "backfill"
	}
	return s.runJob(ctx, name, func() error { return s.settle(ctx, start, end, backfill) })
}

func (s *Service) Backfill(ctx context.Context) error {
	if job, err := s.repo.Job("backfill"); err == nil && job.Status == "complete" {
		return nil
	}
	now := time.Now().In(shanghai)
	start := now.AddDate(0, 0, -30).Truncate(time.Hour)
	if _, err := s.downstream.Get(); errors.Is(err, gorm.ErrRecordNotFound) {
		return nil
	}
	return s.Settle(ctx, start, now, true)
}

func (s *Service) Reconcile(ctx context.Context) error {
	now := time.Now().In(shanghai)
	start := dayStart(now.AddDate(0, 0, -3))
	return s.runJob(ctx, "reconcile", func() error { return s.settle(ctx, start, now, false) })
}

func (s *Service) Refresh(ctx context.Context) error {
	if err := s.Collect(ctx); err != nil {
		return err
	}
	now := time.Now()
	return s.Settle(ctx, now.Truncate(time.Hour), now, false)
}

type factKey struct {
	bucket    time.Time
	channelID int64
	group     string
	model     string
}

type bindingUsage struct {
	records       []connector.MarginUsageRecord
	quotaPerUnit  float64
	costByBucket  map[time.Time]float64
	quotaByBucket map[time.Time]float64
	quality       storage.MarginQuality
}

func (s *Service) settle(ctx context.Context, start, end time.Time, backfill bool) error {
	item, err := s.downstream.Get()
	if err != nil {
		return err
	}
	if !item.Enabled || !end.After(start) {
		return nil
	}
	pricing, err := s.downstream.MarginPricing(ctx)
	if err != nil {
		return err
	}
	if s.nativeEnabled() {
		// Facts are hourly. Read complete historical buckets so a partial
		// requested window cannot replace the rest of an already settled hour.
		start = start.In(shanghai).Truncate(time.Hour)
		if rounded := end.In(shanghai).Truncate(time.Hour); !rounded.Equal(end) {
			end = rounded.Add(time.Hour)
			if now := time.Now(); end.After(now) {
				end = now
			}
		}
	}
	logs, err := s.downstream.MarginLogs(ctx, start, end)
	if err != nil {
		return err
	}
	if s.nativeEnabled() {
		return s.settleNative(ctx, item, pricing, logs, start, end, backfill)
	}
	bindings, err := s.downRepo.ListKeyBindings(item.ID)
	if err != nil {
		return err
	}
	byChannel := make(map[int64]storage.DownstreamKeyBinding, len(bindings))
	keyCounts := make(map[[2]int64]int)
	for _, binding := range bindings {
		byChannel[binding.DownstreamChannelID] = binding
		keyCounts[[2]int64{int64(binding.UpstreamChannelID), binding.UpstreamKeyID}]++
	}

	usageByChannel := make(map[int64]bindingUsage, len(bindings))
	for _, binding := range bindings {
		channel, err := s.channels.FindByID(binding.UpstreamChannelID)
		if err != nil {
			continue
		}
		usage := bindingUsage{costByBucket: map[time.Time]float64{}, quotaByBucket: map[time.Time]float64{}, quality: storage.MarginQualityExact}
		result, usageErr := s.upstream.GetMarginUsage(ctx, channel.ID, connector.MarginUsageQuery{Start: start, End: end, KeyID: binding.UpstreamKeyID})
		if usageErr != nil {
			usage.quality = storage.MarginQualityIncomplete
		} else if result == nil {
			usage.quality = storage.MarginQualityIncomplete
		} else if result.CumulativeUsage == nil {
			usage.quotaPerUnit = result.QuotaPerUnit
			for _, record := range result.Records {
				bucket := record.CreatedAt.In(shanghai).Truncate(time.Hour)
				cost := record.Quota / maxFloat(result.QuotaPerUnit, 1)
				cost = connector.ApplyRechargeMultiplier(cost, channel.RechargeMultiplier, channel.RechargeMultiplierMode)
				usage.costByBucket[bucket] += cost
				usage.quotaByBucket[bucket] += record.Quota
			}
		} else {
			left, right, usageErr := s.repo.KeyUsageAround(channel.ID, binding.UpstreamKeyID, start, end)
			if usageErr == nil && left != nil && right != nil && right.CumulativeUsage >= left.CumulativeUsage {
				usage.costByBucket[end.In(shanghai).Add(-time.Nanosecond).Truncate(time.Hour)] = right.CumulativeUsage - left.CumulativeUsage
				usage.quality = storage.MarginQualityEstimated
			} else if backfill {
				usage.quality = storage.MarginQualityBackfilledEstimate
			} else {
				usage.quality = storage.MarginQualityIncomplete
			}
		}
		if keyCounts[[2]int64{int64(binding.UpstreamChannelID), binding.UpstreamKeyID}] > 1 {
			usage.quality = storage.MarginQualityUnavailable
		}
		usageByChannel[binding.DownstreamChannelID] = usage
	}

	factsByKey := make(map[factKey]*storage.MarginFact)
	for _, entry := range logs {
		bucket := entry.CreatedAt.In(shanghai).Truncate(time.Hour)
		key := factKey{bucket: bucket, channelID: entry.ChannelID, group: strings.TrimSpace(entry.GroupName), model: strings.TrimSpace(entry.ModelName)}
		fact := factsByKey[key]
		if fact == nil {
			fact = &storage.MarginFact{
				BucketStart: bucket, BucketEnd: bucket.Add(time.Hour), DownstreamID: item.ID,
				DownstreamChannelID: entry.ChannelID, DownstreamGroup: key.group, ModelName: key.model,
				Quality: storage.MarginQualityIncomplete, SettlementStatus: settlementStatus(bucket.Add(time.Hour), end),
				CalculationVersion: calculationVersion,
			}
			if binding, ok := byChannel[entry.ChannelID]; ok {
				fact.DownstreamChannelName = binding.DownstreamChannelName
				fact.UpstreamChannelID = binding.UpstreamChannelID
				fact.UpstreamChannelName = binding.UpstreamChannelName
				fact.UpstreamKeyID = binding.UpstreamKeyID
				fact.UpstreamKeyName = binding.UpstreamKeyName
			}
			factsByKey[key] = fact
		}
		fact.DownstreamQuota += entry.Quota
		fact.Revenue += entry.Quota / maxFloat(pricing.QuotaPerUnit, 1)
		fact.PromptTokens += entry.PromptTokens
		fact.CompletionTokens += entry.CompletionTokens
		fact.CacheTokens += entry.CacheTokens
	}

	channelBuckets := make(map[[2]int64][]*storage.MarginFact)
	for _, fact := range factsByKey {
		channelBuckets[[2]int64{fact.DownstreamChannelID, fact.BucketStart.Unix()}] = append(channelBuckets[[2]int64{fact.DownstreamChannelID, fact.BucketStart.Unix()}], fact)
	}
	for bucketKey, bucketFacts := range channelBuckets {
		usage, bound := usageByChannel[bucketKey[0]]
		binding, hasBinding := byChannel[bucketKey[0]]
		totalRevenue := 0.0
		for _, fact := range bucketFacts {
			totalRevenue += fact.Revenue
		}
		bucket := time.Unix(bucketKey[1], 0).In(shanghai)
		actualCost, costObserved := usage.costByBucket[bucket]
		upstreamQuota := usage.quotaByBucket[bucket]
		for _, fact := range bucketFacts {
			share := 0.0
			if totalRevenue > 0 {
				share = fact.Revenue / totalRevenue
			}
			downRatio := pricing.GroupRatios[fact.DownstreamGroup]
			if downRatio <= 0 {
				downRatio = 1
			}
			upRatio := s.upstreamGroupRatio(binding)
			if upRatio > 0 {
				fact.ExpectedRevenue = fact.Revenue
				fact.ExpectedCost = fact.Revenue * upRatio / downRatio
				if channel, err := s.channels.FindByID(binding.UpstreamChannelID); err == nil {
					fact.ExpectedCost = connector.ApplyRechargeMultiplier(fact.ExpectedCost, channel.RechargeMultiplier, channel.RechargeMultiplierMode)
				}
			}
			if bound && costObserved {
				fact.Cost = actualCost * share
				fact.UpstreamQuota = upstreamQuota * share
				fact.Quality = usage.quality
			} else if bound && (usage.quality == storage.MarginQualityEstimated || usage.quality == storage.MarginQualityBackfilledEstimate) && fact.ExpectedCost > 0 {
				fact.Cost = fact.ExpectedCost
				fact.Quality = usage.quality
			} else if hasBinding {
				fact.Quality = usage.quality
			}
			if backfill && (fact.Quality == storage.MarginQualityExact || fact.Quality == storage.MarginQualityEstimated) {
				fact.Quality = storage.MarginQualityBackfilledEstimate
			}
		}
	}

	facts := make([]storage.MarginFact, 0, len(factsByKey))
	for _, fact := range factsByKey {
		facts = append(facts, *fact)
	}
	storage.SortMarginFactsForStableOutput(facts)
	if err := s.repo.DeleteFactsForBucket(item.ID, start, end); err != nil {
		return err
	}
	return s.repo.UpsertFacts(facts)
}

func (s *Service) upstreamGroupRatio(binding storage.DownstreamKeyBinding) float64 {
	if binding.UpstreamChannelID == 0 {
		return 0
	}
	rates, err := s.rates.ListByChannel(binding.UpstreamChannelID)
	if err != nil {
		return 0
	}
	for _, rate := range rates {
		if storage.RateMatchesBinding(rate, binding) {
			return storage.EffectiveUpstreamRatio(binding, rate.Ratio)
		}
	}
	return storage.EffectiveUpstreamRatio(binding, 0)
}

func (s *Service) runJob(ctx context.Context, name string, fn func() error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	state := &storage.MarginJobState{Name: name, Status: "running", StartedAt: &now, Progress: 0}
	_ = s.repo.SaveJob(state)
	s.publish(ctx, eventbus.Event{
		Type: "margin.sync.started", Source: "margin", AggregateType: "margin_job", AggregateID: name,
		Summary: "利润任务已开始", Data: map[string]any{"job": name},
	})
	err := fn()
	finished := time.Now()
	state.FinishedAt = &finished
	state.Progress = 1
	if err != nil {
		state.Status = "failed"
		state.LastError = err.Error()
		s.publish(ctx, eventbus.Event{
			Type: "margin.sync.failed", Source: "margin", AggregateType: "margin_job", AggregateID: name,
			Severity: eventbus.SeverityError, Summary: "利润任务失败",
			Data: map[string]any{"job": name, "error": err.Error(), "duration_ms": finished.Sub(now).Milliseconds()},
		})
	} else {
		state.Status = "complete"
		state.LastSuccessAt = &finished
		s.publish(ctx, eventbus.Event{
			Type: "margin.sync.completed", Source: "margin", AggregateType: "margin_job", AggregateID: name,
			Summary: "利润任务完成", Data: map[string]any{"job": name, "duration_ms": finished.Sub(now).Milliseconds()},
		})
	}
	_ = s.repo.SaveJob(state)
	return err
}

func dayStart(value time.Time) time.Time {
	local := value.In(shanghai)
	return time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, shanghai)
}

func settlementStatus(bucketEnd, requestedEnd time.Time) string {
	if bucketEnd.After(requestedEnd) || bucketEnd.After(time.Now()) {
		return "pending"
	}
	return "settled"
}

func maxFloat(a, b float64) float64 {
	return math.Max(a, b)
}

type Summary struct {
	storage.MarginAggregate
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
}

type TrendPoint struct {
	storage.MarginAggregate
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
}

type BreakdownItem struct {
	ID                          string   `json:"id"`
	Name                        string   `json:"name"`
	EstimatedExpectedMarginRate *float64 `json:"estimated_expected_gross_margin_rate"`
	storage.MarginAggregate
}

type Breakdown struct {
	Items    []BreakdownItem `json:"items"`
	Total    int             `json:"total"`
	Page     int             `json:"page"`
	PageSize int             `json:"page_size"`
}

func (s *Service) Summary(ctx context.Context, start, end time.Time) (*Summary, error) {
	item, err := s.downstream.Get()
	if err != nil {
		return nil, err
	}
	row, err := s.repo.AggregateFacts(item.ID, start, end)
	if err != nil {
		return nil, err
	}
	return &Summary{MarginAggregate: storage.MarginAggregateFromRow(row), Start: start, End: end}, nil
}

func (s *Service) ReadScoped(scope storage.NativeReadScope) *Service {
	return &Service{repo: s.repo.WithNativeReadScope(scope), downRepo: s.downRepo,
		downstream: s.downstream, channels: s.channels, rates: s.rates, upstream: s.upstream, log: s.log, nativeScope: scope.Copy()}
}

type marginRouteCandidate struct {
	downGroup string
	priority  int
	weight    float64
	margin    float64
}

type marginEstimateContext struct {
	downstreamRatios map[string]float64
	bindings         []storage.DownstreamKeyBinding
}

func (s *Service) marginEstimateContext(downstreamID uint) (*marginEstimateContext, error) {
	pricingSnapshot, err := s.repo.ActivePriceSnapshot("downstream", downstreamID)
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil
		}
		return nil, err
	}
	bindings, err := s.downRepo.ListKeyBindings(downstreamID)
	if err != nil {
		return nil, err
	}
	if s.nativeEnabled() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		channels, err := s.downstream.ListChannels(ctx)
		if err != nil {
			return nil, err
		}
		bindings = nil
		for _, channel := range channels {
			if channel.Status == 1 && channel.Binding != nil {
				binding := *channel.Binding
				rawGroups, _ := json.Marshal(channel.Groups)
				binding.DownstreamGroups = string(rawGroups)
				binding.DownstreamPriority, binding.DownstreamWeight = channel.Priority, channel.Weight
				bindings = append(bindings, binding)
			}
		}
	}
	if len(bindings) == 0 {
		return nil, nil
	}
	if s.nativeScope != nil {
		bindings = slices.DeleteFunc(bindings, func(binding storage.DownstreamKeyBinding) bool {
			return !s.nativeScope.CanReadBinding(binding.DownstreamID, binding.DownstreamChannelID, binding.UpstreamChannelID)
		})
	}
	downstreamRatios := map[string]float64{}
	_ = json.Unmarshal([]byte(pricingSnapshot.GroupRatiosJSON), &downstreamRatios)
	return &marginEstimateContext{downstreamRatios: downstreamRatios, bindings: bindings}, nil
}

func (s *Service) estimatedExpectedMarginRateForGroup(ctx *marginEstimateContext, group string) *float64 {
	if ctx == nil {
		return nil
	}
	group = strings.TrimSpace(group)
	if group == "" {
		return nil
	}
	candidates := make([]marginRouteCandidate, 0)
	for _, binding := range ctx.bindings {
		if !containsRoutingGroup(binding.DownstreamGroups, group) {
			continue
		}
		upRatio := s.upstreamGroupRatio(binding)
		if upRatio <= 0 {
			continue
		}
		downRatio := ctx.downstreamRatios[group]
		if downRatio <= 0 {
			downRatio = 1
		}
		weight := float64(binding.DownstreamWeight + 10)
		marginRate := 1 - upRatio/downRatio
		if channelCtx, err := s.channels.FindByID(binding.UpstreamChannelID); err == nil {
			marginRate = 1 - connector.ApplyRechargeMultiplier(upRatio/downRatio, channelCtx.RechargeMultiplier, channelCtx.RechargeMultiplierMode)
		}
		candidates = append(candidates, marginRouteCandidate{
			downGroup: group,
			priority:  binding.DownstreamPriority,
			weight:    weight,
			margin:    marginRate,
		})
	}
	return aggregateRouteCandidates(candidates)
}

func (s *Service) estimatedExpectedMarginRateForChannel(ctx *marginEstimateContext, channelID int64) *float64 {
	if ctx == nil || channelID == 0 {
		return nil
	}
	bindingFound := false
	candidates := make([]marginRouteCandidate, 0)
	for _, binding := range ctx.bindings {
		if binding.DownstreamChannelID != channelID {
			continue
		}
		bindingFound = true
		upRatio := s.upstreamGroupRatio(binding)
		if upRatio <= 0 {
			continue
		}
		weight := float64(binding.DownstreamWeight + 10)
		for _, group := range decodeRoutingGroups(binding.DownstreamGroups) {
			downRatio := ctx.downstreamRatios[group]
			if downRatio <= 0 {
				downRatio = 1
			}
			marginRate := 1 - upRatio/downRatio
			if channelCtx, err := s.channels.FindByID(binding.UpstreamChannelID); err == nil {
				marginRate = 1 - connector.ApplyRechargeMultiplier(upRatio/downRatio, channelCtx.RechargeMultiplier, channelCtx.RechargeMultiplierMode)
			}
			candidates = append(candidates, marginRouteCandidate{
				downGroup: group,
				priority:  binding.DownstreamPriority,
				weight:    weight,
				margin:    marginRate,
			})
		}
		break
	}
	if !bindingFound {
		return nil
	}
	return aggregateRouteCandidates(candidates)
}

func decodeRoutingGroups(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var groups []string
	if err := json.Unmarshal([]byte(raw), &groups); err != nil {
		return nil
	}
	out := make([]string, 0, len(groups))
	for _, group := range groups {
		group = strings.TrimSpace(group)
		if group != "" {
			out = append(out, group)
		}
	}
	return out
}

func containsRoutingGroup(raw, target string) bool {
	for _, group := range decodeRoutingGroups(raw) {
		if group == target {
			return true
		}
	}
	return false
}

func aggregateRouteCandidates(candidates []marginRouteCandidate) *float64 {
	if len(candidates) == 0 {
		return nil
	}
	maxPriority := candidates[0].priority
	for _, candidate := range candidates[1:] {
		if candidate.priority > maxPriority {
			maxPriority = candidate.priority
		}
	}
	totalWeight := 0.0
	totalMargin := 0.0
	for _, candidate := range candidates {
		if candidate.priority != maxPriority {
			continue
		}
		totalWeight += candidate.weight
		totalMargin += candidate.weight * candidate.margin
	}
	if totalWeight <= 0 {
		return nil
	}
	value := totalMargin / totalWeight
	return &value
}

func (s *Service) Trend(start, end time.Time, interval string) ([]TrendPoint, error) {
	item, err := s.downstream.Get()
	if err != nil {
		return nil, err
	}
	rows, err := s.repo.AggregateFactsByBucket(item.ID, start, end)
	if err != nil {
		return nil, err
	}
	groups := make(map[time.Time]storage.MarginAggregate)
	for _, row := range rows {
		key := intervalStart(row.BucketStart, interval)
		aggregate := storage.MarginAggregateFromRow(storage.MarginAggregateRow{
			Revenue: row.Revenue, ExpectedRevenue: row.ExpectedRevenue, ExpectedCost: row.ExpectedCost,
			CoveredRevenue: row.CoveredRevenue, CoveredCost: row.CoveredCost, QualityRank: row.QualityRank,
			Pending: row.Pending, UpdatedAt: row.UpdatedAt,
		})
		if current, ok := groups[key]; ok {
			groups[key] = storage.CombineMarginAggregates(current, aggregate)
		} else {
			groups[key] = aggregate
		}
	}
	keys := make([]time.Time, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].Before(keys[j]) })
	out := make([]TrendPoint, 0, len(keys))
	for _, key := range keys {
		pointEnd := key.Add(time.Hour)
		if interval == "day" {
			pointEnd = key.AddDate(0, 0, 1)
		} else if interval == "week" {
			pointEnd = key.AddDate(0, 0, 7)
		}
		out = append(out, TrendPoint{MarginAggregate: groups[key], Start: key, End: pointEnd})
	}
	return out, nil
}

func (s *Service) Breakdown(scope string, start, end time.Time, page, pageSize int, sortValue string) (*Breakdown, error) {
	item, err := s.downstream.Get()
	if err != nil {
		return nil, err
	}
	var rows []storage.MarginAggregateRow
	if scope == "channel" {
		rows, err = s.repo.AggregateFactsByChannel(item.ID, start, end)
	} else {
		rows, err = s.repo.AggregateFactsByGroup(item.ID, start, end)
	}
	if err != nil {
		return nil, err
	}
	estimateCtx, err := s.marginEstimateContext(item.ID)
	if err != nil {
		return nil, err
	}
	items := make([]BreakdownItem, 0, len(rows))
	for _, row := range rows {
		name := row.Name
		if strings.TrimSpace(name) == "" {
			name = "未分组"
		}
		breakdownItem := BreakdownItem{ID: row.Key, Name: name, MarginAggregate: storage.MarginAggregateFromRow(row)}
		if scope == "channel" {
			if channelID, parseErr := strconv.ParseInt(row.Key, 10, 64); parseErr == nil {
				breakdownItem.EstimatedExpectedMarginRate = s.estimatedExpectedMarginRateForChannel(estimateCtx, channelID)
			}
		} else {
			breakdownItem.EstimatedExpectedMarginRate = s.estimatedExpectedMarginRateForGroup(estimateCtx, row.Key)
		}
		items = append(items, breakdownItem)
	}
	sort.SliceStable(items, func(i, j int) bool {
		left, right := marginValue(items[i].GrossMarginRate), marginValue(items[j].GrossMarginRate)
		if sortValue == "margin_desc" {
			return left > right
		}
		return left < right
	})
	if page < 1 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 20
	}
	total := len(items)
	from := (page - 1) * pageSize
	if from > total {
		from = total
	}
	to := from + pageSize
	if to > total {
		to = total
	}
	return &Breakdown{Items: items[from:to], Total: total, Page: page, PageSize: pageSize}, nil
}

func (s *Service) Detail(scope, id string, start, end time.Time) ([]storage.MarginFact, error) {
	item, err := s.downstream.Get()
	if err != nil {
		return nil, err
	}
	return s.repo.ListFactsForDimension(item.ID, scope, id, start, end)
}

func (s *Service) Jobs() ([]storage.MarginJobState, error) { return s.repo.ListJobs() }

func (s *Service) DeleteFactsBefore(cutoff time.Time) (int64, error) {
	return s.repo.DeleteFactsBefore(cutoff)
}

func intervalStart(value time.Time, interval string) time.Time {
	local := value.In(shanghai)
	switch interval {
	case "week":
		day := dayStart(local)
		return day.AddDate(0, 0, -int((day.Weekday()+6)%7))
	case "day":
		return dayStart(local)
	default:
		return local.Truncate(time.Hour)
	}
}

func marginValue(value *float64) float64 {
	if value == nil {
		return -math.MaxFloat64
	}
	return *value
}
