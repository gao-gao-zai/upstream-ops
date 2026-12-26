package margin

import (
	"context"
	"errors"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
)

func (s *Service) nativeEnabled() bool {
	source, ok := s.downstream.(interface{ NativeDataEnabled() bool })
	return ok && source.NativeDataEnabled()
}

type nativeFactKey struct {
	factKey
	usageKey
}
type nativeCostBucket struct {
	usageKey
	unix int64
}

// Ephemeral bindings adapt observations to the original usage collector. They
// never enter the legacy binding table or select a key from an array position.
func nativeCollectionBindings(id uint, channels []downstream.RemoteChannel) []storage.DownstreamKeyBinding {
	out := []storage.DownstreamKeyBinding{}
	seen := map[usageKey]bool{}
	now := time.Now()
	for _, channel := range channels {
		items := []storage.DownstreamKeyBinding{}
		if channel.Binding != nil && !channel.NativeBinding && channel.Binding.UpstreamKeyID > 0 {
			items = append(items, *channel.Binding)
		}
		associations := channel.NativeCostAssociations
		if associations == nil {
			associations = channel.NativeAssociations
		}
		for _, row := range associations {
			if !row.Active || row.UpstreamChannelID == 0 || row.UpstreamKeyID <= 0 || row.Reason != "matched" || row.ValidUntil == nil || !row.ValidUntil.After(now) {
				continue
			}
			items = append(items, storage.DownstreamKeyBinding{DownstreamID: id, DownstreamChannelID: channel.ID, DownstreamChannelName: channel.Name, UpstreamChannelID: row.UpstreamChannelID, UpstreamChannelName: row.UpstreamChannelName, UpstreamKeyID: row.UpstreamKeyID, UpstreamKeyName: row.UpstreamKeyName, UpstreamKeyGroup: row.GroupName, UpstreamRatio: row.Ratio})
		}
		for _, item := range items {
			key := usageKey{item.UpstreamChannelID, item.UpstreamKeyID}
			if key.account == 0 || key.key <= 0 || seen[key] {
				continue
			}
			seen[key] = true
			out = append(out, item)
		}
	}
	return out
}

func (s *Service) settleNative(ctx context.Context, item *storage.Downstream, pricing *downstream.MarginPricing, logs []downstream.MarginLog, start, end, readThrough time.Time, backfill bool) error {
	if readThrough.After(end) {
		// Local evidence spans the lag. Only the target hour can contribute
		// revenue, trigger supplier reads or replace previously settled rows.
		target := make([]downstream.MarginLog, 0)
		for _, entry := range logs {
			if !entry.NativeCoverageComplete {
				return errors.New("原生请求日志覆盖不完整，保留原结算结果")
			}
			if entry.CreatedAt.Before(end) {
				target = append(target, entry)
			}
		}
		logs = target
	}
	requests, err := nativeRevenue(item.ID, pricing, logs, start, readThrough)
	if err != nil {
		return err
	}
	usageByKey, sources, err := s.nativeUsage(ctx, requests, start, end)
	if err != nil {
		return err
	}
	out, err := requests.allocateCosts(usageByKey, nativeRecharges(logs), backfill)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.repo.ReplaceNativeFacts(item.ID, start, end, readThrough, out); err != nil {
		return err
	}
	if s.log != nil {
		s.log.Info("native margin allocation evidence", "start", start, "end", end, "read_through", readThrough,
			"unattributed_hours", len(requests.unknownHours), "unattributed_requests", requests.unknownCount,
			"missing_identity_requests", requests.missingIdentity, "key_sources", sources, "key_hours", requests.outcomes)
	}
	return nil
}

type nativeRequests struct {
	facts           map[nativeFactKey]*storage.MarginFact
	quotes          map[*storage.MarginFact]nativeHourlyQuote
	keyChannels     map[usageKey]map[int64]bool
	costAccounts    map[nativeCostBucket]string
	unknownHours    map[int64]bool
	unknownCount    int
	missingIdentity int
	unproven        map[nativeCostBucket]bool
	outcomes        map[string]int
}

func nativeRevenue(downstreamID uint, pricing *downstream.MarginPricing, logs []downstream.MarginLog, start, end time.Time) (*nativeRequests, error) {
	if pricing == nil || !finiteNonNegative(pricing.QuotaPerUnit) || pricing.QuotaPerUnit <= 0 {
		return nil, errors.New("原生毛利计费单位不可用")
	}
	requests := &nativeRequests{
		facts:        map[nativeFactKey]*storage.MarginFact{},
		quotes:       map[*storage.MarginFact]nativeHourlyQuote{},
		keyChannels:  map[usageKey]map[int64]bool{},
		costAccounts: map[nativeCostBucket]string{},
		unknownHours: map[int64]bool{},
		unproven:     map[nativeCostBucket]bool{},
	}
	partial := false
	ordinary := map[nativeCostBucket]bool{}
	for _, entry := range logs {
		if entry.CreatedAt.Before(start) || !entry.CreatedAt.Before(end) {
			continue
		}
		if !finiteNonNegative(entry.Quota) {
			return nil, errors.New("原生毛利日志配额无效")
		}
		partial = partial || !entry.NativeCoverageComplete
		key := nativeFactKey{factKey: logFactKey(entry)}
		binding := entry.NativeBinding
		// Only request-time bindings can establish historical usage.
		if binding != nil && binding.DownstreamID == downstreamID && binding.DownstreamChannelID == entry.ChannelID && binding.UpstreamChannelID != 0 && binding.UpstreamKeyID > 0 {
			key.usageKey = usageKey{binding.UpstreamChannelID, binding.UpstreamKeyID}
			bucket := nativeCostBucket{key.usageKey, key.bucket.Unix()}
			if !entry.NativeCostIsolated {
				requests.unproven[bucket] = true
			}
			if requests.keyChannels[key.usageKey] == nil {
				requests.keyChannels[key.usageKey] = map[int64]bool{}
			}
			if version := entry.NativeCostAccountVersion; version != "" {
				if old := requests.costAccounts[bucket]; ordinary[bucket] || old != "" && old != version {
					version = "conflict"
				}
				requests.costAccounts[bucket] = version
			} else {
				ordinary[bucket] = true
				requests.keyChannels[key.usageKey][entry.ChannelID] = true
				if requests.costAccounts[bucket] != "" {
					requests.costAccounts[bucket] = "conflict"
				}
			}
		} else {
			binding = nil
			requests.unknownHours[key.bucket.Unix()] = true
			requests.unknownCount++
			if entry.NativeIdentityMissing {
				requests.missingIdentity++
			}
		}
		fact := requests.facts[key]
		if fact == nil {
			fact = key.newFact(downstreamID, end, storage.NativeRatioCalculation, binding)
			requests.facts[key] = fact
		}
		revenue := addRevenue(fact, entry, pricing.QuotaPerUnit)
		q := requests.quotes[fact]
		q.count++
		// Only a reconciliation which actually read the following lag
		// window can detect requests completed across the hour boundary.
		q.incomplete = q.incomplete || entry.NativeAuditBasis == "" || q.count > 1 && q.basis != entry.NativeAuditBasis ||
			key.bucket.Before(start) || key.bucket.Add(time.Hour+storage.MarginAuditLag).After(end) || revenue <= 0
		q.basis = entry.NativeAuditBasis
		requests.quotes[fact] = q
		// An old gateway without billing evidence and future unknown categories
		// are both unpriced. Preserve income and independently observed bills.
		if entry.NativeBillingBasis != "token" {
			fact.CalculationVersion = storage.NativeNonRatioCalculation
			continue
		}
		if binding != nil && finiteNonNegative(binding.UpstreamRatio) && entry.NativeGroupRatio != nil && finiteNonNegative(*entry.NativeGroupRatio) && *entry.NativeGroupRatio > 0 {
			raw := revenue * binding.UpstreamRatio / *entry.NativeGroupRatio
			cost := connector.ApplyRechargeMultiplier(raw, entry.NativeRechargeMultiplier, entry.NativeRechargeMode)
			if finiteNonNegative(cost) {
				q.raw += raw
				q.incomplete = q.incomplete || raw <= 0
				requests.quotes[fact] = q
				fact.ExpectedRevenue += revenue
				fact.ExpectedCost += cost
			}
		}
	}
	// A gap cannot safely replace a previously settled window with partial data.
	if partial {
		return nil, errors.New("原生请求日志覆盖不完整，保留原结算结果")
	}
	return requests, nil
}

type accountUsageSource interface {
	GetMarginUsageByKey(context.Context, uint, string, time.Time, time.Time, []int64) (map[int64]*connector.MarginUsageResult, error)
}

// Sub2API's existing single-key bill reader pins the supplier identity
// before and after authentication, like the NewAPI batch path.
type versionedUsageSource interface {
	GetProbeUsageForKey(context.Context, uint, string, connector.MarginUsageQuery) (*connector.MarginUsageResult, error)
}

func (s *Service) nativeUsage(ctx context.Context, requests *nativeRequests, start, end time.Time) (map[usageKey]bindingUsage, map[string]int, error) {
	usage := make(map[usageKey]bindingUsage, len(requests.keyChannels))
	sources := map[string]int{}
	accounts := map[uint][]int64{}
	costVersions := map[usageKey]map[string]bool{}
	for bucket, version := range requests.costAccounts {
		if costVersions[bucket.usageKey] == nil {
			costVersions[bucket.usageKey] = map[string]bool{}
		}
		costVersions[bucket.usageKey][version] = true
	}
	for key, channels := range requests.keyChannels {
		if len(channels) > 1 {
			sources["shared_key"]++
			usage[key] = bindingUsage{quality: storage.MarginQualityUnavailable}
			continue
		}
		accounts[key.account] = append(accounts[key.account], key.key)
	}
	batch, canBatch := s.upstream.(accountUsageSource)
	for id, keys := range accounts {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		account, err := s.channels.FindByID(id)
		if err != nil {
			sources["account_unavailable"] += len(keys)
			for _, key := range keys {
				usage[usageKey{id, key}] = bindingUsage{quality: storage.MarginQualityIncomplete}
			}
			continue
		}
		grouped := canBatch && account.Type == storage.ChannelTypeNewAPI
		pinned, canPin := s.upstream.(versionedUsageSource)
		version := storage.NativeAccountVersion(account)
		canVerify := account.MonitorEnabled && (grouped || canPin && account.Type == storage.ChannelTypeSub2API)
		valid := keys[:0]
		for _, key := range keys {
			k := usageKey{id, key}
			if len(requests.keyChannels[k]) == 0 && !(canVerify && costVersions[k][version]) {
				sources["cost_account_unverified"]++
				usage[k] = bindingUsage{quality: storage.MarginQualityIncomplete}
				continue
			}
			valid = append(valid, key)
		}
		keys = valid
		if len(keys) == 0 {
			continue
		}
		var results map[int64]*connector.MarginUsageResult
		if grouped {
			results, err = batch.GetMarginUsageByKey(ctx, id, storage.ProbeAccountVersion(account), start, end, keys)
			if err != nil {
				// Never retry an uncertain page once per key.
				results = nil
			}
		}
		for _, key := range keys {
			k := usageKey{id, key}
			costRead := canVerify && costVersions[k][version]
			result := results[key]
			if !grouped {
				query := connector.MarginUsageQuery{Start: start, End: end, KeyID: key}
				if costRead {
					result, err = pinned.GetProbeUsageForKey(ctx, id, storage.ProbeAccountVersion(account), query)
				} else {
					result, err = s.upstream.GetMarginUsage(ctx, id, query)
				}
				if err != nil {
					result = nil
				}
			}
			receipt := costRead && result != nil && result.AuditReady && result.CumulativeUsage == nil && !result.UnstableRecords
			if len(requests.keyChannels[k]) == 0 && !receipt {
				sources["cost_receipt_unverified"]++
				usage[k] = bindingUsage{quality: storage.MarginQualityIncomplete}
				continue
			}
			value, source, err := s.nativeUsageResult(k, result, start, end)
			if err != nil {
				return nil, nil, err
			}
			if receipt {
				value.costAccount = version
			}
			usage[k] = value
			sources[source]++
		}
	}
	return usage, sources, ctx.Err()
}

func (s *Service) nativeUsageResult(key usageKey, result *connector.MarginUsageResult, start, end time.Time) (bindingUsage, string, error) {
	incomplete := bindingUsage{quality: storage.MarginQualityIncomplete}
	if result == nil {
		return incomplete, "usage_unavailable", nil
	}
	if result.UnstableRecords {
		return incomplete, "unstable_records", nil
	}
	if result.CumulativeUsage == nil {
		return nativeRecords(result, start, end), "records", nil
	}
	samples, err := s.repo.KeyUsageWindow(key.account, key.key, start, end)
	if err != nil {
		return bindingUsage{}, "", err
	}
	return cumulativeUsage(samples, start, end), "cumulative", nil
}

func nativeRecords(result *connector.MarginUsageResult, start, end time.Time) bindingUsage {
	if !finiteNonNegative(result.QuotaPerUnit) || result.QuotaPerUnit <= 0 {
		return bindingUsage{quality: storage.MarginQualityIncomplete}
	}
	usage := bindingUsage{byBucket: make(map[time.Time]hourlyCharge), quality: storage.MarginQualityExact}
	if result.AuditReady {
		usage.auditCounts = make(map[time.Time]int)
	}
	for _, record := range result.Records {
		if record.CreatedAt.Before(start) || !record.CreatedAt.Before(end) {
			continue
		}
		if !finiteNonNegative(record.Quota) {
			usage.quality = storage.MarginQualityIncomplete
			continue
		}
		usage.addRecord(record.CreatedAt, record.Quota/result.QuotaPerUnit, record.Quota)
		if usage.auditCounts != nil {
			usage.auditCounts[record.CreatedAt.In(shanghai).Truncate(time.Hour)]++
		}
	}
	return usage
}

type nativeRecharge struct {
	multiplier *float64
	mode       string
	conflict   bool
}

// Different settings inside the same supplier bucket preclude exact allocation.
func nativeRecharges(logs []downstream.MarginLog) map[nativeCostBucket]nativeRecharge {
	recharges := map[nativeCostBucket]nativeRecharge{}
	for _, entry := range logs {
		binding := entry.NativeBinding
		if binding == nil {
			continue
		}
		key := nativeCostBucket{usageKey{binding.UpstreamChannelID, binding.UpstreamKeyID}, entry.CreatedAt.In(shanghai).Truncate(time.Hour).Unix()}
		old, exists := recharges[key]
		same := old.multiplier == nil && entry.NativeRechargeMultiplier == nil || old.multiplier != nil && entry.NativeRechargeMultiplier != nil && *old.multiplier == *entry.NativeRechargeMultiplier
		recharges[key] = nativeRecharge{entry.NativeRechargeMultiplier, entry.NativeRechargeMode, old.conflict || exists && (!same || old.mode != entry.NativeRechargeMode)}
	}
	return recharges
}

func (requests *nativeRequests) allocateCosts(usageByKey map[usageKey]bindingUsage, recharges map[nativeCostBucket]nativeRecharge, backfill bool) ([]storage.MarginFact, error) {
	byBucket := map[nativeCostBucket][]*storage.MarginFact{}
	for key, fact := range requests.facts {
		if key.account != 0 {
			bucket := nativeCostBucket{key.usageKey, key.bucket.Unix()}
			byBucket[bucket] = append(byBucket[bucket], fact)
		}
	}
	requests.outcomes = map[string]int{}
	for key, rows := range byBucket {
		ambiguous := requests.unknownHours[key.unix] && requests.unproven[key]
		usage := usageByKey[key.usageKey]
		// A negative ownership proof cannot supply a missing bill. The
		// legacy backfill fallback is only valid outside mixed hours.
		if _, observed := usage.byBucket[rows[0].BucketStart]; !observed && requests.unknownHours[key.unix] && usage.allowsEstimate() {
			usage.quality = storage.MarginQualityIncomplete
		}
		outcome := allocateNativeCost(rows, usage, recharges[key], ambiguous, backfill)
		if outcome == string(storage.MarginQualityExact) {
			requests.checkHourlyQuote(rows, usage.auditCounts[rows[0].BucketStart], recharges[key])
		}
		if version := requests.costAccounts[key]; version != "" {
			// Missing or unstable supplier pages are not counterevidence.
			// A local ownership conflict is independent of supplier access.
			contradicted := ambiguous || version == "conflict" || recharges[key].conflict
			billed := usage.auditCounts[rows[0].BucketStart]
			if version != usage.costAccount {
				outcome = "cost_account_unverified"
			} else if usage.quality == storage.MarginQualityExact && usage.auditCounts != nil && billed == 0 {
				// A complete, pinned read with no charges contradicts the local
				// requests even though there is no cost to allocate for this hour.
				contradicted = true
			}
			outcome = requests.finishCostOnly(rows, billed, outcome, contradicted, backfill)
		}
		requests.outcomes[outcome]++
	}

	out := make([]storage.MarginFact, 0, len(requests.facts))
	for _, fact := range requests.facts {
		if !finiteNonNegative(fact.Revenue) || !finiteNonNegative(fact.ExpectedCost) || !finiteNonNegative(fact.Cost) {
			return nil, errors.New("原生毛利数值超出范围")
		}
		out = append(out, *fact)
	}
	storage.SortMarginFactsForStableOutput(out)
	return out, nil
}

// Legacy readers know neither this quality nor a price estimate for it.
// Keep the quote private and require one complete, stable key-hour receipt
// even for media. A media receipt can report payment but never a token rate.
func (requests *nativeRequests) finishCostOnly(rows []*storage.MarginFact, billed int, outcome string, contradicted, backfill bool) string {
	verified := outcome == string(storage.MarginQualityExact) && billed > 0
	// A complete, pinned, nonempty receipt is comparable. Even if no
	// receipt is available, a later cross-hour request can invalidate the
	// local basis. The repository also requires a full review window.
	comparable := verified
	basis := requests.quotes[rows[0]].basis
	count := 0
	for _, f := range rows {
		q := requests.quotes[f]
		count += q.count
		contradicted = contradicted || q.incomplete || q.basis != basis || basis == ""
		verified = verified && !contradicted && q.count > 0 &&
			f.SettlementStatus == "settled" && f.Cost > 0 && f.Revenue > 0 &&
			(f.CalculationVersion == storage.NativeNonRatioCalculation || f.AuditQuote != nil)
	}
	verified = verified && count == billed
	for _, f := range rows {
		f.ExpectedCost, f.ExpectedRevenue = 0, 0
		if verified {
			f.Quality = storage.MarginQualityCostOnly
		} else {
			f.Cost, f.UpstreamQuota, f.Quality, f.AuditQuote = 0, 0, storage.MarginQualityIncomplete, nil
			if !backfill {
				f.CostEvidenceContradicted = contradicted || comparable
				f.CostReviewRequests = count
			}
		}
	}
	if verified {
		return string(storage.MarginQualityCostOnly)
	}
	return "cost_receipt_unverified"
}

type nativeHourlyQuote struct {
	basis      string
	raw        float64
	count      int
	incomplete bool
}

// The supplier cost is converted once per key-hour. Match that rounding
// boundary separately without changing the existing planner's inputs.
func (requests *nativeRequests) checkHourlyQuote(rows []*storage.MarginFact, billed int, recharge nativeRecharge) {
	if billed <= 0 || recharge.multiplier != nil && (!finiteNonNegative(*recharge.multiplier) || *recharge.multiplier <= 0) {
		return
	}
	audit := storage.MarginAuditQuote{Basis: requests.quotes[rows[0]].basis, Dimensions: len(rows), Charges: billed}
	var raw float64
	for _, f := range rows {
		q := requests.quotes[f]
		if q.incomplete || q.basis != audit.Basis || q.count <= 0 || q.raw <= 0 || f.CalculationVersion != storage.NativeRatioCalculation ||
			f.ExpectedRevenue != f.Revenue || f.SettlementStatus != "settled" {
			return
		}
		raw += q.raw
		audit.Requests += q.count
	}
	audit.Expected = connector.ApplyRechargeMultiplier(raw, recharge.multiplier, recharge.mode)
	if !finiteNonNegative(audit.Expected) || audit.Expected <= 0 {
		return
	}
	for _, f := range rows {
		f.AuditQuote = &audit
	}
}

func allocateNativeCost(rows []*storage.MarginFact, usage bindingUsage, recharge nativeRecharge, ambiguous, backfill bool) string {
	usage = usage.forBucket(rows[0].BucketStart, backfill)
	if usage.quality == storage.MarginQualityUnavailable {
		for _, fact := range rows {
			fact.Quality = usage.quality
		}
		return "shared_key"
	}
	charge, observed := usage.byBucket[rows[0].BucketStart]
	cost := charge.cost
	if usage.quality == storage.MarginQualityExact {
		// Native records are rounded once per key and hour.
		cost = connector.ApplyRechargeMultiplier(cost, recharge.multiplier, recharge.mode)
	}
	total := bucketRevenue(rows)
	if ambiguous {
		return "ownership_not_excluded"
	}
	if recharge.conflict || !finiteNonNegative(cost) || total <= 0 {
		return "invalid_allocation"
	}
	if usage.quality == storage.MarginQualityIncomplete {
		return "missing_usage"
	}
	// A supplier hour is allocated in proportion to revenue. If that hour
	// mixes billing units, even its token-only rows cannot independently
	// calibrate the contract. Keep the actual bill and the token estimate.
	mixed := false
	for _, fact := range rows {
		mixed = mixed || fact.CalculationVersion == storage.NativeNonRatioCalculation
	}
	for _, fact := range rows {
		if observed && mixed {
			fact.CalculationVersion = storage.NativeNonRatioCalculation
		}
		if observed {
			fact.Cost, fact.UpstreamQuota = cost*fact.Revenue/total, charge.quota*fact.Revenue/total
			fact.Quality = usage.quality
		} else if usage.allowsEstimate() && fact.CalculationVersion != storage.NativeNonRatioCalculation && fact.ExpectedRevenue == fact.Revenue {
			fact.Cost, fact.Quality = fact.ExpectedCost, usage.quality
		}
		applyBackfillQuality(fact, backfill)
	}
	for _, fact := range rows[1:] {
		if fact.Quality != rows[0].Quality {
			return "partial"
		}
	}
	return string(rows[0].Quality)
}
