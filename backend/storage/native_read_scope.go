package storage

import (
	"slices"
	"strconv"

	"gorm.io/gorm"
)

// NativeReadScope is a request-local restriction. Nil means the original
// repository; an empty ID set means no access, never an unrestricted query.
// Gateway IDs only refer to the confirmed native downstream.
type NativeReadScope struct {
	UpstreamIDs  []uint
	GatewayIDs   []int64
	DownstreamID uint
	AllUpstreams bool
}

// Health events carry the original downstream/account namespace. Old events
// without that evidence remain readable with full scope, not with partial
// scope. All predicates run before COUNT and pagination.
func (s *NativeReadScope) events(q *gorm.DB) *gorm.DB {
	if s == nil {
		return q
	}
	ids := make([]string, len(s.UpstreamIDs))
	for i, id := range s.UpstreamIDs {
		ids[i] = strconv.FormatUint(uint64(id), 10)
	}
	local := make([]string, len(s.GatewayIDs))
	for i, id := range s.GatewayIDs {
		local[i] = strconv.FormatInt(id, 10)
	}
	down, upstream := eventJSONValue(q, "downstream_id"), eventJSONValue(q, "upstream_channel_id")
	return q.Where("(aggregate_type = ? AND aggregate_id IN ?) OR (aggregate_type = ? AND aggregate_id IN ? AND type = ? AND source = ? AND "+down+" = ? AND ("+upstream+" = ? OR "+upstream+" IN ?))",
		"channel", ids, "downstream_channel", local, "health.channel.state_changed", "health", strconv.FormatUint(uint64(s.DownstreamID), 10), "0", ids)
}

func eventJSONValue(q *gorm.DB, field string) string {
	switch q.Dialector.Name() {
	case "postgres":
		return "(CAST(data_json AS JSONB)->>'" + field + "')"
	case "mysql":
		return "JSON_UNQUOTE(JSON_EXTRACT(data_json, '$." + field + "'))"
	default:
		return "CAST(json_extract(data_json, '$." + field + "') AS TEXT)"
	}
}

func (s NativeReadScope) Copy() *NativeReadScope {
	return &NativeReadScope{UpstreamIDs: slices.Clone(s.UpstreamIDs), GatewayIDs: slices.Clone(s.GatewayIDs), DownstreamID: s.DownstreamID, AllUpstreams: s.AllUpstreams}
}

func (s *NativeReadScope) upstream(q *gorm.DB, column string, unknown bool) *gorm.DB {
	if s == nil || s.AllUpstreams {
		return q
	}
	if unknown {
		return q.Where("("+column+" = 0 OR "+column+" IN ?)", s.UpstreamIDs)
	}
	return q.Where(column+" IN ?", s.UpstreamIDs)
}

func (s *NativeReadScope) gateway(q *gorm.DB) *gorm.DB {
	if s == nil {
		return q
	}
	if s.DownstreamID == 0 {
		return q.Where("1 = 0")
	}
	return q.Where("downstream_id = ? AND downstream_channel_id IN ?", s.DownstreamID, s.GatewayIDs)
}

func (s *NativeReadScope) targets(q *gorm.DB) *gorm.DB {
	return s.upstream(s.gateway(q), "upstream_channel_id", true)
}

func (s *NativeReadScope) facts(q *gorm.DB) *gorm.DB {
	return s.upstream(s.gateway(q), "upstream_channel_id", true)
}

func (s *NativeReadScope) CanReadBinding(downstreamID uint, gatewayID int64, upstreamID uint) bool {
	return s == nil || (s.DownstreamID != 0 && downstreamID == s.DownstreamID && slices.Contains(s.GatewayIDs, gatewayID) && slices.Contains(s.UpstreamIDs, upstreamID))
}

func (r *Rates) WithNativeReadScope(scope NativeReadScope) *Rates {
	copy := *r
	copy.nativeScope = scope.Copy()
	return &copy
}

func (r *Health) WithNativeReadScope(scope NativeReadScope) *Health {
	return &Health{db: r.db, nativeScope: scope.Copy(), readOnly: r.readOnly}
}

func (r *Margins) WithNativeReadScope(scope NativeReadScope) *Margins {
	return &Margins{db: r.db, nativeScope: scope.Copy()}
}

func (r *Rates) applyReadScope(q *gorm.DB, scope RateScope, channelExpr, groupIDExpr, groupNameExpr string) *gorm.DB {
	if scope != RateScopeBound {
		return applyRateScope(q, scope, channelExpr, groupIDExpr, groupNameExpr)
	}
	if r.nativeScope != nil && r.nativeScope.DownstreamID == 0 {
		return q.Where("1 = 0")
	}
	manual := r.currentBindings(r.nativeScope.gateway(r.db.Table("downstream_key_bindings AS b")), "b.downstream_id", "b.downstream_channel_id").Select("1").
		Where("b.upstream_channel_id = " + channelExpr + " AND ((" + groupIDExpr + " IS NOT NULL AND b.upstream_group_id = " + groupIDExpr + ") OR (b.upstream_group_id IS NULL AND b.upstream_key_group = " + groupNameExpr + "))")
	legacy := r.currentBindings(r.nativeScope.gateway(r.db.Table("downstream_channel_bindings AS b")), "b.downstream_id", "b.downstream_channel_id").Select("1").
		Where("b.channel_id = "+channelExpr+" AND b.group_name = "+groupNameExpr+" AND b.active = ?", true)
	native := r.nativeRateAssociations().Select("1").
		Where("a.upstream_channel_id = " + channelExpr + " AND a.group_name = " + groupNameExpr)
	return q.Where("(EXISTS (?) OR EXISTS (?) OR EXISTS (?))", manual, legacy, native)
}

// Every observation query also restricts historical ownership. A visible
// channel may have belonged to an account outside today's user's scope.
func (r *Health) scopedObservations(q *gorm.DB) *gorm.DB {
	if r.nativeScope == nil {
		return q
	}
	targets := r.nativeScope.targets(r.db.Model(&HealthTarget{})).Select("id")
	return r.nativeScope.upstream(q.Where("target_id IN (?)", targets), "upstream_channel_id", true)
}
