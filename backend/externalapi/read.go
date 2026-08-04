package externalapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/health"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

type downstreamView struct {
	ID            uint       `json:"id"`
	Name          string     `json:"name"`
	Type          string     `json:"type"`
	Enabled       bool       `json:"enabled"`
	RemoteVersion string     `json:"remote_version,omitempty"`
	RemoteRole    int        `json:"remote_role,omitempty"`
	LastTestAt    *time.Time `json:"last_test_at,omitempty"`
	LastError     string     `json:"last_error,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
	UpdatedAt     time.Time  `json:"updated_at"`
}

func makeDownstreamView(item *storage.Downstream) downstreamView {
	return downstreamView{
		ID:            item.ID,
		Name:          item.Name,
		Type:          item.Type,
		Enabled:       item.Enabled,
		RemoteVersion: item.RemoteVersion,
		RemoteRole:    item.RemoteRole,
		LastTestAt:    item.LastTestAt,
		LastError:     item.LastError,
		CreatedAt:     item.CreatedAt,
		UpdatedAt:     item.UpdatedAt,
	}
}

type downstreamChannelView struct {
	ID                    int64                         `json:"id"`
	Name                  string                        `json:"name"`
	Type                  int                           `json:"type"`
	Status                int                           `json:"status"`
	Models                string                        `json:"models"`
	Priority              int                           `json:"priority"`
	Weight                int                           `json:"weight"`
	Group                 string                        `json:"group,omitempty"`
	Groups                []string                      `json:"groups,omitempty"`
	DownstreamGroupRatios map[string]float64            `json:"downstream_group_ratios,omitempty"`
	Balance               float64                       `json:"balance"`
	Binding               *storage.DownstreamKeyBinding `json:"binding,omitempty"`
}

func makeDownstreamChannelView(item downstream.RemoteChannel) downstreamChannelView {
	return downstreamChannelView{
		ID:                    item.ID,
		Name:                  item.Name,
		Type:                  item.Type,
		Status:                item.Status,
		Models:                item.Models,
		Priority:              item.Priority,
		Weight:                item.Weight,
		Group:                 item.Group,
		Groups:                item.Groups,
		DownstreamGroupRatios: item.DownstreamGroupRatios,
		Balance:               item.Balance,
		Binding:               item.Binding,
	}
}

type healthOverviewView struct {
	Start                  time.Time                    `json:"start"`
	End                    time.Time                    `json:"end"`
	Summary                healthOverviewSummaryView    `json:"summary"`
	Groups                 []healthGroupView            `json:"groups"`
	Channels               []healthChannelView          `json:"channels"`
	Trend                  []healthTrendPointView       `json:"trend"`
	TotalAvailabilityTrend []healthTrendPointView       `json:"total_availability_trend"`
	ProbeConsumption       probeConsumptionOverviewView `json:"probe_consumption"`
}

type healthOverviewSummaryView struct {
	Healthy      int      `json:"healthy"`
	Degraded     int      `json:"degraded"`
	Open         int      `json:"open"`
	HalfOpen     int      `json:"half_open"`
	Unknown      int      `json:"unknown"`
	ManualOff    int      `json:"manual_off"`
	RequestCount int      `json:"request_count"`
	Availability *float64 `json:"availability,omitempty"`
}

type healthMetricsView struct {
	RequestCount             int      `json:"request_count"`
	SuccessCount             int      `json:"success_count"`
	FailureCount             int      `json:"failure_count"`
	ClientErrorCount         int      `json:"client_error_count"`
	IgnoredErrorCount        int      `json:"ignored_error_count"`
	Availability             *float64 `json:"availability,omitempty"`
	ConservativeAvailability *float64 `json:"conservative_availability,omitempty"`
	TTFTP50MS                *int64   `json:"ttft_p50_ms,omitempty"`
	TTFTP95MS                *int64   `json:"ttft_p95_ms,omitempty"`
	LatencyP50MS             *int64   `json:"latency_p50_ms,omitempty"`
	LatencyP95MS             *int64   `json:"latency_p95_ms,omitempty"`
	OutputTPSP50             *float64 `json:"output_tps_p50,omitempty"`
	OutputTPSP95             *float64 `json:"output_tps_p95,omitempty"`
	PromptTokens             int64    `json:"prompt_tokens"`
	CompletionTokens         int64    `json:"completion_tokens"`
	CacheTokens              int64    `json:"cache_tokens"`
	DownstreamCount          int      `json:"downstream_count"`
	UpstreamCount            int      `json:"upstream_count"`
}

type healthTrendPointView struct {
	Time         time.Time `json:"time"`
	Availability *float64  `json:"availability,omitempty"`
	TTFTP95MS    *int64    `json:"ttft_p95_ms,omitempty"`
	OutputTPSP50 *float64  `json:"output_tps_p50,omitempty"`
	RequestCount int       `json:"request_count"`
}

type healthGroupView struct {
	Key                    string                 `json:"key"`
	Name                   string                 `json:"name"`
	State                  storage.HealthState    `json:"state"`
	Reason                 string                 `json:"reason,omitempty"`
	ObservedAt             *time.Time             `json:"observed_at,omitempty"`
	ChannelCount           int                    `json:"channel_count"`
	EnabledChannelCount    int                    `json:"enabled_channel_count"`
	Healthy                int                    `json:"healthy"`
	Degraded               int                    `json:"degraded"`
	Open                   int                    `json:"open"`
	HalfOpen               int                    `json:"half_open"`
	Unknown                int                    `json:"unknown"`
	ManualOff              int                    `json:"manual_off"`
	PollIntervalMinSeconds int                    `json:"poll_interval_min_seconds"`
	PollIntervalMaxSeconds int                    `json:"poll_interval_max_seconds"`
	Metrics                healthMetricsView      `json:"metrics"`
	Trend                  []healthTrendPointView `json:"trend"`
}

type healthChannelView struct {
	TargetID                 uint                `json:"target_id"`
	DownstreamChannelID      int64               `json:"downstream_channel_id"`
	Name                     string              `json:"name"`
	DownstreamGroups         []string            `json:"downstream_groups"`
	Enabled                  bool                `json:"enabled"`
	RemoteStatus             int                 `json:"remote_status"`
	UpstreamChannelID        uint                `json:"upstream_channel_id"`
	UpstreamChannelName      string              `json:"upstream_channel_name,omitempty"`
	UpstreamGroup            string              `json:"upstream_group,omitempty"`
	State                    storage.HealthState `json:"state"`
	Reason                   string              `json:"reason,omitempty"`
	ObservedAt               *time.Time          `json:"observed_at,omitempty"`
	Metrics                  healthMetricsView   `json:"metrics"`
	DownstreamFailureMatched int                 `json:"downstream_failure_matched"`
}

type probeConsumptionView struct {
	RequestCount     int     `json:"request_count"`
	SuccessCount     int     `json:"success_count"`
	UsageRecordCount int     `json:"usage_record_count"`
	PromptTokens     int64   `json:"prompt_tokens"`
	CompletionTokens int64   `json:"completion_tokens"`
	CacheTokens      int64   `json:"cache_tokens"`
	TotalTokens      int64   `json:"total_tokens"`
	ActualCost       float64 `json:"actual_cost"`
}

type probePlanConsumptionView struct {
	ProbePlanID *uint  `json:"probe_plan_id,omitempty"`
	Name        string `json:"name"`
	probeConsumptionView
}

type probeConsumptionOverviewView struct {
	Total                  probeConsumptionView       `json:"total"`
	Plans                  []probePlanConsumptionView `json:"plans"`
	LegacyObservationCount int                        `json:"legacy_observation_count"`
}

func makeHealthOverviewView(item *health.Overview) healthOverviewView {
	out := healthOverviewView{
		Start: item.Start,
		End:   item.End,
		Summary: healthOverviewSummaryView{
			Healthy: item.Summary.Healthy, Degraded: item.Summary.Degraded,
			Open: item.Summary.Open, HalfOpen: item.Summary.HalfOpen,
			Unknown: item.Summary.Unknown, ManualOff: item.Summary.ManualOff,
			RequestCount: item.Summary.RequestCount, Availability: item.Summary.Availability,
		},
		Trend:                  makeHealthTrendViews(item.Trend),
		TotalAvailabilityTrend: makeHealthTrendViews(item.TotalAvailabilityTrend),
		ProbeConsumption:       makeProbeConsumptionOverviewView(item.ProbeConsumption),
	}
	out.Groups = make([]healthGroupView, 0, len(item.Groups))
	for _, group := range item.Groups {
		out.Groups = append(out.Groups, healthGroupView{
			Key: group.Key, Name: group.Name, State: group.State, Reason: group.Reason,
			ObservedAt: group.ObservedAt, ChannelCount: group.ChannelCount,
			EnabledChannelCount: group.EnabledChannelCount, Healthy: group.Healthy,
			Degraded: group.Degraded, Open: group.Open, HalfOpen: group.HalfOpen,
			Unknown: group.Unknown, ManualOff: group.ManualOff,
			PollIntervalMinSeconds: group.PollIntervalMinSeconds,
			PollIntervalMaxSeconds: group.PollIntervalMaxSeconds,
			Metrics:                makeHealthMetricsView(group.Metrics),
			Trend:                  makeHealthTrendViews(group.Trend),
		})
	}
	out.Channels = make([]healthChannelView, 0, len(item.Channels))
	for _, channel := range item.Channels {
		out.Channels = append(out.Channels, healthChannelView{
			TargetID: channel.Target.ID, DownstreamChannelID: channel.Target.DownstreamChannelID,
			Name: channel.Target.Name, DownstreamGroups: channel.DownstreamGroups,
			Enabled: channel.Target.Enabled, RemoteStatus: channel.Target.RemoteStatus,
			UpstreamChannelID:   channel.Target.UpstreamChannelID,
			UpstreamChannelName: channel.Target.UpstreamChannelName,
			UpstreamGroup:       channel.Target.UpstreamGroup, State: channel.State,
			Reason: channel.Reason, ObservedAt: channel.ObservedAt,
			Metrics:                  makeHealthMetricsView(channel.Metrics),
			DownstreamFailureMatched: channel.DownstreamFailureMatched,
		})
	}
	return out
}

func makeHealthMetricsView(item health.Metrics) healthMetricsView {
	return healthMetricsView{
		RequestCount: item.RequestCount, SuccessCount: item.SuccessCount,
		FailureCount: item.FailureCount, ClientErrorCount: item.ClientErrorCount,
		IgnoredErrorCount: item.IgnoredErrorCount, Availability: item.Availability,
		ConservativeAvailability: item.ConservativeAvailability,
		TTFTP50MS:                item.TTFTP50MS, TTFTP95MS: item.TTFTP95MS,
		LatencyP50MS: item.LatencyP50MS, LatencyP95MS: item.LatencyP95MS,
		OutputTPSP50: item.OutputTPSP50, OutputTPSP95: item.OutputTPSP95,
		PromptTokens: item.PromptTokens, CompletionTokens: item.CompletionTokens,
		CacheTokens: item.CacheTokens, DownstreamCount: item.DownstreamCount,
		UpstreamCount: item.UpstreamCount,
	}
}

func makeHealthTrendViews(items []health.TrendPoint) []healthTrendPointView {
	out := make([]healthTrendPointView, 0, len(items))
	for _, item := range items {
		out = append(out, healthTrendPointView{
			Time: item.Time, Availability: item.Availability, TTFTP95MS: item.TTFTP95MS,
			OutputTPSP50: item.OutputTPSP50, RequestCount: item.RequestCount,
		})
	}
	return out
}

func makeProbeConsumptionView(item health.ProbeConsumption) probeConsumptionView {
	return probeConsumptionView{
		RequestCount: item.RequestCount, SuccessCount: item.SuccessCount,
		UsageRecordCount: item.UsageRecordCount,
		PromptTokens:     item.PromptTokens, CompletionTokens: item.CompletionTokens,
		CacheTokens: item.CacheTokens, TotalTokens: item.TotalTokens,
		ActualCost: item.ActualCost,
	}
}

func makeProbeConsumptionOverviewView(item health.ProbeConsumptionOverview) probeConsumptionOverviewView {
	out := probeConsumptionOverviewView{
		Total:                  makeProbeConsumptionView(item.Total),
		LegacyObservationCount: item.LegacyObservationCount,
		Plans:                  make([]probePlanConsumptionView, 0, len(item.Plans)),
	}
	for _, plan := range item.Plans {
		out.Plans = append(out.Plans, probePlanConsumptionView{
			ProbePlanID:          plan.ProbePlanID,
			Name:                 plan.Name,
			probeConsumptionView: makeProbeConsumptionView(plan.ProbeConsumption),
		})
	}
	return out
}

func (s *Server) serveDownstream(w http.ResponseWriter, request *http.Request) {
	if !ensureGET(w, request) {
		return
	}
	if _, ok := s.requireScope(w, request, ScopeDownstreamRead); !ok {
		return
	}
	if s.downstreamReader == nil {
		http.Error(w, "external API read service unavailable", http.StatusServiceUnavailable)
		return
	}
	item, err := s.downstreamReader.Get()
	if errors.Is(err, gorm.ErrRecordNotFound) {
		writeJSON(w, http.StatusOK, map[string]any{"data": nil})
		return
	}
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": makeDownstreamView(item)})
}

func (s *Server) serveDownstreamChannels(w http.ResponseWriter, request *http.Request) {
	if !ensureGET(w, request) {
		return
	}
	if _, ok := s.requireScope(w, request, ScopeDownstreamRead); !ok {
		return
	}
	if s.downstreamReader == nil {
		http.Error(w, "external API read service unavailable", http.StatusServiceUnavailable)
		return
	}
	items, err := s.downstreamReader.ListChannels(request.Context())
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, err)
		return
	}
	out := make([]downstreamChannelView, 0, len(items))
	for _, item := range items {
		out = append(out, makeDownstreamChannelView(item))
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": out})
}

func (s *Server) serveRateGroups(w http.ResponseWriter, request *http.Request) {
	if !ensureGET(w, request) {
		return
	}
	if _, ok := s.requireScope(w, request, ScopeRatesRead); !ok {
		return
	}
	if s.ratesReader == nil {
		http.Error(w, "external API read service unavailable", http.StatusServiceUnavailable)
		return
	}
	scope, err := storage.ParseRateScope(request.URL.Query().Get("scope"))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	items, err := s.ratesReader.ListRateGroups(scope)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": items})
}

func (s *Server) serveRateChanges(w http.ResponseWriter, request *http.Request) {
	if !ensureGET(w, request) {
		return
	}
	if _, ok := s.requireScope(w, request, ScopeRatesRead); !ok {
		return
	}
	if s.ratesReader == nil {
		http.Error(w, "external API read service unavailable", http.StatusServiceUnavailable)
		return
	}
	scope, err := storage.ParseRateScope(request.URL.Query().Get("scope"))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	page, pageSize, err := parseExternalPage(request)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	channelID, err := parseExternalChannelID(request.URL.Query().Get("channel_id"))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	items, total, err := s.ratesReader.ListChangeViewsPage(channelID, scope, page, pageSize)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	pages := 1
	if total > 0 {
		pages = int((total + int64(pageSize) - 1) / int64(pageSize))
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": map[string]any{
		"items": items, "total": total, "page": page, "page_size": pageSize, "pages": pages,
	}})
}

func (s *Server) serveHealthOverview(w http.ResponseWriter, request *http.Request) {
	if !ensureGET(w, request) {
		return
	}
	if _, ok := s.requireScope(w, request, ScopeHealthRead); !ok {
		return
	}
	if s.healthReader == nil {
		http.Error(w, "external API read service unavailable", http.StatusServiceUnavailable)
		return
	}
	start, end, err := parseExternalHealthRange(request)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err)
		return
	}
	item, err := s.healthReader.Overview(start, end)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": makeHealthOverviewView(item)})
}

func (s *Server) requireScope(w http.ResponseWriter, request *http.Request, scope string) (*AuthorizedClient, bool) {
	if s.auth == nil {
		http.Error(w, "external API unavailable", http.StatusServiceUnavailable)
		return nil, false
	}
	authorized, err := s.auth.Authenticate(request.Header.Get("Authorization"))
	if err != nil {
		w.Header().Set("WWW-Authenticate", "Bearer")
		if errors.Is(err, ErrUnauthorized) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
		} else {
			http.Error(w, "external API unavailable", http.StatusServiceUnavailable)
		}
		return nil, false
	}
	if !contains(authorized.Permissions.Scopes, scope) {
		http.Error(w, "scope required", http.StatusForbidden)
		return nil, false
	}
	return authorized, true
}

func ensureGET(w http.ResponseWriter, request *http.Request) bool {
	if request.Method == http.MethodGet {
		return true
	}
	w.Header().Set("Allow", http.MethodGet)
	http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	return false
}

func parseExternalPage(request *http.Request) (int, int, error) {
	page, pageSize := 1, 20
	var err error
	if value := strings.TrimSpace(request.URL.Query().Get("page")); value != "" {
		page, err = strconv.Atoi(value)
		if err != nil || page < 1 {
			return 0, 0, errors.New("page 必须是正整数")
		}
	}
	if value := strings.TrimSpace(request.URL.Query().Get("page_size")); value != "" {
		pageSize, err = strconv.Atoi(value)
		if err != nil || pageSize < 1 || pageSize > 100 {
			return 0, 0, errors.New("page_size 必须在 1 到 100 之间")
		}
	}
	return page, pageSize, nil
}

func parseExternalChannelID(value string) (uint, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, nil
	}
	parsed, err := strconv.ParseUint(value, 10, 64)
	if err != nil || parsed == 0 || uint64(uint(parsed)) != parsed {
		return 0, errors.New("channel_id 必须是正整数")
	}
	return uint(parsed), nil
}

func parseExternalHealthRange(request *http.Request) (time.Time, time.Time, error) {
	query := request.URL.Query()
	now := time.Now()
	rawStart, rawEnd := query.Get("start"), query.Get("end")
	if rawStart != "" || rawEnd != "" {
		startUnix, startErr := strconv.ParseInt(rawStart, 10, 64)
		endUnix, endErr := strconv.ParseInt(rawEnd, 10, 64)
		if startErr != nil || endErr != nil || endUnix <= startUnix {
			return time.Time{}, time.Time{}, errors.New("start 和 end 必须是有效的 Unix 时间")
		}
		start, end := time.Unix(startUnix, 0), time.Unix(endUnix, 0)
		if end.Sub(start) > 31*24*time.Hour {
			return time.Time{}, time.Time{}, errors.New("查询范围不能超过 31 天")
		}
		return start, end, nil
	}
	window := strings.TrimSpace(query.Get("window"))
	if window == "" {
		window = "1h"
	}
	durations := map[string]time.Duration{
		"15m": 15 * time.Minute,
		"1h":  time.Hour,
		"6h":  6 * time.Hour,
		"24h": 24 * time.Hour,
		"7d":  7 * 24 * time.Hour,
		"30d": 30 * 24 * time.Hour,
	}
	duration, ok := durations[window]
	if !ok {
		return time.Time{}, time.Time{}, errors.New("window 必须是 15m、1h、6h、24h、7d 或 30d")
	}
	return now.Add(-duration), now, nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeJSONError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}
