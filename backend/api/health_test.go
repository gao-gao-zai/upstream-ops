package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

type dedicatedProbeChannelServiceStub struct {
	channelService
	groups           []connector.APIKeyGroup
	created          *connector.APIKey
	createErr        error
	deleteErr        error
	createChannelID  uint
	createRequest    connector.APIKeyCreateRequest
	deletedChannelID uint
	deletedKeyID     int64
}

func (s *dedicatedProbeChannelServiceStub) ListAPIKeyGroups(
	context.Context,
	uint,
) ([]connector.APIKeyGroup, error) {
	return s.groups, nil
}

func (s *dedicatedProbeChannelServiceStub) CreateAPIKey(
	_ context.Context,
	channelID uint,
	request connector.APIKeyCreateRequest,
) (*connector.APIKey, error) {
	s.createChannelID = channelID
	s.createRequest = request
	if s.createErr != nil {
		return nil, s.createErr
	}
	return s.created, nil
}

func (s *dedicatedProbeChannelServiceStub) DeleteAPIKey(
	_ context.Context,
	channelID uint,
	keyID int64,
) error {
	s.deletedChannelID = channelID
	s.deletedKeyID = keyID
	return s.deleteErr
}

type dedicatedProbeHealthServiceStub struct {
	healthService
	createdPlan storage.HealthProbePlan
	createErr   error
	result      *storage.HealthProbePlan
}

func (s *dedicatedProbeHealthServiceStub) CreateProbePlan(
	plan storage.HealthProbePlan,
) (*storage.HealthProbePlan, error) {
	s.createdPlan = plan
	if s.createErr != nil {
		return nil, s.createErr
	}
	if s.result != nil {
		return s.result, nil
	}
	plan.ID = 1
	return &plan, nil
}

func dedicatedProbePlanRouter(
	t *testing.T,
	channelSvc channelService,
	healthSvc healthService,
) *gin.Engine {
	t.Helper()
	db := openTestDB(t)
	channels := storage.NewChannels(db)
	if err := channels.Create(&storage.Channel{
		Name: "upstream", Type: storage.ChannelTypeSub2API, SiteURL: "https://example.com",
		Username: "u", PasswordCipher: "x", MonitorEnabled: true,
	}); err != nil {
		t.Fatalf("create upstream channel: %v", err)
	}
	router := gin.New()
	registerHealth(router.Group("/api"), &Deps{
		DB: db, Channels: channels, ChannelSvc: channelSvc, HealthSvc: healthSvc,
	})
	return router
}

func TestValidateHealthBackfill(t *testing.T) {
	target := storage.HealthTarget{UpstreamChannelID: 1, UpstreamKeyID: 2}
	valid := healthSettingsChannelInput{
		AutoBackfillEnabled: true,
		BackfillModel:       "probe-model",
		BackfillAPIFormat:   connector.HealthProbeAPIFormatOpenAIChat,
	}
	if err := validateHealthBackfill(target, valid); err != nil {
		t.Fatalf("valid config: %v", err)
	}
	if err := validateHealthBackfill(storage.HealthTarget{}, healthSettingsChannelInput{}); err != nil {
		t.Fatalf("disabled config should be accepted: %v", err)
	}

	missingBinding := valid
	if err := validateHealthBackfill(storage.HealthTarget{}, missingBinding); err == nil {
		t.Fatal("missing binding should fail")
	}
	missingModel := valid
	missingModel.BackfillModel = " "
	if err := validateHealthBackfill(target, missingModel); err == nil {
		t.Fatal("missing model should fail")
	}
	invalidFormat := valid
	invalidFormat.BackfillAPIFormat = "unknown"
	if err := validateHealthBackfill(target, invalidFormat); err == nil {
		t.Fatal("invalid format should fail")
	}
}

func TestBuildHealthProbePlanResolvesSourceSnapshots(t *testing.T) {
	targets := []storage.HealthTarget{{
		UpstreamChannelID: 7, UpstreamChannelName: "upstream",
		UpstreamKeyID: 70, UpstreamKeyName: "key",
	}}
	plan, err := buildHealthProbePlan(healthProbePlanInput{
		Name: " shared ", Enabled: true,
		UpstreamChannelID: 7, UpstreamKeyID: 70,
		Model: " probe-model ", APIFormat: connector.HealthProbeAPIFormatOpenAIChat,
	}, targets)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Name != "shared" || plan.Model != "probe-model" ||
		plan.UpstreamChannelName != "upstream" || plan.UpstreamKeyName != "key" {
		t.Fatalf("plan = %#v", plan)
	}
	if _, err := buildHealthProbePlan(healthProbePlanInput{
		Name: "missing", Enabled: true,
		UpstreamChannelID: 8, UpstreamKeyID: 80,
		Model: "probe-model", APIFormat: connector.HealthProbeAPIFormatOpenAIChat,
	}, targets); err == nil {
		t.Fatal("missing source should fail")
	}
}

func TestValidateHealthProbeKeyInputRequiresGroup(t *testing.T) {
	if err := validateHealthProbeKeyInput(healthProbeKeyInput{ChannelID: 1}); err == nil {
		t.Fatal("missing group should fail")
	}
	if err := validateHealthProbeKeyInput(healthProbeKeyInput{GroupKey: "code:default"}); err == nil {
		t.Fatal("missing channel should fail")
	}
	if err := validateHealthProbeKeyInput(healthProbeKeyInput{ChannelID: 1, GroupKey: "default"}); err != nil {
		t.Fatalf("valid input failed: %v", err)
	}
}

func TestValidateHealthDedicatedProbePlanInput(t *testing.T) {
	valid := healthDedicatedProbePlanInput{
		Name: "dedicated", ChannelID: 1, GroupKey: "id:17",
		Model: "gpt-test", APIFormat: connector.HealthProbeAPIFormatOpenAIChat,
	}
	if err := validateHealthDedicatedProbePlanInput(valid); err != nil {
		t.Fatalf("valid input failed: %v", err)
	}
	tests := []struct {
		name  string
		patch func(*healthDedicatedProbePlanInput)
	}{
		{name: "name", patch: func(input *healthDedicatedProbePlanInput) { input.Name = " " }},
		{name: "channel", patch: func(input *healthDedicatedProbePlanInput) { input.ChannelID = 0 }},
		{name: "group", patch: func(input *healthDedicatedProbePlanInput) { input.GroupKey = "" }},
		{name: "model", patch: func(input *healthDedicatedProbePlanInput) { input.Model = "" }},
		{name: "format", patch: func(input *healthDedicatedProbePlanInput) { input.APIFormat = "invalid" }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			input := valid
			test.patch(&input)
			if err := validateHealthDedicatedProbePlanInput(input); err == nil {
				t.Fatal("invalid input should fail")
			}
		})
	}
}

func TestCreateDedicatedHealthProbePlanCreatesKeyAndPlan(t *testing.T) {
	gin.SetMode(gin.TestMode)
	groupID := int64(17)
	channelSvc := &dedicatedProbeChannelServiceStub{
		groups: []connector.APIKeyGroup{{ID: &groupID, Name: "福利"}},
		created: &connector.APIKey{
			ID: 88, Name: "health-probe-upstream · 福利", Status: "active",
			GroupID: &groupID, GroupName: "福利",
		},
	}
	healthSvc := &dedicatedProbeHealthServiceStub{}
	router := dedicatedProbePlanRouter(t, channelSvc, healthSvc)
	request := httptest.NewRequest(
		http.MethodPost,
		"/api/health/probe-plans/dedicated",
		strings.NewReader(`{
			"name":" upstream · 福利 ",
			"channel_id":1,
			"group_key":"id:17",
			"model":" gpt-test ",
			"api_format":"openai_chat"
		}`),
	)
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)

	if response.Code != http.StatusCreated {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	if channelSvc.createChannelID != 1 ||
		channelSvc.createRequest.Name != "health-probe-upstream · 福利" ||
		channelSvc.createRequest.GroupID == nil ||
		*channelSvc.createRequest.GroupID != groupID {
		t.Fatalf("create request channel=%d request=%#v", channelSvc.createChannelID, channelSvc.createRequest)
	}
	if healthSvc.createdPlan.Name != "upstream · 福利" ||
		!healthSvc.createdPlan.Enabled ||
		!healthSvc.createdPlan.ProbeOnly ||
		healthSvc.createdPlan.UpstreamChannelName != "upstream" ||
		healthSvc.createdPlan.UpstreamKeyID != 88 ||
		healthSvc.createdPlan.UpstreamKeyName != "health-probe-upstream · 福利" ||
		healthSvc.createdPlan.Model != "gpt-test" ||
		healthSvc.createdPlan.APIFormat != connector.HealthProbeAPIFormatOpenAIChat {
		t.Fatalf("created plan=%#v", healthSvc.createdPlan)
	}
	var body struct {
		Data struct {
			Plan storage.HealthProbePlan `json:"plan"`
			Key  connector.APIKey        `json:"key"`
		} `json:"data"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Data.Plan.ID == 0 || body.Data.Key.ID != 88 {
		t.Fatalf("response=%#v", body.Data)
	}
}

func TestCreateDedicatedHealthProbePlanRollsBackKeyWhenPlanFails(t *testing.T) {
	gin.SetMode(gin.TestMode)
	channelSvc := &dedicatedProbeChannelServiceStub{
		groups:  []connector.APIKeyGroup{{Name: "福利"}},
		created: &connector.APIKey{ID: 88, Name: "dedicated", Status: "active", Group: "福利"},
	}
	healthSvc := &dedicatedProbeHealthServiceStub{createErr: errors.New("persist failed")}
	router := dedicatedProbePlanRouter(t, channelSvc, healthSvc)
	request := httptest.NewRequest(
		http.MethodPost,
		"/api/health/probe-plans/dedicated",
		strings.NewReader(`{
			"name":"dedicated",
			"channel_id":1,
			"group_key":"code:福利",
			"model":"gpt-test",
			"api_format":"openai_chat"
		}`),
	)
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)

	if response.Code != http.StatusInternalServerError {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	if channelSvc.deletedChannelID != 1 || channelSvc.deletedKeyID != 88 {
		t.Fatalf("deleted channel=%d key=%d", channelSvc.deletedChannelID, channelSvc.deletedKeyID)
	}
}

func TestResolveHealthProbeGroupUsesUpstreamGroupMetadata(t *testing.T) {
	groupID := int64(17)
	tests := []struct {
		name      string
		group     connector.APIKeyGroup
		groupKey  string
		wantGroup string
		wantID    *int64
	}{
		{
			name: "newapi group code",
			group: connector.APIKeyGroup{
				Name: "福利分组",
			},
			groupKey:  "code:福利分组",
			wantGroup: "福利分组",
		},
		{
			name: "sub2api group id",
			group: connector.APIKeyGroup{
				ID:   &groupID,
				Name: "福利分组",
			},
			groupKey: "id:17",
			wantID:   &groupID,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			group, id, err := resolveHealthProbeGroup(
				context.Background(),
				&Deps{ChannelSvc: &apiKeyChannelServiceStub{
					groups: []connector.APIKeyGroup{test.group},
				}},
				1,
				test.groupKey,
			)
			if err != nil {
				t.Fatal(err)
			}
			if group != test.wantGroup || !reflect.DeepEqual(id, test.wantID) {
				t.Fatalf("group=%q id=%v, want group=%q id=%v", group, id, test.wantGroup, test.wantID)
			}
		})
	}
}

func TestResolveHealthProbeGroupUsesKeyGroupNameFallback(t *testing.T) {
	group, id, err := resolveHealthProbeGroup(
		context.Background(),
		&Deps{ChannelSvc: &apiKeyChannelServiceStub{
			page: &connector.APIKeyPage{
				Items: []connector.APIKey{{
					ID: 8, Name: "existing", Status: "active", GroupName: "福利分组",
				}},
				Total: 1, Page: 1, PageSize: 100, Pages: 1,
			},
		}},
		1,
		"name:福利分组",
	)
	if err != nil {
		t.Fatal(err)
	}
	if group != "福利分组" || id != nil {
		t.Fatalf("group=%q id=%v", group, id)
	}
}

func TestResolveHealthProbeGroupResolvesDisplayNameToSub2APIGroupID(t *testing.T) {
	groupID := int64(17)
	group, id, err := resolveHealthProbeGroup(
		context.Background(),
		&Deps{ChannelSvc: &apiKeyChannelServiceStub{
			groups: []connector.APIKeyGroup{{ID: &groupID, Name: "福利分组"}},
		}},
		1,
		"name:福利分组",
	)
	if err != nil {
		t.Fatal(err)
	}
	if group != "" || id == nil || *id != groupID {
		t.Fatalf("group=%q id=%v", group, id)
	}
}

func TestBuildHealthSettingsUpdatesValidatesManualProbeGroups(t *testing.T) {
	defaults := storage.HealthSettings{
		BackfillDelaySeconds: 90,
		PollIntervalSeconds:  30,
		Thresholds:           storage.DefaultHealthThresholdPolicy(),
	}
	targets := []storage.HealthTarget{
		{ID: 1, Name: "channel-a", UpstreamChannelID: 7, UpstreamKeyID: 70},
		{ID: 2, Name: "channel-b", UpstreamChannelID: 7, UpstreamKeyID: 70},
	}
	channel := func(id uint) healthSettingsChannelInput {
		return healthSettingsChannelInput{
			ID: id, AutoBackfillEnabled: true,
			BackfillModel: "probe-model", BackfillAPIFormat: connector.HealthProbeAPIFormatOpenAIChat,
			BackfillProbeGroup: "shared",
		}
	}
	input := healthSettingsInput{
		Defaults: defaults,
		Channels: []healthSettingsChannelInput{channel(1), channel(2)},
	}
	updates, err := buildHealthSettingsUpdates(&input, targets)
	if err != nil {
		t.Fatalf("matching manual group: %v", err)
	}
	if len(updates) != 2 || updates[0].BackfillProbeGroup != "shared" {
		t.Fatalf("updates = %#v", updates)
	}

	input.Channels[1].BackfillModel = "other-model"
	if _, err := buildHealthSettingsUpdates(&input, targets); err == nil {
		t.Fatal("mismatched manual group should fail")
	}

	input.Channels[1].BackfillProbeGroup = ""
	if _, err := buildHealthSettingsUpdates(&input, targets); err != nil {
		t.Fatalf("ungrouped channel should be independent: %v", err)
	}
}

func TestBuildHealthSettingsUpdatesMapsLegacyThresholdOverrides(t *testing.T) {
	defaults := storage.HealthSettings{
		BackfillDelaySeconds: 90,
		PollIntervalSeconds:  30,
		Thresholds:           storage.DefaultHealthThresholdPolicy(),
	}
	stale := 420
	degraded := 0.91
	open := 0.72
	ttft := int64(9500)
	targets := []storage.HealthTarget{{ID: 1, Name: "channel-1"}}

	legacyInput := healthSettingsInput{
		Defaults: defaults,
		Channels: []healthSettingsChannelInput{{
			ID:      1,
			Enabled: true,
			Overrides: storage.HealthTargetOverrides{
				StaleAfterSeconds:    &stale,
				AvailabilityDegraded: &degraded,
				AvailabilityOpen:     &open,
				TTFTDegradedMS:       &ttft,
			},
		}},
	}
	legacyUpdates, err := buildHealthSettingsUpdates(&legacyInput, targets)
	if err != nil {
		t.Fatal(err)
	}
	if legacyUpdates[0].ThresholdOverrides == nil {
		t.Fatal("legacy overrides should produce a structured threshold policy")
	}

	structuredInput := healthSettingsInput{
		Defaults: defaults,
		Channels: []healthSettingsChannelInput{{
			ID:                 1,
			Enabled:            true,
			ThresholdOverrides: legacyUpdates[0].ThresholdOverrides,
		}},
	}
	structuredUpdates, err := buildHealthSettingsUpdates(&structuredInput, targets)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(legacyUpdates[0].ThresholdOverrides, structuredUpdates[0].ThresholdOverrides) {
		t.Fatalf("legacy policy = %#v, structured policy = %#v",
			legacyUpdates[0].ThresholdOverrides, structuredUpdates[0].ThresholdOverrides)
	}
}

func TestBuildHealthSettingsUpdatesValidatesStrategyHealthyStates(t *testing.T) {
	input := healthSettingsInput{
		Defaults: storage.HealthSettings{
			BackfillDelaySeconds: 90,
			PollIntervalSeconds:  30,
			Thresholds:           storage.DefaultHealthThresholdPolicy(),
		},
		Channels: []healthSettingsChannelInput{{
			ID: 1,
			StrategyHealthyStates: []storage.HealthState{
				storage.HealthStateHalfOpen,
				storage.HealthStateUnknown,
				storage.HealthStateUnknown,
			},
		}},
	}
	targets := []storage.HealthTarget{{ID: 1, Name: "channel-1"}}
	updates, err := buildHealthSettingsUpdates(&input, targets)
	if err != nil {
		t.Fatal(err)
	}
	want := []storage.HealthState{storage.HealthStateUnknown, storage.HealthStateHalfOpen}
	if !reflect.DeepEqual(updates[0].StrategyHealthyStates, want) {
		t.Fatalf("strategy healthy states = %#v, want %#v", updates[0].StrategyHealthyStates, want)
	}

	input.Channels[0].StrategyHealthyStates = []storage.HealthState{storage.HealthStateHealthy}
	if _, err := buildHealthSettingsUpdates(&input, targets); err == nil || !strings.Contains(err.Error(), "策略健康豁免状态无效") {
		t.Fatalf("invalid strategy health state error = %v", err)
	}
}

func TestPrepareAndValidateHealthExecutionSettings(t *testing.T) {
	settings := storage.HealthSettings{
		BackfillDelaySeconds: 90,
		PollIntervalSeconds:  30,
		Thresholds:           storage.DefaultHealthThresholdPolicy(),
	}
	prepareHealthSettings(&settings)
	if settings.ProbeConcurrency != storage.DefaultHealthProbeConcurrency ||
		settings.ProbeTimeoutSeconds != storage.DefaultHealthProbeTimeout ||
		settings.CollectTimeoutSeconds != storage.DefaultHealthCollectTimeout ||
		settings.BackfillIntervalHealthySeconds != storage.DefaultBackfillHealthyInterval ||
		settings.BackfillIntervalDegradedSeconds != storage.DefaultBackfillDegradedInterval ||
		settings.BackfillIntervalOpenSeconds != storage.DefaultBackfillOpenInterval ||
		settings.BackfillIntervalHalfOpenSeconds != storage.DefaultBackfillHalfOpenInterval ||
		settings.BackfillIntervalUnknownSeconds != storage.DefaultBackfillUnknownInterval {
		t.Fatalf("execution defaults = %#v", settings)
	}
	if err := validateHealthSettings(settings, storage.HealthTargetOverrides{}); err != nil {
		t.Fatalf("default execution settings: %v", err)
	}

	settings.ProbeConcurrency = storage.HealthProbeConcurrencyMax + 1
	if err := validateHealthSettings(settings, storage.HealthTargetOverrides{}); err == nil {
		t.Fatal("out-of-range probe concurrency should fail")
	}
	settings.ProbeConcurrency = storage.DefaultHealthProbeConcurrency
	settings.ProbeTimeoutSeconds = storage.HealthProbeTimeoutSecondsMin - 1
	if err := validateHealthSettings(settings, storage.HealthTargetOverrides{}); err == nil {
		t.Fatal("out-of-range probe timeout should fail")
	}
	settings.ProbeTimeoutSeconds = storage.DefaultHealthProbeTimeout
	settings.CollectTimeoutSeconds = storage.HealthCollectTimeoutSecondsMax + 1
	if err := validateHealthSettings(settings, storage.HealthTargetOverrides{}); err == nil {
		t.Fatal("out-of-range collect timeout should fail")
	}
	settings.CollectTimeoutSeconds = storage.DefaultHealthCollectTimeout
	settings.BackfillIntervalHalfOpenSeconds = storage.HealthBackfillIntervalMin - 1
	if err := validateHealthSettings(settings, storage.HealthTargetOverrides{}); err == nil {
		t.Fatal("out-of-range state backfill interval should fail")
	}
}

func TestHealthOverviewCacheKeySeparatesWindowsAndExplicitRanges(t *testing.T) {
	gin.SetMode(gin.TestMode)
	start := time.Unix(100, 0)
	end := time.Unix(200, 0)

	windowContext, _ := gin.CreateTestContext(httptest.NewRecorder())
	windowContext.Request = httptest.NewRequest("GET", "/api/health/overview?window=6h", nil)
	if got := healthOverviewCacheKey(windowContext, start, end); got != "window:6h" {
		t.Fatalf("window cache key = %q", got)
	}

	rangeContext, _ := gin.CreateTestContext(httptest.NewRecorder())
	rangeContext.Request = httptest.NewRequest("GET", "/api/health/overview?start=100&end=200", nil)
	if got := healthOverviewCacheKey(rangeContext, start, end); got != "range:100:200" {
		t.Fatalf("range cache key = %q", got)
	}
}
