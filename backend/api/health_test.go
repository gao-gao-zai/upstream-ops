package api

import (
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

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
