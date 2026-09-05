package storage

import (
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestStrategyGroupPriceControlsColumnMigratesExistingSQLiteRows(t *testing.T) {
	db := openTestDB(t)
	repo := NewStrategies(db)
	if _, err := repo.EnsureDefaultPolicy(); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("ALTER TABLE strategy_policies DROP COLUMN group_price_controls_json").Error; err != nil {
		t.Fatal(err)
	}
	if err := AutoMigrate(db); err != nil {
		t.Fatal(err)
	}
	var raw string
	if err := db.Table("strategy_policies").Select("group_price_controls_json").Where("id = ?", 1).Scan(&raw).Error; err != nil {
		t.Fatal(err)
	}
	if raw != "{}" {
		t.Fatalf("migrated group price controls = %q", raw)
	}
}

func TestStrategyGroupTargetMarginsPersistNormalizedValues(t *testing.T) {
	db := openTestDB(t)
	repo := NewStrategies(db)
	policy, err := repo.EnsureDefaultPolicy()
	if err != nil {
		t.Fatal(err)
	}
	policy.GroupTargetMargins = map[string]float64{
		" vip ": 0.25,
		"basic": 0.12,
	}
	policy.GroupBandLows = map[string]float64{" vip ": 0.21}
	policy.GroupBandHighs = map[string]float64{" vip ": 0.31}
	lowerWindow := 240
	autoLower := true
	policy.GroupPriceControls = map[string]StrategyGroupPriceControl{
		" vip ": {LowerWindowMinutes: &lowerWindow, AutoLowerPrice: &autoLower},
	}
	if err := repo.SavePolicy(policy); err != nil {
		t.Fatal(err)
	}

	got, err := repo.Policy()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]float64{"basic": 0.12, "vip": 0.25}
	if !reflect.DeepEqual(got.GroupTargetMargins, want) {
		t.Fatalf("group target margins = %#v, want %#v", got.GroupTargetMargins, want)
	}
	if got.GroupTargetMarginsJSON != `{"basic":0.12,"vip":0.25}` {
		t.Fatalf("group target margins json = %q", got.GroupTargetMarginsJSON)
	}
	if !reflect.DeepEqual(got.GroupBandLows, map[string]float64{"vip": 0.21}) || got.GroupBandLowsJSON != `{"vip":0.21}` {
		t.Fatalf("group band lows = %#v, json = %q", got.GroupBandLows, got.GroupBandLowsJSON)
	}
	if !reflect.DeepEqual(got.GroupBandHighs, map[string]float64{"vip": 0.31}) || got.GroupBandHighsJSON != `{"vip":0.31}` {
		t.Fatalf("group band highs = %#v, json = %q", got.GroupBandHighs, got.GroupBandHighsJSON)
	}
	if got.GroupPriceControls["vip"].LowerWindowMinutes == nil || *got.GroupPriceControls["vip"].LowerWindowMinutes != 240 || got.GroupPriceControlsJSON == "" {
		t.Fatalf("group price controls = %#v, json = %q", got.GroupPriceControls, got.GroupPriceControlsJSON)
	}
	target, low, high := StrategyMarginBandForGroup(*got, "vip")
	if math.Abs(target-0.25) > 1e-9 || math.Abs(low-0.21) > 1e-9 || math.Abs(high-0.31) > 1e-9 {
		t.Fatalf("vip margin band = %v/%v/%v", low, target, high)
	}
	target, low, high = StrategyMarginBandForGroup(*got, "basic")
	if math.Abs(target-0.12) > 1e-9 || math.Abs(low-0.10) > 1e-9 || math.Abs(high-0.14) > 1e-9 {
		t.Fatalf("legacy basic margin band = %v/%v/%v", low, target, high)
	}

	got.GroupTargetMargins = map[string]float64{"vip": 0.25, " vip ": 0.30}
	if err := repo.SavePolicy(got); err == nil || !strings.Contains(err.Error(), "重复") {
		t.Fatalf("duplicate normalized group error = %v", err)
	}
}

func TestStrategyModelExclusionsColumnMigratesExistingSQLiteRows(t *testing.T) {
	db := openTestDB(t)
	repo := NewStrategies(db)
	if _, err := repo.EnsureDefaultPolicy(); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("ALTER TABLE strategy_policies DROP COLUMN model_exclusions_json").Error; err != nil {
		t.Fatal(err)
	}
	if err := AutoMigrate(db); err != nil {
		t.Fatal(err)
	}
	var raw string
	if err := db.Table("strategy_policies").Select("model_exclusions_json").Where("id = ?", 1).Scan(&raw).Error; err != nil {
		t.Fatal(err)
	}
	if raw != "{}" {
		t.Fatalf("migrated model exclusions = %q", raw)
	}
}

func TestStrategyModelExclusionsPersistNormalizedValues(t *testing.T) {
	db := openTestDB(t)
	repo := NewStrategies(db)
	policy, err := repo.EnsureDefaultPolicy()
	if err != nil {
		t.Fatal(err)
	}
	policy.ModelExclusions = map[string][]string{
		"82":   {" codex-auto-review ", "gpt-5.5", "gpt-5.5"},
		" 53 ": {"model-x"},
	}
	if err := repo.SavePolicy(policy); err != nil {
		t.Fatal(err)
	}

	got, err := repo.Policy()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]string{
		"53": {"model-x"},
		"82": {"codex-auto-review", "gpt-5.5"},
	}
	if !reflect.DeepEqual(got.ModelExclusions, want) {
		t.Fatalf("model exclusions = %#v, want %#v", got.ModelExclusions, want)
	}
	if !reflect.DeepEqual(got.ModelExclusions, decodeModelExclusionsForTest(t, got.ModelExclusionsJSON)) {
		t.Fatalf("model exclusions json = %q", got.ModelExclusionsJSON)
	}

	got.ModelExclusions = map[string][]string{"82": {"model-y"}}
	if err := repo.SavePolicy(got); err != nil {
		t.Fatal(err)
	}
	refreshed, err := repo.Policy()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(refreshed.ModelExclusions, map[string][]string{"82": {"model-y"}}) {
		t.Fatalf("overwritten model exclusions = %#v", refreshed.ModelExclusions)
	}
}

func decodeModelExclusionsForTest(t *testing.T, raw string) map[string][]string {
	t.Helper()
	values, err := decodeStrategyModelExclusions(raw)
	if err != nil {
		t.Fatal(err)
	}
	return values
}

func TestNormalizeStrategyModelExclusionsRejectsInvalidInput(t *testing.T) {
	if _, err := NormalizeStrategyModelExclusions(map[string][]string{"abc": {"model-a"}}); err == nil || !strings.Contains(err.Error(), "渠道 ID 无效") {
		t.Fatalf("invalid channel id error = %v", err)
	}
	if _, err := NormalizeStrategyModelExclusions(map[string][]string{"0": {"model-a"}}); err == nil {
		t.Fatal("zero channel id must be rejected")
	}
	longName := strings.Repeat("m", 257)
	if _, err := NormalizeStrategyModelExclusions(map[string][]string{"82": {longName}}); err == nil || !strings.Contains(err.Error(), "模型名无效") {
		t.Fatalf("invalid model name error = %v", err)
	}
	if _, err := NormalizeStrategyModelExclusions(map[string][]string{"82": {"a", "b"}, "82 ": {"c"}}); err == nil || !strings.Contains(err.Error(), "重复") {
		t.Fatalf("duplicate channel error = %v", err)
	}
	empty, err := NormalizeStrategyModelExclusions(map[string][]string{"82": {"", "  "}})
	if err != nil {
		t.Fatal(err)
	}
	if len(empty) != 0 {
		t.Fatalf("空模型列表应丢弃渠道条目，got %#v", empty)
	}
}
