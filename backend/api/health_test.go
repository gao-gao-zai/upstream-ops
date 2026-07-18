package api

import (
	"testing"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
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
