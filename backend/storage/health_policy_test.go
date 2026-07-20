package storage

import "testing"

func TestValidateHealthThresholdPolicy(t *testing.T) {
	policy := DefaultHealthThresholdPolicy()
	if err := ValidateHealthThresholdPolicy(policy, 30); err != nil {
		t.Fatalf("default policy: %v", err)
	}

	policy.Healthy.AvailabilityRecover = policy.Degraded.AvailabilityEnter
	if err := ValidateHealthThresholdPolicy(policy, 30); err == nil {
		t.Fatal("equal degraded and recovery availability should fail")
	}
}

func TestHealthThresholdPolicyLegacyMapping(t *testing.T) {
	settings := HealthSettings{
		StaleAfterSeconds: 120, AvailabilityOpen: 0.70,
		AvailabilityDegraded: 0.90, TTFTDegradedMS: 4000,
	}
	policy := HealthThresholdPolicyFromLegacy(settings)
	if policy.Unknown.StaleAfterSeconds != 120 ||
		policy.Open.AvailabilityEnter != 0.70 ||
		policy.Degraded.AvailabilityEnter != 0.90 ||
		policy.Degraded.TTFTEnterMS != 4000 {
		t.Fatalf("policy = %#v", policy)
	}
	if policy.Healthy.TTFTRecoverMS >= policy.Degraded.TTFTEnterMS {
		t.Fatalf("recovery TTFT must be lower than degraded TTFT: %#v", policy)
	}
}
