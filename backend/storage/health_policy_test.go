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

func TestNormalizeHealthThresholdPolicySortsAndDeduplicatesIgnoredStatusCodes(t *testing.T) {
	policy := DefaultHealthThresholdPolicy()
	policy.ObservationFilter = &HealthObservationFilter{
		IgnoredStatusCodes:    []int{429, 400, 404, 400},
		IgnoreClientCancelled: false,
	}

	NormalizeHealthThresholdPolicy(&policy)

	want := []int{400, 404, 429}
	if len(policy.ObservationFilter.IgnoredStatusCodes) != len(want) {
		t.Fatalf("ignored status codes = %#v, want %#v", policy.ObservationFilter.IgnoredStatusCodes, want)
	}
	for index := range want {
		if policy.ObservationFilter.IgnoredStatusCodes[index] != want[index] {
			t.Fatalf("ignored status codes = %#v, want %#v", policy.ObservationFilter.IgnoredStatusCodes, want)
		}
	}
	if policy.ObservationFilter.IgnoreClientCancelled {
		t.Fatal("explicit false ignore_client_cancelled should be preserved")
	}
}

func TestDecodeHealthThresholdPolicyPreservesExplicitEmptyIgnoredStatusCodes(t *testing.T) {
	policy := DecodeHealthThresholdPolicy(
		`{"evaluation_window_seconds":300,"observation_filter":{"ignored_status_codes":[],"ignore_client_cancelled":false}}`,
		DefaultHealthThresholdPolicy(),
	)

	if policy.ObservationFilter == nil || policy.ObservationFilter.IgnoredStatusCodes == nil {
		t.Fatal("explicit empty ignored status codes should remain non-nil")
	}
	if len(policy.ObservationFilter.IgnoredStatusCodes) != 0 {
		t.Fatalf("ignored status codes = %#v, want empty", policy.ObservationFilter.IgnoredStatusCodes)
	}
	if policy.ObservationFilter.IgnoreClientCancelled {
		t.Fatal("explicit false ignore_client_cancelled should be preserved")
	}
}

func TestDecodeHealthThresholdPolicyDefaultsMissingObservationFilter(t *testing.T) {
	policy := DecodeHealthThresholdPolicy(
		`{"evaluation_window_seconds":300}`,
		DefaultHealthThresholdPolicy(),
	)

	if policy.ObservationFilter == nil || len(policy.ObservationFilter.IgnoredStatusCodes) == 0 {
		t.Fatal("missing observation filter should use defaults")
	}
	if !policy.ObservationFilter.IgnoreClientCancelled {
		t.Fatal("missing observation filter should preserve the default client cancellation rule")
	}
}

func TestValidateHealthThresholdPolicyRejectsInvalidIgnoredStatusCode(t *testing.T) {
	policy := DefaultHealthThresholdPolicy()
	policy.ObservationFilter.IgnoredStatusCodes = []int{99}

	if err := ValidateHealthThresholdPolicy(policy, 30); err == nil {
		t.Fatal("status code below 100 should fail")
	}
}
