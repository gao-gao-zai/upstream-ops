package api

import (
	"testing"
	"time"
)

func TestParseMarginTimeAcceptsUnixSeconds(t *testing.T) {
	want := time.Date(2026, 7, 12, 11, 0, 0, 0, marginAPILocation)

	got, err := parseMarginTime("1783825200")
	if err != nil {
		t.Fatalf("parse unix seconds: %v", err)
	}
	if !got.Equal(want) || got.Location() != marginAPILocation {
		t.Fatalf("time = %s, want %s in margin location", got, want)
	}
}

func TestParseMarginTimeAcceptsUnixMilliseconds(t *testing.T) {
	want := time.Date(2026, 7, 12, 11, 0, 0, 0, marginAPILocation)

	got, err := parseMarginTime("1783825200000")
	if err != nil {
		t.Fatalf("parse unix milliseconds: %v", err)
	}
	if !got.Equal(want) || got.Location() != marginAPILocation {
		t.Fatalf("time = %s, want %s in margin location", got, want)
	}
}

func TestParseMarginTimeKeepsRFC3339Compatibility(t *testing.T) {
	want := time.Date(2026, 7, 12, 11, 0, 0, 0, marginAPILocation)

	got, err := parseMarginTime("2026-07-12T03:00:00Z")
	if err != nil {
		t.Fatalf("parse rfc3339: %v", err)
	}
	if !got.Equal(want) || got.Location() != marginAPILocation {
		t.Fatalf("time = %s, want %s in margin location", got, want)
	}
}
