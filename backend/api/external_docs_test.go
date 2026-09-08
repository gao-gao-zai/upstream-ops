package api

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"testing"

	"github.com/bejix/upstream-ops/backend/health"
	"github.com/bejix/upstream-ops/backend/storage"
)

func TestExternalDocumentationJSON(t *testing.T) {
	paths, err := filepath.Glob("../../docs/external*.md")
	if err != nil || len(paths) == 0 {
		t.Fatalf("find external docs: paths=%v err=%v", paths, err)
	}
	blocks := regexp.MustCompile("(?s)```json\\r?\\n(.*?)\\r?\\n```")
	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			body, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			for i, block := range blocks.FindAllSubmatch(body, -1) {
				if !json.Valid(block[1]) {
					t.Errorf("JSON example %d is invalid", i+1)
				}
			}
		})
	}
}

// Round-trip examples through the production types and HTTP field filter.
// This checks field names, required fields, nesting and omission, not live data.
func TestExternalHealthDocumentationShapes(t *testing.T) {
	body, err := os.ReadFile("../../docs/external-api-health-responses.md")
	if err != nil {
		t.Fatal(err)
	}
	blocks := regexp.MustCompile("(?s)<!-- response-type: ([a-z]+) -->\\r?\\n```json\\r?\\n(.*?)\\r?\\n```").FindAllSubmatch(body, -1)
	if len(blocks) != 5 {
		t.Fatalf("found %d typed examples, want 5", len(blocks))
	}
	for _, block := range blocks {
		t.Run(string(block[1]), func(t *testing.T) {
			var envelope struct {
				Data json.RawMessage `json:"data"`
			}
			if err := json.Unmarshal(block[2], &envelope); err != nil {
				t.Fatal(err)
			}
			var typed any
			path := "/v1/health/channels/:id/" + string(block[1])
			switch string(block[1]) {
			case "overview":
				typed = &health.Overview{}
				path = "/v1/health/overview"
			case "trend":
				typed = &[]health.TrendPoint{}
			case "observations":
				typed = &struct {
					Items    []storage.HealthObservation `json:"items"`
					Total    int64                       `json:"total"`
					Page     int                         `json:"page"`
					PageSize int                         `json:"page_size"`
					Pages    int                         `json:"pages"`
				}{}
			case "transitions":
				typed = &[]storage.HealthStateTransition{}
			default:
				t.Fatalf("unknown example type: %s", block[1])
			}
			decoder := json.NewDecoder(bytes.NewReader(envelope.Data))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(typed); err != nil {
				t.Fatal(err)
			}
			encoded, err := json.Marshal(map[string]any{"data": typed})
			if err != nil {
				t.Fatal(err)
			}
			var actual, expected any
			if err := json.Unmarshal(encoded, &actual); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(block[2], &expected); err != nil {
				t.Fatal(err)
			}
			actual = sanitizeExternalValueForPath(actual, false, path)
			if !reflect.DeepEqual(actual, expected) {
				formatted, _ := json.MarshalIndent(actual, "", "  ")
				t.Fatalf("example differs from serialized and filtered production type:\n%s", formatted)
			}
		})
	}
}
