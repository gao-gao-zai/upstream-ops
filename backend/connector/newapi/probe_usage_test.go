package newapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestProbeUsageByKeySharesOneWindow(t *testing.T) {
	var statusCalls, logCalls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/api/status", func(w http.ResponseWriter, r *http.Request) {
		statusCalls.Add(1)
		assert.Empty(t, r.Header.Get("Cookie"))
		_, _ = w.Write([]byte(`{"success":true,"data":{"quota_per_unit":12345}}`))
	})
	mux.HandleFunc("/api/log/self", func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "42", r.Header.Get("New-Api-User"))
		assert.Equal(t, "session=mock", r.Header.Get("Cookie"))
		q := r.URL.Query()
		assert.Equal(t, "100", q.Get("page_size"))
		assert.Equal(t, "2", q.Get("type"))
		assert.Equal(t, "1000", q.Get("start_timestamp"))
		assert.Equal(t, "1999", q.Get("end_timestamp"))
		n := int(logCalls.Add(1))
		assert.Equal(t, strconv.Itoa(n), q.Get("p"))
		switch n {
		case 1:
			_, _ = w.Write([]byte(`{"success":true,"data":{"page":1,"total":7,"items":[
				{"id":0,"token_id":11,"quota":1,"created_at":1999,"model_name":"m","group":"g","prompt_tokens":10,"completion_tokens":3,"other":"{\"cache_tokens\":5}"},
				{"id":7,"token_id":22,"quota":2},{"id":7,"token_id":99,"quota":999}
			]}}`))
		case 2:
			_, _ = w.Write([]byte(`{"success":true,"data":{"page":2,"total":7,"items":[
				{"id":0,"quota":999},{"id":0,"token_id":0,"quota":999},{"id":7,"token_id":-5,"quota":999}
			]}}`))
		case 3:
			_, _ = w.Write([]byte(`{"success":true,"data":{"page":3,"total":7,"items":[{"id":0,"token_id":11,"quota":3}]}}`))
		default:
			http.Error(w, "extra page", http.StatusBadRequest)
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	ch := &connector.Channel{SiteURL: srv.URL + "/"}
	session := &connector.AuthSession{UserID: "42", Cookie: "session=mock"}
	results, err := New().GetProbeUsageByKey(context.Background(), ch, session, connector.ProbeUsageQuery{
		Start: time.Unix(1000, 0), End: time.Unix(2000, 0), KeyIDs: []int64{11, 22, 11, 0, -5, 33},
	})
	require.NoError(t, err)
	assert.EqualValues(t, 1, statusCalls.Load())
	assert.EqualValues(t, 3, logCalls.Load())
	require.Len(t, results, 3)
	for _, id := range []int64{11, 22, 33} {
		require.NotNil(t, results[id])
		assert.Equal(t, 12345.0, results[id].QuotaPerUnit)
		assert.True(t, results[id].DisplayOnlyIDs)
	}
	require.Len(t, results[11].Records, 2)
	assert.Equal(t, connector.MarginUsageRecord{
		RemoteID: 0, CreatedAt: time.Unix(1999, 0), ModelName: "m", GroupName: "g", Quota: 1,
		PromptTokens: 10, CompletionTokens: 3, CacheTokens: 5,
	}, results[11].Records[0])
	assert.Equal(t, 3.0, results[11].Records[1].Quota)
	require.Len(t, results[22].Records, 1)
	assert.Equal(t, 2.0, results[22].Records[0].Quota)
	assert.Empty(t, results[33].Records)
}

func TestProbeUsageByKeySkipsInvalidKeys(t *testing.T) {
	results, err := New().GetProbeUsageByKey(context.Background(), nil, nil, connector.ProbeUsageQuery{KeyIDs: []int64{0, -1}})
	require.NoError(t, err)
	assert.Empty(t, results)
}

func TestMarginUsageBatchPartitionsOneAccountRead(t *testing.T) {
	var status, logs atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/status":
			status.Add(1)
			_, _ = w.Write([]byte(`{"success":true,"data":{"quota_per_unit":200}}`))
		case "/api/log/self":
			logs.Add(1)
			assert.Equal(t, "199", r.URL.Query().Get("end_timestamp"))
			_, _ = w.Write([]byte(`{"success":true,"data":{"total":4,"items":[
				{"token_id":7,"created_at":101,"request_id":"a","quota":3},
				{"token_id":8,"created_at":101,"request_id":"b","quota":5},
				{"token_id":9,"created_at":101,"request_id":"c"},
				{"token_id":99,"created_at":101,"request_id":"d","quota":9000}
			]}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	got, err := New().GetMarginUsageByKey(t.Context(), &connector.Channel{SiteURL: srv.URL}, nil, time.Unix(100, 0), time.Unix(200, 0), []int64{7, 8, 9, 10})
	require.NoError(t, err)
	require.EqualValues(t, 1, status.Load())
	require.EqualValues(t, 1, logs.Load())
	require.Len(t, got, 4)
	require.True(t, got[7].AuditReady)
	require.True(t, got[8].AuditReady)
	require.Equal(t, 200.0, got[7].QuotaPerUnit)
	require.Equal(t, 3.0, got[7].Records[0].Quota)
	require.Equal(t, 5.0, got[8].Records[0].Quota)
	require.False(t, got[9].AuditReady)
	require.True(t, got[9].UnstableRecords)
	require.Empty(t, got[10].Records)
	require.NotContains(t, got, int64(99))
}

func TestProbeUsageByKeyRejectsPartialResults(t *testing.T) {
	const first = `{"success":true,"data":{"total":2,"items":[{"token_id":1,"quota":1,"request_id":"one"}]}}`
	for _, tc := range []struct {
		name, second string
	}{
		{"supplier error", `{"success":false,"message":"denied"}`},
		{"decode error", `{"success":true,"data":{"items":"invalid"}}`},
		{"premature end", `{"success":true,"data":{"items":[]}}`},
		{"repeated page", first},
		{"overlapping display IDs", `{"success":true,"data":{"total":2,"items":[{"token_id":1,"id":2,"quota":1,"request_id":"one"}]}}`},
		{"changed window", `{"success":true,"data":{"total":3,"items":[{"token_id":2}]}}`},
		{"wrong page", `{"success":true,"data":{"page":1,"items":[{"token_id":2}]}}`},
		{"cancel", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var pages atomic.Int32
			mux := http.NewServeMux()
			mux.HandleFunc("/api/status", func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(`{"success":true,"data":{}}`))
			})
			mux.HandleFunc("/api/log/self", func(w http.ResponseWriter, r *http.Request) {
				switch pages.Add(1) {
				case 1:
					_, _ = w.Write([]byte(first))
				case 2:
					if tc.name == "cancel" {
						cancel()
						return
					}
					_, _ = w.Write([]byte(tc.second))
				default:
					http.Error(w, "extra page", http.StatusBadRequest)
				}
			})
			srv := httptest.NewServer(mux)
			defer srv.Close()
			results, err := New().GetProbeUsageByKey(ctx, &connector.Channel{SiteURL: srv.URL}, nil, connector.ProbeUsageQuery{KeyIDs: []int64{1, 2}})
			require.Error(t, err)
			if tc.name == "cancel" {
				require.ErrorIs(t, err, context.Canceled)
			}
			assert.Nil(t, results)
			assert.EqualValues(t, 2, pages.Load())
		})
	}
}

func TestMarginUsageWithoutTotalAndWithOptionalKey(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/status", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"success":true,"data":{}}`))
	})
	mux.HandleFunc("/api/log/self", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("p") {
		case "1":
			_, _ = w.Write([]byte(`{"success":true,"data":{"page_size":2,"items":[{"token_id":9,"quota":9},{"quota":10}]}}`))
		case "2":
			_, _ = w.Write([]byte(`{"success":true,"data":{"page_size":2,"items":[{"token_id":7,"quota":7}]}}`))
		default:
			http.Error(w, "extra page", http.StatusBadRequest)
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	ch := &connector.Channel{SiteURL: srv.URL}
	for _, id := range []int64{7, 0, -1} {
		result, err := New().GetMarginUsage(context.Background(), ch, nil, connector.MarginUsageQuery{KeyID: id})
		require.NoError(t, err)
		assert.Equal(t, 500000.0, result.QuotaPerUnit)
		assert.False(t, result.DisplayOnlyIDs)
		if id == 7 {
			require.Len(t, result.Records, 1)
			assert.Equal(t, 7.0, result.Records[0].Quota)
		} else {
			assert.Len(t, result.Records, 3)
		}
	}
}

func TestMarginUsageRequiresExplicitQuota(t *testing.T) {
	for _, tc := range []struct {
		name, field string
	}{
		{"zero", `,"quota":0`},
		{"missing", ""},
		{"null", `,"quota":null`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("/api/status", func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"success":true,"data":{}}`))
			})
			mux.HandleFunc("/api/log/self", func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"success":true,"data":{"items":[
					{"token_id":8,"created_at":1000},{"token_id":7,"created_at":2000},
					{"token_id":7,"created_at":1001,"quota":2},{"token_id":7,"created_at":1002` + tc.field + `}
				]}}`))
			})
			srv := httptest.NewServer(mux)
			defer srv.Close()
			result, err := New().GetMarginUsage(t.Context(), &connector.Channel{SiteURL: srv.URL}, nil, connector.MarginUsageQuery{
				Start: time.Unix(1000, 0), End: time.Unix(2000, 0), KeyID: 7,
			})
			if tc.name != "zero" {
				require.ErrorContains(t, err, "missing quota")
				require.Nil(t, result)
				return
			}
			require.NoError(t, err)
			require.Len(t, result.Records, 2)
			require.Zero(t, result.Records[1].Quota)
		})
	}
}

// Ordinary margin readers have a live end time and may see a growing total.
func TestMarginUsageAllowsLiveWindowToGrow(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/status", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"success":true,"data":{}}`)) })
	mux.HandleFunc("/api/log/self", func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "2000", r.URL.Query().Get("end_timestamp"))
		if r.URL.Query().Get("p") == "1" {
			_, _ = w.Write([]byte(`{"success":true,"data":{"total":2,"items":[{"token_id":7,"quota":1}]}}`))
			return
		}
		_, _ = w.Write([]byte(`{"success":true,"data":{"total":3,"items":[{"token_id":7,"quota":2},{"token_id":7,"quota":3}]}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	got, err := New().GetMarginUsage(t.Context(), &connector.Channel{SiteURL: srv.URL}, nil, connector.MarginUsageQuery{KeyID: 7, End: time.Unix(2000, 0)})
	require.NoError(t, err)
	require.Len(t, got.Records, 3)
	require.False(t, got.AuditReady)
}

func TestMarginAuditRequiresStablePages(t *testing.T) {
	for _, tc := range []string{"ok", "fallback_unit", "overlap", "other_key_overlap", "growing", "early_empty", "missing_id", "missing_total"} {
		t.Run(tc, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("/api/status", func(w http.ResponseWriter, _ *http.Request) {
				unit := "100"
				if tc == "fallback_unit" {
					unit = "0"
				}
				_, _ = w.Write([]byte(`{"success":true,"data":{"quota_per_unit":` + unit + `}}`))
			})
			mux.HandleFunc("/api/log/self", func(w http.ResponseWriter, r *http.Request) {
				total := `"total":3,`
				if tc == "missing_total" {
					total = ""
				}
				items := `{"token_id":7,"created_at":101,"request_id":"a","quota":3},{"token_id":8,"created_at":101,"request_id":"b","quota":4}`
				if r.URL.Query().Get("p") != "1" {
					items = `{"token_id":7,"created_at":102,"request_id":"c","quota":5}`
					switch tc {
					case "overlap":
						items = `{"token_id":7,"created_at":102,"request_id":"a","quota":5}`
					case "other_key_overlap":
						items = `{"token_id":8,"created_at":102,"request_id":"b","quota":5}`
					case "growing":
						total = `"total":4,`
					case "missing_id":
						items = `{"token_id":7,"created_at":102,"quota":5}`
					case "early_empty":
						items = ""
					}
					if r.URL.Query().Get("p") == "3" {
						items = ""
					}
				}
				_, _ = w.Write([]byte(`{"success":true,"data":{` + total + `"items":[` + items + `]}}`))
			})
			srv := httptest.NewServer(mux)
			defer srv.Close()
			result, err := New().GetMarginUsage(t.Context(), &connector.Channel{SiteURL: srv.URL}, nil, connector.MarginUsageQuery{KeyID: 7, Start: time.Unix(100, 0), End: time.Unix(200, 0)})
			require.NoError(t, err)
			require.NotEmpty(t, result.Records)
			require.Equal(t, tc == "ok", result.AuditReady)
			require.Equal(t, tc != "ok", result.UnstableRecords)
			if tc == "fallback_unit" {
				require.Equal(t, 500000.0, result.QuotaPerUnit)
			}
		})
	}
}
