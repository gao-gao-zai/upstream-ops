package sub2api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSetHTTPConfigAppliesUserAgentAndTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("User-Agent"); got != "custom-agent" {
			t.Fatalf("user agent = %q", got)
		}
		_, _ = w.Write([]byte(`{"code":0,"message":"","data":{}}`))
	}))
	defer srv.Close()

	c := New()
	c.SetHTTPConfig(connector.HTTPConfig{
		Timeout:   45 * time.Second,
		UserAgent: "custom-agent",
	})
	if c.http.GetClient().Timeout != 45*time.Second {
		t.Fatalf("timeout = %s", c.http.GetClient().Timeout)
	}
	if _, err := c.getJSON(context.Background(), srv.URL, nil); err != nil {
		t.Fatalf("getJSON: %v", err)
	}
}

func TestGetCaptchaChallengeDetectsGeeTestV4(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/settings/public" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"code":0,"message":"","data":{"geetest_enabled":true,"geetest_type":"v4","geetest_captcha_id":"captcha-id"}}`))
	}))
	defer srv.Close()

	challenge, err := New().GetCaptchaChallenge(context.Background(), &connector.Channel{
		SiteURL:     srv.URL,
		CaptchaType: connector.CaptchaTypeGeeTestV4,
	})
	if err != nil {
		t.Fatalf("GetCaptchaChallenge: %v", err)
	}
	if challenge == nil || challenge.Type != connector.CaptchaTypeGeeTestV4 || challenge.CaptchaID != "captcha-id" {
		t.Fatalf("challenge = %#v", challenge)
	}
}

func TestLoginAddsGeeTestParams(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		if body["lot_number"] != "lot" || body["captcha_output"] != "output" || body["pass_token"] != "pass" || body["gen_time"] != "time" {
			t.Fatalf("body = %#v", body)
		}
		if body["geetest_lot_number"] != "lot" || body["geetest_captcha_output"] != "output" || body["geetest_pass_token"] != "pass" || body["geetest_gen_time"] != "time" {
			t.Fatalf("missing upstream GeeTest fields: %#v", body)
		}
		_, _ = w.Write([]byte(`{"code":0,"message":"","data":{"access_token":"token","refresh_token":"refresh","expires_in":3600}}`))
	}))
	defer server.Close()

	_, err := New().Login(context.Background(), &connector.Channel{
		SiteURL:  server.URL,
		Username: "user",
		Password: "pass",
		CaptchaParams: map[string]string{
			"lot_number":     "lot",
			"captcha_output": "output",
			"pass_token":     "pass",
			"gen_time":       "time",
		},
	})
	if err != nil {
		t.Fatalf("Login: %v", err)
	}
}

func TestLoginAddsExtraParams(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/auth/login", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		if body["email"] != "u" || body["password"] != "p" || body["device_id"] != "d1" {
			t.Fatalf("body = %#v", body)
		}
		_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"access_token":"token","refresh_token":"refresh","expires_in":3600}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	session, err := c.Login(context.Background(), &connector.Channel{
		SiteURL:          srv.URL,
		Username:         "u",
		Password:         "p",
		LoginExtraParams: map[string]any{"device_id": "d1"},
	})
	if err != nil {
		t.Fatalf("Login: %v", err)
	}
	if session.AccessToken != "token" {
		t.Fatalf("session = %#v", session)
	}
	if session.RefreshToken != "refresh" {
		t.Fatalf("refresh token = %q, want refresh", session.RefreshToken)
	}
}

func TestRefreshSession(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/auth/refresh", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		if body["refresh_token"] != "old-refresh" {
			t.Fatalf("refresh_token = %q", body["refresh_token"])
		}
		_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"access_token":"new-token","refresh_token":"new-refresh","expires_in":3600}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	session, err := c.RefreshSession(context.Background(), &connector.Channel{SiteURL: srv.URL}, &connector.AuthSession{RefreshToken: "old-refresh"})
	if err != nil {
		t.Fatalf("RefreshSession: %v", err)
	}
	if session.AccessToken != "new-token" {
		t.Fatalf("access token = %q, want new-token", session.AccessToken)
	}
	if session.RefreshToken != "new-refresh" {
		t.Fatalf("refresh token = %q, want new-refresh", session.RefreshToken)
	}
	if time.Until(session.ExpiresAt) <= 0 {
		t.Fatalf("expires at = %s, want future", session.ExpiresAt)
	}
}

func TestGetCosts(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/usage/stats", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"data":{"total_actual_cost":1.23}}`))
	})
	mux.HandleFunc("/api/v1/usage/dashboard/stats", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"","data":{"today_actual_cost":1.23,"total_actual_cost":45.67}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	res, err := c.GetCosts(context.Background(), &connector.Channel{
		SiteURL: srv.URL,
	}, &connector.AuthSession{
		AccessToken: "token",
	})
	if err != nil {
		t.Fatalf("GetCosts: %v", err)
	}
	if res.TodayCost != 1.23 {
		t.Fatalf("today cost = %v, want 1.23", res.TodayCost)
	}
	if res.TotalCost != 45.67 {
		t.Fatalf("total cost = %v, want 45.67", res.TotalCost)
	}
}

func TestGetCostsAppliesUpstreamRechargeMultiplier(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/usage/stats", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"data":{"total_actual_cost":14.4}}`))
	})
	mux.HandleFunc("/api/v1/usage/dashboard/stats", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"","data":{"today_actual_cost":14.4,"total_actual_cost":72}}`))
	})
	mux.HandleFunc("/api/v1/payment/checkout-info", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"","data":{"balance_recharge_multiplier":7.2}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	res, err := c.GetCosts(context.Background(), &connector.Channel{
		SiteURL:                srv.URL,
		RechargeMultiplierMode: connector.RechargeMultiplierModeDivide,
	}, &connector.AuthSession{
		AccessToken: "token",
	})
	if err != nil {
		t.Fatalf("GetCosts: %v", err)
	}
	if res.TodayCost != 2 {
		t.Fatalf("today cost = %v, want 2", res.TodayCost)
	}
	if res.TotalCost != 10 {
		t.Fatalf("total cost = %v, want 10", res.TotalCost)
	}
}

func TestGetCostsBeijingDay(t *testing.T) {
	for _, tc := range []struct{ at, day string }{
		{"2026-10-08T16:00:00Z", "2026-10-09"},
		{"2026-10-09T04:59:59Z", "2026-10-09"},
		{"2026-10-09T05:00:00Z", "2026-10-09"},
		{"2026-10-09T15:59:59Z", "2026-10-09"},
		{"2026-10-09T16:00:00Z", "2026-10-10"},
	} {
		t.Run(tc.at, func(t *testing.T) {
			at, err := time.Parse(time.RFC3339, tc.at)
			require.NoError(t, err)
			mux := http.NewServeMux()
			mux.HandleFunc("/api/v1/usage/stats", func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, tc.day, r.URL.Query().Get("start_date"))
				assert.Equal(t, tc.day, r.URL.Query().Get("end_date"))
				assert.Equal(t, "Asia/Shanghai", r.URL.Query().Get("timezone"))
				_, _ = w.Write([]byte(`{"code":0,"data":{"total_actual_cost":600}}`))
			})
			mux.HandleFunc("/api/v1/usage/dashboard/stats", func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(`{"code":0,"data":{"today_actual_cost":200,"total_actual_cost":900}}`))
			})
			srv := httptest.NewServer(mux)
			defer srv.Close()
			c := New()
			clockCalls := 0
			c.now = func() time.Time { clockCalls++; return at.In(time.FixedZone("provider", -5*3600)) }
			one := 1.0
			res, err := c.GetCosts(context.Background(), &connector.Channel{SiteURL: srv.URL, RechargeMultiplier: &one}, &connector.AuthSession{})
			require.NoError(t, err)
			assert.Equal(t, 600.0, res.TodayCost)
			assert.Equal(t, 900.0, res.TotalCost)
			assert.Equal(t, tc.day, res.SampledAt.Format("2006-01-02"))
			assert.True(t, res.SampledAt.Equal(at))
			assert.Equal(t, 1, clockCalls, "the reporting day must be captured once")
		})
	}
}

func TestGetCostsRejectsUnavailableDailyStats(t *testing.T) {
	for _, tc := range []struct {
		name, data string
		status     int
		valid      bool
	}{
		{"zero", `{"total_actual_cost":0}`, 200, true},
		{"missing", `{}`, 200, false},
		{"null", `{"total_actual_cost":null}`, 200, false},
		{"negative", `{"total_actual_cost":-1}`, 200, false},
		{"malformed", `{"total_actual_cost":"oops"}`, 200, false},
		{"unsupported", `{}`, 404, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/v1/usage/stats" {
					w.WriteHeader(tc.status)
					_, _ = w.Write([]byte(`{"code":0,"data":` + tc.data + `}`))
					return
				}
				_, _ = w.Write([]byte(`{"code":0,"data":{"today_actual_cost":200,"total_actual_cost":900}}`))
			}))
			defer srv.Close()
			one := 1.0
			res, err := New().GetCosts(context.Background(), &connector.Channel{SiteURL: srv.URL, RechargeMultiplier: &one}, &connector.AuthSession{})
			if tc.valid {
				require.NoError(t, err)
				assert.Zero(t, res.TodayCost)
			} else {
				require.Error(t, err)
				assert.Nil(t, res, "never substitute the provider-local counter or zero")
			}
		})
	}
}

func TestGetMarginUsageReturnsActualCostRecords(t *testing.T) {
	start := time.Date(2026, 7, 14, 0, 0, 0, 0, time.FixedZone("UTC+8", 8*60*60))
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/usage", func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		if query.Get("api_key_id") != "1470" || query.Get("start_date") != "2026-07-14" || query.Get("end_date") != "2026-07-14" || query.Get("page_size") != "1000" {
			t.Fatalf("query = %v", query)
		}
		_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"items":[{"id":91,"api_key_id":1470,"model":"gpt-image-2","actual_cost":0,"input_tokens":12,"output_tokens":34,"cache_creation_tokens":5,"cache_read_tokens":6,"created_at":"2026-07-14T00:15:00+08:00","group":{"name":"free-image"}},{"id":92,"api_key_id":1470,"model":"gpt-image-2","actual_cost":1.25,"input_tokens":20,"output_tokens":40,"cache_creation_tokens":0,"cache_read_tokens":3,"created_at":"2026-07-14T01:15:00+08:00","group":{"name":"paid-image"}}],"total":2,"page":1,"page_size":1000,"pages":1}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	result, err := New().GetMarginUsage(context.Background(), &connector.Channel{SiteURL: srv.URL}, &connector.AuthSession{AccessToken: "token"}, connector.MarginUsageQuery{
		Start: start, End: start.Add(2 * time.Hour), KeyID: 1470,
	})
	if err != nil {
		t.Fatalf("GetMarginUsage: %v", err)
	}
	if !result.AuditReady || result.CumulativeUsage != nil || result.QuotaPerUnit != 1 || len(result.Records) != 2 {
		t.Fatalf("result = %#v", result)
	}
	if result.Records[0].Quota != 0 || result.Records[0].GroupName != "free-image" || result.Records[0].CacheTokens != 11 {
		t.Fatalf("zero-cost record = %#v", result.Records[0])
	}
	if result.Records[1].Quota != 1.25 || result.Records[1].PromptTokens != 20 || result.Records[1].CompletionTokens != 40 {
		t.Fatalf("paid record = %#v", result.Records[1])
	}
}

func TestMarginAuditRejectsIncompleteSub2API(t *testing.T) {
	start := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)
	for _, tc := range []string{"duplicate", "different_key", "missing_total", "missing_id", "wrong_page", "too_few"} {
		t.Run(tc, func(t *testing.T) {
			row := `{"id":5,"api_key_id":7,"created_at":"2026-07-14T00:01:00Z","actual_cost":1}`
			meta := `"page":1,"pages":1,"total":1`
			switch tc {
			case "duplicate":
				row += "," + row
				meta = `"pages":1,"total":2`
			case "different_key":
				row = strings.Replace(row, `"api_key_id":7`, `"api_key_id":6`, 1)
			case "missing_total":
				meta = `"pages":1`
			case "missing_id":
				row = strings.Replace(row, `"id":5,`, "", 1)
			case "wrong_page":
				meta = `"page":2,"pages":1,"total":1`
			case "too_few":
				meta = `"pages":1,"total":2`
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"code":0,"data":{"items":[` + row + `],` + meta + `}}`))
			}))
			defer srv.Close()
			result, err := New().GetMarginUsage(t.Context(), &connector.Channel{SiteURL: srv.URL}, &connector.AuthSession{}, connector.MarginUsageQuery{KeyID: 7, Start: start, End: start.Add(time.Hour)})
			require.NoError(t, err)
			require.NotEmpty(t, result.Records)
			require.False(t, result.AuditReady)
			require.True(t, result.UnstableRecords)
		})
	}
}

func TestGetMarginUsageFallsBackToCumulativeUsage(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/usage", func(w http.ResponseWriter, _ *http.Request) {
		http.NotFound(w, nil)
	})
	mux.HandleFunc("/api/v1/keys/1470", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"quota_used":7.5}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	start := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)
	result, err := New().GetMarginUsage(context.Background(), &connector.Channel{SiteURL: srv.URL}, &connector.AuthSession{AccessToken: "token"}, connector.MarginUsageQuery{
		Start: start, End: start.Add(time.Hour), KeyID: 1470,
	})
	if err != nil {
		t.Fatalf("GetMarginUsage: %v", err)
	}
	if result.CumulativeUsage == nil || *result.CumulativeUsage != 7.5 || len(result.Records) != 0 {
		t.Fatalf("result = %#v", result)
	}
}

func TestGetMarginUsageRequiresExplicitCosts(t *testing.T) {
	for _, tc := range []struct {
		name, detail, counter string
		wantError             bool
	}{
		{"missing detail", "", `{"quota_used":0}`, false},
		{"null detail", `,"actual_cost":null`, `{"quota_used":0}`, false},
		{"missing counter", "", `{}`, true},
		{"null counter", "", `{"quota_used":null}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("/api/v1/usage", func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"code":0,"data":{"items":[
					{"created_at":"2026-07-14T00:05:00Z","actual_cost":2},
					{"created_at":"2026-07-14T00:15:00Z"` + tc.detail + `}
				]}}`))
			})
			mux.HandleFunc("/api/v1/keys/1470", func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"code":0,"data":` + tc.counter + `}`))
			})
			srv := httptest.NewServer(mux)
			defer srv.Close()
			start := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)
			result, err := New().GetMarginUsage(t.Context(), &connector.Channel{SiteURL: srv.URL}, nil, connector.MarginUsageQuery{
				Start: start, End: start.Add(time.Hour), KeyID: 1470,
			})
			if tc.wantError {
				require.ErrorContains(t, err, "missing actual_cost")
				require.ErrorContains(t, err, "missing quota_used")
				require.Nil(t, result)
				return
			}
			require.NoError(t, err)
			require.Empty(t, result.Records)
			require.NotNil(t, result.CumulativeUsage)
			require.Zero(t, *result.CumulativeUsage)
		})
	}
}

func TestGetBalanceAppliesManualRechargeMultiplier(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/auth/me", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"","data":{"balance":12.5}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	multiplier := 3.0
	res, err := c.GetBalance(context.Background(), &connector.Channel{
		SiteURL:                srv.URL,
		RechargeMultiplier:     &multiplier,
		RechargeMultiplierMode: connector.RechargeMultiplierModeMultiply,
	}, &connector.AuthSession{
		AccessToken: "token",
	})
	if err != nil {
		t.Fatalf("GetBalance: %v", err)
	}
	if res.Balance != 37.5 {
		t.Fatalf("balance = %v, want 37.5", res.Balance)
	}
}

func TestGetRechargeInfo(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/payment/checkout-info", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"","data":{"methods":{"alipay_direct":{"payment_type":"alipay","currency":"CNY","fee_rate":0,"single_min":5,"single_max":100},"wxpay":{"payment_type":"wxpay","currency":"CNY","fee_rate":0,"single_min":8,"single_max":80},"stripe":{"payment_type":"stripe","single_min":10,"single_max":90}},"global_min":5,"global_max":100,"help_text":"请联系客服","help_image_url":"https://img.example/help.png","alipay_force_qrcode":true}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	info, err := c.GetRechargeInfo(context.Background(), &connector.Channel{
		SiteURL: srv.URL,
	}, &connector.AuthSession{AccessToken: "token"})
	if err != nil {
		t.Fatalf("GetRechargeInfo: %v", err)
	}
	if len(info.Methods) != 2 {
		t.Fatalf("methods len = %d, want 2", len(info.Methods))
	}
	if info.Methods[0].Type != "alipay" || info.Methods[1].Type != "wxpay" {
		t.Fatalf("methods = %#v", info.Methods)
	}
	if !info.AlipayForceQRCode {
		t.Fatal("want force qrcode")
	}
}

func TestGetRatesCarriesStableGroupID(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/groups/available", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"success","data":[{"id":17,"name":"renamed-later","rate_multiplier":0.3}]}`))
	})
	mux.HandleFunc("/api/v1/groups/rates", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"17":0.25}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	rates, err := New().GetRates(context.Background(), &connector.Channel{SiteURL: srv.URL}, &connector.AuthSession{AccessToken: "token"})
	if err != nil {
		t.Fatalf("GetRates: %v", err)
	}
	if len(rates) != 1 || rates[0].GroupID == nil || *rates[0].GroupID != 17 || rates[0].Ratio != 0.25 {
		t.Fatalf("rates=%#v", rates)
	}
}

func TestGetRechargeInfoFiltersUnavailable(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/payment/checkout-info", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"","data":{"methods":{"alipay":{"single_min":5,"single_max":100,"available":false},"wxpay":{"single_min":8,"single_max":80,"available":true}},"global_min":5,"global_max":100}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	info, err := c.GetRechargeInfo(context.Background(), &connector.Channel{
		SiteURL: srv.URL,
	}, &connector.AuthSession{AccessToken: "token"})
	if err != nil {
		t.Fatalf("GetRechargeInfo: %v", err)
	}
	if len(info.Methods) != 1 || info.Methods[0].Type != "wxpay" {
		t.Fatalf("methods = %#v", info.Methods)
	}
}

func TestGetRechargeInfoFallsBackToAvailableAlias(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/payment/checkout-info", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"","data":{"methods":{"alipay":{"single_min":50,"single_max":60,"available":false},"alipay_direct":{"single_min":5,"single_max":100,"available":true}},"global_min":5,"global_max":100}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	info, err := c.GetRechargeInfo(context.Background(), &connector.Channel{
		SiteURL: srv.URL,
	}, &connector.AuthSession{AccessToken: "token"})
	if err != nil {
		t.Fatalf("GetRechargeInfo: %v", err)
	}
	if len(info.Methods) != 1 || info.Methods[0].Type != "alipay" || info.Methods[0].MinAmount != 5 {
		t.Fatalf("methods = %#v", info.Methods)
	}
}

func TestCreateRechargePrefersQRCodeOnDesktop(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/payment/orders", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"","data":{"pay_url":"https://pay.example.com/redirect","qr_code":"weixin://wxpay/bizpayurl?pr=test","expires_at":"2026-01-02T03:04:05Z"}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	launch, err := c.CreateRecharge(context.Background(), &connector.Channel{
		SiteURL: srv.URL,
	}, &connector.AuthSession{AccessToken: "token"}, connector.RechargeRequest{
		Amount:        12.5,
		PaymentMethod: "wxpay",
		IsMobile:      false,
	})
	if err != nil {
		t.Fatalf("CreateRecharge: %v", err)
	}
	if launch.Mode != "qrcode" || launch.QRCode == "" {
		t.Fatalf("launch = %#v", launch)
	}
}

func TestCreateRechargePrefersRedirectOnMobile(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/payment/orders", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"","data":{"pay_url":"https://pay.example.com/redirect","qr_code":"weixin://wxpay/bizpayurl?pr=test"}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	launch, err := c.CreateRecharge(context.Background(), &connector.Channel{
		SiteURL: srv.URL,
	}, &connector.AuthSession{AccessToken: "token"}, connector.RechargeRequest{
		Amount:        12.5,
		PaymentMethod: "wxpay",
		IsMobile:      true,
	})
	if err != nil {
		t.Fatalf("CreateRecharge: %v", err)
	}
	if launch.Mode != "redirect" || launch.PayURL != "https://pay.example.com/redirect" {
		t.Fatalf("launch = %#v", launch)
	}
}

func TestCreateRechargeUsesPaymentModeRedirect(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/payment/orders", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"","data":{"payment_mode":"redirect","pay_url":"https://pay.example.com/redirect","qr_code":"weixin://wxpay/bizpayurl?pr=test"}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	launch, err := c.CreateRecharge(context.Background(), &connector.Channel{
		SiteURL: srv.URL,
	}, &connector.AuthSession{AccessToken: "token"}, connector.RechargeRequest{
		Amount:        12.5,
		PaymentMethod: "wxpay",
		IsMobile:      false,
	})
	if err != nil {
		t.Fatalf("CreateRecharge: %v", err)
	}
	if launch.Mode != "redirect" || launch.PayURL != "https://pay.example.com/redirect" {
		t.Fatalf("launch = %#v", launch)
	}
}

func TestCreateRechargeUsesPaymentModeQRCode(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/payment/orders", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"","data":{"payment_mode":"native","pay_url":"https://pay.example.com/redirect","qr_code":"weixin://wxpay/bizpayurl?pr=test"}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	launch, err := c.CreateRecharge(context.Background(), &connector.Channel{
		SiteURL: srv.URL,
	}, &connector.AuthSession{AccessToken: "token"}, connector.RechargeRequest{
		Amount:        12.5,
		PaymentMethod: "wxpay",
		IsMobile:      true,
	})
	if err != nil {
		t.Fatalf("CreateRecharge: %v", err)
	}
	if launch.Mode != "qrcode" || launch.QRCode == "" {
		t.Fatalf("launch = %#v", launch)
	}
}

func TestCreateRechargeRejectsComplexFlow(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/payment/orders", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"","data":{"result_type":"oauth_required","oauth":{"authorize_url":"/api/v1/auth/oauth/wechat/payment/start"}}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	_, err := c.CreateRecharge(context.Background(), &connector.Channel{
		SiteURL: srv.URL,
	}, &connector.AuthSession{AccessToken: "token"}, connector.RechargeRequest{
		Amount:        12.5,
		PaymentMethod: "wxpay",
	})
	if err == nil || !strings.Contains(err.Error(), "暂不支持") {
		t.Fatalf("err = %v, want unsupported error", err)
	}
}

func TestGetSubscriptionInfo(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/payment/checkout-info", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"","data":{"methods":{"alipay_direct":{"payment_type":"alipay","currency":"CNY","single_min":5,"single_max":100,"available":true},"wxpay":{"payment_type":"wxpay","currency":"CNY","single_min":8,"single_max":80,"available":true},"stripe":{"payment_type":"stripe","available":true}},"plans":[{"id":7,"group_id":3,"group_name":"pro","name":"Pro","description":"专业版","price":29.9,"daily_limit_usd":10,"weekly_limit_usd":50,"monthly_limit_usd":200,"validity_days":30,"validity_unit":"day","features":["高速","独享"],"for_sale":true}]}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	info, err := c.GetSubscriptionInfo(context.Background(), &connector.Channel{
		SiteURL: srv.URL,
	}, &connector.AuthSession{AccessToken: "token"})
	if err != nil {
		t.Fatalf("GetSubscriptionInfo: %v", err)
	}
	if len(info.Plans) != 1 || info.Plans[0].ID != "7" || info.Plans[0].GroupName != "pro" || len(info.Plans[0].Features) != 2 {
		t.Fatalf("plans = %#v", info.Plans)
	}
	if info.Plans[0].DailyLimitUSD == nil || *info.Plans[0].DailyLimitUSD != 10 || info.Plans[0].WeeklyLimitUSD == nil || *info.Plans[0].WeeklyLimitUSD != 50 || info.Plans[0].MonthlyLimitUSD == nil || *info.Plans[0].MonthlyLimitUSD != 200 {
		t.Fatalf("limits = %#v", info.Plans[0])
	}
	if len(info.Methods) != 2 || info.Methods[0].Type != "alipay" || info.Methods[1].Type != "wxpay" {
		t.Fatalf("methods = %#v", info.Methods)
	}
	if got := strings.Join(info.Plans[0].PaymentMethods, ","); got != "alipay,wxpay" {
		t.Fatalf("payment methods = %q", got)
	}
}

func TestGetSubscriptionUsage(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/subscriptions/progress", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"success","data":[{"subscription":{"id":9,"group_id":3,"status":"active","starts_at":"2026-01-01T00:00:00Z","expires_at":"2026-02-01T00:00:00Z","group":{"id":3,"name":"pro"}},"progress":{"id":9,"group_name":"pro","expires_at":"2026-02-01T00:00:00Z","expires_in_days":12,"daily":{"limit_usd":10,"used_usd":8,"remaining_usd":2,"percentage":80,"window_start":"2026-01-02T00:00:00Z","resets_at":"2026-01-03T00:00:00Z","resets_in_seconds":3600},"weekly":{"limit_usd":0,"used_usd":0,"remaining_usd":0,"percentage":0},"monthly":{"limit_usd":100,"used_usd":95,"remaining_usd":5,"percentage":95,"window_start":"2026-01-01T00:00:00Z","resets_at":"2026-02-01T00:00:00Z","resets_in_seconds":86400}}}]}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	info, err := c.GetSubscriptionUsage(context.Background(), &connector.Channel{
		SiteURL: srv.URL,
	}, &connector.AuthSession{AccessToken: "token"})
	if err != nil {
		t.Fatalf("GetSubscriptionUsage: %v", err)
	}
	if len(info.Items) != 1 {
		t.Fatalf("items = %#v", info.Items)
	}
	item := info.Items[0]
	if item.ID != 9 || item.GroupID != 3 || item.GroupName != "pro" || item.Status != "active" {
		t.Fatalf("item = %#v", item)
	}
	if item.Daily == nil || item.Daily.UsedPercent != 80 || item.Daily.RemainingPercent != 20 || item.Daily.RemainingUSD != 2 {
		t.Fatalf("daily = %#v", item.Daily)
	}
	if item.Weekly != nil {
		t.Fatalf("weekly should be hidden for unlimited limit: %#v", item.Weekly)
	}
	if item.Monthly == nil || item.Monthly.RemainingPercent != 5 {
		t.Fatalf("monthly = %#v", item.Monthly)
	}
}

func TestGetSubscriptionUsageDirectSubscriptionList(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/subscriptions/progress", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"success","data":[{"id":21,"user_id":1,"group_id":14,"starts_at":"2026-06-17T20:08:51.441599+08:00","expires_at":"2026-06-18T20:08:51.441599+08:00","status":"active","daily_window_start":null,"weekly_window_start":null,"monthly_window_start":null,"daily_usage_usd":25,"weekly_usage_usd":0,"monthly_usage_usd":0,"group":{"id":14,"name":"Codex 100刀","daily_limit_usd":100,"weekly_limit_usd":0,"monthly_limit_usd":0}}]}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	info, err := c.GetSubscriptionUsage(context.Background(), &connector.Channel{
		SiteURL: srv.URL,
	}, &connector.AuthSession{AccessToken: "token"})
	if err != nil {
		t.Fatalf("GetSubscriptionUsage: %v", err)
	}
	if len(info.Items) != 1 {
		t.Fatalf("items = %#v", info.Items)
	}
	item := info.Items[0]
	if item.ID != 21 || item.GroupID != 14 || item.GroupName != "Codex 100刀" || item.Status != "active" {
		t.Fatalf("item = %#v", item)
	}
	if item.Daily == nil || item.Daily.LimitUSD != 100 || item.Daily.UsedUSD != 25 || item.Daily.RemainingUSD != 75 || item.Daily.RemainingPercent != 75 {
		t.Fatalf("daily = %#v", item.Daily)
	}
	if item.Weekly != nil || item.Monthly != nil {
		t.Fatalf("unlimited windows should be hidden: weekly=%#v monthly=%#v", item.Weekly, item.Monthly)
	}
}

func TestGetSubscriptionUsageSubscriptionFallbackLimits(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/subscriptions/progress", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"success","data":[{"subscription":{"id":21,"group_id":14,"status":"active","starts_at":"2026-06-17T20:08:51.441599+08:00","expires_at":"2026-06-18T20:08:51.441599+08:00","daily_usage_usd":0,"weekly_usage_usd":0,"monthly_usage_usd":0,"group":{"id":14,"name":"Codex 100刀","daily_limit_usd":100,"weekly_limit_usd":0,"monthly_limit_usd":0}},"progress":{"id":21,"group_name":"Codex 100刀","expires_at":"2026-06-18T20:08:51.441599+08:00","expires_in_days":1}}]}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	info, err := c.GetSubscriptionUsage(context.Background(), &connector.Channel{
		SiteURL: srv.URL,
	}, &connector.AuthSession{AccessToken: "token"})
	if err != nil {
		t.Fatalf("GetSubscriptionUsage: %v", err)
	}
	if len(info.Items) != 1 {
		t.Fatalf("items = %#v", info.Items)
	}
	item := info.Items[0]
	if item.Daily == nil || item.Daily.LimitUSD != 100 || item.Daily.UsedUSD != 0 || item.Daily.RemainingUSD != 100 || item.Daily.RemainingPercent != 100 {
		t.Fatalf("daily = %#v", item.Daily)
	}
	if item.Weekly != nil || item.Monthly != nil {
		t.Fatalf("unlimited windows should be hidden: weekly=%#v monthly=%#v", item.Weekly, item.Monthly)
	}
}

func TestCreateSubscriptionQRCode(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/payment/orders", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		if body["order_type"] != "subscription" || body["plan_id"] != float64(7) || body["payment_type"] != "wxpay" {
			t.Fatalf("body = %#v", body)
		}
		_, _ = w.Write([]byte(`{"code":0,"message":"","data":{"payment_mode":"native","pay_url":"https://pay.example.com/redirect","qr_code":"weixin://wxpay/bizpayurl?pr=test","expires_at":"2026-01-02T03:04:05Z"}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	launch, err := c.CreateSubscription(context.Background(), &connector.Channel{
		SiteURL: srv.URL,
	}, &connector.AuthSession{AccessToken: "token"}, connector.SubscriptionRequest{
		PlanID:        "7",
		PaymentMethod: "wxpay",
		IsMobile:      true,
	})
	if err != nil {
		t.Fatalf("CreateSubscription: %v", err)
	}
	if launch.Mode != "qrcode" || launch.QRCode == "" {
		t.Fatalf("launch = %#v", launch)
	}
}

func TestCreateSubscriptionRedirect(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/payment/orders", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"","data":{"payment_mode":"redirect","pay_url":"https://pay.example.com/redirect","qr_code":"weixin://wxpay/bizpayurl?pr=test"}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	launch, err := c.CreateSubscription(context.Background(), &connector.Channel{
		SiteURL: srv.URL,
	}, &connector.AuthSession{AccessToken: "token"}, connector.SubscriptionRequest{
		PlanID:        "7",
		PaymentMethod: "alipay",
	})
	if err != nil {
		t.Fatalf("CreateSubscription: %v", err)
	}
	if launch.Mode != "redirect" || launch.PayURL != "https://pay.example.com/redirect" {
		t.Fatalf("launch = %#v", launch)
	}
}

func TestCreateSubscriptionRejectsComplexFlow(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/payment/orders", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"","data":{"client_secret":"secret"}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	_, err := c.CreateSubscription(context.Background(), &connector.Channel{
		SiteURL: srv.URL,
	}, &connector.AuthSession{AccessToken: "token"}, connector.SubscriptionRequest{
		PlanID:        "7",
		PaymentMethod: "wxpay",
	})
	if err == nil || !strings.Contains(err.Error(), "暂不支持") {
		t.Fatalf("err = %v, want unsupported error", err)
	}
}

func TestListAPIKeys(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/groups/available", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"success","data":[{"id":3,"name":"pro","description":"专业组","rate_multiplier":1.2}]}`))
	})
	mux.HandleFunc("/api/v1/groups/rates", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"3":1.5}}`))
	})
	mux.HandleFunc("/api/v1/keys", func(w http.ResponseWriter, r *http.Request) {
		if got := r.URL.Query().Get("page"); got != "2" {
			t.Fatalf("page = %q, want 2", got)
		}
		if got := r.URL.Query().Get("page_size"); got != "10" {
			t.Fatalf("page_size = %q, want 10", got)
		}
		if got := r.URL.Query().Get("search"); got != "main" {
			t.Fatalf("search = %q, want main", got)
		}
		_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"items":[{"id":8,"key":"sk-full","name":"main","group_id":3,"status":"active","ip_whitelist":["1.1.1.1"],"ip_blacklist":[],"quota":10,"quota_used":2,"rate_limit_5h":1,"usage_5h":0.5}],"total":1,"page":2,"page_size":10,"pages":1}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	page, err := c.ListAPIKeys(context.Background(), &connector.Channel{SiteURL: srv.URL}, &connector.AuthSession{AccessToken: "token"}, connector.APIKeyQuery{
		Page:     2,
		PageSize: 10,
		Search:   "main",
	})
	if err != nil {
		t.Fatalf("ListAPIKeys: %v", err)
	}
	if len(page.Items) != 1 || page.Items[0].Key != "sk-full" || page.Items[0].GroupID == nil || *page.Items[0].GroupID != 3 || page.Items[0].GroupName != "pro" || page.Items[0].GroupRatio != 1.5 {
		t.Fatalf("page = %#v", page)
	}
}

func TestListAPIKeyGroups(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/groups/available", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"success","data":[{"id":3,"name":"pro","description":"专业组","rate_multiplier":1.2}]}`))
	})
	mux.HandleFunc("/api/v1/groups/rates", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"3":1.5}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	groups, err := c.ListAPIKeyGroups(context.Background(), &connector.Channel{SiteURL: srv.URL}, &connector.AuthSession{AccessToken: "token"})
	if err != nil {
		t.Fatalf("ListAPIKeyGroups: %v", err)
	}
	if len(groups) != 1 || groups[0].ID == nil || *groups[0].ID != 3 || groups[0].Name != "pro" || groups[0].Ratio != 1.5 {
		t.Fatalf("groups = %#v", groups)
	}
}

func TestGetAnnouncements(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/announcements", func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer token" {
			t.Fatalf("authorization = %q", got)
		}
		_, _ = w.Write([]byte(`{"code":0,"message":"success","data":[{"id":9,"title":"维护公告","content":"今晚维护","notify_mode":"popup","created_at":"2026-01-02T03:04:05Z","updated_at":"2026-01-02T04:04:05Z"}]}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	items, err := c.GetAnnouncements(context.Background(), &connector.Channel{SiteURL: srv.URL}, &connector.AuthSession{AccessToken: "token"})
	if err != nil {
		t.Fatalf("GetAnnouncements: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("items len = %d, want 1", len(items))
	}
	if items[0].SourceKey != "9" || items[0].Title != "维护公告" || items[0].Type != "popup" {
		t.Fatalf("item = %#v", items[0])
	}
	if items[0].PublishedAt == nil || items[0].PublishedAt.Format("2006-01-02T15:04:05Z") != "2026-01-02T03:04:05Z" {
		t.Fatalf("published at = %#v", items[0].PublishedAt)
	}
	if items[0].SourceUpdatedAt == nil || items[0].SourceUpdatedAt.Format("2006-01-02T15:04:05Z") != "2026-01-02T04:04:05Z" {
		t.Fatalf("updated at = %#v", items[0].SourceUpdatedAt)
	}
}

func TestCreateUpdateDeleteRevealAPIKey(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/keys", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Fatalf("method = %s, want POST", r.Method)
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode create: %v", err)
		}
		if body["name"] != "main" || body["custom_key"] != "sk-custom" {
			t.Fatalf("create body = %#v", body)
		}
		_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":8,"key":"sk-custom","name":"main","status":"active"}}`))
	})
	mux.HandleFunc("/api/v1/keys/8", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Fatalf("decode update: %v", err)
			}
			if body["status"] != "inactive" {
				t.Fatalf("update body = %#v", body)
			}
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":8,"key":"sk-custom","name":"main","status":"disabled"}}`))
		case http.MethodDelete:
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"message":"ok"}}`))
		case http.MethodGet:
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"id":8,"key":"sk-custom","name":"main","status":"active"}}`))
		default:
			t.Fatalf("unexpected method %s", r.Method)
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New()
	session := &connector.AuthSession{AccessToken: "token"}
	created, err := c.CreateAPIKey(context.Background(), &connector.Channel{SiteURL: srv.URL}, session, connector.APIKeyCreateRequest{
		Name:      "main",
		CustomKey: "sk-custom",
	})
	if err != nil {
		t.Fatalf("CreateAPIKey: %v", err)
	}
	if created.Key != "sk-custom" {
		t.Fatalf("created = %#v", created)
	}
	updated, err := c.UpdateAPIKey(context.Background(), &connector.Channel{SiteURL: srv.URL}, session, 8, connector.APIKeyUpdateRequest{
		Status: strPtr("disabled"),
	})
	if err != nil {
		t.Fatalf("UpdateAPIKey: %v", err)
	}
	if updated.Status != "disabled" {
		t.Fatalf("updated status = %q", updated.Status)
	}
	if err := c.DeleteAPIKey(context.Background(), &connector.Channel{SiteURL: srv.URL}, session, 8); err != nil {
		t.Fatalf("DeleteAPIKey: %v", err)
	}
	key, err := c.RevealAPIKey(context.Background(), &connector.Channel{SiteURL: srv.URL}, session, 8)
	if err != nil {
		t.Fatalf("RevealAPIKey: %v", err)
	}
	if key != "sk-custom" {
		t.Fatalf("key = %q", key)
	}
}

func strPtr(v string) *string {
	return &v
}
