package captcha

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestTwoCaptchaGeeTestWireRequest(t *testing.T) {
	for _, version := range []string{CaptchaGeeTestV3, CaptchaGeeTestV4} {
		t.Run(version, func(t *testing.T) {
			var task map[string]any
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method != http.MethodPost {
					t.Error("expected POST")
				}
				switch r.URL.Path {
				case "/createTask":
					var body struct {
						ClientKey string         `json:"clientKey"`
						Task      map[string]any `json:"task"`
					}
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Error(err)
					}
					task = body.Task
					if body.ClientKey != "test-key" {
						t.Error("missing clientKey")
					}
					_, _ = w.Write([]byte(`{"errorId":0,"taskId":123}`))
				case "/getTaskResult":
					_, _ = w.Write([]byte(`{"errorId":0,"status":"ready","solution":{"challenge":"c","validate":"v","seccode":"s","lot_number":"lot","captcha_output":"output","pass_token":"pass","gen_time":"123"}}`))
				default:
					t.Errorf("unexpected path %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			p := newTwoCaptcha(Config{APIKey: "test-key", Endpoint: server.URL + "/createTask/"})
			_, err := p.SolveCaptcha(context.Background(), SolveRequest{Type: version, SiteKey: "gt", Challenge: "challenge", CaptchaID: "cid", APIServer: "api.geetest.com", PageURL: "https://example.com/login"})
			if err != nil {
				t.Fatal(err)
			}
			if task["type"] != "GeeTestTaskProxyless" || task["websiteURL"] != "https://example.com/login" {
				t.Fatalf("invalid task: %#v", task)
			}
			if version == CaptchaGeeTestV4 {
				params, ok := task["initParameters"].(map[string]any)
				if !ok || params["captcha_id"] != "cid" || task["version"] != float64(4) {
					t.Fatalf("invalid v4 task: %#v", task)
				}
				if _, ok := task["captchaId"]; ok {
					t.Error("unexpected captchaId")
				}
			} else if task["gt"] != "gt" || task["challenge"] != "challenge" || task["geetestApiServerSubdomain"] != "api.geetest.com" {
				t.Fatalf("invalid v3 task: %#v", task)
			}
		})
	}
}
