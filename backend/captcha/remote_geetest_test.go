package captcha

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-resty/resty/v2"
)

func restyForTest() *resty.Client { return resty.New() }

func TestGeeTestTaskTypes(t *testing.T) {
	if got := geeTestTaskType("2captcha", CaptchaGeeTestV3); got != "GeeTestTaskProxyless" {
		t.Fatalf("2captcha v3 task type = %q", got)
	}
	if got := geeTestTaskType("capsolver", CaptchaGeeTestV4); got != "GeeTestV4TaskProxyLess" {
		t.Fatalf("capsolver v4 task type = %q", got)
	}
}

func TestFetchRemoteGeeTestV3Solution(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"errorId":0,"status":"ready","solution":{"challenge":"challenge-result","validate":"validate-result","seccode":"seccode-result"}}`))
	}))
	defer server.Close()

	solution, ready, err := fetchRemoteGeeTestResult(context.Background(), restyForTest(), "key", server.URL, "2captcha", "1", CaptchaGeeTestV3)
	if err != nil || !ready {
		t.Fatalf("result = %#v, ready = %v, err = %v", solution, ready, err)
	}
	if solution.Params["challenge"] != "challenge-result" || solution.Params["validate"] != "validate-result" || solution.Params["seccode"] != "seccode-result" {
		t.Fatalf("params = %#v", solution.Params)
	}
}

func TestFetchRemoteGeeTestV4Solution(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"errorId":0,"status":"ready","solution":{"lot_number":"lot","captcha_output":"output","pass_token":"pass","gen_time":"1700000000"}}`))
	}))
	defer server.Close()

	solution, ready, err := fetchRemoteGeeTestResult(context.Background(), restyForTest(), "key", server.URL, "capsolver", "1", CaptchaGeeTestV4)
	if err != nil || !ready {
		t.Fatalf("result = %#v, ready = %v, err = %v", solution, ready, err)
	}
	if solution.Token != "output" || solution.Params["lot_number"] != "lot" || solution.Params["pass_token"] != "pass" {
		t.Fatalf("solution = %#v", solution)
	}
}
