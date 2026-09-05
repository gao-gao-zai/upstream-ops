package captcha

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-resty/resty/v2"
)

// solveRemoteGeeTest implements the createTask/getTaskResult dialect shared by
// the JSON APIs used by 2Captcha, Anti-Captcha, YesCaptcha and CapSolver.
func solveRemoteGeeTest(ctx context.Context, client *resty.Client, apiKey, base, provider string, req SolveRequest, taskType string) (*Solution, error) {
	if apiKey == "" {
		return nil, fmt.Errorf("%s: api key is empty", provider)
	}
	if strings.TrimSpace(req.PageURL) == "" {
		return nil, fmt.Errorf("%s: page URL is empty", provider)
	}
	if req.Type != CaptchaGeeTestV3 && req.Type != CaptchaGeeTestV4 {
		return nil, fmt.Errorf("%s: unsupported captcha type %q", provider, req.Type)
	}

	task := map[string]any{
		"type":       taskType,
		"websiteURL": req.PageURL,
	}
	if req.Type == CaptchaGeeTestV3 {
		if strings.TrimSpace(req.SiteKey) == "" || strings.TrimSpace(req.Challenge) == "" {
			return nil, fmt.Errorf("%s: GeeTest v3 requires gt and challenge", provider)
		}
		task["gt"] = req.SiteKey
		task["challenge"] = req.Challenge
		if strings.TrimSpace(req.APIServer) != "" {
			task["apiServer"] = req.APIServer
		}
	} else {
		if strings.TrimSpace(req.CaptchaID) == "" {
			return nil, fmt.Errorf("%s: GeeTest v4 requires captchaId", provider)
		}
		task["captchaId"] = req.CaptchaID
	}

	createBody := map[string]any{"clientKey": apiKey, "task": task}
	resp, err := client.R().SetContext(ctx).
		SetHeader("Content-Type", "application/json").
		SetBody(createBody).
		Post(strings.TrimRight(base, "/") + "/createTask")
	if err != nil {
		return nil, fmt.Errorf("%s GeeTest createTask http: %w", provider, err)
	}
	var created remoteTaskCreateResponse
	if err := json.Unmarshal(resp.Body(), &created); err != nil {
		return nil, fmt.Errorf("%s GeeTest createTask decode: %w", provider, err)
	}
	if created.ErrorID != 0 || created.TaskID == nil {
		return nil, fmt.Errorf("%s GeeTest createTask: %s %s", provider, created.ErrorCode, created.ErrorDescription)
	}
	taskID, err := remoteTaskID(created.TaskID)
	if err != nil {
		return nil, fmt.Errorf("%s GeeTest createTask: %w", provider, err)
	}

	deadline := time.Now().Add(120 * time.Second)
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
			if time.Now().After(deadline) {
				return nil, fmt.Errorf("%s GeeTest: timed out waiting for solution", provider)
			}
			solution, ready, err := fetchRemoteGeeTestResult(ctx, client, apiKey, base, provider, taskID, req.Type)
			if err != nil {
				return nil, err
			}
			if ready {
				return solution, nil
			}
		}
	}
}

type remoteTaskCreateResponse struct {
	ErrorID          int    `json:"errorId"`
	ErrorCode        string `json:"errorCode"`
	ErrorDescription string `json:"errorDescription"`
	TaskID           any    `json:"taskId"`
}

func remoteTaskID(value any) (string, error) {
	switch v := value.(type) {
	case string:
		if strings.TrimSpace(v) == "" {
			return "", errors.New("empty taskId")
		}
		return v, nil
	case float64:
		return fmt.Sprintf("%.0f", v), nil
	default:
		id := strings.TrimSpace(fmt.Sprint(v))
		if id == "" || id == "<nil>" {
			return "", errors.New("empty taskId")
		}
		return id, nil
	}
}

func fetchRemoteGeeTestResult(ctx context.Context, client *resty.Client, apiKey, base, provider, taskID, captchaType string) (*Solution, bool, error) {
	resp, err := client.R().SetContext(ctx).
		SetHeader("Content-Type", "application/json").
		SetBody(map[string]any{"clientKey": apiKey, "taskId": taskID}).
		Post(strings.TrimRight(base, "/") + "/getTaskResult")
	if err != nil {
		return nil, false, fmt.Errorf("%s GeeTest getTaskResult http: %w", provider, err)
	}
	var result struct {
		ErrorID          int            `json:"errorId"`
		ErrorCode        string         `json:"errorCode"`
		ErrorDescription string         `json:"errorDescription"`
		Status           string         `json:"status"`
		Solution         map[string]any `json:"solution"`
	}
	if err := json.Unmarshal(resp.Body(), &result); err != nil {
		return nil, false, fmt.Errorf("%s GeeTest getTaskResult decode: %w", provider, err)
	}
	if result.ErrorID != 0 {
		return nil, false, fmt.Errorf("%s GeeTest getTaskResult: %s %s", provider, result.ErrorCode, result.ErrorDescription)
	}
	if result.Status != "ready" {
		return nil, false, nil
	}
	params := make(map[string]string)
	for _, key := range []string{"challenge", "validate", "seccode", "lot_number", "captcha_output", "pass_token", "gen_time", "captcha_id"} {
		if value, ok := result.Solution[key]; ok {
			if text := strings.TrimSpace(fmt.Sprint(value)); text != "" {
				params[key] = text
			}
		}
	}
	if captchaType == CaptchaGeeTestV3 {
		if params["challenge"] == "" || params["validate"] == "" || params["seccode"] == "" {
			return nil, false, errors.New("GeeTest v3 ready but solution is incomplete")
		}
	} else if params["captcha_output"] == "" || params["lot_number"] == "" || params["pass_token"] == "" || params["gen_time"] == "" {
		return nil, false, errors.New("GeeTest v4 ready but solution is incomplete")
	}
	return &Solution{Token: params["captcha_output"], Params: params}, true, nil
}

func geeTestTaskType(provider, captchaType string) string {
	switch provider {
	case "capsolver":
		if captchaType == CaptchaGeeTestV4 {
			return "GeeTestV4TaskProxyLess"
		}
		return "GeeTestTaskProxyLess"
	default:
		if captchaType == CaptchaGeeTestV4 {
			return "GeeTestV4TaskProxyless"
		}
		return "GeeTestTaskProxyless"
	}
}
