package downstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

type Service struct {
	items  *storage.Downstreams
	cipher *crypto.Cipher
	http   *http.Client
}

type SaveInput struct {
	Name        string
	SiteURL     string
	UserID      string
	AccessToken string
	Enabled     bool
}

type ProbeResult struct {
	Version string `json:"version,omitempty"`
	Role    int    `json:"role,omitempty"`
}

func NewService(items *storage.Downstreams, cipher *crypto.Cipher) *Service {
	return &Service{
		items:  items,
		cipher: cipher,
		http:   &http.Client{Timeout: 30 * time.Second},
	}
}

func (s *Service) Get() (*storage.Downstream, error) { return s.items.Get() }

func (s *Service) Save(input SaveInput) (*storage.Downstream, error) {
	name := strings.TrimSpace(input.Name)
	if name == "" {
		return nil, errors.New("下游名称不能为空")
	}
	siteURL, err := normalizeSiteURL(input.SiteURL)
	if err != nil {
		return nil, err
	}
	userID := strings.TrimSpace(input.UserID)
	if userID == "" {
		return nil, errors.New("NewAPI User ID 不能为空")
	}

	item, err := s.items.Get()
	if errors.Is(err, gorm.ErrRecordNotFound) {
		token := strings.TrimSpace(input.AccessToken)
		if token == "" {
			return nil, errors.New("NewAPI 系统访问令牌不能为空")
		}
		ciphertext, err := s.cipher.Encrypt(token)
		if err != nil {
			return nil, fmt.Errorf("encrypt downstream token: %w", err)
		}
		item = &storage.Downstream{
			Name: name, Type: "newapi", SiteURL: siteURL, UserID: userID,
			AccessTokenCipher: ciphertext, Enabled: input.Enabled,
		}
		if err := s.items.Create(item); err != nil {
			return nil, err
		}
		return item, nil
	}
	if err != nil {
		return nil, err
	}
	item.Name = name
	item.SiteURL = siteURL
	item.UserID = userID
	item.Enabled = input.Enabled
	if token := strings.TrimSpace(input.AccessToken); token != "" {
		ciphertext, err := s.cipher.Encrypt(token)
		if err != nil {
			return nil, fmt.Errorf("encrypt downstream token: %w", err)
		}
		item.AccessTokenCipher = ciphertext
	}
	if err := s.items.Update(item); err != nil {
		return nil, err
	}
	return item, nil
}

func (s *Service) Delete() error { return s.items.Delete() }

func (s *Service) Test(ctx context.Context) (*ProbeResult, error) {
	item, err := s.items.Get()
	if err != nil {
		return nil, err
	}
	token, err := s.cipher.Decrypt(item.AccessTokenCipher)
	if err != nil {
		return nil, fmt.Errorf("decrypt downstream token: %w", err)
	}
	result, probeErr := s.probe(ctx, item.SiteURL, item.UserID, token)
	now := time.Now()
	item.LastTestAt = &now
	if probeErr != nil {
		item.LastError = probeErr.Error()
	} else {
		item.LastError = ""
		item.RemoteVersion = result.Version
		item.RemoteRole = result.Role
	}
	if err := s.items.Update(item); err != nil {
		return nil, err
	}
	return result, probeErr
}

func (s *Service) probe(ctx context.Context, siteURL, userID, token string) (*ProbeResult, error) {
	statusBody, err := s.get(ctx, siteURL+"/api/status", "", "")
	if err != nil {
		return nil, fmt.Errorf("读取下游状态失败: %w", err)
	}
	var status struct {
		Data struct {
			Version string `json:"version"`
		} `json:"data"`
	}
	_ = json.Unmarshal(statusBody, &status)

	selfBody, err := s.get(ctx, siteURL+"/api/user/self", userID, token)
	if err != nil {
		return nil, fmt.Errorf("验证下游凭据失败: %w", err)
	}
	var self struct {
		Data struct {
			Role int `json:"role"`
		} `json:"data"`
	}
	if err := json.Unmarshal(selfBody, &self); err != nil {
		return nil, fmt.Errorf("解析下游用户信息失败: %w", err)
	}
	if _, err := s.get(ctx, siteURL+"/api/channel/?p=1&page_size=1", userID, token); err != nil {
		return nil, fmt.Errorf("当前凭据没有渠道读取权限: %w", err)
	}
	if _, err := s.get(ctx, siteURL+"/api/option/", userID, token); err != nil {
		return nil, fmt.Errorf("当前凭据没有 Root 配置读取权限: %w", err)
	}
	return &ProbeResult{Version: status.Data.Version, Role: self.Data.Role}, nil
}

func (s *Service) get(ctx context.Context, endpoint, userID, token string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "upstream-ops/0.1")
	if token != "" {
		req.Header.Set("Authorization", token)
		req.Header.Set("New-Api-User", userID)
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var envelope struct {
		Success *bool  `json:"success"`
		Message string `json:"message"`
	}
	if json.Unmarshal(body, &envelope) == nil && envelope.Success != nil && !*envelope.Success {
		if strings.TrimSpace(envelope.Message) == "" {
			envelope.Message = "NewAPI 请求失败"
		}
		return nil, errors.New(envelope.Message)
	}
	return body, nil
}

func normalizeSiteURL(value string) (string, error) {
	raw := strings.TrimSpace(value)
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return "", errors.New("下游地址必须是有效的 HTTP 或 HTTPS URL")
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", errors.New("下游地址不能包含凭据、查询参数或片段")
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/")
	return strings.TrimRight(parsed.String(), "/"), nil
}
