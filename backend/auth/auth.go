// Package auth 提供单管理员登录：账号密码写在 config 里，登录后下发 HMAC-SHA256 签名的短 token。
//
// Token 格式："<base64url(payload)>.<base64url(hmac)>"，payload 是 {"sub":"<user>","exp":<unix>}。
// 服务端无状态，AppSecret 不变的情况下重启 token 仍有效。
package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
)

// Service 单管理员登录服务。
type Service struct {
	username          string
	password          string
	secret            []byte
	credentialVersion string
	tokenTTL          time.Duration
	attemptsMu        sync.Mutex
	attempts          map[string]loginAttempt
}

const (
	minimumPasswordLength = 12
	minimumSecretLength   = 32
	maxTokenLength        = 4096
	maxLoginFailures      = 10
	loginFailureWindow    = 5 * time.Minute
)

var (
	ErrInvalidCredentials = errors.New("invalid username or password")
	ErrTooManyAttempts    = errors.New("too many login attempts")
)

type loginAttempt struct {
	failures    int
	windowStart time.Time
}

// New 构造 Service。secret 推荐 32 字节以上；若为空报错。
// 调用方应在 secret 为空时回退到 APP_SECRET。
func New(username, password, secret string, ttl time.Duration) (*Service, error) {
	username = strings.TrimSpace(username)
	if username == "" || password == "" {
		return nil, errors.New("auth username / password are required")
	}
	if len(password) < minimumPasswordLength {
		return nil, fmt.Errorf("auth password must be at least %d characters", minimumPasswordLength)
	}
	if len(secret) < minimumSecretLength {
		return nil, fmt.Errorf("auth token secret must be at least %d bytes", minimumSecretLength)
	}
	if ttl <= 0 {
		ttl = 7 * 24 * time.Hour
	}
	s := &Service{
		username: username,
		password: password,
		secret:   []byte(secret),
		tokenTTL: ttl,
		attempts: make(map[string]loginAttempt),
	}
	versionMAC := hmac.New(sha256.New, s.secret)
	_, _ = versionMAC.Write([]byte("credentials\x00" + username + "\x00" + password))
	s.credentialVersion = base64.RawURLEncoding.EncodeToString(versionMAC.Sum(nil)[:16])
	return s, nil
}

// claims 是签发到 token payload 里的最小必要字段。
type claims struct {
	Sub string `json:"sub"`
	Iat int64  `json:"iat"`
	Exp int64  `json:"exp"`
	Ver string `json:"ver"`
}

// Login 校验账号密码，返回新的 token 与过期时间。
func (s *Service) Login(username, password string) (string, time.Time, error) {
	if subtle.ConstantTimeCompare([]byte(username), []byte(s.username)) != 1 ||
		subtle.ConstantTimeCompare([]byte(password), []byte(s.password)) != 1 {
		return "", time.Time{}, ErrInvalidCredentials
	}
	expiresAt := time.Now().Add(s.tokenTTL)
	c := claims{
		Sub: s.username,
		Iat: time.Now().Unix(),
		Exp: expiresAt.Unix(),
		Ver: s.credentialVersion,
	}
	tok, err := s.sign(c)
	if err != nil {
		return "", time.Time{}, err
	}
	return tok, expiresAt, nil
}

// LoginFor 对同一来源的连续失败做进程内限流。成功登录会清除失败记录。
func (s *Service) LoginFor(source, username, password string) (string, time.Time, error) {
	source = strings.TrimSpace(source)
	if source == "" {
		source = "unknown"
	}
	now := time.Now()
	s.attemptsMu.Lock()
	attempt := s.attempts[source]
	if !attempt.windowStart.IsZero() && now.Sub(attempt.windowStart) >= loginFailureWindow {
		delete(s.attempts, source)
		attempt = loginAttempt{}
	}
	if attempt.failures >= maxLoginFailures {
		s.attemptsMu.Unlock()
		return "", time.Time{}, ErrTooManyAttempts
	}
	s.attemptsMu.Unlock()

	token, expiresAt, err := s.Login(username, password)
	s.attemptsMu.Lock()
	defer s.attemptsMu.Unlock()
	if err == nil {
		delete(s.attempts, source)
		return token, expiresAt, nil
	}
	attempt = s.attempts[source]
	if attempt.windowStart.IsZero() || now.Sub(attempt.windowStart) >= loginFailureWindow {
		attempt = loginAttempt{windowStart: now}
	}
	attempt.failures++
	s.attempts[source] = attempt
	if attempt.failures >= maxLoginFailures {
		return "", time.Time{}, ErrTooManyAttempts
	}
	return "", time.Time{}, err
}

// Verify 校验 token 合法性并返回 subject。
func (s *Service) Verify(token string) (string, error) {
	if token == "" || len(token) > maxTokenLength {
		return "", errors.New("malformed token")
	}
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return "", errors.New("malformed token")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return "", fmt.Errorf("decode payload: %w", err)
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return "", fmt.Errorf("decode sig: %w", err)
	}
	expectedSig := s.mac(payload)
	if subtle.ConstantTimeCompare(sig, expectedSig) != 1 {
		return "", errors.New("bad signature")
	}
	var c claims
	if err := json.Unmarshal(payload, &c); err != nil {
		return "", fmt.Errorf("decode claims: %w", err)
	}
	if time.Now().Unix() >= c.Exp {
		return "", errors.New("token expired")
	}
	if c.Sub != s.username || c.Ver != s.credentialVersion {
		return "", errors.New("unknown subject")
	}
	return c.Sub, nil
}

func (s *Service) sign(c claims) (string, error) {
	body, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	sig := s.mac(body)
	return base64.RawURLEncoding.EncodeToString(body) + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func (s *Service) mac(payload []byte) []byte {
	m := hmac.New(sha256.New, s.secret)
	m.Write(payload)
	return m.Sum(nil)
}

// Username 返回当前 Service 绑定的管理员账号（前端展示用）。
func (s *Service) Username() string { return s.username }

// TokenTTL 返回登录 token 的有效期。
func (s *Service) TokenTTL() time.Duration { return s.tokenTTL }

// Middleware 校验 HttpOnly Cookie 或 Authorization 头。不通过返回 401。
//
// 路径白名单（不需要鉴权）：
//   - "/healthz"
//   - "/api/version"
//   - "/api/auth/login"
func (s *Service) Middleware() gin.HandlerFunc {
	whitelist := map[string]struct{}{
		"/healthz":         {},
		"/api/version":     {},
		"/api/auth/login":  {},
		"/api/auth/logout": {},
	}
	return func(c *gin.Context) {
		if _, ok := whitelist[c.FullPath()]; ok {
			c.Next()
			return
		}
		if _, ok := whitelist[c.Request.URL.Path]; ok {
			c.Next()
			return
		}
		token := extractToken(c.Request)
		if token == "" {
			unauthorized(c)
			return
		}
		sub, err := s.Verify(token)
		if err != nil {
			unauthorized(c)
			return
		}
		c.Set("authSubject", sub)
		c.Next()
	}
}

func extractToken(r *http.Request) string {
	h := r.Header.Get("Authorization")
	fields := strings.Fields(h)
	if len(fields) == 2 && strings.EqualFold(fields[0], "Bearer") {
		return fields[1]
	}
	if c, err := r.Cookie("uh_token"); err == nil {
		return c.Value
	}
	return ""
}

func unauthorized(c *gin.Context) {
	c.Header("WWW-Authenticate", "Bearer")
	c.Header("Cache-Control", "no-store")
	c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "authentication required"})
}
