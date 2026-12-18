// Package auth 提供 token 签名与验签（Signer）。
//
// Token 格式沿用原设计："<base64url(payload)>.<base64url(hmac)>"，HMAC-SHA256。
// 本包不认识数据库、不认识用户——身份装载（Principal）在 identity 包，
// 中间件装配在 runtimeconfig。
//
// Claims 语义：
//   - Sub  用户 ID（字符串形式）；升级前旧 token 的 Sub 是用户名，会验签失败，
//     重新登录即可（设计上接受一次性全员重登）。
//   - Un  用户名，仅用于展示与审计，不参与授权判定。
//   - Ver 对应 users.token_version：改密/停用/强制下线时 +1，旧 token 立即失效。
//   - PV  对应 users.permissions_version：前端据此感知权限视图刷新。
//   - Elev step-up 再认证窗口的截止时间；0 表示未提权。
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
	"time"
)

// Claims 是签发到 token payload 里的字段。
type Claims struct {
	Sub  string `json:"sub"`
	Un   string `json:"un,omitempty"`
	Iat  int64  `json:"iat"`
	Exp  int64  `json:"exp"`
	Ver  uint   `json:"ver"`
	PV   uint   `json:"pv,omitempty"`
	Elev int64  `json:"elev,omitempty"`
}

// Signer 只做签名与验签。
type Signer struct {
	secret   []byte
	tokenTTL time.Duration
}

const (
	minimumSecretLength = 32
	maxTokenLength      = 4096
)

// NewSigner 构造 Signer。secret 推荐 32 字节以上；ttl<=0 时默认 7 天。
func NewSigner(secret string, ttl time.Duration) (*Signer, error) {
	if len(secret) < minimumSecretLength {
		return nil, fmt.Errorf("auth token secret must be at least %d bytes", minimumSecretLength)
	}
	if ttl <= 0 {
		ttl = 7 * 24 * time.Hour
	}
	return &Signer{secret: []byte(secret), tokenTTL: ttl}, nil
}

// TokenTTL 返回会话有效期。
func (s *Signer) TokenTTL() time.Duration { return s.tokenTTL }

// Sign 签发 token。调用方负责填好 Claims 的业务字段；Iat/Exp 由本方法补齐
// （Elev 保留调用方传入值，用于 step-up 重签时延长提权窗口）。
func (s *Signer) Sign(c Claims) (string, time.Time, error) {
	now := time.Now()
	expiresAt := now.Add(s.tokenTTL)
	c.Iat = now.Unix()
	c.Exp = expiresAt.Unix()
	body, err := json.Marshal(c)
	if err != nil {
		return "", time.Time{}, err
	}
	sig := s.mac(body)
	token := base64.RawURLEncoding.EncodeToString(body) + "." + base64.RawURLEncoding.EncodeToString(sig)
	return token, expiresAt, nil
}

// Verify 验签并检查过期。只做格式与签名校验；
// "用户是否存在/启用、Ver 是否最新"由 identity.ResolvePrincipal 判定。
func (s *Signer) Verify(token string) (Claims, error) {
	if token == "" || len(token) > maxTokenLength {
		return Claims{}, errors.New("malformed token")
	}
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return Claims{}, errors.New("malformed token")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return Claims{}, fmt.Errorf("decode payload: %w", err)
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return Claims{}, fmt.Errorf("decode sig: %w", err)
	}
	if subtle.ConstantTimeCompare(sig, s.mac(payload)) != 1 {
		return Claims{}, errors.New("bad signature")
	}
	var c Claims
	if err := json.Unmarshal(payload, &c); err != nil {
		return Claims{}, fmt.Errorf("decode claims: %w", err)
	}
	if time.Now().Unix() >= c.Exp {
		return Claims{}, errors.New("token expired")
	}
	if c.Sub == "" {
		return Claims{}, errors.New("token missing subject")
	}
	return c, nil
}

func (s *Signer) mac(payload []byte) []byte {
	m := hmac.New(sha256.New, s.secret)
	m.Write(payload)
	return m.Sum(nil)
}

// ExtractToken 从 Authorization: Bearer 头或 uh_token Cookie 提取 token。
func ExtractToken(r *http.Request) string {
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
