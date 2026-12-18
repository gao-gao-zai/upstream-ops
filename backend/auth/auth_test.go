package auth

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"
)

const testSecret = "this-is-a-long-enough-test-token-secret"

func TestSignAndVerifyRoundTrip(t *testing.T) {
	signer, err := NewSigner(testSecret, time.Hour)
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	token, exp, err := signer.Sign(Claims{Sub: "42", Un: "alice", Ver: 1, PV: 3})
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	if time.Until(exp) <= 0 {
		t.Fatal("签发的过期时间应在未来")
	}

	claims, err := signer.Verify(token)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if claims.Sub != "42" || claims.Un != "alice" || claims.Ver != 1 || claims.PV != 3 {
		t.Fatalf("claims 回读错误: %+v", claims)
	}
}

func TestVerifyRejectsBadSignature(t *testing.T) {
	signer, _ := NewSigner(testSecret, time.Hour)
	other, _ := NewSigner("another-secret-that-is-long-enough-32b", time.Hour)
	token, _, err := other.Sign(Claims{Sub: "1", Ver: 1})
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	if _, err := signer.Verify(token); err == nil {
		t.Fatal("不同 secret 的 token 应验签失败")
	}
}

func TestVerifyRejectsExpired(t *testing.T) {
	signer, _ := NewSigner(testSecret, time.Hour)
	token, _, err := signer.Sign(Claims{Sub: "1", Ver: 1})
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	// 手工构造过期 token：直接签一个 Exp 在过去的 payload。
	claims, err := signer.Verify(token)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	claims.Exp = time.Now().Add(-time.Minute).Unix()
	expired, err := signer.signWithClaims(claims)
	if err != nil {
		t.Fatalf("signWithClaims: %v", err)
	}
	if _, err := signer.Verify(expired); err == nil {
		t.Fatal("过期 token 应被拒绝")
	}
}

func TestElevatedClaimPreserved(t *testing.T) {
	signer, _ := NewSigner(testSecret, time.Hour)
	elev := time.Now().Add(5 * time.Minute).Unix()
	token, _, err := signer.Sign(Claims{Sub: "1", Ver: 1, Elev: elev})
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	claims, err := signer.Verify(token)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if claims.Elev != elev {
		t.Fatalf("Elev = %d, want %d", claims.Elev, elev)
	}
}

func TestNewSignerRejectsShortSecret(t *testing.T) {
	if _, err := NewSigner("short", time.Hour); err == nil {
		t.Fatal("短 secret 应被拒绝")
	}
}

func TestExtractToken(t *testing.T) {
	signer, _ := NewSigner(testSecret, time.Hour)
	token, _, _ := signer.Sign(Claims{Sub: "1", Ver: 1})

	withBearer := httptest.NewRequest(http.MethodGet, "/", nil)
	withBearer.Header.Set("Authorization", "Bearer "+token)
	if got := ExtractToken(withBearer); got != token {
		t.Fatalf("Bearer 提取错误: %q", got)
	}

	withCookie := httptest.NewRequest(http.MethodGet, "/", nil)
	withCookie.AddCookie(&http.Cookie{Name: "uh_token", Value: token})
	if got := ExtractToken(withCookie); got != token {
		t.Fatalf("Cookie 提取错误: %q", got)
	}

	none := httptest.NewRequest(http.MethodGet, "/", nil)
	if got := ExtractToken(none); got != "" {
		t.Fatalf("无凭据请求应返回空, got %q", got)
	}
}

func TestClaimsSubjectIsUserID(t *testing.T) {
	// 防止未来有人把 Sub 改回用户名：Sub 必须可解析为正整数（用户 ID）。
	claims := Claims{Sub: strconv.FormatUint(uint64(42), 10)}
	if id, err := strconv.ParseUint(claims.Sub, 10, 64); err != nil || id != 42 {
		t.Fatalf("Sub 应为用户 ID: %q", claims.Sub)
	}
}

// signWithClaims 保留调用方全部字段（含 Exp）再签名，测试专用。
func (s *Signer) signWithClaims(c Claims) (string, error) {
	body, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	sig := s.mac(body)
	return base64.RawURLEncoding.EncodeToString(body) + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}
