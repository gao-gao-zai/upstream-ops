// Package nativeauth verifies single-use NewAPI assertions for worker requests.
// It deliberately depends only on the standard library of this independent module.
package nativeauth

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

var (
	ErrInvalid  = errors.New("invalid native assertion")
	ErrCapacity = errors.New("native assertion capacity reached")
)

type Actor struct {
	UserID          int64  `json:"user_id"`
	Username        string `json:"username"`
	SessionVersion  int64  `json:"session_version"`
	UserAuthVersion int64  `json:"user_auth_version"`
	SessionHash     string `json:"session_hash"`
}

type Claims struct {
	Instance      string         `json:"instance,omitempty"`
	Gateway       string         `json:"gateway,omitempty"`
	Version       int            `json:"version"`
	Issuer        string         `json:"issuer"`
	Audience      string         `json:"audience"`
	Provider      string         `json:"provider"`
	Actor         Actor          `json:"actor"`
	Root          bool           `json:"root"`
	Binding       string         `json:"binding"`
	Verified      bool           `json:"verified"`
	IssuedAt      int64          `json:"issued_at"`
	ExpiresAt     int64          `json:"expires_at"`
	Nonce         string         `json:"nonce"`
	Authorization *Authorization `json:"authorization,omitempty"`
}

// NativeRequestBinding binds the assertion to the exact method, escaped path,
// raw query and body forwarded by the gateway.
func NativeRequestBinding(req *http.Request, body []byte) string {
	bodyHash := sha256.Sum256(body)
	queryHash := sha256.Sum256([]byte(req.URL.RawQuery))
	text := req.Method + "\n" + req.URL.EscapedPath() + "\n" +
		hex.EncodeToString(queryHash[:]) + "\n" + hex.EncodeToString(bodyHash[:])
	digest := sha256.Sum256([]byte(text))
	return hex.EncodeToString(digest[:])
}

// Verifier holds a copied trust key and a bounded, per-worker replay cache.
type Verifier struct {
	instance string
	public   ed25519.PublicKey
	now      func() time.Time
	mu       sync.Mutex
	seen     map[string]int64
}

// BindNetworkInstance prevents replay across independent Ops restarts. Set once
// before serving requests; gateways learn the instance over authenticated mTLS.
func (v *Verifier) BindNetworkInstance(instance string) error {
	value, err := base64.RawURLEncoding.Strict().DecodeString(instance)
	if err != nil || len(value) != 32 || base64.RawURLEncoding.EncodeToString(value) != instance {
		return ErrInvalid
	}
	v.instance = instance
	return nil
}

func NewVerifier(public ed25519.PublicKey) (*Verifier, error) {
	if len(public) != ed25519.PublicKeySize {
		return nil, ErrInvalid
	}
	return &Verifier{
		public: append(ed25519.PublicKey(nil), public...),
		now:    time.Now,
		seen:   make(map[string]int64),
	}, nil
}

// VerifyCapabilityChallenge proves possession of this generation's key only.
// It returns no principal and can only authorize fixed capability metadata.
func (v *Verifier) VerifyCapabilityChallenge(raw string) (string, error) {
	if v == nil || len(v.public) != ed25519.PublicKeySize || len(raw) > 256 {
		return "", ErrInvalid
	}
	nonce, encodedSignature, ok := strings.Cut(raw, ".")
	if !ok {
		return "", ErrInvalid
	}
	decodedNonce, err := base64.RawURLEncoding.Strict().DecodeString(nonce)
	if err != nil || len(decodedNonce) != 16 || base64.RawURLEncoding.EncodeToString(decodedNonce) != nonce {
		return "", ErrInvalid
	}
	signature, err := base64.RawURLEncoding.Strict().DecodeString(encodedSignature)
	if err != nil || base64.RawURLEncoding.EncodeToString(signature) != encodedSignature || !ed25519.Verify(v.public, []byte("newapi-upstreamops.cap.v1:"+nonce), signature) {
		return "", ErrInvalid
	}
	return nonce, nil
}

// Verify authenticates and validates before consuming a nonce. Invalid assertions
// never fill the cache; a full cache fails closed instead of evicting live entries.
func (v *Verifier) Verify(raw string, req *http.Request, body []byte) (*Claims, error) {
	if v == nil || len(v.public) != ed25519.PublicKeySize || v.now == nil ||
		req == nil || req.URL == nil || len(raw) == 0 || len(raw) > 8192 {
		return nil, ErrInvalid
	}
	parts := strings.Split(raw, ".")
	if len(parts) != 3 || (parts[0] != "v1" && parts[0] != "v2") {
		return nil, ErrInvalid
	}
	signature, err := base64.RawURLEncoding.Strict().DecodeString(parts[2])
	if err != nil || !ed25519.Verify(v.public, []byte(parts[0]+"."+parts[1]), signature) {
		return nil, ErrInvalid
	}
	payload, err := base64.RawURLEncoding.Strict().DecodeString(parts[1])
	if err != nil {
		return nil, ErrInvalid
	}
	var claims Claims
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&claims); err != nil {
		return nil, ErrInvalid
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return nil, ErrInvalid
	}
	now := v.now().Unix()
	latestIssue := now
	if v.instance != "" {
		latestIssue += 5
	} // bounded network-host clock skew; expiry is never extended
	if (v.instance == "" && (claims.Instance != "" || claims.Gateway != "")) || (v.instance != "" && (claims.Instance != v.instance || claims.Gateway == "")) {
		return nil, ErrInvalid
	}
	validAuthorization := (claims.Version == 1 && parts[0] == "v1" && claims.Root && claims.Authorization == nil) ||
		(claims.Version == 2 && parts[0] == "v2" && claims.Authorization.valid(claims.Root))
	nonce, err := base64.RawURLEncoding.Strict().DecodeString(claims.Nonce)
	if err != nil || len(nonce) != 16 ||
		!validAuthorization || claims.Issuer != "newapi" || claims.Audience != "upstreamops-admin" ||
		claims.Provider != "newapi" ||
		claims.Actor.UserID <= 0 || claims.Actor.SessionVersion <= 0 || claims.Actor.UserAuthVersion <= 0 ||
		len(claims.Actor.Username) == 0 || len(claims.Actor.Username) > 128 || len(claims.Actor.SessionHash) != 64 ||
		claims.IssuedAt > latestIssue || claims.ExpiresAt <= now || claims.ExpiresAt-claims.IssuedAt != 30 ||
		claims.Binding != NativeRequestBinding(req, body) {
		return nil, ErrInvalid
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	for nonce, expires := range v.seen {
		if expires <= now {
			delete(v.seen, nonce)
		}
	}
	if _, exists := v.seen[claims.Nonce]; exists {
		return nil, ErrInvalid
	}
	if len(v.seen) >= 4096 {
		return nil, ErrCapacity
	}
	v.seen[claims.Nonce] = claims.ExpiresAt
	return &claims, nil
}
