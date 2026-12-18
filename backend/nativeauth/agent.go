package nativeauth

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"

	"github.com/bejix/upstream-ops/backend/agentwire"
)

type AgentClaims struct {
	Version   int                     `json:"version"`
	Issuer    string                  `json:"issuer"`
	Audience  string                  `json:"audience"`
	Instance  string                  `json:"instance"`
	Gateway   string                  `json:"gateway"`
	Identity  agentwire.AgentIdentity `json:"identity"`
	Operation string                  `json:"operation"`
	ChannelID int64                   `json:"channel_id"`
	Binding   string                  `json:"binding"`
	IssuedAt  int64                   `json:"issued_at"`
	ExpiresAt int64                   `json:"expires_at"`
	Nonce     string                  `json:"nonce"`
}

// VerifyAgent accepts a separate audience and signature domain, with no Ops-key
// fallback and no reuse of browser session claims.
func (v *Verifier) VerifyAgent(raw string, req *http.Request, body []byte) (*AgentClaims, error) {
	if v == nil || v.now == nil || len(v.public) != ed25519.PublicKeySize || req == nil || req.URL == nil || len(raw) > 8192 {
		return nil, ErrInvalid
	}
	parts := strings.Split(raw, ".")
	if len(parts) != 3 || parts[0] != "a1" {
		return nil, ErrInvalid
	}
	sig, err := base64.RawURLEncoding.Strict().DecodeString(parts[2])
	if err != nil || !ed25519.Verify(v.public, []byte(parts[0]+"."+parts[1]), sig) {
		return nil, ErrInvalid
	}
	payload, err := base64.RawURLEncoding.Strict().DecodeString(parts[1])
	if err != nil {
		return nil, ErrInvalid
	}
	var claims AgentClaims
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&claims) != nil {
		return nil, ErrInvalid
	}
	var extra any
	if decoder.Decode(&extra) != io.EOF {
		return nil, ErrInvalid
	}
	now := v.now().Unix()
	latest := now
	if v.instance != "" {
		latest += 5
	}
	nonce, err := base64.RawURLEncoding.Strict().DecodeString(claims.Nonce)
	identity := claims.Identity
	if err != nil || len(nonce) != 16 || claims.Version != 1 || claims.Issuer != "newapi" || claims.Audience != "upstreamops-agent" || claims.IssuedAt > latest || claims.ExpiresAt <= now || claims.ExpiresAt-claims.IssuedAt != 30 || claims.Binding != NativeRequestBinding(req, body) || identity.UserID <= 0 || identity.RunID <= 0 || identity.SessionID <= 0 || identity.OwnerEpoch < 0 || len(identity.UpstreamIDs) > 100 || len(identity.Permissions) > 64 || identity.AllUpstreams && len(identity.UpstreamIDs) != 0 || claims.ChannelID <= 0 || claims.ChannelID > 2147483647 {
		return nil, ErrInvalid
	}
	if v.instance == "" && (claims.Instance != "" || claims.Gateway != "") || v.instance != "" && (claims.Instance != v.instance || claims.Gateway == "") {
		return nil, ErrInvalid
	}
	for i, id := range identity.UpstreamIDs {
		if id == 0 || id > 2147483647 || slices.Contains(identity.UpstreamIDs[:i], id) {
			return nil, ErrInvalid
		}
	}
	for i, permission := range identity.Permissions {
		if !slices.Contains(Permissions, permission) || slices.Contains(identity.Permissions[:i], permission) {
			return nil, ErrInvalid
		}
	}
	if !slices.Contains([]string{"context", "history", "balance-prepare", "balance-refresh", "balance-receipt"}, claims.Operation) {
		return nil, ErrInvalid
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	for key, expires := range v.seen {
		if expires <= now {
			delete(v.seen, key)
		}
	}
	key := "agent:" + claims.Nonce
	if _, exists := v.seen[key]; exists {
		return nil, ErrInvalid
	}
	if len(v.seen) >= 4096 {
		return nil, ErrCapacity
	}
	v.seen[key] = claims.ExpiresAt
	return &claims, nil
}
