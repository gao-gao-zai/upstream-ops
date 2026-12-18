package nativeauth

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/agentwire"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAgentAssertionAudienceReplayExpiryAndRequestBinding(t *testing.T) {
	verifier, private, _, _ := protocolFixture(t)
	request := httptest.NewRequest(http.MethodPost, "/v1/agent/context/10", nil)
	body := []byte(`{"include":["balance"]}`)
	claims := AgentClaims{Version: 1, Issuer: "newapi", Audience: "upstreamops-agent", Operation: "context", ChannelID: 10,
		Identity: agentwire.AgentIdentity{UserID: 1, RunID: 2, SessionID: 3, OwnerEpoch: 0, AllUpstreams: true, Permissions: []string{"channels:read", "downstream:read"}},
		Binding:  NativeRequestBinding(request, body), IssuedAt: verifier.now().Unix(), ExpiresAt: verifier.now().Unix() + 30,
		Nonce: base64.RawURLEncoding.EncodeToString([]byte(strings.Repeat("n", 16)))}
	encode := func(value AgentClaims) string {
		payload, err := json.Marshal(value)
		require.NoError(t, err)
		unsigned := "a1." + base64.RawURLEncoding.EncodeToString(payload)
		return unsigned + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(private, []byte(unsigned)))
	}
	for _, name := range []string{"wrong audience", "expired", "future", "missing run", "negative epoch", "duplicate scope", "wrong operation", "wrong request", "wrong body"} {
		t.Run(name, func(t *testing.T) {
			candidate := claims
			input, requestBody := request, body
			switch name {
			case "wrong audience":
				candidate.Audience = "upstreamops-admin"
			case "expired":
				candidate.IssuedAt -= 30
				candidate.ExpiresAt -= 30
			case "future":
				candidate.IssuedAt++
				candidate.ExpiresAt++
			case "missing run":
				candidate.Identity.RunID = 0
			case "negative epoch":
				candidate.Identity.OwnerEpoch = -1
			case "duplicate scope":
				candidate.Identity.AllUpstreams = false
				candidate.Identity.UpstreamIDs = []uint{7, 7}
			case "wrong operation":
				candidate.Operation = "login"
			case "wrong request":
				input = httptest.NewRequest(http.MethodPost, "/v1/agent/context/11", nil)
			case "wrong body":
				requestBody = []byte(`{}`)
			}
			_, err := verifier.VerifyAgent(encode(candidate), input, requestBody)
			assert.ErrorIs(t, err, ErrInvalid)
		})
	}
	assertion := encode(claims)
	actual, err := verifier.VerifyAgent(assertion, request, body)
	require.NoError(t, err)
	assert.Equal(t, claims.Identity, actual.Identity)
	_, err = verifier.VerifyAgent(assertion, request, body)
	assert.ErrorIs(t, err, ErrInvalid, "a valid nonce can only be used once")
	_, err = verifier.Verify(assertion, request, body)
	assert.ErrorIs(t, err, ErrInvalid, "agent assertions cannot authenticate the browser admin audience")
	full, err := NewVerifier(private.Public().(ed25519.PublicKey))
	require.NoError(t, err)
	full.now = verifier.now
	for i := range 4096 {
		full.seen[strconv.Itoa(i)] = claims.ExpiresAt
	}
	_, err = full.VerifyAgent(assertion, request, body)
	assert.ErrorIs(t, err, ErrCapacity, "capacity refuses new entries without evicting live nonces")
}

func protocolFixture(t *testing.T) (*Verifier, ed25519.PrivateKey, *http.Request, Claims) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	v, err := NewVerifier(public)
	require.NoError(t, err)
	now := time.Unix(1_800_000_000, 0)
	v.now = func() time.Time { return now }
	req := httptest.NewRequest(http.MethodPost, "/api/channels/1/enable?x=%2F", nil)
	return v, private, req, Claims{
		Version: 1, Issuer: "newapi", Audience: "upstreamops-admin", Provider: "newapi", Root: true,
		Actor: Actor{UserID: 1, Username: "fixture-root", SessionVersion: 1, UserAuthVersion: 1,
			SessionHash: strings.Repeat("a", 64)},
		Binding: NativeRequestBinding(req, nil), IssuedAt: now.Unix(), ExpiresAt: now.Unix() + 30,
		Nonce: base64.RawURLEncoding.EncodeToString(make([]byte, 16)),
	}
}

func TestNetworkAssertionBindsRestartInstance(t *testing.T) {
	v, private, request, claims := protocolFixture(t)
	instance := base64.RawURLEncoding.EncodeToString([]byte(strings.Repeat("i", 32)))
	require.NoError(t, v.BindNetworkInstance(instance))
	claims.Instance, claims.Gateway = instance, "https://gateway.example.test"
	encode := func(c Claims) string {
		payload, err := json.Marshal(c)
		require.NoError(t, err)
		return signPayload(private, payload)
	}
	assertion := encode(claims)
	got, err := v.Verify(assertion, request, nil)
	require.NoError(t, err)
	require.Equal(t, claims.Gateway, got.Gateway)
	_, err = v.Verify(assertion, request, nil)
	require.Error(t, err, "same instance rejects replay")
	restarted, err := NewVerifier(private.Public().(ed25519.PublicKey))
	require.NoError(t, err)
	restarted.now = v.now
	require.NoError(t, restarted.BindNetworkInstance(base64.RawURLEncoding.EncodeToString([]byte(strings.Repeat("j", 32)))))
	_, err = restarted.Verify(assertion, request, nil)
	require.Error(t, err, "restart cannot replay a still-unexpired old assertion")
	claims.Instance = ""
	_, err = v.Verify(encode(claims), request, nil)
	require.Error(t, err)
	claims.Instance = instance
	claims.Gateway = ""
	_, err = v.Verify(encode(claims), request, nil)
	require.Error(t, err)
}

func TestNetworkAssertionClockSkew(t *testing.T) {
	v, private, request, claims := protocolFixture(t)
	instance := base64.RawURLEncoding.EncodeToString([]byte(strings.Repeat("i", 32)))
	require.NoError(t, v.BindNetworkInstance(instance))
	claims.Instance, claims.Gateway = instance, "https://gateway.example.test"
	encode := func(c Claims) string {
		payload, err := json.Marshal(c)
		require.NoError(t, err)
		return signPayload(private, payload)
	}
	claims.IssuedAt += 2
	claims.ExpiresAt += 2
	_, err := v.Verify(encode(claims), request, nil)
	require.NoError(t, err, "small cross-host clock skew is accepted")
	claims.Nonce = base64.RawURLEncoding.EncodeToString([]byte(strings.Repeat("n", 16)))
	claims.IssuedAt += 4
	claims.ExpiresAt += 4
	_, err = v.Verify(encode(claims), request, nil)
	require.Error(t, err, "larger skew fails closed")
	claims.ExpiresAt = v.now().Unix()
	claims.IssuedAt = claims.ExpiresAt - 30
	_, err = v.Verify(encode(claims), request, nil)
	require.Error(t, err, "skew allowance never extends expiration")
}

func signPayload(private ed25519.PrivateKey, payload []byte) string {
	encoded := "v1." + base64.RawURLEncoding.EncodeToString(payload)
	return encoded + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(private, []byte(encoded)))
}

func protocolToken(t *testing.T, private ed25519.PrivateKey, claims Claims) string {
	t.Helper()
	payload, err := json.Marshal(claims)
	require.NoError(t, err)
	return signPayload(private, payload)
}

func TestCapabilityChallengePurposeAndGeneration(t *testing.T) {
	v, private, req, claims := protocolFixture(t)
	nonce := base64.RawURLEncoding.EncodeToString([]byte("fixture-nonce-16"))
	valid := nonce + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(private, []byte("newapi-upstreamops.cap.v1:"+nonce)))
	for range 2 {
		got, err := v.VerifyCapabilityChallenge(valid)
		require.NoError(t, err)
		require.Equal(t, nonce, got)
	}
	_, err := v.Verify(valid, req, nil)
	require.ErrorIs(t, err, ErrInvalid)
	otherPublic, otherPrivate, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	other, err := NewVerifier(otherPublic)
	require.NoError(t, err)
	_, err = other.VerifyCapabilityChallenge(valid)
	require.ErrorIs(t, err, ErrInvalid)
	otherChallenge := nonce + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(otherPrivate, []byte("newapi-upstreamops.cap.v1:"+nonce)))
	_, err = v.VerifyCapabilityChallenge(otherChallenge)
	require.ErrorIs(t, err, ErrInvalid)
	for _, invalid := range []string{"", strings.Repeat("a", 257), nonce, valid + ".extra", valid + "=", "@@." + strings.Split(valid, ".")[1], "AA." + strings.Split(valid, ".")[1], protocolToken(t, private, claims), nonce + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(private, []byte("v1."+nonce)))} {
		_, err := v.VerifyCapabilityChallenge(invalid)
		require.ErrorIs(t, err, ErrInvalid)
	}
	newlineNonce := nonce + "\n"
	newlineChallenge := newlineNonce + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(private, []byte("newapi-upstreamops.cap.v1:"+newlineNonce)))
	_, err = v.VerifyCapabilityChallenge(newlineChallenge)
	require.ErrorIs(t, err, ErrInvalid, "capability encoding must be canonical raw URL base64")
	_, err = v.VerifyCapabilityChallenge(valid + "\n")
	require.ErrorIs(t, err, ErrInvalid, "signature encoding must also be canonical")
}

func TestVerifierStrictProtocol(t *testing.T) {
	for _, name := range []string{"empty", "too-long", "format", "prefix", "wrong-key", "signature-encoding",
		"payload-encoding", "unknown-field", "trailing-json", "nonce-length", "nonce-encoding", "expired-boundary",
		"future-boundary", "ttl", "username-boundary"} {
		t.Run(name, func(t *testing.T) {
			v, private, req, claims := protocolFixture(t)
			raw := protocolToken(t, private, claims)
			switch name {
			case "empty":
				raw = ""
			case "too-long":
				raw = strings.Repeat("a", 8193)
			case "format":
				raw += ".extra"
			case "prefix":
				raw = "v2" + raw[2:]
			case "wrong-key":
				_, otherPrivate, err := ed25519.GenerateKey(nil)
				require.NoError(t, err)
				raw = protocolToken(t, otherPrivate, claims)
			case "signature-encoding":
				raw += "="
			case "payload-encoding":
				encoded := "v1.@@"
				raw = encoded + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(private, []byte(encoded)))
			case "unknown-field", "trailing-json":
				payload, err := json.Marshal(claims)
				require.NoError(t, err)
				if name == "unknown-field" {
					payload = append(payload[:len(payload)-1], []byte(`,"unknown":true}`)...)
				} else {
					payload = append(payload, []byte(" {}")...)
				}
				raw = signPayload(private, payload)
			case "nonce-length":
				claims.Nonce = base64.RawURLEncoding.EncodeToString(make([]byte, 15))
				raw = protocolToken(t, private, claims)
			case "nonce-encoding":
				// Same decoded bytes, but non-zero discarded trailing bits.
				claims.Nonce = claims.Nonce[:len(claims.Nonce)-1] + "B"
				raw = protocolToken(t, private, claims)
			case "expired-boundary":
				claims.IssuedAt -= 30
				claims.ExpiresAt -= 30
				raw = protocolToken(t, private, claims)
			case "future-boundary":
				claims.IssuedAt++
				claims.ExpiresAt++
				raw = protocolToken(t, private, claims)
			case "ttl":
				claims.ExpiresAt--
				raw = protocolToken(t, private, claims)
			case "username-boundary":
				claims.Actor.Username = strings.Repeat("x", 129)
				raw = protocolToken(t, private, claims)
			}
			_, err := v.Verify(raw, req, nil)
			require.ErrorIs(t, err, ErrInvalid)
			require.Equal(t, "invalid native assertion", err.Error())
			require.Empty(t, v.seen, "invalid assertions must not consume capacity")
		})
	}
}

func TestVerifierCopiesPublicKeyAndRejectsInvalidKey(t *testing.T) {
	for _, public := range []ed25519.PublicKey{nil, make([]byte, 31), make([]byte, 33)} {
		_, err := NewVerifier(public)
		require.ErrorIs(t, err, ErrInvalid)
	}
	v, private, req, claims := protocolFixture(t)
	public := append(ed25519.PublicKey(nil), private.Public().(ed25519.PublicKey)...)
	copied, err := NewVerifier(public)
	require.NoError(t, err)
	copied.now = v.now
	clear(public)
	got, err := copied.Verify(protocolToken(t, private, claims), req, nil)
	require.NoError(t, err)
	require.Equal(t, claims.Actor.UserID, got.Actor.UserID)
	var absent *Verifier
	_, err = absent.Verify(protocolToken(t, private, claims), req, nil)
	require.ErrorIs(t, err, ErrInvalid)
}

func TestVerifierExpiresReplayEntries(t *testing.T) {
	v, private, req, claims := protocolFixture(t)
	for i := range 4096 {
		v.seen[hex.EncodeToString([]byte{byte(i >> 8), byte(i)})] = claims.IssuedAt
	}
	_, err := v.Verify(protocolToken(t, private, claims), req, nil)
	require.NoError(t, err)
	require.Len(t, v.seen, 1)
	// The old assertion expires exactly at this fixed time.
	expiresAt := claims.ExpiresAt
	v.now = func() time.Time { return time.Unix(expiresAt, 0) }
	_, err = v.Verify(protocolToken(t, private, claims), req, nil)
	require.ErrorIs(t, err, ErrInvalid)
	claims.IssuedAt += 30
	claims.ExpiresAt += 30
	_, err = v.Verify(protocolToken(t, private, claims), req, nil)
	require.NoError(t, err)
	require.Len(t, v.seen, 1)
}

func TestVerifierConcurrentReplayConsumesOnce(t *testing.T) {
	v, private, req, claims := protocolFixture(t)
	raw := protocolToken(t, private, claims)
	results := make(chan error, 16)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			_, err := v.Verify(raw, req, nil)
			results <- err
		})
	}
	wg.Wait()
	close(results)
	accepted := 0
	for err := range results {
		if err == nil {
			accepted++
		} else {
			require.ErrorIs(t, err, ErrInvalid)
		}
	}
	require.Equal(t, 1, accepted)
}

func TestNativeRequestBindingPreservesRawQueryAndEscapedPath(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/api/channels/a%2Fb?x=%2F", nil)
	binding := NativeRequestBinding(req, []byte("body"))
	for _, tc := range []struct{ target, body string }{
		{"/api/channels/a/b?x=%2F", "body"},
		{"/api/channels/a%2Fb?x=/", "body"},
		{"/api/channels/a%2Fb?x=%2F", "changed"},
	} {
		other := httptest.NewRequest(http.MethodPost, tc.target, nil)
		require.NotEqual(t, binding, NativeRequestBinding(other, []byte(tc.body)))
	}
	require.NotEqual(t, binding, NativeRequestBinding(
		httptest.NewRequest(http.MethodGet, "/api/channels/a%2Fb?x=%2F", nil), []byte("body")))
}
