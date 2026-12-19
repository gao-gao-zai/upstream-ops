package main

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bejix/upstream-ops/backend/nativedata"
)

func TestResolveStartupMode(t *testing.T) {
	tests := []struct {
		name   string
		bridge string
		flags  integrationOptions
		want   startupMode
		err    string
	}{
		{name: "standalone", want: startupStandalone},
		{name: "network opt-in is exact", bridge: "TRUE", want: startupStandalone},
		{name: "external socket only", flags: integrationOptions{externalUnix: "external.sock"}, want: startupStandalone},
		{name: "managed without native auth", flags: integrationOptions{managedUnix: "admin.sock"}, want: startupManagedUnix},
		{name: "managed with native auth and health", flags: integrationOptions{managedUnix: "admin.sock", healthUnix: "health.sock", nativeStdin: true}, want: startupManagedUnix},
		{name: "network", bridge: "true", want: startupNetwork},
		{name: "native auth alone", flags: integrationOptions{nativeStdin: true}, err: "native authentication requires managed mode"},
		{name: "health socket alone", flags: integrationOptions{healthUnix: "health.sock"}, err: "health socket requires managed mode"},
		{name: "network with stdin", bridge: "true", flags: integrationOptions{nativeStdin: true}, err: "network and Unix integration modes are mutually exclusive"},
		{name: "network with admin socket", bridge: "true", flags: integrationOptions{managedUnix: "admin.sock"}, err: "network and Unix integration modes are mutually exclusive"},
		{name: "network with external socket", bridge: "true", flags: integrationOptions{externalUnix: "external.sock"}, err: "network and Unix integration modes are mutually exclusive"},
		{name: "network with health socket", bridge: "true", flags: integrationOptions{healthUnix: "health.sock"}, err: "network and Unix integration modes are mutually exclusive"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.flags.resolveMode(tt.bridge)
			if tt.err != "" {
				if err == nil || err.Error() != tt.err {
					t.Fatalf("resolveMode error = %v, want %q", err, tt.err)
				}
				return
			}
			if err != nil || got != tt.want {
				t.Fatalf("resolveMode = %v, %v, want %v, nil", got, err, tt.want)
			}
		})
	}
}

func TestValidateExternalListener(t *testing.T) {
	var opts integrationOptions
	if err := opts.validateExternalListener(startupStandalone); err != nil {
		t.Fatalf("standalone external TCP listener rejected: %v", err)
	}
	if err := opts.validateExternalListener(startupManagedUnix); err == nil || err.Error() != "managed external API requires a private Unix socket" {
		t.Fatalf("managed mode without external socket error = %v", err)
	}
	opts.externalUnix = "external.sock"
	if err := opts.validateExternalListener(startupManagedUnix); err != nil {
		t.Fatalf("managed external Unix listener rejected: %v", err)
	}
}

type failingBootstrapReader struct{}

func (failingBootstrapReader) Read([]byte) (int, error) {
	return 0, errors.New("stdin unavailable")
}

func TestInitializeNativeDependencies(t *testing.T) {
	for _, mode := range []startupMode{startupStandalone, startupManagedUnix} {
		deps, err := mode.initializeNative(false, failingBootstrapReader{})
		if err != nil || deps.verifier != nil || deps.client != nil {
			t.Fatalf("mode %v initialized without native auth: verifier present=%t, client present=%t, err=%v", mode, deps.verifier != nil, deps.client != nil, err)
		}
		deps.close()
	}
	for _, tt := range []struct {
		listen string
		err    string
	}{
		{listen: "no-port", err: "invalid network bridge listen address"},
		{listen: "127.0.0.1:0", err: "invalid network bridge listen port"},
		{listen: "127.0.0.1:8443", err: "invalid network bridge public key"},
	} {
		t.Run(tt.listen, func(t *testing.T) {
			t.Setenv("NEWAPI_BRIDGE_LISTEN", tt.listen)
			t.Setenv("NEWAPI_BRIDGE_PUBLIC_KEY", "bad-key")
			_, err := startupNetwork.initializeNative(false, failingBootstrapReader{})
			if err == nil || err.Error() != "network bridge initialization failed: "+tt.err {
				t.Fatalf("network bootstrap error = %v", err)
			}
		})
	}
}

func TestLocalNativeBootstrap(t *testing.T) {
	private := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	public := base64.RawURLEncoding.EncodeToString(private.Public().(ed25519.PublicKey))
	authOnly := fmt.Sprintf(`{"version":1,"public_key":%q}`, public)
	withHostData := func(input nativedata.Bootstrap) string {
		t.Helper()
		data, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		return fmt.Sprintf(`{"version":1,"public_key":%q,"host_data":%s}`, public, data)
	}
	validHostData := withHostData(nativedata.Bootstrap{
		Version:    1,
		Socket:     filepath.Join(t.TempDir(), "native.sock"),
		Capability: base64.RawURLEncoding.EncodeToString(make([]byte, 32)),
	})
	const invalidAuth = "invalid native authentication bootstrap"
	tests := []struct {
		name     string
		input    string
		wantData bool
		err      string
	}{
		{name: "authentication only", input: authOnly},
		{name: "with host data", input: validHostData, wantData: true},
		{name: "4096 byte input", input: authOnly + strings.Repeat(" ", 4096-len(authOnly))},
		{name: "oversize input", input: authOnly + strings.Repeat(" ", 4097-len(authOnly)), err: invalidAuth},
		{name: "invalid JSON", input: `{`, err: invalidAuth},
		{name: "trailing JSON", input: authOnly + `{}`, err: invalidAuth},
		{name: "unknown field", input: strings.TrimSuffix(authOnly, `}`) + `,"unexpected":true}`, err: invalidAuth},
		{name: "unsupported version", input: strings.Replace(authOnly, `"version":1`, `"version":2`, 1), err: invalidAuth},
		{name: "wrong key length", input: fmt.Sprintf(`{"version":1,"public_key":%q}`, "AA"), err: invalidAuth},
		{name: "noncanonical key", input: fmt.Sprintf(`{"version":1,"public_key":%q}`, public+"\n"), err: invalidAuth},
		{name: "invalid host data", input: withHostData(nativedata.Bootstrap{}), err: "invalid native data bootstrap"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			deps, err := startupManagedUnix.initializeNative(true, strings.NewReader(tt.input))
			if tt.err != "" {
				if err == nil || err.Error() != tt.err || deps.verifier != nil || deps.client != nil {
					t.Fatalf("bootstrap with invalid input: verifier present=%t, client present=%t, err=%v, want %q", deps.verifier != nil, deps.client != nil, err, tt.err)
				}
				return
			}
			if err != nil || deps.verifier == nil || (deps.client != nil) != tt.wantData {
				t.Fatalf("bootstrap: verifier present=%t, client present=%t, err=%v, want client=%t", deps.verifier != nil, deps.client != nil, err, tt.wantData)
			}
			defer deps.close()
			nonce := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{1}, 16))
			sig := ed25519.Sign(private, []byte("newapi-upstreamops.cap.v1:"+nonce))
			if got, err := deps.verifier.VerifyCapabilityChallenge(nonce + "." + base64.RawURLEncoding.EncodeToString(sig)); err != nil || got != nonce {
				t.Fatalf("authenticated challenge = %q, %v", got, err)
			}
		})
	}
	if _, err := startupManagedUnix.initializeNative(true, failingBootstrapReader{}); err == nil || err.Error() != invalidAuth {
		t.Fatalf("bootstrap with unreadable stdin error = %v", err)
	}
}
