package main

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/bejix/upstream-ops/backend/nativeauth"
	"github.com/bejix/upstream-ops/backend/nativedata"
)

type startupMode uint8

const (
	startupStandalone startupMode = iota
	startupManagedUnix
	startupNetwork
)

type integrationOptions struct {
	managedUnix  string
	externalUnix string
	healthUnix   string
	nativeStdin  bool
}

func (opts integrationOptions) resolveMode(bridgeEnabled string) (startupMode, error) {
	if bridgeEnabled == "true" {
		if opts.nativeStdin || opts.managedUnix != "" || opts.externalUnix != "" || opts.healthUnix != "" {
			return startupStandalone, errors.New("network and Unix integration modes are mutually exclusive")
		}
		return startupNetwork, nil
	}
	if opts.managedUnix != "" {
		return startupManagedUnix, nil
	}
	if opts.nativeStdin {
		return startupStandalone, errors.New("native authentication requires managed mode")
	}
	if opts.healthUnix != "" {
		return startupStandalone, errors.New("health socket requires managed mode")
	}
	return startupStandalone, nil
}

func (mode startupMode) managed() bool {
	return mode == startupManagedUnix || mode == startupNetwork
}

// Called only when the external API is enabled and needs its own listener.
func (opts integrationOptions) validateExternalListener(mode startupMode) error {
	if mode == startupManagedUnix && opts.externalUnix == "" {
		return errors.New("managed external API requires a private Unix socket")
	}
	return nil
}

type nativeDependencies struct {
	verifier *nativeauth.Verifier
	client   *nativedata.Client
}

// The caller owns deps.close even on error if initialization acquired a lease.
func (mode startupMode) initializeNative(useStdin bool, stdin io.Reader) (nativeDependencies, error) {
	switch mode {
	case startupNetwork:
		deps, err := networkBootstrap()
		if err != nil {
			return deps, fmt.Errorf("network bridge initialization failed: %w", err)
		}
		return deps, nil
	case startupManagedUnix:
		if useStdin {
			return readLocalNativeBootstrap(stdin)
		}
	}
	return nativeDependencies{}, nil
}

func (deps nativeDependencies) close() {
	if deps.client != nil {
		deps.client.Close()
	}
}

func readLocalNativeBootstrap(stdin io.Reader) (nativeDependencies, error) {
	const maxBootstrapBytes = 4096
	invalidAuth := errors.New("invalid native authentication bootstrap")
	bootstrap, err := io.ReadAll(io.LimitReader(stdin, maxBootstrapBytes+1))
	if err != nil || len(bootstrap) > maxBootstrapBytes {
		return nativeDependencies{}, invalidAuth
	}
	var input struct {
		Version   int                   `json:"version"`
		PublicKey string                `json:"public_key"`
		HostData  *nativedata.Bootstrap `json:"host_data,omitempty"`
	}
	decoder := json.NewDecoder(bytes.NewReader(bootstrap))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		return nativeDependencies{}, invalidAuth
	}
	var trailing any
	public, err := base64.RawURLEncoding.Strict().DecodeString(input.PublicKey)
	if decoder.Decode(&trailing) != io.EOF || input.Version != 1 || err != nil || len(public) != ed25519.PublicKeySize ||
		base64.RawURLEncoding.EncodeToString(public) != input.PublicKey {
		return nativeDependencies{}, invalidAuth
	}
	verifier, err := nativeauth.NewVerifier(public)
	if err != nil {
		return nativeDependencies{}, invalidAuth
	}
	var client *nativedata.Client
	if input.HostData != nil {
		client, err = nativedata.New(*input.HostData)
		if err != nil {
			return nativeDependencies{}, errors.New("invalid native data bootstrap")
		}
	}
	return nativeDependencies{verifier: verifier, client: client}, nil
}
