package main

import (
	"crypto/ed25519"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"

	"github.com/bejix/upstream-ops/backend/nativeauth"
	"github.com/bejix/upstream-ops/backend/nativedata"
)

func networkBootstrap() (nativeDependencies, error) {
	_, port, err := net.SplitHostPort(os.Getenv("NEWAPI_BRIDGE_LISTEN"))
	if err != nil {
		return nativeDependencies{}, errors.New("invalid network bridge listen address")
	}
	value, err := strconv.Atoi(port)
	if err != nil || value <= 0 || value > 65535 {
		return nativeDependencies{}, errors.New("invalid network bridge listen port")
	}
	public, err := base64.RawURLEncoding.Strict().DecodeString(os.Getenv("NEWAPI_BRIDGE_PUBLIC_KEY"))
	if err != nil || len(public) != ed25519.PublicKeySize {
		return nativeDependencies{}, errors.New("invalid network bridge public key")
	}
	verifier, err := nativeauth.NewVerifier(public)
	if err != nil {
		return nativeDependencies{}, err
	}
	input := nativedata.Bootstrap{Version: 1, Cluster: true, Origin: os.Getenv("NEWAPI_BRIDGE_ORIGIN"), Gateways: strings.Split(os.Getenv("NEWAPI_BRIDGE_GATEWAYS"), ","),
		TLSCert: os.Getenv("NEWAPI_BRIDGE_TLS_CERT"), TLSKey: os.Getenv("NEWAPI_BRIDGE_TLS_KEY"), TLSCA: os.Getenv("NEWAPI_BRIDGE_TLS_CA"), PeerName: os.Getenv("NEWAPI_BRIDGE_PEER_NAME"),
		Capability: os.Getenv("NEWAPI_BRIDGE_READ_CAPABILITY"), MatchCapability: os.Getenv("NEWAPI_BRIDGE_MATCH_CAPABILITY"), EventCapability: os.Getenv("NEWAPI_BRIDGE_EVENT_CAPABILITY"), AutomationCapability: os.Getenv("NEWAPI_BRIDGE_AUTOMATION_CAPABILITY"), NotifyCapability: os.Getenv("NEWAPI_BRIDGE_NOTIFY_CAPABILITY")}
	client, err := nativedata.New(input)
	if err != nil {
		return nativeDependencies{}, err
	}
	if err := verifier.BindNetworkInstance(client.NetworkInstance()); err != nil {
		client.Close()
		return nativeDependencies{}, err
	}
	return nativeDependencies{verifier: verifier, client: client}, nil
}

func networkHandler(handlers map[string]http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 {
			http.Error(w, "bridge mutual TLS required", 401)
			return
		}
		listener := r.Header.Get("X-NewAPI-UpstreamOps-Listener")
		handler := handlers[listener]
		if handler == nil {
			http.NotFound(w, r)
			return
		}
		copy := r.Clone(r.Context())
		copy.RemoteAddr = "127.0.0.1:0"
		handler.ServeHTTP(w, copy)
	})
}

func configureNetworkServer(server *http.Server, handlers map[string]http.Handler) error {
	tlsConfig, err := nativedata.BridgeTLS(os.Getenv("NEWAPI_BRIDGE_TLS_CERT"), os.Getenv("NEWAPI_BRIDGE_TLS_KEY"), os.Getenv("NEWAPI_BRIDGE_TLS_CA"), os.Getenv("NEWAPI_BRIDGE_PEER_NAME"))
	if err != nil {
		return err
	}
	server.Addr = os.Getenv("NEWAPI_BRIDGE_LISTEN")
	if server.Addr == "" {
		return errors.New("network bridge listen address required")
	}
	server.TLSConfig = tlsConfig
	server.TLSNextProto = map[string]func(*http.Server, *tls.Conn, http.Handler){}
	server.Handler = networkHandler(handlers)
	return nil
}
