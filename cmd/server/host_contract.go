package main

import (
	"context"
	"errors"
	"net/http"

	"github.com/bejix/upstream-ops/backend/egress"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

// This is the private readiness contract consumed by both Unix and network
// hosts. Only the network host expects an instance and a live lease.
type workerCapabilities struct {
	Version              int    `json:"version"`
	NativeAuth           bool   `json:"native_auth"`
	AuthorizationVersion int    `json:"authorization_version"`
	Nonce                string `json:"nonce"`
	Instance             string `json:"instance,omitempty"`
}

func (deps nativeDependencies) capabilityHandler(mode startupMode) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Header("Cache-Control", "no-store")
		nonce, err := deps.verifier.VerifyCapabilityChallenge(c.GetHeader("X-NewAPI-UpstreamOps-Capabilities"))
		if err != nil {
			c.AbortWithStatus(http.StatusUnauthorized)
			return
		}
		reply := workerCapabilities{Version: 1, NativeAuth: true, AuthorizationVersion: 2, Nonce: nonce}
		if mode == startupNetwork {
			if deps.client == nil || deps.client.NetworkInstance() == "" || deps.client.CheckLease(c.Request.Context()) != nil {
				c.AbortWithStatus(http.StatusServiceUnavailable)
				return
			}
			reply.Instance = deps.client.NetworkInstance()
		}
		c.JSON(http.StatusOK, reply)
	}
}

// Install both guards before migrations or any background work. The database
// lease remains authoritative even when an old process resumes after a pause.
func (deps nativeDependencies) guardDatabase(db *gorm.DB) error {
	if deps.client == nil || !deps.client.ClusterEnabled() {
		return nil
	}
	check := deps.client.CheckLease
	if err := check(context.Background()); err != nil {
		return errors.New("cluster lease unavailable")
	}
	if err := registerLeaseChecks(db, check); err != nil {
		return err
	}
	egress.SetClusterLeaseCheck(check)
	return nil
}

func registerLeaseChecks(db *gorm.DB, check func(context.Context) error) error {
	// Recheck before database work as well as outgoing requests, rejecting
	// resumed jobs once the host lease has been revoked.
	guard := func(tx *gorm.DB) {
		if tx.Error == nil {
			_ = tx.AddError(check(tx.Statement.Context))
		}
	}
	for _, register := range []func(string, func(*gorm.DB)) error{
		db.Callback().Create().Before("gorm:begin_transaction").Register,
		db.Callback().Update().Before("gorm:begin_transaction").Register,
		db.Callback().Delete().Before("gorm:begin_transaction").Register,
		db.Callback().Query().Before("gorm:query").Register,
		db.Callback().Row().Before("gorm:row").Register,
		db.Callback().Raw().Before("gorm:raw").Register,
	} {
		if err := register("upstreamops:cluster_lease", guard); err != nil {
			return err
		}
	}
	return nil
}
