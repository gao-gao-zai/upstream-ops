package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/agentwire"
	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/health"
	"github.com/bejix/upstream-ops/backend/nativeauth"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

type agentDownstream interface {
	NativeDownstreamID() uint
	NativeDataEnabled() bool
	NativeChannelContextReadOnly(context.Context, int64) (*downstream.NativeChannelContext, error)
}
type agentBalanceService interface {
	AgentBalanceState(context.Context, *storage.Channel) (string, string, error)
	AgentReadBalance(context.Context, *storage.Channel) (*connector.BalanceResult, error)
}

func registerAgentOps(r *gin.Engine, d *Deps) {
	r.POST("/v1/agent/:operation/:id", func(c *gin.Context) {
		c.Header("Cache-Control", "no-store")
		body, err := io.ReadAll(io.LimitReader(c.Request.Body, (16<<10)+1))
		if err != nil || len(body) > 16<<10 || d.AgentVerifier == nil {
			if d.Log != nil {
				d.Log.Warn("Private agent assertion rejected")
			}
			c.AbortWithStatus(http.StatusUnauthorized)
			return
		}
		claims, err := d.AgentVerifier.VerifyAgent(c.GetHeader("X-UpstreamOps-Agent-Assertion"), c.Request, body)
		id, idErr := strconv.ParseInt(c.Param("id"), 10, 64)
		if err != nil || idErr != nil || claims.ChannelID != id || claims.Operation != c.Param("operation") {
			if d.Log != nil {
				d.Log.Warn("Private agent assertion rejected")
			}
			c.AbortWithStatus(http.StatusUnauthorized)
			return
		}
		permission := "channels:read"
		if claims.Operation == "history" {
			permission = "health:read"
		}
		if !slices.Contains(claims.Identity.Permissions, permission) || claims.Operation != "history" && !slices.Contains(claims.Identity.Permissions, "downstream:read") || strings.HasPrefix(claims.Operation, "balance-") && !slices.Contains(claims.Identity.Permissions, "channels:operate") {
			if d.Log != nil {
				d.Log.Warn("Private agent permission rejected", "user_id", claims.Identity.UserID, "run_id", claims.Identity.RunID, "channel_id", id, "operation", claims.Operation)
			}
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		source, ok := d.DownstreamSvc.(agentDownstream)
		if !ok || !source.NativeDataEnabled() || source.NativeDownstreamID() == 0 || d.DB == nil {
			c.AbortWithStatus(http.StatusServiceUnavailable)
			return
		}
		if d.Log != nil {
			d.Log.Info("Private agent request authorized", "user_id", claims.Identity.UserID, "run_id", claims.Identity.RunID, "session_id", claims.Identity.SessionID, "owner_epoch", claims.Identity.OwnerEpoch, "channel_id", id, "operation", claims.Operation)
		}
		switch claims.Operation {
		case "context":
			var query struct {
				Include []string `json:"include"`
			}
			if !decodeAgentBody(body, &query) || !validAgentFields(query.Include, []string{"relation", "account", "balance"}) {
				c.AbortWithStatus(http.StatusBadRequest)
				return
			}
			value, _, _, err := agentChannelContext(c.Request.Context(), d, source, claims)
			if err != nil {
				c.AbortWithStatus(http.StatusServiceUnavailable)
				return
			}
			if len(query.Include) > 0 {
				if !slices.Contains(query.Include, "account") {
					value.Account = nil
				}
				if !slices.Contains(query.Include, "balance") {
					value.Balance = nil
				}
				if !slices.Contains(query.Include, "relation") {
					value.RelationVersion = ""
				}
			}
			c.JSON(http.StatusOK, value)
		case "history":
			agentHistory(c, d, source, claims, body)
		case "balance-prepare":
			var empty struct{}
			if !decodeAgentBody(body, &empty) {
				c.AbortWithStatus(http.StatusBadRequest)
				return
			}
			target, _, _, err := agentBalanceTarget(c.Request.Context(), d, source, claims)
			if err != nil {
				c.AbortWithStatus(http.StatusConflict)
				return
			}
			c.JSON(http.StatusOK, target)
		case "balance-refresh":
			agentRefreshBalance(c, d, source, claims, body)
		case "balance-receipt":
			var query struct {
				CommandID string `json:"command_id"`
			}
			if !decodeAgentBody(body, &query) || !validAgentCommandID(query.CommandID) {
				c.AbortWithStatus(http.StatusBadRequest)
				return
			}
			var journal storage.AgentBalanceJournal
			if d.DB.WithContext(c.Request.Context()).Where("command_id = ? AND channel_id = ? AND principal_version = ?", query.CommandID, id, agentPrincipalVersion(claims)).First(&journal).Error != nil || !agentAccountAllowed(claims.Identity, journal.AccountID) {
				c.AbortWithStatus(http.StatusNotFound)
				return
			}
			c.JSON(http.StatusOK, journal.Receipt())
		default:
			c.AbortWithStatus(http.StatusNotFound)
		}
	})
}

func decodeAgentBody(body []byte, out any) bool {
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if decoder.Decode(out) != nil {
		return false
	}
	var extra any
	return decoder.Decode(&extra) == io.EOF
}
func validAgentFields(fields, allowed []string) bool {
	for i, field := range fields {
		if !slices.Contains(allowed, field) || slices.Contains(fields[:i], field) {
			return false
		}
	}
	return true
}
func agentDigest(value any) string {
	body, _ := json.Marshal(value)
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}
func agentAccountAllowed(identity agentwire.AgentIdentity, id uint) bool {
	return id > 0 && (identity.AllUpstreams || slices.Contains(identity.UpstreamIDs, id))
}

func agentChannelContext(ctx context.Context, d *Deps, source agentDownstream, claims *nativeauth.AgentClaims) (*agentwire.AgentChannelContext, *storage.Channel, time.Time, error) {
	raw, err := source.NativeChannelContextReadOnly(ctx, claims.ChannelID)
	if err != nil {
		return nil, nil, time.Time{}, err
	}
	out := &agentwire.AgentChannelContext{ChannelID: claims.ChannelID, Status: "unknown", ObservedAt: raw.ObservedAt}
	rows := raw.Channel.NativeCostAssociations
	if len(rows) == 0 {
		out.Status = "unbound"
		if raw.Channel.NativeAssociationStatus == "unavailable" || raw.Channel.NativeAssociationStatus == "" {
			out.Status = "unknown"
		}
		return out, nil, time.Time{}, nil
	}
	owner := uint(0)
	validUntil := time.Now().UTC().Add(5 * time.Minute)
	versions := make([]any, 0, len(rows))
	for _, row := range rows {
		if row.Active && row.UpstreamChannelID > 0 && !agentAccountAllowed(claims.Identity, row.UpstreamChannelID) {
			out.Status = "restricted"
			return out, nil, time.Time{}, nil
		}
	}
	for _, row := range rows {
		if !row.Active {
			continue
		}
		if row.Reason != "matched" && row.Reason != "manual_matched" || row.UpstreamChannelID == 0 || row.SourceVersion == "" || row.CredentialVersion == "" || row.ValidUntil == nil || !row.ValidUntil.After(time.Now()) {
			out.Status = "stale"
			return out, nil, time.Time{}, nil
		}
		if owner != 0 && owner != row.UpstreamChannelID {
			out.Status = "mixed"
			return out, nil, time.Time{}, nil
		}
		owner = row.UpstreamChannelID
		if row.ValidUntil.Before(validUntil) {
			validUntil = *row.ValidUntil
		}
		versions = append(versions, []any{row.Epoch, row.Fingerprint, row.SourceVersion, row.CredentialVersion, row.UpstreamChannelID, row.UpstreamKeyID, row.Ratio, row.GroupName, row.ValidUntil})
	}
	if owner == 0 {
		out.Status = "unbound"
		return out, nil, time.Time{}, nil
	}
	if raw.Channel.Binding != nil && raw.Channel.Binding.UpstreamChannelID != owner {
		out.Status = "mixed"
		return out, nil, time.Time{}, nil
	}
	// Resolve uniqueness globally before authorization, then reveal nothing about
	// candidates outside the caller's current account scope.
	if !agentAccountAllowed(claims.Identity, owner) {
		out.Status = "restricted"
		return out, nil, time.Time{}, nil
	}
	var account storage.Channel
	if err := d.DB.WithContext(ctx).First(&account, owner).Error; err != nil {
		return nil, nil, time.Time{}, err
	}
	out.Status = "bound"
	out.RelationVersion = agentDigest([]any{source.NativeDownstreamID(), claims.ChannelID, versions, raw.Channel.Binding, storage.NativeAccountVersion(&account)})
	out.Account = &agentwire.AgentAccount{ID: owner, Name: account.Name, Provider: string(account.Type)}
	sample := &agentwire.AgentBalanceSample{Value: account.LastBalance, Currency: "unknown", SampledAt: account.LastBalanceAt, SampledAtSource: "collector_observed"}
	if account.LastBalanceAt != nil {
		ageSeconds := max(int64(0), int64(time.Since(*account.LastBalanceAt).Seconds()))
		sample.AgeSeconds = &ageSeconds
	}
	out.Balance = sample
	return out, &account, validUntil, nil
}

func agentBalanceTarget(ctx context.Context, d *Deps, source agentDownstream, claims *nativeauth.AgentClaims) (*agentwire.AgentBalanceTarget, *storage.Channel, string, error) {
	projection, account, expires, err := agentChannelContext(ctx, d, source, claims)
	if err != nil {
		return nil, nil, "", err
	}
	if account == nil || projection.Status != "bound" {
		return nil, nil, "", errors.New("unique_current_account_required")
	}
	balance, ok := d.ChannelSvc.(agentBalanceService)
	if !ok {
		return nil, nil, "", errors.New("balance_incompatible")
	}
	accountVersion, credentialVersion, err := balance.AgentBalanceState(ctx, account)
	if err != nil {
		return nil, nil, "", err
	}
	var session storage.AuthSession
	readErr := d.DB.WithContext(ctx).Where("channel_id = ?", account.ID).First(&session).Error
	var saved *storage.AuthSession
	if readErr == nil {
		saved = &session
	} else if !errors.Is(readErr, gorm.ErrRecordNotFound) {
		return nil, nil, "", readErr
	}
	baseVersion, currentCredential := storage.AgentBalanceVersions(account, saved)
	if currentCredential != credentialVersion {
		return nil, nil, "", errors.New("credentials_changed")
	}
	return &agentwire.AgentBalanceTarget{ChannelID: claims.ChannelID, AccountID: account.ID, RelationVersion: projection.RelationVersion, AccountVersion: accountVersion, CredentialVersion: credentialVersion, ExpiresAt: expires}, account, baseVersion, nil
}

func agentPrincipalVersion(claims *nativeauth.AgentClaims) string {
	return agentDigest([]any{claims.Gateway, claims.Identity.UserID, claims.Identity.RunID, claims.Identity.SessionID, claims.Identity.OwnerEpoch})
}
func validAgentCommandID(value string) bool {
	if len(value) < 16 || len(value) > 128 {
		return false
	}
	for _, r := range value {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' {
			continue
		}
		return false
	}
	return true
}

func agentRefreshBalance(c *gin.Context, d *Deps, source agentDownstream, claims *nativeauth.AgentClaims, body []byte) {
	var command agentwire.AgentBalanceCommand
	if !decodeAgentBody(body, &command) || command.ChannelID != claims.ChannelID || command.Target.ChannelID != claims.ChannelID || !validAgentCommandID(command.CommandID) {
		c.AbortWithStatus(http.StatusBadRequest)
		return
	}
	principal := agentPrincipalVersion(claims)
	requestVersion := agentDigest(command)
	var existing storage.AgentBalanceJournal
	readErr := d.DB.WithContext(c.Request.Context()).Where("command_id = ?", command.CommandID).First(&existing).Error
	if readErr == nil {
		if existing.RequestVersion != requestVersion || existing.PrincipalVersion != principal || !agentAccountAllowed(claims.Identity, existing.AccountID) {
			c.AbortWithStatus(http.StatusConflict)
			return
		}
		c.JSON(http.StatusOK, existing.Receipt())
		return
	}
	if !errors.Is(readErr, gorm.ErrRecordNotFound) {
		c.AbortWithStatus(http.StatusServiceUnavailable)
		return
	}
	if !command.Target.ExpiresAt.After(time.Now()) || command.Target.ExpiresAt.After(time.Now().Add(5*time.Minute+5*time.Second)) {
		c.AbortWithStatus(http.StatusConflict)
		return
	}
	target, account, baseVersion, err := agentBalanceTarget(c.Request.Context(), d, source, claims)
	if err != nil || target.AccountID != command.Target.AccountID || target.RelationVersion != command.Target.RelationVersion || target.AccountVersion != command.Target.AccountVersion || target.CredentialVersion != command.Target.CredentialVersion {
		c.AbortWithStatus(http.StatusConflict)
		return
	}
	journal := storage.AgentBalanceJournal{CommandID: command.CommandID, RequestVersion: requestVersion, PrincipalVersion: principal, ActorID: claims.Identity.UserID, RunID: claims.Identity.RunID, SessionID: claims.Identity.SessionID, OwnerEpoch: claims.Identity.OwnerEpoch, ChannelID: claims.ChannelID, AccountID: account.ID, StartedAt: time.Now().UTC()}
	claimed, err := storage.ClaimAgentBalance(c.Request.Context(), d.DB, &journal, baseVersion, target.CredentialVersion)
	if err != nil {
		c.AbortWithStatus(http.StatusConflict)
		return
	}
	if !claimed {
		c.JSON(http.StatusOK, journal.Receipt())
		return
	}
	balance := d.ChannelSvc.(agentBalanceService)
	result, err := balance.AgentReadBalance(c.Request.Context(), account)
	if err == nil && result != nil {
		latest, _, _, checkErr := agentBalanceTarget(c.Request.Context(), d, source, claims)
		if checkErr == nil && latest.RelationVersion == target.RelationVersion && latest.AccountVersion == target.AccountVersion && latest.CredentialVersion == target.CredentialVersion {
			_ = storage.CompleteAgentBalance(c.Request.Context(), d.DB, &journal, baseVersion, target.CredentialVersion, result.Balance, result.SampledAt)
		}
	}
	// On timeout, crash, target change or commit uncertainty the durable unknown
	// receipt remains authoritative. Repeating this command only reads it.
	c.JSON(http.StatusOK, journal.Receipt())
}

func agentHistory(c *gin.Context, d *Deps, source agentDownstream, claims *nativeauth.AgentClaims, body []byte) {
	var query agentwire.AgentHealthHistoryQuery
	if !decodeAgentBody(body, &query) || query.ChannelID != claims.ChannelID || query.Start <= 0 || query.End <= query.Start || query.End-query.Start > 86400 || query.End > time.Now().Add(time.Minute).Unix() || query.Limit < 1 || query.Limit > 2000 || !slices.Contains([]string{"trend", "observations", "transitions"}, query.View) || !validAgentFields(query.Kinds, []string{"downstream", "upstream", "probe"}) || !validAgentFields(query.Include, []string{"metrics", "error_class", "error_sample", "latency"}) {
		c.AbortWithStatus(http.StatusBadRequest)
		return
	}
	scope := storage.NativeReadScope{DownstreamID: source.NativeDownstreamID(), GatewayIDs: []int64{claims.ChannelID}, AllUpstreams: claims.Identity.AllUpstreams, UpstreamIDs: claims.Identity.UpstreamIDs}
	repo := storage.NewHealth(d.DB.WithContext(c.Request.Context())).ReadOnly().WithNativeReadScope(scope)
	out := &agentwire.AgentHealthHistory{ChannelID: query.ChannelID, Start: query.Start, End: query.End, View: query.View, Status: "available", Scope: "historically_authorized", Rows: []agentwire.AgentHealthRow{}}
	target, err := repo.AgentTarget(c.Request.Context())
	if err != nil {
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			c.AbortWithStatus(http.StatusServiceUnavailable)
			return
		}
		out.Status = "unavailable"
		c.JSON(http.StatusOK, out)
		return
	}
	start, end := time.Unix(query.Start, 0).UTC(), time.Unix(query.End, 0).UTC()
	if query.View == "transitions" {
		if !claims.Identity.AllUpstreams {
			out.Status = "restricted"
			out.Scope = "historical_ownership_unavailable"
			c.JSON(http.StatusOK, out)
			return
		}
		rows, readErr := repo.AgentTransitions(c.Request.Context(), target.ID, start, end, 2001)
		if readErr != nil {
			c.AbortWithStatus(http.StatusServiceUnavailable)
			return
		}
		out.ScanCapped = len(rows) > query.Limit
		for _, row := range rows[:min(len(rows), query.Limit)] {
			from, to := string(row.FromState), string(row.ToState)
			states := []string{"healthy", "degraded", "open", "half_open", "unknown", "manual_off"}
			if !slices.Contains(states, from) {
				from = "unknown"
			}
			if !slices.Contains(states, to) {
				to = "unknown"
			}
			out.Rows = append(out.Rows, agentwire.AgentHealthRow{ID: row.ID, At: row.ChangedAt, Kind: "transition", FromState: from, ToState: to})
		}
	} else {
		rows, readErr := repo.AgentHistory(c.Request.Context(), target.ID, start, end, query.Kinds, 2001)
		if readErr != nil {
			c.AbortWithStatus(http.StatusServiceUnavailable)
			return
		}
		out.ScanCapped = len(rows) > 2000
		rows = rows[:min(len(rows), 2000)]
		if query.View == "trend" {
			out.Rows = health.AgentTrend(rows, start, end, target.EffectiveThresholds)
			if out.ScanCapped {
				out.Status = "partial"
			}
		} else {
			out.ScanCapped = len(rows) > query.Limit || out.ScanCapped
			for _, row := range rows[:min(len(rows), query.Limit)] {
				item := agentwire.AgentHealthRow{ID: row.ID, At: row.StartedAt, Kind: row.Source, Success: &row.Success, StatusCode: &row.StatusCode}
				if !slices.Contains([]string{"downstream", "upstream"}, item.Kind) {
					item.Kind = "unknown"
				}
				if row.Source == "upstream" && row.MatchConfidence == "active_probe" {
					item.Kind = "probe"
				}
				if slices.Contains(query.Include, "latency") {
					item.FirstTokenMS, item.LatencyMS = row.FirstTokenMS, row.TotalLatencyMS
				}
				if !row.Success && (slices.Contains(query.Include, "error_class") || slices.Contains(query.Include, "error_sample")) {
					item.ErrorClass = "supplier_error"
					if row.StatusCode == 429 {
						item.ErrorClass = "rate_limited"
					}
					if row.StatusCode == 401 || row.StatusCode == 403 {
						item.ErrorClass = "authentication_failed"
					}
					if row.FailureOrigin == "unknown_outcome" {
						item.ErrorClass = "unknown_outcome"
					}
					if slices.Contains(query.Include, "error_sample") {
						item.ErrorSample = item.ErrorClass
					}
				}
				out.Rows = append(out.Rows, item)
			}
		}
	}
	if len(out.Rows) > query.Limit {
		out.Rows = out.Rows[:query.Limit]
	}
	payload, err := json.Marshal(out)
	if err != nil {
		c.AbortWithStatus(http.StatusServiceUnavailable)
		return
	}
	for len(payload) > 2<<20 && len(out.Rows) > 0 {
		out.ScanCapped = true
		out.Rows = out.Rows[:len(out.Rows)-1]
		payload, _ = json.Marshal(out)
	}
	c.Data(http.StatusOK, "application/json", payload)
}
