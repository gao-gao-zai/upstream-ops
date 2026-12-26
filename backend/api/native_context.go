package api

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

func registerNativeChannelContext(g *gin.RouterGroup, d *Deps) {
	if g.BasePath() != "/api" {
		return
	}
	g.GET("/downstream/channels/:channel_id/context", func(c *gin.Context) {
		p := authz.FromContext(c)
		if p == nil || p.NativeProvider != "newapi" || !p.NewAPIChannelRead {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		id, err := strconv.ParseInt(c.Param("channel_id"), 10, 32)
		if err != nil || id <= 0 || strconv.FormatInt(id, 10) != c.Param("channel_id") || c.Request.URL.RawQuery != "" || c.Request.ContentLength > 0 {
			c.AbortWithStatus(http.StatusBadRequest)
			return
		}
		if !p.IsSuperAdmin && !p.AllChannels && !slices.Contains(p.NewAPIChannelIDs, int(id)) {
			c.AbortWithStatus(http.StatusNotFound)
			return
		}
		local, ok := d.DownstreamSvc.(interface {
			NativeChannelContext(context.Context, int64) (*downstream.NativeChannelContext, error)
		})
		if !ok || !nativeDownstreamEnabled(d.DownstreamSvc) {
			c.AbortWithStatus(http.StatusConflict)
			return
		}
		value, err := local.NativeChannelContext(c.Request.Context(), id)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.AbortWithStatus(http.StatusNotFound)
			return
		}
		if err != nil || value == nil || value.Channel.ID != id {
			fail(c, http.StatusServiceUnavailable, errors.New("本地渠道信息暂不可用"))
			return
		}
		output := *value
		output.Channel = nativeVisibleDownstreamChannel(value.Channel, p)
		response := nativeChannelRecords(c.Request.Context(), output, p, d.DB)
		c.Header("Cache-Control", "no-store")
		c.JSON(http.StatusOK, gin.H{"data": response})
	})
}

type nativeContextBalances struct {
	Status   string                         `json:"status"`
	Currency string                         `json:"currency"`
	Accounts []storage.AccountBalanceRecord `json:"accounts"`
}

type nativeContextHealth struct {
	Status string                      `json:"status"`
	Record *storage.NativeHealthRecord `json:"record,omitempty"`
}

type nativeContextResponse struct {
	downstream.NativeChannelContext
	Balances nativeContextBalances `json:"balances"`
	Health   nativeContextHealth   `json:"health"`
}

// Field permissions are independent of downstream metadata read. Derive
// supplier IDs only after scope filtering; raw diagnostics never enter the DTO.
func nativeChannelRecords(ctx context.Context, value downstream.NativeChannelContext, p *authz.Principal, db *gorm.DB) nativeContextResponse {
	result := nativeContextResponse{NativeChannelContext: value,
		Balances: nativeContextBalances{Status: "forbidden", Currency: "USD", Accounts: []storage.AccountBalanceRecord{}},
		Health:   nativeContextHealth{Status: "forbidden"}}
	if p.Can(authz.PermChannelsRead) {
		ids := []uint{}
		if value.Channel.Binding != nil {
			ids = append(ids, value.Channel.Binding.UpstreamChannelID)
		} else {
			for _, item := range value.Channel.NativeAssociations {
				if item.Active && item.Reason == "matched" && item.UpstreamChannelID != 0 && !slices.Contains(ids, item.UpstreamChannelID) {
					ids = append(ids, item.UpstreamChannelID)
				}
			}
		}
		result.Balances.Status = "unassociated"
		if value.Channel.NativeAssociationStatus == "restricted" {
			result.Balances.Status = "restricted"
		}
		if len(ids) > 0 {
			result.Balances.Status = "unavailable"
			if db != nil {
				accounts, err := storage.NewChannels(db).AccountBalanceRecords(ctx, ids)
				if err == nil {
					result.Balances.Accounts = accounts
					result.Balances.Status = "ready"
					if len(accounts) != len(ids) || value.Channel.NativeAssociationStatus == "restricted" {
						result.Balances.Status = "partial"
					}
				}
			}
		}
	}
	if p.Can(authz.PermHealthRead) {
		result.Health.Status = "unavailable"
		if db != nil {
			record, err := storage.NewHealth(db).NativeChannelRecord(ctx, value.DownstreamID, value.Channel.ID)
			switch {
			case errors.Is(err, gorm.ErrRecordNotFound):
				result.Health.Status = "missing"
			case err == nil && record.UpstreamChannelID != 0 && !p.CanSeeChannel(record.UpstreamChannelID):
				result.Health.Status = "restricted"
			case err == nil:
				result.Health.Record = record
				result.Health.Status = "ready"
				if record.Snapshot == nil {
					result.Health.Status = "missing"
				}
				if record.RetiredAt != nil {
					result.Health.Status = "retired"
				}
			}
		}
	}
	return result
}

// A local gateway channel and its supplier account use separate ID namespaces.
// Copy filtered metadata so the principal cannot mutate a shared cached result.
func nativeVisibleDownstreamChannel(item downstream.RemoteChannel, p *authz.Principal) downstream.RemoteChannel {
	if p == nil || p.NativeProvider != "newapi" || p.IsSuperAdmin || p.AllChannels {
		return item
	}
	// A visible gateway channel does not confer access to the supplier
	// inventory. Avoid revealing a hidden match through its status alone.
	if strings.HasPrefix(item.NativeAssociationStatus, "cost_") {
		rows := item.NativeCostAssociations
		if item.NativeAssociationStatus != nativedata.CostOnly || len(rows) != 1 || rows[0].Reason != nativedata.CostOnly ||
			rows[0].UpstreamChannelID == 0 || !p.CanSeeChannel(rows[0].UpstreamChannelID) {
			item.NativeAssociationStatus = "restricted"
		}
		item.NativeCostAssociations = nil
	}
	if item.Binding != nil && !p.CanSeeChannel(item.Binding.UpstreamChannelID) {
		item.Binding = nil
		item.NativeAssociationStatus = "restricted"
	}
	associations := make([]storage.NativeKeyAssociation, 0)
	for _, association := range item.NativeAssociations {
		if association.UpstreamChannelID != 0 && !p.CanSeeChannel(association.UpstreamChannelID) {
			item.NativeAssociationStatus = "restricted"
			continue
		}
		associations = append(associations, association)
	}
	item.NativeAssociations = associations
	diagnostics := make([]downstream.NativeKeyDiagnostic, 0)
	for _, diagnostic := range item.NativeKeyDiagnostics {
		if !p.CanSeeChannel(diagnostic.UpstreamChannelID) {
			item.NativeAssociationStatus = "restricted"
			continue
		}
		diagnostics = append(diagnostics, diagnostic)
	}
	item.NativeKeyDiagnostics = diagnostics
	return item
}
