package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/channel"
	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/externalapi"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

// Only these versioned, sanitized receipts are replayable. A pre-upgrade
// response could contain an unfiltered provider message or a plaintext key.
type externalKeyReplay struct {
	Version int             `json:"key_operation_v"`
	Result  json.RawMessage `json:"result"`
}

type externalKeyCommand struct {
	Action string                         `json:"action"`
	KeyID  int64                          `json:"key_id,omitempty"`
	Create *connector.APIKeyCreateRequest `json:"create,omitempty"`
	Update *connector.APIKeyUpdateRequest `json:"update,omitempty"`
}

type externalKeyInput struct {
	externalKeyCommand
	OperationID string `json:"operation_id,omitempty"`
	Confirm     bool   `json:"confirm,omitempty"`
}

func registerExternalKeyOperations(g *gin.RouterGroup, d *Deps) {
	keys := g.Group("/:id/api-keys")
	handler := func(action string) gin.HandlerFunc {
		return func(c *gin.Context) { externalKeyOperation(c, d, action) }
	}
	keys.POST("/prepare", handler("prepare"))
	keys.GET("/operations/:operation_id", handler("receipt"))
	keys.POST("", handler("create"))
	keys.PUT("/:key_id", handler("update"))
	keys.DELETE("/:key_id", handler("delete"))
	keys.POST("/:key_id/rotate", handler("rotate"))
	keys.POST("/:key_id/reveal", handler("reveal"))
}

func externalKeyReceipt(op *storage.ExternalKeyOperation) gin.H {
	return gin.H{"operation_id": op.ID, "channel_id": op.ChannelID, "key_id": op.KeyID, "action": op.Action,
		"state": op.State, "result_key_id": op.ResultKeyID, "expires_at": op.ExpiresAt,
		"created_at": op.CreatedAt, "started_at": op.StartedAt, "completed_at": op.CompletedAt}
}

func externalKeyOperation(c *gin.Context, d *Deps, action string) {
	id, err := uintParam(c, "id")
	if err != nil || id == 0 || c.Request.URL.RawQuery != "" {
		externalJSONError(c, 400, "invalid_key_target", "请指定上游账号 ID，不能携带查询参数", nil)
		return
	}
	client := externalClient(c)
	ctx := c.Request.Context()
	db := d.DB.WithContext(ctx)
	var op storage.ExternalKeyOperation
	load := func(operationID string) bool {
		if len(operationID) != 36 || db.Where("id = ? AND client_id = ? AND channel_id = ?", operationID, client.Client.ID, id).First(&op).Error != nil {
			externalJSONError(c, 404, "operation_not_found", "密钥操作不存在或不可访问", nil)
			return false
		}
		return true
	}
	if action == "receipt" {
		if load(c.Param("operation_id")) {
			c.JSON(http.StatusOK, gin.H{"data": externalKeyReceipt(&op)})
		}
		return
	}
	prepare := action == "prepare"
	body, err := io.ReadAll(io.LimitReader(c.Request.Body, (32<<10)+1))
	var input externalKeyInput
	if err != nil || len(body) > 32<<10 || !decodeAgentBody(body, &input) ||
		(prepare && (input.Confirm || input.OperationID != "")) || (!prepare && (!input.Confirm || input.Action != action || input.OperationID == "")) {
		externalJSONError(c, 400, "invalid_key_command", "请先预览操作，再使用原命令、operation_id 和 confirm=true 确认", nil)
		return
	}
	if input.Action == "reveal" && !externalapi.HasScope(client.Permissions, externalapi.ScopeChannelsCredentialsWrite) {
		externalJSONError(c, 403, "scope_required", "揭示明文还需要凭据权限", gin.H{"scope": externalapi.ScopeChannelsCredentialsWrite})
		return
	}
	if d.ChannelSvc == nil || d.Cipher == nil {
		externalJSONError(c, 503, "key_service_unavailable", "密钥管理服务不可用", nil)
		return
	}
	cmd := input.externalKeyCommand
	// Include the exact typed command and credential generation. A credential
	// rotation invalidates outstanding approvals, even for the same client ID.
	digest := agentDigest([]any{id, client.Client.SecretHash, cmd})
	if !prepare {
		if !load(input.OperationID) {
			return
		}
		keyID, keyErr := int64Param(c, "key_id")
		if (action != "create" && (keyErr != nil || keyID != cmd.KeyID)) || op.Action != action || op.CommandDigest != digest || op.State != "prepared" || !op.ExpiresAt.After(time.Now()) {
			externalJSONError(c, 409, "key_confirmation_invalid", "确认已过期、已使用或目标和参数已变化，请核对回执", nil)
			return
		}
	}
	channel.WithAPIKeyAccount(ctx, id, func(ctx context.Context) {
		var account storage.Channel
		if db.First(&account, id).Error != nil {
			externalJSONError(c, 404, "channel_not_found", "上游账号不存在", nil)
			return
		}
		if account.Type != storage.ChannelTypeNewAPI && account.Type != storage.ChannelTypeSub2API {
			externalJSONError(c, 422, "key_provider_unsupported", "该站点未支持密钥操作", nil)
			return
		}
		if !validExternalKeyCommand(cmd, account.Type) {
			externalJSONError(c, 400, "invalid_key_parameters", "请检查操作、目标、名称、额度和站点专用参数，不支持自定义密钥", nil)
			return
		}
		accountDigest := agentDigest([]any{storage.NativeAccountVersion(&account), storage.ProbeAccountVersion(&account), account.LoginExtraParams, account.ProxyEnabled, nativeDownstreamEnabled(d.DownstreamSvc)})
		if !prepare && op.AccountDigest != accountDigest {
			externalJSONError(c, 409, "key_account_changed", "上游账号或运行模式已变化，请重新预览", nil)
			return
		}
		snapshot, code := inspectExternalKey(ctx, d, id, cmd)
		if code != "" {
			externalJSONError(c, 409, code, "无法确认密钥身份、名称唯一性或排除在用引用，请先核对上游和下游", nil)
			return
		}
		if prepare {
			op = storage.ExternalKeyOperation{ID: eventbus.NewID(), ClientID: client.Client.ID, ChannelID: id, Action: cmd.Action, KeyID: cmd.KeyID, State: "prepared", CommandDigest: digest, AccountDigest: accountDigest, TargetDigest: snapshot.digest, ExpiresAt: time.Now().UTC().Add(5 * time.Minute)}
			if db.Create(&op).Error != nil {
				externalJSONError(c, 503, "key_audit_unavailable", "无法保存密钥预览", nil)
				return
			}
			data := externalKeyReceipt(&op)
			data["provider"] = account.Type
			data["command"] = cmd
			if snapshot.target != nil {
				data["current_name"] = snapshot.target.Name
			}
			if cmd.Action == "rotate" {
				data["old_key_retained"] = true
			}
			c.JSON(200, gin.H{"data": data})
			return
		}
		// Reauthenticate after the potentially slow supplier/host preflight.
		current, err := d.ExternalAuth.Authenticate(c.GetHeader("Authorization"))
		if err != nil || current.Client.ID != client.Client.ID || !externalapi.HasScope(current.Permissions, externalapi.ScopeChannelsKeysManage) || (action == "reveal" && !externalapi.HasScope(current.Permissions, externalapi.ScopeChannelsCredentialsWrite)) {
			externalJSONError(c, 403, "scope_required", "密钥操作权限已变化", nil)
			return
		}
		now := time.Now().UTC()
		// The durable unknown receipt precedes the one possible mutation. Never
		// reopen it after a timeout, crash or local completion failure.
		claim := db.Model(&op).Where("state = ? AND expires_at > ? AND target_digest = ?", "prepared", now, snapshot.digest).Updates(map[string]any{"state": "unknown", "started_at": now})
		if claim.Error != nil || claim.RowsAffected != 1 {
			externalJSONError(c, 409, "key_confirmation_invalid", "确认已使用、过期或目标发生变化，请核对回执", nil)
			return
		}
		resultID, plaintext, ok := runExternalKeyCommand(ctx, d, id, cmd, snapshot)
		state := "succeeded"
		if action == "rotate" {
			state = "replacement_created"
		}
		if ok {
			finished := time.Now().UTC()
			done := db.Model(&op).Where("state = ?", "unknown").Updates(map[string]any{"state": state, "result_key_id": resultID, "completed_at": finished})
			ok = done.Error == nil && done.RowsAffected == 1
		}
		if !ok {
			externalJSONError(c, 502, "key_outcome_unknown", "上游结果或本地回执未确认，请核对密钥列表，不要重复提交", gin.H{"operation_id": op.ID})
			return
		}
		data := externalKeyReceipt(&op)
		if action == "reveal" {
			data["key"] = plaintext
		}
		c.JSON(200, gin.H{"data": data})
	})
}

func runExternalKeyCommand(ctx context.Context, d *Deps, id uint, cmd externalKeyCommand, before *externalKeySnapshot) (int64, string, bool) {
	switch cmd.Action {
	case "create", "rotate":
		result, err := d.ChannelSvc.CreateAPIKey(ctx, id, *cmd.Create)
		if err != nil || result == nil || result.ID <= 0 || before.ids[result.ID] {
			return 0, "", false
		}
		after, ok := externalKeyList(ctx, d, id)
		if !ok || after[result.ID] == nil || after[result.ID].Name != cmd.Create.Name || (cmd.Action == "rotate" && after[cmd.KeyID] == nil) {
			return 0, "", false
		}
		for keyID, key := range after {
			if keyID != result.ID && strings.TrimSpace(key.Name) == cmd.Create.Name {
				return 0, "", false
			}
		}
		return result.ID, "", true
	case "delete":
		if d.ChannelSvc.DeleteAPIKey(ctx, id, cmd.KeyID) != nil {
			return 0, "", false
		}
		after, ok := externalKeyList(ctx, d, id)
		return cmd.KeyID, "", ok && after[cmd.KeyID] == nil
	case "update":
		result, err := d.ChannelSvc.UpdateAPIKey(ctx, id, cmd.KeyID, *cmd.Update)
		if err != nil || result == nil || result.ID != cmd.KeyID {
			return 0, "", false
		}
		after, ok := externalKeyList(ctx, d, id)
		return cmd.KeyID, "", ok && matchesKeyEdit(cmd.Update, before.target, after[cmd.KeyID])
	case "reveal":
		key, err := d.ChannelSvc.RevealAPIKey(ctx, id, cmd.KeyID)
		return cmd.KeyID, key, err == nil && nativedata.FullRelayKey(key)
	}
	return 0, "", false
}
