package api

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/externalapi"
	"github.com/bejix/upstream-ops/backend/runtimeconfig"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

const (
	externalAuthorizedClientKey = "external_authorized_client"
	externalRequestIDKey        = "external_request_id"
)

// externalRouteRule is deliberately kept separate from the WebUI router. A
// newly-added /api route is not reachable through /v1 until it is explicitly
// added here and assigned a scope.
type externalRouteRule struct {
	method  string
	pattern string
	scope   string
}

var externalRouteRules = []externalRouteRule{
	{http.MethodGet, "/v1/channels", externalapi.ScopeChannelsRead},
	{http.MethodPost, "/v1/channels", externalapi.ScopeChannelsManage},
	{http.MethodGet, "/v1/channels/:id", externalapi.ScopeChannelsRead},
	{http.MethodPut, "/v1/channels/:id", externalapi.ScopeChannelsManage},
	{http.MethodDelete, "/v1/channels/:id", externalapi.ScopeChannelsManage},
	{http.MethodPost, "/v1/channels/sync-all", externalapi.ScopeChannelsOperate},
	{http.MethodPost, "/v1/channels/:id/clear-login-info", externalapi.ScopeChannelsManage},
	{http.MethodPost, "/v1/channels/:id/enable", externalapi.ScopeChannelsManage},
	{http.MethodPost, "/v1/channels/:id/disable", externalapi.ScopeChannelsManage},
	{http.MethodPost, "/v1/channels/:id/test-login", externalapi.ScopeChannelsOperate},
	{http.MethodPost, "/v1/channels/:id/refresh-balance", externalapi.ScopeChannelsOperate},
	{http.MethodPost, "/v1/channels/:id/refresh-rates", externalapi.ScopeChannelsOperate},
	{http.MethodPost, "/v1/channels/:id/redeem", externalapi.ScopeChannelsOperate},
	{http.MethodGet, "/v1/channels/:id/recharge-info", externalapi.ScopeChannelsRead},
	{http.MethodPost, "/v1/channels/:id/recharge", externalapi.ScopeChannelsOperate},
	{http.MethodGet, "/v1/channels/:id/subscription-info", externalapi.ScopeChannelsRead},
	{http.MethodPost, "/v1/channels/:id/subscription", externalapi.ScopeChannelsOperate},
	{http.MethodGet, "/v1/channels/:id/subscription-usage", externalapi.ScopeChannelsRead},
	{http.MethodGet, "/v1/channels/:id/api-keys/groups", externalapi.ScopeChannelsCredentialsRead},
	{http.MethodGet, "/v1/channels/:id/api-keys", externalapi.ScopeChannelsCredentialsRead},
	{http.MethodPost, "/v1/channels/:id/api-keys/prepare", externalapi.ScopeChannelsKeysManage},
	{http.MethodGet, "/v1/channels/:id/api-keys/operations/:operation_id", externalapi.ScopeChannelsKeysManage},
	{http.MethodPost, "/v1/channels/:id/api-keys", externalapi.ScopeChannelsKeysManage},
	{http.MethodPut, "/v1/channels/:id/api-keys/:key_id", externalapi.ScopeChannelsKeysManage},
	{http.MethodDelete, "/v1/channels/:id/api-keys/:key_id", externalapi.ScopeChannelsKeysManage},
	{http.MethodPost, "/v1/channels/:id/api-keys/:key_id/rotate", externalapi.ScopeChannelsKeysManage},
	{http.MethodPost, "/v1/channels/:id/api-keys/:key_id/reveal", externalapi.ScopeChannelsKeysManage},
	{http.MethodPost, "/v1/channels/:id/sync", externalapi.ScopeChannelsOperate},
	{http.MethodGet, "/v1/channels/:id/rates", externalapi.ScopeRatesRead},
	{http.MethodGet, "/v1/channels/:id/balance-history", externalapi.ScopeChannelsRead},

	{http.MethodGet, "/v1/downstream", externalapi.ScopeDownstreamRead},
	{http.MethodPut, "/v1/downstream", externalapi.ScopeDownstreamManage},
	{http.MethodDelete, "/v1/downstream", externalapi.ScopeDownstreamManage},
	{http.MethodPost, "/v1/downstream/test", externalapi.ScopeDownstreamManage},
	{http.MethodGet, "/v1/downstream/summary", externalapi.ScopeDownstreamRead},
	{http.MethodGet, "/v1/downstream/channels", externalapi.ScopeDownstreamRead},
	{http.MethodGet, "/v1/downstream/temporary-group-ratios", externalapi.ScopeDownstreamRead},
	{http.MethodPut, "/v1/downstream/groups/:group/temporary-ratio", externalapi.ScopeDownstreamManage},
	{http.MethodDelete, "/v1/downstream/groups/:group/temporary-ratio", externalapi.ScopeDownstreamManage},
	{http.MethodGet, "/v1/downstream/key-options", externalapi.ScopeBindingsManage},
	{http.MethodPut, "/v1/downstream/channels/:channel_id/binding", externalapi.ScopeBindingsManage},
	{http.MethodPut, "/v1/downstream/channels/:channel_id/ratio-override", externalapi.ScopeBindingsManage},
	{http.MethodDelete, "/v1/downstream/channels/:channel_id/binding", externalapi.ScopeBindingsManage},

	{http.MethodGet, "/v1/rate-groups", externalapi.ScopeRatesRead},
	{http.MethodGet, "/v1/rate-changes", externalapi.ScopeRatesRead},
	{http.MethodGet, "/v1/health/overview", externalapi.ScopeHealthRead},
	{http.MethodGet, "/v1/health/settings", externalapi.ScopeHealthRead},
	{http.MethodGet, "/v1/health/probe-sources", externalapi.ScopeHealthManage},
	{http.MethodPost, "/v1/health/probe-keys", externalapi.ScopeHealthManage},
	{http.MethodPost, "/v1/health/probe-plans/dedicated", externalapi.ScopeHealthManage},
	{http.MethodPost, "/v1/health/probe-plans", externalapi.ScopeHealthManage},
	{http.MethodPut, "/v1/health/probe-plans/:id", externalapi.ScopeHealthManage},
	{http.MethodDelete, "/v1/health/probe-plans/:id", externalapi.ScopeHealthManage},
	{http.MethodPost, "/v1/health/settings/preview", externalapi.ScopeHealthManage},
	{http.MethodPut, "/v1/health/settings", externalapi.ScopeHealthManage},
	{http.MethodGet, "/v1/health/targets", externalapi.ScopeHealthRead},
	{http.MethodPut, "/v1/health/targets", externalapi.ScopeHealthManage},
	{http.MethodPost, "/v1/health/collect", externalapi.ScopeHealthOperate},
	{http.MethodPost, "/v1/health/probe-usage/collect", externalapi.ScopeHealthOperate},
	{http.MethodGet, "/v1/health/channels/:id/trend", externalapi.ScopeHealthRead},
	{http.MethodGet, "/v1/health/channels/:id/observations", externalapi.ScopeHealthRead},
	{http.MethodGet, "/v1/health/channels/:id/transitions", externalapi.ScopeHealthRead},

	{http.MethodGet, "/v1/downstream/margins/summary", externalapi.ScopeMarginsRead},
	{http.MethodGet, "/v1/downstream/margins/trend", externalapi.ScopeMarginsRead},
	{http.MethodGet, "/v1/downstream/margins/breakdown", externalapi.ScopeMarginsRead},
	{http.MethodGet, "/v1/downstream/margins/detail", externalapi.ScopeMarginsRead},
	{http.MethodPost, "/v1/downstream/margins/refresh", externalapi.ScopeMarginsOperate},
	{http.MethodPost, "/v1/downstream/margins/reconcile", externalapi.ScopeMarginsOperate},
	{http.MethodGet, "/v1/downstream/margins/jobs", externalapi.ScopeMarginsRead},

	{http.MethodGet, "/v1/strategy/overview", externalapi.ScopeStrategyRead},
	{http.MethodGet, "/v1/strategy/policy", externalapi.ScopeStrategyRead},
	{http.MethodPut, "/v1/strategy/policy", externalapi.ScopeStrategyManage},
	{http.MethodPost, "/v1/strategy/evaluate", externalapi.ScopeStrategyManage},
	{http.MethodGet, "/v1/strategy/plans", externalapi.ScopeStrategyRead},
	{http.MethodGet, "/v1/strategy/plans/:id", externalapi.ScopeStrategyRead},
	{http.MethodPost, "/v1/strategy/plans/:id/approve", externalapi.ScopeStrategyManage},
	{http.MethodPost, "/v1/strategy/plans/:id/reject", externalapi.ScopeStrategyManage},
	{http.MethodPost, "/v1/strategy/plans/:id/execute", externalapi.ScopeStrategyExecute},
	{http.MethodPost, "/v1/strategy/plans/:id/actions/:action_id/execute", externalapi.ScopeStrategyExecute},
	{http.MethodPost, "/v1/strategy/plans/:id/actions/:action_id/confirm-execute", externalapi.ScopeStrategyExecute},
	{http.MethodGet, "/v1/strategy/executions", externalapi.ScopeStrategyRead},
	{http.MethodGet, "/v1/strategy/executions/:id", externalapi.ScopeStrategyRead},

	{http.MethodGet, "/v1/notifications/channels", externalapi.ScopeNotificationsRead},
	{http.MethodPost, "/v1/notifications/channels", externalapi.ScopeNotificationsManage},
	{http.MethodPut, "/v1/notifications/channels/:id", externalapi.ScopeNotificationsManage},
	{http.MethodDelete, "/v1/notifications/channels/:id", externalapi.ScopeNotificationsManage},
	{http.MethodPost, "/v1/notifications/channels/:id/test", externalapi.ScopeNotificationsManage},
	{http.MethodGet, "/v1/notifications/logs", externalapi.ScopeNotificationsRead},

	{http.MethodGet, "/v1/captcha-configs", externalapi.ScopeCaptchaManage},
	{http.MethodPost, "/v1/captcha-configs", externalapi.ScopeCaptchaManage},
	{http.MethodPut, "/v1/captcha-configs/:id", externalapi.ScopeCaptchaManage},
	{http.MethodPost, "/v1/captcha-configs/:id/refresh-balance", externalapi.ScopeCaptchaManage},
	{http.MethodDelete, "/v1/captcha-configs/:id", externalapi.ScopeCaptchaManage},

	{http.MethodGet, "/v1/dashboard/summary", externalapi.ScopeDashboardRead},
	{http.MethodGet, "/v1/dashboard/balance-trend", externalapi.ScopeDashboardRead},
	{http.MethodGet, "/v1/dashboard/cost-trend", externalapi.ScopeDashboardRead},
	{http.MethodGet, "/v1/monitor-logs", externalapi.ScopeLogsRead},
	{http.MethodGet, "/v1/announcements", externalapi.ScopeLogsRead},
	{http.MethodGet, "/v1/settings/config", externalapi.ScopeSettingsRead},
	{http.MethodPut, "/v1/settings/config", externalapi.ScopeSettingsManage},
	{http.MethodPost, "/v1/settings/apply", externalapi.ScopeSettingsManage},
	{http.MethodPost, "/v1/settings/proxy/test", externalapi.ScopeSettingsManage},
	{http.MethodGet, "/v1/version", externalapi.ScopeDashboardRead},
}

// RegisterExternal mounts only the business routes explicitly listed above.
// It intentionally does not call Register, so WebUI auth/session routes and
// external-client administration never become reachable from the external port.
func RegisterExternal(r *gin.Engine, d *Deps) {
	v1 := r.Group("/v1")
	v1.Use(externalRequestContextMiddleware(d), externalAuthMiddleware(d), externalRouteGuard(d), externalResponseMiddleware(d))
	registerChannelRoutes(v1, d, true)
	registerDownstream(v1, d)
	registerMargins(v1, d)
	registerStrategy(v1, d)
	registerHealth(v1, d)
	registerCaptchas(v1, d)
	registerNotifications(v1, d)
	registerAnnouncements(v1, d)
	registerRates(v1, d)
	registerMonitorLogs(v1, d)
	registerDashboard(v1, d)
	registerVersion(v1, d)
	registerExternalSettings(v1, d)
}

func externalAuthMiddleware(d *Deps) gin.HandlerFunc {
	return func(c *gin.Context) {
		if d == nil || d.ExternalAuth == nil {
			externalJSONError(c, http.StatusServiceUnavailable, "external_api_unavailable", "外部 API 鉴权服务不可用", nil)
			return
		}
		client, err := d.ExternalAuth.Authenticate(c.GetHeader("Authorization"))
		if err != nil {
			if d.Events != nil {
				_ = d.Events.Publish(c.Request.Context(), eventbus.Event{
					Type: "external_api.authentication.failed", Source: "external_api",
					Severity: eventbus.SeverityWarning, Visibility: eventbus.VisibilityAdmin,
					Summary: "外部 API 鉴权失败", Data: map[string]any{"path": c.Request.URL.Path},
				})
			}
			externalJSONError(c, http.StatusUnauthorized, "unauthorized", "外部 API 凭据无效", nil)
			return
		}
		c.Set(externalAuthorizedClientKey, client)
		requestID := requestID(c)
		traceID := strings.TrimSpace(c.GetHeader("X-Trace-ID"))
		if traceID == "" {
			traceID = requestID
		}
		c.Request = c.Request.WithContext(eventbus.WithMetadata(c.Request.Context(), &eventbus.Actor{
			Type: "external_client", ID: fmt.Sprint(client.Client.ID), IP: c.ClientIP(),
		}, traceID, requestID, ""))
		c.Next()
	}
}

func externalRequestContextMiddleware(d *Deps) gin.HandlerFunc {
	return func(c *gin.Context) {
		requestID := strings.TrimSpace(c.GetHeader("X-Request-ID"))
		if requestID == "" {
			requestID = eventbus.NewID()
		}
		traceID := strings.TrimSpace(c.GetHeader("X-Trace-ID"))
		if traceID == "" {
			traceID = requestID
		}
		clientID := "unknown"
		if value, ok := c.Get(externalAuthorizedClientKey); ok {
			if client, ok := value.(*externalapi.AuthorizedClient); ok && client != nil {
				clientID = fmt.Sprint(client.Client.ID)
			}
		}
		ctx := eventbus.WithMetadata(c.Request.Context(), &eventbus.Actor{
			Type: "external_client", ID: clientID, IP: c.ClientIP(),
		}, traceID, requestID, "")
		c.Request = c.Request.WithContext(ctx)
		c.Set(externalRequestIDKey, requestID)
		c.Header("X-Request-ID", requestID)
		c.Header("X-Trace-ID", traceID)
		c.Next()
	}
}

func externalRouteGuard(d *Deps) gin.HandlerFunc {
	return func(c *gin.Context) {
		fullPath := c.FullPath()
		if fullPath == "" {
			externalJSONError(c, http.StatusNotFound, "not_found", "外部 API 路径不存在", nil)
			return
		}
		var matched *externalRouteRule
		for i := range externalRouteRules {
			rule := &externalRouteRules[i]
			if rule.method == c.Request.Method && externalPathMatch(rule.pattern, fullPath) {
				matched = rule
				break
			}
		}
		if matched == nil {
			externalJSONError(c, http.StatusNotFound, "not_found", "外部 API 路径不存在", nil)
			return
		}
		if strings.Contains(fullPath, "/api-keys") {
			c.Header("Cache-Control", "no-store")
		}
		if c.Request.Method == http.MethodGet &&
			(fullPath == "/v1/health/settings" || fullPath == "/v1/health/targets") &&
			strings.EqualFold(strings.TrimSpace(c.Query("sync")), "true") {
			externalJSONError(c, http.StatusBadRequest, "sync_not_supported", "外部只读接口不支持 sync=true", nil)
			return
		}
		client, _ := c.Get(externalAuthorizedClientKey)
		authorized, ok := client.(*externalapi.AuthorizedClient)
		if !ok || authorized == nil || !externalapi.HasScope(authorized.Permissions, matched.scope) {
			externalJSONError(c, http.StatusForbidden, "scope_required", "缺少访问该接口所需的 scope", map[string]any{"scope": matched.scope})
			return
		}
		if strings.HasSuffix(fullPath, "/api-keys/:key_id/reveal") && !externalapi.HasScope(authorized.Permissions, externalapi.ScopeChannelsCredentialsWrite) {
			externalJSONError(c, http.StatusForbidden, "scope_required", "揭示明文还需要凭据权限", gin.H{"scope": externalapi.ScopeChannelsCredentialsWrite})
			return
		}
		if d != nil && d.Events != nil {
			_ = d.Events.Publish(c.Request.Context(), eventbus.Event{
				Type: "external_api.action.requested", Source: "external_api",
				Visibility: eventbus.VisibilityAdmin, AggregateType: "external_api_client",
				AggregateID: fmt.Sprint(authorized.Client.ID), Summary: "外部 API 请求业务动作",
				Data: map[string]any{"client_id": authorized.Client.ID, "method": c.Request.Method, "path": c.Request.URL.Path, "route": fullPath, "scope": matched.scope, "request_id": requestID(c)},
			})
		}
		c.Next()
	}
}

func externalPathMatch(pattern, value string) bool {
	left := strings.Split(strings.Trim(pattern, "/"), "/")
	right := strings.Split(strings.Trim(value, "/"), "/")
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if strings.HasPrefix(left[i], ":") {
			if right[i] == "" {
				return false
			}
			continue
		}
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

func externalResponseMiddleware(d *Deps) gin.HandlerFunc {
	return func(c *gin.Context) {
		keyRoute := strings.Contains(c.FullPath(), "/api-keys")
		if keyRoute && (d == nil || d.DB == nil || externalClient(c) == nil || externalClient(c).Client == nil) {
			externalJSONError(c, http.StatusServiceUnavailable, "key_store_unavailable", "密钥审计服务不可用", nil)
			return
		}
		idempotency, replay, proceed := prepareExternalIdempotency(c, d)
		if !proceed {
			return
		}
		if replay != nil {
			if replay.Status == 0 {
				externalJSONError(c, http.StatusConflict, "idempotency_in_progress", "相同 Idempotency-Key 的请求仍在处理中", nil)
				return
			}
			c.Header("X-Idempotent-Replay", "true")
			if keyRoute {
				var cached externalKeyReplay
				if json.Unmarshal([]byte(replay.ResponseBody), &cached) != nil || cached.Version != 1 || len(cached.Result) == 0 {
					externalJSONError(c, http.StatusConflict, "key_response_unavailable", "密钥响应不可重放，请核对操作回执", nil)
					return
				}
				replay.ResponseBody = string(cached.Result)
			}
			c.Data(replay.Status, "application/json; charset=utf-8", []byte(replay.ResponseBody))
			// The route guard called c.Next() before entering this middleware;
			// abort here so that the original mutating handler is not invoked
			// after the replay response has been written.
			c.Abort()
			return
		}
		original := c.Writer
		buffered := &externalBufferedWriter{ResponseWriter: original}
		c.Writer = buffered
		c.Next()
		c.Writer = original
		body := buffered.body.Bytes()
		if len(body) == 0 {
			if idempotency != nil && d != nil && d.DB != nil {
				idempotency.Status = buffered.statusOr(http.StatusOK)
				if err := storage.UpdateExternalAPIIdempotency(d.DB, idempotency); err != nil && d.Log != nil {
					d.Log.Warn("update external API idempotency record failed", "err", err)
				}
			}
			if buffered.wrote {
				original.WriteHeader(buffered.status)
			}
			return
		}
		var value any
		decoder := json.NewDecoder(bytes.NewReader(body))
		if keyRoute {
			decoder.UseNumber()
		}
		if decoder.Decode(&value) != nil || decoder.Decode(new(any)) != io.EOF {
			if keyRoute {
				externalJSONError(c, http.StatusInternalServerError, "key_response_invalid", "密钥响应不可用，请核对操作回执", nil)
				return
			}
			if idempotency != nil && d != nil && d.DB != nil {
				idempotency.Status = buffered.statusOr(http.StatusOK)
				idempotency.ResponseBody = string(body)
				if err := storage.UpdateExternalAPIIdempotency(d.DB, idempotency); err != nil && d.Log != nil {
					d.Log.Warn("update external API idempotency record failed", "err", err)
				}
			}
			original.WriteHeader(buffered.statusOr(http.StatusOK))
			_, _ = original.Write(body)
			return
		}
		reveal := c.FullPath() == "/v1/channels/:id/api-keys/:key_id/reveal" && buffered.statusOr(500) == http.StatusOK
		value = sanitizeExternalValueForPath(value, reveal, c.FullPath())
		if object, ok := value.(map[string]any); ok {
			if errValue, isString := object["error"].(string); isString {
				object["error"] = map[string]any{"code": externalStatusCode(buffered.statusOr(http.StatusInternalServerError)), "message": errValue}
			}
		}
		encoded, err := json.Marshal(value)
		if err != nil {
			original.WriteHeader(http.StatusInternalServerError)
			_, _ = original.Write([]byte(`{"error":{"code":"serialization_error","message":"响应序列化失败"}}`))
			return
		}
		if idempotency != nil && d != nil && d.DB != nil {
			idempotency.Status = buffered.statusOr(http.StatusOK)
			idempotency.ResponseBody = string(encoded)
			if reveal {
				idempotency.Status = http.StatusConflict
				idempotency.ResponseBody = `{"error":{"code":"key_already_revealed","message":"明文仅返回一次，请核对操作回执"}}`
			}
			if keyRoute {
				stored, _ := json.Marshal(externalKeyReplay{Version: 1, Result: json.RawMessage(idempotency.ResponseBody)})
				idempotency.ResponseBody = string(stored)
			}
			if err := storage.UpdateExternalAPIIdempotency(d.DB, idempotency); err != nil && d.Log != nil {
				d.Log.Warn("update external API idempotency record failed", "err", err)
			}
		}
		original.Header().Set("Content-Type", "application/json; charset=utf-8")
		original.WriteHeader(buffered.statusOr(http.StatusOK))
		_, _ = original.Write(encoded)
	}
}

func prepareExternalIdempotency(c *gin.Context, d *Deps) (*storage.ExternalAPIIdempotencyRecord, *storage.ExternalAPIIdempotencyRecord, bool) {
	if c.Request.Method == http.MethodGet || c.Request.Method == http.MethodHead || c.Request.Method == http.MethodOptions {
		return nil, nil, true
	}
	key := strings.TrimSpace(c.GetHeader("Idempotency-Key"))
	if key == "" {
		externalJSONError(c, http.StatusBadRequest, "idempotency_key_required", "写操作必须提供 Idempotency-Key", nil)
		return nil, nil, false
	}
	if len(key) > 256 {
		externalJSONError(c, http.StatusBadRequest, "idempotency_key_invalid", "Idempotency-Key 不能超过 256 个字符", nil)
		return nil, nil, false
	}
	client := externalClient(c)
	if client == nil || client.Client == nil || d == nil || d.DB == nil {
		return nil, nil, true
	}
	body, err := io.ReadAll(io.LimitReader(c.Request.Body, (1<<20)+1))
	if len(body) > 1<<20 {
		externalJSONError(c, http.StatusRequestEntityTooLarge, "request_too_large", "请求体超过限制", nil)
		return nil, nil, false
	}
	if err != nil {
		externalJSONError(c, http.StatusBadRequest, "request_body_unreadable", "无法读取请求体", nil)
		return nil, nil, false
	}
	c.Request.Body = io.NopCloser(bytes.NewReader(body))
	hash := sha256.New()
	_, _ = hash.Write([]byte(c.Request.URL.RawQuery))
	_, _ = hash.Write([]byte{0})
	_, _ = hash.Write(body)
	bodyHash := fmt.Sprintf("%x", hash.Sum(nil))
	now := time.Now()
	record, err := storage.FindExternalAPIIdempotency(d.DB, client.Client.ID, key, now)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		candidate := &storage.ExternalAPIIdempotencyRecord{
			ClientID: client.Client.ID, Key: key, Method: c.Request.Method,
			Path: c.Request.URL.Path, BodyHash: bodyHash, ExpiresAt: now.Add(24 * time.Hour),
		}
		if err := storage.SaveExternalAPIIdempotency(d.DB, candidate); err != nil {
			if !isExternalDuplicateError(err) {
				externalJSONError(c, http.StatusInternalServerError, "idempotency_reserve_failed", "创建幂等记录失败", nil)
				return nil, nil, false
			}
			record, err = storage.FindExternalAPIIdempotency(d.DB, client.Client.ID, key, now)
			if err != nil {
				externalJSONError(c, http.StatusConflict, "idempotency_in_progress", "相同 Idempotency-Key 的请求仍在处理中", nil)
				return nil, nil, false
			}
			if record.Method != c.Request.Method || record.Path != c.Request.URL.Path || record.BodyHash != bodyHash {
				externalJSONError(c, http.StatusConflict, "idempotency_key_reused", "Idempotency-Key 已用于其他请求", nil)
				return nil, nil, false
			}
			return nil, record, true
		}
		return candidate, nil, true
	}
	if err != nil {
		externalJSONError(c, http.StatusInternalServerError, "idempotency_lookup_failed", "读取幂等记录失败", nil)
		return nil, nil, false
	}
	if record.Method != c.Request.Method || record.Path != c.Request.URL.Path || record.BodyHash != bodyHash {
		externalJSONError(c, http.StatusConflict, "idempotency_key_reused", "Idempotency-Key 已用于其他请求", nil)
		return nil, nil, false
	}
	return nil, record, true
}

func isExternalDuplicateError(err error) bool {
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		return true
	}
	return strings.Contains(strings.ToLower(err.Error()), "unique constraint") || strings.Contains(strings.ToLower(err.Error()), "duplicate entry")
}

type externalBufferedWriter struct {
	gin.ResponseWriter
	body   bytes.Buffer
	status int
	wrote  bool
}

func (w *externalBufferedWriter) WriteHeader(code int) {
	if w.wrote {
		return
	}
	w.status = code
	w.wrote = true
}

func (w *externalBufferedWriter) WriteHeaderNow() { w.WriteHeader(http.StatusOK) }

func (w *externalBufferedWriter) Write(data []byte) (int, error) {
	if !w.wrote {
		w.WriteHeader(http.StatusOK)
	}
	return w.body.Write(data)
}

func (w *externalBufferedWriter) WriteString(value string) (int, error) {
	return w.Write([]byte(value))
}

func (w *externalBufferedWriter) statusOr(defaultStatus int) int {
	if w.wrote {
		return w.status
	}
	return defaultStatus
}

func sanitizeExternalValue(value any, allowOneTimeKey bool) any {
	return sanitizeExternalValueForPath(value, allowOneTimeKey, "")
}

func sanitizeExternalValueForPath(value any, allowOneTimeKey bool, path string) any {
	preserveHealthGroupFields := path == "/v1/health/overview"
	return sanitizeExternalValueWithOptions(value, allowOneTimeKey, preserveHealthGroupFields)
}

func sanitizeExternalValueWithOptions(value any, allowOneTimeKey, preserveHealthGroupFields bool) any {
	switch item := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(item))
		healthGroup := preserveHealthGroupFields && isHealthOverviewGroup(item)
		for key, child := range item {
			lower := strings.ToLower(strings.TrimSpace(key))
			if externalSensitiveKey(lower) {
				if lower == "key" && allowOneTimeKey {
					out[key] = child
				} else if healthGroup && isHealthOverviewGroupField(lower) {
					out[key] = sanitizeExternalValueWithOptions(child, allowOneTimeKey, preserveHealthGroupFields)
				}
				continue
			}
			out[key] = sanitizeExternalValueWithOptions(child, allowOneTimeKey, preserveHealthGroupFields)
		}
		return out
	case []any:
		out := make([]any, len(item))
		for i, child := range item {
			out[i] = sanitizeExternalValueWithOptions(child, allowOneTimeKey, preserveHealthGroupFields)
		}
		return out
	default:
		return value
	}
}

func isHealthOverviewGroup(value map[string]any) bool {
	_, hasName := value["name"]
	_, hasState := value["state"]
	_, hasMetrics := value["metrics"]
	return hasName && hasState && hasMetrics
}

func isHealthOverviewGroupField(key string) bool {
	return key == "key" || key == "poll_interval_min_seconds" || key == "poll_interval_max_seconds"
}

func externalSensitiveKey(key string) bool {
	if key == "has_access_token" || key == "has_password" || key == "password_configured" || key == "token_secret_configured" {
		return false
	}
	for _, part := range []string{
		"password", "token", "secret", "cookie", "credential", "api_key", "apikey",
		"config_cipher", "login_extra_params", "upstream_key", "api_format",
		"backfill_model", "backfill_probe_group", "effective_threshold", "threshold_override",
		"availability_open", "availability_degraded", "ttft_degraded_ms", "stale_after",
		"backfill_delay", "poll_interval",
	} {
		if strings.Contains(key, part) {
			return true
		}
	}
	return key == "key" || key == "extra"
}

func externalJSONError(c *gin.Context, status int, code, message string, details map[string]any) {
	requestID := requestID(c)
	c.Abort()
	c.JSON(status, gin.H{"error": gin.H{"code": code, "message": message, "details": details}, "request_id": requestID})
}

func requestID(c *gin.Context) string {
	if value, ok := c.Get(externalRequestIDKey); ok {
		if id, ok := value.(string); ok && id != "" {
			return id
		}
	}
	return strings.TrimSpace(c.GetHeader("X-Request-ID"))
}

func externalStatusCode(status int) string {
	switch status {
	case http.StatusBadRequest:
		return "bad_request"
	case http.StatusUnauthorized:
		return "unauthorized"
	case http.StatusForbidden:
		return "forbidden"
	case http.StatusNotFound:
		return "not_found"
	case http.StatusConflict:
		return "conflict"
	case http.StatusBadGateway:
		return "upstream_error"
	default:
		return "request_failed"
	}
}

// Keep this helper local so route handlers do not need to know the concrete
// authorization representation.
func externalClient(c *gin.Context) *externalapi.AuthorizedClient {
	value, _ := c.Get(externalAuthorizedClientKey)
	client, _ := value.(*externalapi.AuthorizedClient)
	return client
}

type externalSettingsAuthView struct {
	Enabled               bool   `json:"enabled"`
	Username              string `json:"username"`
	SessionTTLHours       int    `json:"session_ttl_hours"`
	PasswordConfigured    bool   `json:"password_configured"`
	TokenSecretConfigured bool   `json:"token_secret_configured"`
}

type externalProxyView struct {
	Enabled             bool   `json:"enabled"`
	VersionCheckEnabled bool   `json:"version_check_enabled"`
	Protocol            string `json:"protocol"`
	Host                string `json:"host"`
	Port                int    `json:"port"`
	Username            string `json:"username,omitempty"`
	PasswordConfigured  bool   `json:"password_configured"`
}

func registerExternalSettings(g *gin.RouterGroup, d *Deps) {
	g.POST("/settings/apply", func(c *gin.Context) {
		if d == nil || d.Runtime == nil {
			externalJSONError(c, http.StatusServiceUnavailable, "settings_unavailable", "运行时设置服务不可用", nil)
			return
		}
		result, err := d.Runtime.UpdateFile(c.Request.Context(), nil, true)
		respondExternalSettings(c, result, err)
	})
	g.POST("/settings/proxy/test", func(c *gin.Context) { testProxy(c) })
	g.GET("/settings/config", func(c *gin.Context) {
		if d == nil || d.Runtime == nil {
			externalJSONError(c, http.StatusServiceUnavailable, "settings_unavailable", "运行时设置服务不可用", nil)
			return
		}
		cfg, err := d.Runtime.ReadSettingsFile(c.Query("stable") == "true")
		if errors.Is(err, runtimeconfig.ErrBusy) {
			c.Header("Retry-After", "5")
			externalJSONError(c, http.StatusConflict, "settings_busy", "配置正在写入，请稍后重新读取", nil)
			return
		}
		if err != nil {
			externalJSONError(c, http.StatusInternalServerError, "settings_read_failed", "读取设置失败", nil)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": gin.H{
			"config_path": d.Runtime.ConfigPath(),
			"config": gin.H{
				"app":     cfg.App,
				"display": cfg.Display,
				"auth": externalSettingsAuthView{
					Enabled: cfg.Auth.Enabled, Username: cfg.Auth.Username,
					SessionTTLHours:    cfg.Auth.SessionTTLHours,
					PasswordConfigured: cfg.Auth.Password != "", TokenSecretConfigured: cfg.Auth.TokenSecret != "",
				},
				"scheduler":     cfg.Scheduler,
				"notifications": cfg.Notifications,
				"proxy": externalProxyView{
					Enabled: cfg.Proxy.Enabled, VersionCheckEnabled: cfg.Proxy.VersionCheckEnabled,
					Protocol: cfg.Proxy.Protocol, Host: cfg.Proxy.Host, Port: cfg.Proxy.Port,
					Username: cfg.Proxy.Username, PasswordConfigured: cfg.Proxy.Password != "",
				},
				"upstream": cfg.Upstream.WithDefaults(),
			},
		}})
	})
	g.PUT("/settings/config", func(c *gin.Context) {
		if d == nil || d.Runtime == nil {
			externalJSONError(c, http.StatusServiceUnavailable, "settings_unavailable", "运行时设置服务不可用", nil)
			return
		}
		var raw map[string]json.RawMessage
		if err := c.ShouldBindJSON(&raw); err != nil {
			externalJSONError(c, http.StatusBadRequest, "invalid_json", "请求体不是合法 JSON", nil)
			return
		}
		for _, forbidden := range []string{"auth", "security", "database", "server", "externalAPI", "log"} {
			if _, exists := raw[forbidden]; exists {
				externalJSONError(c, http.StatusForbidden, "settings_section_forbidden", "该设置分区不能通过外部 API 修改", map[string]any{"section": forbidden})
				return
			}
		}
		body, err := json.Marshal(raw)
		if err != nil {
			externalJSONError(c, http.StatusBadRequest, "invalid_json", "请求体不是合法 JSON", nil)
			return
		}
		var input externalSettingsInput
		if err := json.Unmarshal(body, &input); err != nil {
			externalJSONError(c, http.StatusBadRequest, "invalid_settings", "设置内容无效", nil)
			return
		}
		result, err := d.Runtime.UpdateFile(c.Request.Context(), func(cfg *config.Config) {
			if input.App != nil {
				cfg.App = *input.App
			}
			if input.Display != nil {
				cfg.Display = input.Display.WithDefaults()
			}
			if input.Scheduler != nil {
				cfg.Scheduler = *input.Scheduler
			}
			if input.Notifications != nil {
				cfg.Notifications = *input.Notifications
			}
			if input.Upstream != nil {
				cfg.Upstream = input.Upstream.WithDefaults()
			}
			if input.Proxy != nil {
				cfg.Proxy.Enabled = input.Proxy.Enabled
				cfg.Proxy.VersionCheckEnabled = input.Proxy.VersionCheckEnabled
				cfg.Proxy.Protocol = input.Proxy.Protocol
				cfg.Proxy.Host = input.Proxy.Host
				cfg.Proxy.Port = input.Proxy.Port
				cfg.Proxy.Username = input.Proxy.Username
				if input.Proxy.Password != "" {
					cfg.Proxy.Password = input.Proxy.Password
				}
			}
		}, true)
		respondExternalSettings(c, result, err)
	})
}

func respondExternalSettings(c *gin.Context, result *runtimeconfig.ApplyResult, err error) {
	if err != nil {
		switch {
		case errors.Is(err, runtimeconfig.ErrChanged):
			externalJSONError(c, http.StatusConflict, "settings_changed", settingsChangedMessage, nil)
		case errors.Is(err, runtimeconfig.ErrSavedNotApplied):
			externalJSONError(c, http.StatusConflict, "settings_saved_not_applied", settingsSavedMessage, nil)
		case errors.Is(err, runtimeconfig.ErrBusy):
			c.Header("Retry-After", "5")
			externalJSONError(c, http.StatusConflict, "settings_busy", "本次设置未提交，请在 5 秒后重新读取并核对配置，不要自动重试", gin.H{"reread_required": true})
		case errors.Is(err, runtimeconfig.ErrRead):
			externalJSONError(c, http.StatusInternalServerError, "settings_read_failed", "读取当前设置失败", nil)
		case errors.Is(err, runtimeconfig.ErrWrite):
			externalJSONError(c, http.StatusInternalServerError, "settings_write_failed", "写入设置失败", nil)
		default:
			externalJSONError(c, http.StatusInternalServerError, "settings_apply_failed", "应用设置失败", nil)
		}
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": result})
}

type externalSettingsInput struct {
	App           *config.AppConfig           `json:"app"`
	Display       *config.DisplayConfig       `json:"display"`
	Scheduler     *config.SchedulerConfig     `json:"scheduler"`
	Notifications *config.NotificationsConfig `json:"notifications"`
	Proxy         *externalProxyInput         `json:"proxy"`
	Upstream      *config.UpstreamConfig      `json:"upstream"`
}

type externalProxyInput struct {
	Enabled             bool   `json:"enabled"`
	VersionCheckEnabled bool   `json:"version_check_enabled"`
	Protocol            string `json:"protocol"`
	Host                string `json:"host"`
	Port                int    `json:"port"`
	Username            string `json:"username"`
	Password            string `json:"password"`
}
