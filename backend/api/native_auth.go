package api

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"strconv"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/nativeauth"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/gin-gonic/gin"
)

// NativeAuthMiddleware authenticates every managed request, including routes
// that the legacy guard marks public. It never creates a worker-local session.
func NativeAuthMiddleware(v *nativeauth.Verifier) gin.HandlerFunc {
	return func(c *gin.Context) {
		body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, 16<<20))
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				c.AbortWithStatusJSON(http.StatusRequestEntityTooLarge, gin.H{"error": "request body too large"})
			} else {
				c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "cannot read request body"})
			}
			return
		}
		c.Request.Body = io.NopCloser(bytes.NewReader(body))
		claims, err := v.Verify(c.GetHeader("X-NewAPI-UpstreamOps-Assertion"), c.Request, body)
		if err != nil {
			if errors.Is(err, nativeauth.ErrCapacity) {
				c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": nativeauth.ErrCapacity.Error()})
			} else {
				c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": nativeauth.ErrInvalid.Error()})
			}
			return
		}
		if claims.Gateway != "" {
			c.Request = c.Request.WithContext(nativedata.WithGatewayOrigin(c.Request.Context(), claims.Gateway))
		}
		principal := &authz.Principal{
			UserID: 0, Username: "newapi:" + strconv.FormatInt(claims.Actor.UserID, 10),
			DisplayName: claims.Actor.Username, IsSuperAdmin: claims.Root, AllChannels: true,
			Permissions: authz.AllPermissions(), NativeProvider: "newapi",
			NativeUserID: claims.Actor.UserID, NativeVerified: claims.Verified,
			NativeRequestID:   claims.Nonce,
			NewAPIChannelRead: claims.Root,
		}
		if claims.Authorization != nil {
			principal.Permissions = claims.Authorization.Permissions
			principal.AllChannels = claims.Authorization.Scope.AllChannels
			principal.ChannelIDs = claims.Authorization.Scope.UpstreamChannelIDs
			principal.NewAPIChannelIDs = claims.Authorization.Scope.NewAPIChannelIDs
			principal.NewAPIChannelRead = claims.Authorization.NewAPIChannelRead
		}
		authz.WithPrincipal(c, principal)
		control := c.Request.Method == http.MethodPatch && (c.FullPath() == "/api/downstream/control" || c.FullPath() == "/api/downstream/group-ratio-control" || c.FullPath() == "/api/downstream/group-ratio-recover")
		strategyControl := c.Request.Method == http.MethodPost && (c.FullPath() == "/api/strategy/plans/:id/native-execute" || c.FullPath() == "/api/strategy/plans/:id/native-recover" || c.FullPath() == "/api/strategy/plans/:id/native-pricing-execute" || c.FullPath() == "/api/strategy/plans/:id/native-pricing-recover")
		strategyControl = strategyControl || (c.Request.Method == http.MethodPost && (c.FullPath() == "/api/strategy/plans/:id/native-override-execute" || c.FullPath() == "/api/strategy/plans/:id/native-override-recover" || c.FullPath() == "/api/strategy/plans/:id/native-pricing-override-execute" || c.FullPath() == "/api/strategy/plans/:id/native-pricing-override-recover"))
		temporaryControl := c.Request.Method == http.MethodPost && (c.FullPath() == "/api/downstream/native-temporary-ratio" || c.FullPath() == "/api/downstream/native-temporary-ratio-recover")
		relayKeyControl := c.Request.Method == http.MethodPost && (c.FullPath() == "/api/downstream/native-key-control" || c.FullPath() == "/api/downstream/native-key-recover")
		if control || strategyControl || temporaryControl || relayKeyControl || (c.Request.Method == http.MethodPost && (c.FullPath() == "/api/strategy/native-automation" || c.FullPath() == "/api/strategy/native-pricing-automation")) {
			c.Request = c.Request.WithContext(nativedata.WithControlGrant(c.Request.Context(), c.GetHeader(nativedata.ControlHeader)))
		}
		c.Set("authSubject", principal.Username)
		queryHash := sha256.Sum256([]byte(c.Request.URL.RawQuery))
		bodyHash := sha256.Sum256(body)
		c.Set("native.operation", gin.H{
			"method": c.Request.Method, "path": c.Request.URL.Path,
			"query_hash": hex.EncodeToString(queryHash[:]), "body_hash": hex.EncodeToString(bodyHash[:]),
		})
		c.Next()
	}
}
