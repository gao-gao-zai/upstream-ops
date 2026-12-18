package authz

import (
	"time"

	"github.com/gin-gonic/gin"
)

// Principal 是一次请求的已认证主体，也是授权判定的唯一输入。
//
// 三个正交维度：
//   - IsSuperAdmin：身份，跳过一切权限与数据范围判定
//   - Permissions：功能权限（已做蕴含展开），决定能调哪些接口
//   - AllChannels / ChannelIDs：数据范围（P1 使用），决定能看到哪些渠道
type Principal struct {
	UserID             uint
	Username           string
	DisplayName        string
	IsSuperAdmin       bool
	Permissions        []string
	PermissionsVersion uint
	TokenVersion       uint      // 对应 users.token_version，step-up 重签 token 时透传
	ElevatedUntil      time.Time // 零值表示未做 step-up 再认证
	AllChannels        bool
	ChannelIDs         []uint
	// Native identities belong to the gateway namespace, never to users.ID.
	NativeProvider string
	NativeUserID   int64
	NativeVerified bool
	// NewAPIChannelIDs belong to the gateway namespace, not ChannelIDs.
	NewAPIChannelIDs  []int
	NativeRequestID   string
	NewAPIChannelRead bool
}

// Can 判断主体是否拥有权限。超管短路返回 true。
func (p *Principal) Can(perm string) bool {
	if p == nil {
		return false
	}
	if p.IsSuperAdmin {
		return true
	}
	for _, granted := range p.Permissions {
		if granted == perm {
			return true
		}
	}
	return false
}

// Elevated 判断会话是否处于 step-up 再认证窗口内。
func (p *Principal) Elevated() bool {
	if p == nil {
		return false
	}
	return !p.ElevatedUntil.IsZero() && time.Now().Before(p.ElevatedUntil)
}

// CanSeeChannel 是数据范围的唯一判定入口（P1 接入仓储层）。
func (p *Principal) CanSeeChannel(channelID uint) bool {
	if p == nil {
		return false
	}
	if p.IsSuperAdmin || p.AllChannels {
		return true
	}
	for _, id := range p.ChannelIDs {
		if id == channelID {
			return true
		}
	}
	return false
}

// AnonymousSuperAdmin 构造鉴权关闭（AUTH_ENABLED=false）时的匿名超管主体。
// Guard 对 IsSuperAdmin 全放行，因此免鉴权部署的行为与旧版完全一致。
func AnonymousSuperAdmin(ip string) *Principal {
	return &Principal{
		UserID:       0,
		Username:     "anonymous",
		DisplayName:  "anonymous",
		IsSuperAdmin: true,
		Permissions:  AllPermissions(),
		AllChannels:  true,
	}
}

const principalKey = "authz.principal"

// WithPrincipal 把主体注入 gin 上下文。
func WithPrincipal(c *gin.Context, p *Principal) {
	c.Set(principalKey, p)
}

// FromContext 取出主体；未认证时返回 nil。
func FromContext(c *gin.Context) *Principal {
	if c == nil {
		return nil
	}
	value, exists := c.Get(principalKey)
	if !exists {
		return nil
	}
	p, ok := value.(*Principal)
	if !ok {
		return nil
	}
	return p
}

// MustPrincipal 取出主体，未认证时返回匿名占位（用于事件 Actor 等非关键路径，
// 关键路径必须走 FromContext 判 nil）。
func MustPrincipal(c *gin.Context) *Principal {
	if p := FromContext(c); p != nil {
		return p
	}
	return AnonymousSuperAdmin("unknown")
}
