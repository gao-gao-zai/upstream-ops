package nativeauth

import "slices"

// The gateway and worker are separate modules; the API test checks this wire
// catalog against authz.AllPermissions so neither side silently invents grants.
var Permissions = []string{
	"events:subscribe", "events:read", "channels:read", "channels:manage", "channels:operate",
	"channels:credentials:read", "channels:credentials:write", "downstream:read", "downstream:manage", "bindings:manage",
	"rates:read", "health:read", "health:manage", "health:operate", "strategy:read", "strategy:manage", "strategy:execute",
	"notifications:read", "notifications:manage", "captcha:read", "captcha:manage", "margins:read", "margins:operate",
	"dashboard:read", "logs:read", "settings:read", "settings:manage", "users:read", "users:manage", "roles:read", "roles:manage",
	"audit:read", "external_clients:read", "external_clients:manage",
}

type ChannelScope struct {
	AllChannels        bool   `json:"all_channels"`
	UpstreamChannelIDs []uint `json:"upstream_channel_ids"`
	NewAPIChannelIDs   []int  `json:"newapi_channel_ids"`
}

type Authorization struct {
	Permissions       []string     `json:"permissions"`
	Scope             ChannelScope `json:"scope"`
	NewAPIChannelRead bool         `json:"newapi_channel_read"`
}

func (a *Authorization) valid(root bool) bool {
	if a == nil || len(a.Permissions) > len(Permissions) || len(a.Scope.UpstreamChannelIDs) > 100 || len(a.Scope.NewAPIChannelIDs) > 100 {
		return false
	}
	if root && (!a.Scope.AllChannels || len(a.Permissions) != len(Permissions) || !a.NewAPIChannelRead) {
		return false
	}
	if a.Scope.AllChannels && (len(a.Scope.UpstreamChannelIDs) != 0 || len(a.Scope.NewAPIChannelIDs) != 0) {
		return false
	}
	for i, permission := range a.Permissions {
		if !slices.Contains(Permissions, permission) || slices.Contains(a.Permissions[:i], permission) {
			return false
		}
	}
	for i, id := range a.Scope.UpstreamChannelIDs {
		if id == 0 || uint64(id) > 2147483647 || slices.Contains(a.Scope.UpstreamChannelIDs[:i], id) {
			return false
		}
	}
	for i, id := range a.Scope.NewAPIChannelIDs {
		if id <= 0 || id > 2147483647 || slices.Contains(a.Scope.NewAPIChannelIDs[:i], id) {
			return false
		}
	}
	return true
}
