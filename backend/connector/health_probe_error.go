package connector

import (
	"regexp"
	"strings"
)

var (
	healthProbeURL           = regexp.MustCompile(`(?i)https?://[^\s<>"']+`)
	healthProbeBearer        = regexp.MustCompile(`(?i)\bBearer\s+[^\s,;"']+`)
	healthProbeCookie        = regexp.MustCompile(`(?i)\bcookie\s*[:=][^\r\n]+`)
	healthProbeAuthorization = regexp.MustCompile(`(?i)\bauthorization\s*[:=][^\r\n]+`)
	healthProbeNamedSecret   = regexp.MustCompile(`(?i)["']?\b(api[_ -]?key|access[_ -]?token|refresh[_ -]?token|token|secret|password|cookie|authorization)\b["']?\s*[:=]\s*("[^"]*"|'[^']*'|[^\s,;]+)`)
	healthProbeKeyPattern    = regexp.MustCompile(`\b(sk-[A-Za-z0-9_.-]+|nua_[A-Za-z0-9_.-]+|eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+)`)
)

// SanitizeHealthProbeError is the persistence boundary for untrusted provider
// diagnostics. Secrets are removed before truncation, including SSE errors.
func SanitizeHealthProbeError(message string, secrets ...string) string {
	for _, secret := range secrets {
		if secret = strings.TrimSpace(secret); secret != "" {
			message = strings.ReplaceAll(message, secret, "[密钥已隐藏]")
			if raw, ok := strings.CutPrefix(secret, "sk-"); ok && len(raw) >= 8 {
				message = strings.ReplaceAll(message, raw, "[密钥已隐藏]")
			}
		}
	}
	message = healthProbeURL.ReplaceAllString(message, "[地址已隐藏]")
	message = healthProbeBearer.ReplaceAllString(message, "Bearer [已隐藏]")
	message = healthProbeAuthorization.ReplaceAllString(message, "Authorization=[已隐藏]")
	message = healthProbeCookie.ReplaceAllString(message, "Cookie=[已隐藏]")
	message = healthProbeNamedSecret.ReplaceAllString(message, "$1=[已隐藏]")
	message = healthProbeKeyPattern.ReplaceAllString(message, "[密钥已隐藏]")
	message = strings.Join(strings.Fields(message), " ")
	runes := []rune(message)
	if len(runes) > 200 {
		return string(runes[:200]) + "..."
	}
	return message
}
