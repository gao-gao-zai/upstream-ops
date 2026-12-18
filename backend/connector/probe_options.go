package connector

import (
	"errors"
	"fmt"
	"strings"
)

const DefaultProbeTokens = 64

var ErrProbeOptions = errors.New("探测参数无效")

// ResolveProbeOptions maps plan defaults to wire values. An empty effort
// leaves the provider default untouched for unknown model IDs.
func (r HealthProbeRequest) ResolveProbeOptions() (tokens int, effort string, err error) {
	tokens = r.MaxOutputTokens
	if tokens == 0 {
		tokens = DefaultProbeTokens
	}
	minimum := 1
	if r.APIFormat == HealthProbeAPIFormatOpenAIResponses {
		minimum = 16
	}
	if tokens < minimum {
		return 0, "", fmt.Errorf("%w，最大输出 Token 至少为 %d", ErrProbeOptions, minimum)
	}
	model := strings.ToLower(strings.TrimSpace(r.Model))
	effort = r.ReasoningEffort
	switch effort {
	case "", "auto":
		effort = ""
		if r.APIFormat != HealthProbeAPIFormatAnthropicMessages {
			switch model {
			case "gpt-6.1-sol":
				effort = "low"
			case "gpt-6.1-terra":
				effort = "none"
			}
		}
	case "default":
		effort = ""
	case "none", "minimal", "low", "medium", "high", "xhigh", "max":
		if r.APIFormat == HealthProbeAPIFormatAnthropicMessages ||
			(model == "gpt-6.1-sol" && (effort == "none" || effort == "minimal")) ||
			(model == "gpt-6.1-terra" && effort == "minimal") {
			return 0, "", fmt.Errorf("%w，当前模型或格式不支持该推理强度", ErrProbeOptions)
		}
	default:
		return 0, "", fmt.Errorf("%w，未知推理强度", ErrProbeOptions)
	}
	return tokens, effort, nil
}
