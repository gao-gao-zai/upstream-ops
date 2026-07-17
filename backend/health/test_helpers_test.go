package health

import (
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
)

func connectorUsageRecord(prompt, completion int64) connector.MarginUsageRecord {
	return connector.MarginUsageRecord{
		RemoteID: 1, CreatedAt: time.Now(), ModelName: "gpt-test",
		PromptTokens: prompt, CompletionTokens: completion,
	}
}
