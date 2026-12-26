package channel

import (
	"context"

	"github.com/bejix/upstream-ops/backend/storage"
)

type lockedAPIKeyAccount struct{}

// WithAPIKeyAccount keeps the recheck and connector call under the same lock
// as account edits, binding changes and probe-plan updates. Never retain ctx.
func WithAPIKeyAccount(ctx context.Context, id uint, run func(context.Context)) {
	unlock := storage.LockProbeKeyAccount(id)
	defer unlock()
	run(context.WithValue(ctx, lockedAPIKeyAccount{}, id))
}

func lockAPIKeyAccount(ctx context.Context, id uint) func() {
	if held, ok := ctx.Value(lockedAPIKeyAccount{}).(uint); ok && held == id {
		return func() {}
	}
	return storage.LockProbeKeyAccount(id)
}
