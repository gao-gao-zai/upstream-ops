package notify

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/storage"
)

// Dispatcher 把单条事件 fan-out 到所有启用的通知渠道，并按 Policy 做去抖。
type Dispatcher struct {
	repo           *storage.Notifications
	cipher         *crypto.Cipher
	log            *slog.Logger
	mu             sync.RWMutex
	policy         Policy
	proxy          config.ProxyConfig
	cooldown       CooldownStore
	bridgeStatusFn func() NativeBridgeStatus
}

// NewDispatcher 用 *storage.Notifications 作为 CooldownStore 的具体实现，
// 跨重启的冷却记录持久化在 notification_cooldowns 表里。
//
// 如果上层需要注入 stub（比如单测），可以用 NewDispatcherWithCooldown。
func NewDispatcher(repo *storage.Notifications, cipher *crypto.Cipher, log *slog.Logger, policy Policy) *Dispatcher {
	return NewDispatcherWithCooldown(repo, cipher, log, policy, repo)
}

func NewDispatcherWithCooldown(repo *storage.Notifications, cipher *crypto.Cipher, log *slog.Logger, policy Policy, cooldown CooldownStore) *Dispatcher {
	return &Dispatcher{
		repo:     repo,
		cipher:   cipher,
		log:      log,
		policy:   normalizePolicy(policy),
		cooldown: cooldown,
	}
}

func normalizePolicy(policy Policy) Policy {
	if policy.SendMaxAttempts <= 0 {
		policy.SendMaxAttempts = 1
	}
	policy.DelegatedEvents = normalizeDelegatedEvents(policy.DelegatedEvents)
	return policy
}

// Policy 返回当前策略，便于调用方做条件分支（如是否走批量路径）。
func (d *Dispatcher) Policy() Policy {
	d.mu.RLock()
	p := d.policy
	p.DelegatedEvents = slices.Clone(d.policy.DelegatedEvents)
	d.mu.RUnlock()
	return p
}

func (d *Dispatcher) UpdatePolicy(policy Policy) {
	policy = normalizePolicy(policy)
	d.mu.Lock()
	d.policy = policy
	d.mu.Unlock()
}

func (d *Dispatcher) UpdateProxyConfig(cfg config.ProxyConfig) {
	d.mu.Lock()
	d.proxy = cfg
	d.mu.Unlock()
}

func (d *Dispatcher) proxyURL() (string, error) {
	d.mu.RLock()
	cfg := d.proxy
	d.mu.RUnlock()
	return cfg.ActiveURL()
}

// Send 把消息发送到一个具体的渠道（用于"测试发送"按钮）。
// 不走 Policy 过滤 / 不走重试——测试场景要求快速反馈，失败立刻显示出来。
func (d *Dispatcher) Send(ctx context.Context, ch *storage.NotificationChannel, msg Message) error {
	msg = d.withNotificationPrefix(msg)
	cfgJSON, err := d.cipher.Decrypt(ch.ConfigCipher)
	if err != nil {
		return fmt.Errorf("decrypt config: %w", err)
	}
	n, err := Build(ch, cfgJSON)
	if err != nil {
		return err
	}
	if err := d.applyProxy(ch, n); err != nil {
		return err
	}
	err = n.Send(ctx, msg)
	d.logResult(ch.ID, msg, err)
	return err
}

// Dispatch 按事件类型广播到所有启用的通知渠道，返回累计错误（部分失败也会写日志）。
//
// 订阅过滤：渠道配置 Subscriptions 非空时，必须有任意一条订阅命中 msg 才发送；
// 空订阅列表（""/null/[]）视为"订阅一切"，向后兼容已有通知渠道。
//
// 去抖：balance_low 同渠道在 BalanceLowCooldown 内不重复推送，状态在数据库里持久化。
// 失败：按 SendMaxAttempts 进行指数退避重试。
func (d *Dispatcher) Dispatch(ctx context.Context, msg Message) error {
	// Group delivery uses a per-destination outbox, never the legacy wildcard.
	if msg.Event == storage.EventGroupFault || msg.Event == storage.EventGroupRecovered {
		return nil
	}
	if !d.shouldDeliverLocally(msg) {
		return nil
	}
	return d.fanout(ctx, func(subs []Subscription, send func(Message)) {
		if len(subs) == 0 || AnyMatch(subs, msg) {
			send(msg)
		}
	})
}

// sendOne 给单个通知渠道发送一条消息，包含"解密配置 → 构造 Notifier → 重试发送 → 写日志"。
func (d *Dispatcher) sendOne(ctx context.Context, ch *storage.NotificationChannel, msg Message) error {
	msg = d.withNotificationPrefix(msg)
	cfgJSON, err := d.cipher.Decrypt(ch.ConfigCipher)
	if err != nil {
		d.logResult(ch.ID, msg, err)
		return fmt.Errorf("decrypt %s: %w", ch.Name, err)
	}
	n, err := Build(ch, cfgJSON)
	if err != nil {
		d.logResult(ch.ID, msg, err)
		return fmt.Errorf("build %s: %w", ch.Name, err)
	}
	if err := d.applyProxy(ch, n); err != nil {
		d.logResult(ch.ID, msg, err)
		return fmt.Errorf("proxy %s: %w", ch.Name, err)
	}
	var sendErr error
	if msg.Event == storage.EventGroupFault || msg.Event == storage.EventGroupRecovered {
		// Group retries are already persisted per recipient. Never multiply
		// them by the process-local retry loop.
		sendErr = n.Send(ctx, msg)
	} else {
		sendErr = d.sendWithRetry(ctx, ch.Name, n, msg)
	}
	d.logResult(ch.ID, msg, sendErr)
	if sendErr != nil {
		return fmt.Errorf("send via %s: %w", ch.Name, sendErr)
	}
	return nil
}

func (d *Dispatcher) applyProxy(ch *storage.NotificationChannel, n Notifier) error {
	if ch == nil || !ch.ProxyEnabled {
		return nil
	}
	proxyURL, err := d.proxyURL()
	if err != nil {
		return err
	}
	if proxyURL == "" {
		return nil
	}
	setter, ok := n.(ProxySetter)
	if !ok {
		return nil
	}
	// 先把代理主机加入出站守卫豁免，再设置代理：
	// 配置代理后 DialContext 只能看到代理地址，不豁免会拒绝合法的本地代理。
	egressGuard.ExemptProxyHost(proxyURL)
	setter.SetProxy(proxyURL)
	return nil
}

func (d *Dispatcher) withNotificationPrefix(msg Message) Message {
	prefix := d.Policy().NotificationPrefix
	if prefix == "" || msg.Subject == "" {
		return msg
	}
	msg.Subject = prefix + msg.Subject
	return msg
}

// sendWithRetry 指数退避重试发送。
//
// 重试策略：
//   - 最多 SendMaxAttempts 次（含首发）
//   - 退避 = 2^(attempt-1) * 1s，上限 30s（即 1s / 2s / 4s / 8s / 16s / 30s ...）
//   - ctx 被取消时立即返回，不再等待
//
// 注意：所有错误都会重试，包括 "Telegram 401 unauthorized" 这类永久错误。
// 单用户场景下，简单胜过复杂；如果反复重试相同 401，反正最多 SendMaxAttempts 次就停了。
func (d *Dispatcher) sendWithRetry(ctx context.Context, channelName string, n Notifier, msg Message) error {
	maxAttempts := d.Policy().SendMaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 1
	}
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := n.Send(ctx, msg)
		if err == nil {
			return nil
		}
		lastErr = err
		if attempt == maxAttempts {
			break
		}
		delay := backoffDelay(attempt)
		if d.log != nil {
			d.log.Warn("notify send failed, will retry",
				"channel", channelName,
				"attempt", attempt,
				"max_attempts", maxAttempts,
				"retry_in", delay,
				"err", err,
			)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
	return lastErr
}

// backoffDelay 指数退避：第 1 次重试等 1s，第 2 次等 2s，第 3 次等 4s …
// 上限 30s 避免重试链拉得过长。
func backoffDelay(attempt int) time.Duration {
	const maxDelay = 30 * time.Second
	delay := time.Duration(1<<uint(attempt-1)) * time.Second
	if delay > maxDelay || delay <= 0 {
		return maxDelay
	}
	return delay
}

func (d *Dispatcher) logResult(channelID uint, msg Message, sendErr error) {
	log := &storage.NotificationLog{
		ChannelID:         channelID,
		UpstreamChannelID: msg.ChannelID,
		Event:             msg.Event,
		Subject:           msg.Subject,
		Body:              msg.Body,
		Success:           sendErr == nil,
	}
	if sendErr != nil {
		log.ErrorMessage = sendErr.Error()
		if msg.Event == storage.EventGroupFault || msg.Event == storage.EventGroupRecovered {
			// Provider errors can include a complete webhook URL.
			log.ErrorMessage = "分组通知投递失败，请检查通知渠道配置和网络"
		}
	}
	if err := d.repo.AppendLog(log); err != nil && d.log != nil {
		d.log.Warn("append notification log", "err", err)
	}
}
