package config

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/egress"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/spf13/viper"
	"gopkg.in/yaml.v3"
)

type Config struct {
	App           AppConfig           `mapstructure:"app" yaml:"app" json:"app"`
	Display       DisplayConfig       `mapstructure:"display" yaml:"display" json:"display"`
	Server        ServerConfig        `mapstructure:"server" yaml:"server" json:"server"`
	Database      DatabaseConfig      `mapstructure:"database" yaml:"database" json:"database"`
	Security      SecurityConfig      `mapstructure:"security" yaml:"security" json:"security"`
	Auth          AuthConfig          `mapstructure:"auth" yaml:"auth" json:"auth"`
	ExternalAPI   ExternalAPIConfig   `mapstructure:"externalAPI" yaml:"externalAPI" json:"externalAPI"`
	Scheduler     SchedulerConfig     `mapstructure:"scheduler" yaml:"scheduler" json:"scheduler"`
	Notifications NotificationsConfig `mapstructure:"notifications" yaml:"notifications" json:"notifications"`
	Proxy         ProxyConfig         `mapstructure:"proxy" yaml:"proxy" json:"proxy"`
	Upstream      UpstreamConfig      `mapstructure:"upstream" yaml:"upstream" json:"upstream"`
	Log           LogConfig           `mapstructure:"log" yaml:"log" json:"log"`
}

type AppConfig struct {
	Title              string `mapstructure:"title" yaml:"title" json:"title"`
	NotificationPrefix string `mapstructure:"notificationPrefix" yaml:"notificationPrefix" json:"notificationPrefix"`
}

type DisplayConfig struct {
	RateChangesScope string `mapstructure:"rateChangesScope" yaml:"rateChangesScope" json:"rateChangesScope"`
	ChannelRateScope string `mapstructure:"channelRateScope" yaml:"channelRateScope" json:"channelRateScope"`
}

func (d DisplayConfig) WithDefaults() DisplayConfig {
	if scope, err := storage.ParseRateScope(d.RateChangesScope); err == nil {
		d.RateChangesScope = string(scope)
	} else {
		d.RateChangesScope = string(storage.RateScopeAll)
	}
	if scope, err := storage.ParseRateScope(d.ChannelRateScope); err == nil {
		d.ChannelRateScope = string(scope)
	} else {
		d.ChannelRateScope = string(storage.RateScopeAll)
	}
	return d
}

type ServerConfig struct {
	Port           int      `mapstructure:"port" yaml:"port" json:"port"`
	Mode           string   `mapstructure:"mode" yaml:"mode" json:"mode"`
	TrustedProxies []string `mapstructure:"trustedProxies" yaml:"trustedProxies" json:"trustedProxies"`
	BaseURL        string   `mapstructure:"baseURL" yaml:"baseURL" json:"baseURL"`
}

type DatabaseConfig struct {
	Driver       string `mapstructure:"driver" yaml:"driver" json:"driver"`
	Path         string `mapstructure:"path" yaml:"path" json:"path"`
	Host         string `mapstructure:"host" yaml:"host" json:"host"`
	Port         int    `mapstructure:"port" yaml:"port" json:"port"`
	User         string `mapstructure:"user" yaml:"user" json:"user"`
	Password     string `mapstructure:"password" yaml:"password" json:"password"`
	Name         string `mapstructure:"name" yaml:"name" json:"name"`
	MaxOpenConns int    `mapstructure:"maxOpenConns" yaml:"maxOpenConns" json:"maxOpenConns"`
	MaxIdleConns int    `mapstructure:"maxIdleConns" yaml:"maxIdleConns" json:"maxIdleConns"`
}

func (d DatabaseConfig) ToStorageConfig() storage.DBConfig {
	return storage.DBConfig{
		Driver:       storage.DBDriver(d.Driver),
		Path:         d.Path,
		Host:         d.Host,
		Port:         d.Port,
		User:         d.User,
		Password:     d.Password,
		Name:         d.Name,
		MaxOpenConns: d.MaxOpenConns,
		MaxIdleConns: d.MaxIdleConns,
	}
}

type SecurityConfig struct {
	// AppSecret 主密钥，用于 AES-GCM。优先从 APP_SECRET 环境变量读取。
	AppSecret string `mapstructure:"appSecret" yaml:"appSecret" json:"appSecret"`
}

// AuthConfig 后台单用户登录配置。
//
// Enabled = false 时整套鉴权被关掉：/api/* 全部免 token，前端检测后跳过登录页。
// 默认启用鉴权；确有上游网关保护时才应显式关闭。
//
// Enabled=true 时 Username/Password 是写死的管理员凭据，TokenSecret 用于签发 HMAC token。
// 如果 TokenSecret 为空，会回退使用 Security.AppSecret，保证有合理默认。
type AuthConfig struct {
	Enabled         bool   `mapstructure:"enabled" yaml:"enabled" json:"enabled"`
	Username        string `mapstructure:"username" yaml:"username" json:"username"`
	Password        string `mapstructure:"password" yaml:"password" json:"password"`
	TokenSecret     string `mapstructure:"tokenSecret" yaml:"tokenSecret" json:"tokenSecret"`
	SessionTTLHours int    `mapstructure:"sessionTTLHours" yaml:"sessionTTLHours" json:"sessionTTLHours"`
}

type ExternalAPIConfig struct {
	Enabled                 bool     `mapstructure:"enabled" yaml:"enabled" json:"enabled"`
	Host                    string   `mapstructure:"host" yaml:"host" json:"host"`
	Port                    int      `mapstructure:"port" yaml:"port" json:"port"`
	HandshakeTimeoutSeconds int      `mapstructure:"handshakeTimeoutSeconds" yaml:"handshakeTimeoutSeconds" json:"handshakeTimeoutSeconds"`
	SubscribeTimeoutSeconds int      `mapstructure:"subscribeTimeoutSeconds" yaml:"subscribeTimeoutSeconds" json:"subscribeTimeoutSeconds"`
	HeartbeatSeconds        int      `mapstructure:"heartbeatSeconds" yaml:"heartbeatSeconds" json:"heartbeatSeconds"`
	WriteTimeoutSeconds     int      `mapstructure:"writeTimeoutSeconds" yaml:"writeTimeoutSeconds" json:"writeTimeoutSeconds"`
	ClientQueueSize         int      `mapstructure:"clientQueueSize" yaml:"clientQueueSize" json:"clientQueueSize"`
	ReplayLimit             int      `mapstructure:"replayLimit" yaml:"replayLimit" json:"replayLimit"`
	AllowedOrigins          []string `mapstructure:"allowedOrigins" yaml:"allowedOrigins" json:"allowedOrigins"`
}

const DefaultSchedulerConcurrency = 4

type SchedulerConfig struct {
	BalanceCron          string          `mapstructure:"balanceCron" yaml:"balanceCron" json:"balanceCron"`
	RateCron             string          `mapstructure:"rateCron" yaml:"rateCron" json:"rateCron"`
	HealthCollectCron    string          `mapstructure:"healthCollectCron" yaml:"healthCollectCron" json:"healthCollectCron"`
	HealthProbeUsageCron string          `mapstructure:"healthProbeUsageCron" yaml:"healthProbeUsageCron" json:"healthProbeUsageCron"`
	MarginCollectCron    string          `mapstructure:"marginCollectCron" yaml:"marginCollectCron" json:"marginCollectCron"`
	MarginSettleCron     string          `mapstructure:"marginSettleCron" yaml:"marginSettleCron" json:"marginSettleCron"`
	MarginReconcileCron  string          `mapstructure:"marginReconcileCron" yaml:"marginReconcileCron" json:"marginReconcileCron"`
	StrategyCron         string          `mapstructure:"strategyCron" yaml:"strategyCron" json:"strategyCron"`
	Concurrency          int             `mapstructure:"concurrency" yaml:"concurrency" json:"concurrency"`
	Retention            RetentionConfig `mapstructure:"retention" yaml:"retention" json:"retention"`
}

// RetentionConfig 历史数据保留策略。
//
// 字段为 0 表示该表不清理，永久保留（默认 rate_change_logs 永远保留，是核心业务数据）。
// Cron 为空时不启动清理任务。
type RetentionConfig struct {
	Cron                   string `mapstructure:"cron" yaml:"cron" json:"cron"`
	MonitorLogsDays        int    `mapstructure:"monitorLogsDays" yaml:"monitorLogsDays" json:"monitorLogsDays"`
	BalanceSnapshotsDays   int    `mapstructure:"balanceSnapshotsDays" yaml:"balanceSnapshotsDays" json:"balanceSnapshotsDays"`
	NotificationLogsDays   int    `mapstructure:"notificationLogsDays" yaml:"notificationLogsDays" json:"notificationLogsDays"`
	EventLogsDays          int    `mapstructure:"eventLogsDays" yaml:"eventLogsDays" json:"eventLogsDays"`
	AnnouncementsDays      int    `mapstructure:"announcementsDays" yaml:"announcementsDays" json:"announcementsDays"`
	MarginFactsDays        int    `mapstructure:"marginFactsDays" yaml:"marginFactsDays" json:"marginFactsDays"`
	HealthObservationsDays int    `mapstructure:"healthObservationsDays" yaml:"healthObservationsDays" json:"healthObservationsDays"`
}

// NotificationsConfig 通知去抖与跨系统协调策略。所有字段都是"少烦我"取向，默认不丢消息只合并。
//
//   - BatchRateChanges：同次扫描中将多个分组的变化合并成 1 条消息，避免上游一次大调价
//     瞬间发出 30+ 条通知刷屏。默认 true。
//   - MinChangePct：涨跌幅 < X% 的 rate_changed 跳过推送（仍会写入 rate_change_logs）。
//     0 = 全发，对应原始行为。
//   - BalanceLowCooldownMinutes：同一渠道的 balance_low 在 X 分钟内不重复推送。
//     0 = 不冷却（每次扫描发现仍 < 阈值都发）。冷却状态持久化在数据库的
//     notification_cooldowns 表，跨重启生效。
//   - SendMaxAttempts：单条通知发送失败时最多尝试次数（含首次）。
//     1 = 不重试。重试采用指数退避：1s / 2s / 4s …，上限 30s。
//   - DelegatedEvents：委托给 NewAPI 通知桥接管的事件类型（仅允许双方重合事件：
//     balance_low / login_failed / monitor_failed）。仅在 NewAPI 通知桥实际启用时
//     抑制 Ops 自带通知渠道，避免重复推送且防止桥未开启时漏报。
type NotificationsConfig struct {
	BatchRateChanges                         bool     `mapstructure:"batchRateChanges" yaml:"batchRateChanges" json:"batchRateChanges"`
	MinChangePct                             float64  `mapstructure:"minChangePct" yaml:"minChangePct" json:"minChangePct"`
	BalanceLowCooldownMinutes                int      `mapstructure:"balanceLowCooldownMinutes" yaml:"balanceLowCooldownMinutes" json:"balanceLowCooldownMinutes"`
	SubscriptionDailyRemainingThresholdPct   float64  `mapstructure:"subscriptionDailyRemainingThresholdPct" yaml:"subscriptionDailyRemainingThresholdPct" json:"subscriptionDailyRemainingThresholdPct"`
	SubscriptionWeeklyRemainingThresholdPct  float64  `mapstructure:"subscriptionWeeklyRemainingThresholdPct" yaml:"subscriptionWeeklyRemainingThresholdPct" json:"subscriptionWeeklyRemainingThresholdPct"`
	SubscriptionMonthlyRemainingThresholdPct float64  `mapstructure:"subscriptionMonthlyRemainingThresholdPct" yaml:"subscriptionMonthlyRemainingThresholdPct" json:"subscriptionMonthlyRemainingThresholdPct"`
	SubscriptionExpiryThresholdHours         int      `mapstructure:"subscriptionExpiryThresholdHours" yaml:"subscriptionExpiryThresholdHours" json:"subscriptionExpiryThresholdHours"`
	SubscriptionAlertCooldownMinutes         int      `mapstructure:"subscriptionAlertCooldownMinutes" yaml:"subscriptionAlertCooldownMinutes" json:"subscriptionAlertCooldownMinutes"`
	SendMaxAttempts                          int      `mapstructure:"sendMaxAttempts" yaml:"sendMaxAttempts" json:"sendMaxAttempts"`
	DelegatedEvents                          []string `mapstructure:"delegatedEvents" yaml:"delegatedEvents" json:"delegatedEvents"`
}

// DelegatableNotificationEvents 是允许委托给 NewAPI 通知桥的闭合事件白名单。
// 仅包含 Ops 自带通知与 NewAPI nativenotify 通知桥双向覆盖的事件，防止误委托导致漏报。
var DelegatableNotificationEvents = []string{
	string(storage.EventBalanceLow),
	string(storage.EventLoginFailed),
	string(storage.EventMonitorFailed),
}

// NormalizeDelegatedEvents 返回去重并按白名单顺序规整后的合法事件，以及所有不在白名单中的项。
func NormalizeDelegatedEvents(events []string) (valid []string, invalid []string) {
	seen := make(map[string]struct{}, len(events))
	invalidSeen := make(map[string]struct{})
	for _, raw := range events {
		item := strings.TrimSpace(raw)
		if item == "" {
			continue
		}
		if slices.Contains(DelegatableNotificationEvents, item) {
			seen[item] = struct{}{}
			continue
		}
		if _, dup := invalidSeen[item]; !dup {
			invalidSeen[item] = struct{}{}
			invalid = append(invalid, item)
		}
	}
	valid = make([]string, 0, len(seen))
	for _, allowed := range DelegatableNotificationEvents {
		if _, ok := seen[allowed]; ok {
			valid = append(valid, allowed)
		}
	}
	return valid, invalid
}

// ValidateDelegatedEvents 校验并规整委托事件列表；遇到未知或不可委托事件返回错误。
func ValidateDelegatedEvents(events []string) ([]string, error) {
	valid, invalid := NormalizeDelegatedEvents(events)
	if len(invalid) > 0 {
		return nil, fmt.Errorf("unsupported delegated notification events: %s", strings.Join(invalid, ", "))
	}
	return valid, nil
}

type ProxyConfig struct {
	Enabled             bool   `mapstructure:"enabled" yaml:"enabled" json:"enabled"`
	VersionCheckEnabled bool   `mapstructure:"versionCheckEnabled" yaml:"versionCheckEnabled" json:"versionCheckEnabled"`
	Protocol            string `mapstructure:"protocol" yaml:"protocol" json:"protocol"`
	Host                string `mapstructure:"host" yaml:"host" json:"host"`
	Port                int    `mapstructure:"port" yaml:"port" json:"port"`
	Username            string `mapstructure:"username" yaml:"username" json:"username"`
	Password            string `mapstructure:"password" yaml:"password" json:"password"`
}

const (
	DefaultUpstreamTimeoutSeconds = 30
	DefaultUpstreamUserAgent      = "upstream-ops/0.1"
)

type UpstreamConfig struct {
	TimeoutSeconds int    `mapstructure:"timeoutSeconds" yaml:"timeoutSeconds" json:"timeoutSeconds"`
	UserAgent      string `mapstructure:"userAgent" yaml:"userAgent" json:"userAgent"`
}

func (u UpstreamConfig) WithDefaults() UpstreamConfig {
	if u.TimeoutSeconds <= 0 {
		u.TimeoutSeconds = DefaultUpstreamTimeoutSeconds
	}
	if strings.TrimSpace(u.UserAgent) == "" {
		u.UserAgent = DefaultUpstreamUserAgent
	}
	return u
}

type LogConfig struct {
	Level  string `mapstructure:"level" yaml:"level" json:"level"`
	Format string `mapstructure:"format" yaml:"format" json:"format"`
}

// Load 读取 config.yaml（可选）+ APP_SECRET / * 环境变量覆盖。
//
// 关键映射：
//
//	APP_SECRET                       -> security.appSecret
//	DATABASE_DRIVER      -> database.driver
//	DATABASE_PATH        -> database.path
//	DATABASE_HOST        -> database.host
//	SERVER_PORT          -> server.port
//	SCHEDULER_BALANCECRON-> scheduler.balanceCron
func Load(path string) (*Config, error) {
	cfg, _, err := load(path, true)
	return cfg, err
}

func LoadWithPath(path string) (*Config, string, error) {
	return load(path, true)
}

func LoadFile(path string) (*Config, error) {
	cfg, _, err := load(path, false)
	return cfg, err
}

func load(path string, withEnv bool) (*Config, string, error) {
	v := viper.New()
	v.SetConfigType("yaml")

	if path != "" {
		v.SetConfigFile(path)
	} else {
		v.SetConfigName("config")
		for _, p := range configSearchPaths() {
			v.AddConfigPath(p)
		}
		v.AddConfigPath("/etc/upstream-ops")
	}

	setDefaults(v)

	if withEnv {
		v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
		v.AutomaticEnv()
		// APP_SECRET / ADMIN_USERNAME / ADMIN_PASSWORD / AUTH_ENABLED 是独立约定的环境变量名，不带前缀。
		_ = v.BindEnv("security.appSecret", "APP_SECRET")
		_ = v.BindEnv("auth.enabled", "AUTH_ENABLED")
		_ = v.BindEnv("auth.username", "ADMIN_USERNAME")
		_ = v.BindEnv("auth.password", "ADMIN_PASSWORD")
		_ = v.BindEnv("auth.tokenSecret", "AUTH_TOKEN_SECRET")
		// Viper 坑：AutomaticEnv 只对已通过 SetDefault / BindEnv / 配置文件注册过的 key 生效；
		// 数据库的 user/password 没有合理的默认值（拒绝写"change-me"作默认），
		// 因此显式 BindEnv 以确保从环境变量读取。
		_ = v.BindEnv("database.driver", "DATABASE_DRIVER")
		_ = v.BindEnv("database.path", "DATABASE_PATH")
		_ = v.BindEnv("database.host", "DATABASE_HOST")
		_ = v.BindEnv("database.port", "DATABASE_PORT")
		_ = v.BindEnv("database.user", "DATABASE_USER")
		_ = v.BindEnv("database.password", "DATABASE_PASSWORD")
		_ = v.BindEnv("database.name", "DATABASE_NAME")
		_ = v.BindEnv("server.port", "SERVER_PORT")
		_ = v.BindEnv("server.mode", "SERVER_MODE")
		_ = v.BindEnv("externalAPI.enabled", "EXTERNAL_API_ENABLED")
		_ = v.BindEnv("externalAPI.host", "EXTERNAL_API_HOST")
		_ = v.BindEnv("externalAPI.port", "EXTERNAL_API_PORT")
		_ = v.BindEnv("log.level", "LOG_LEVEL")
	}

	if err := v.ReadInConfig(); err != nil {
		if path != "" {
			if !os.IsNotExist(err) {
				return nil, "", fmt.Errorf("read config: %w", err)
			}
		} else {
			if _, ok := err.(viper.ConfigFileNotFoundError); !ok {
				return nil, "", fmt.Errorf("read config: %w", err)
			}
		}
	}

	cfg := &Config{}
	if err := v.Unmarshal(cfg); err != nil {
		return nil, "", fmt.Errorf("unmarshal config: %w", err)
	}
	if err := managedSecrets(cfg, false); err != nil {
		return nil, "", err
	}
	cfg.Upstream = cfg.Upstream.WithDefaults()
	cfg.Display = cfg.Display.WithDefaults()
	cfg.Notifications.DelegatedEvents, _ = NormalizeDelegatedEvents(cfg.Notifications.DelegatedEvents)
	return cfg, v.ConfigFileUsed(), nil
}

func Save(path string, cfg *Config) error {
	staged, err := Stage(context.Background(), path, cfg)
	if err != nil {
		return err
	}
	defer staged.Close()
	commit, err := staged.PrepareCommit(context.Background())
	if err != nil {
		return err
	}
	return commit()
}

// StagedFile keeps the current file visible until Commit. Close discards a
// rejected candidate without writing back an old copy over another edit.
type StagedFile struct{ path, temp string }

func (f *StagedFile) Close()                 { _ = os.Remove(f.temp) }
func (f *StagedFile) Load() (*Config, error) { return Load(f.temp) }

func Stage(ctx context.Context, path string, cfg *Config) (*StagedFile, error) {
	if err := egress.CheckClusterLease(ctx); err != nil {
		return nil, err
	}
	if path == "" {
		return nil, fmt.Errorf("config path is empty")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("mkdir config dir: %w", err)
	}
	saved := *cfg
	if err := managedSecrets(&saved, true); err != nil {
		return nil, err
	}
	body, err := yaml.Marshal(&saved)
	if err != nil {
		return nil, fmt.Errorf("marshal config: %w", err)
	}
	mode := os.FileMode(0o644)
	if os.Getenv("MANAGED_MODE") == "true" {
		mode = 0o600
	}
	// Atomic replacement also prevents a failover candidate from reading a
	// partially written configuration on the shared configuration volume.
	file, err := os.CreateTemp(filepath.Dir(path), ".upstreamops-config-*.yaml")
	if err != nil {
		return nil, fmt.Errorf("create config: %w", err)
	}

	if err := file.Chmod(mode); err != nil {
		_ = file.Close()
		_ = os.Remove(file.Name())
		return nil, fmt.Errorf("restrict config permissions: %w", err)
	}
	_, writeErr := file.Write(body)
	syncErr := file.Sync()
	closeErr := file.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		_ = os.Remove(file.Name())
		return nil, fmt.Errorf("write config: %w", err)
	}
	return &StagedFile{path: path, temp: file.Name()}, nil
}

// PrepareCommit verifies the lease before entering the scheduler's admission
// lock. Invoke the returned rename immediately or discard the candidate.
func (f *StagedFile) PrepareCommit(ctx context.Context) (func() error, error) {
	if err := egress.CheckClusterLease(ctx); err != nil {
		return nil, err
	}
	return func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := os.Rename(f.temp, f.path); err != nil {
			return fmt.Errorf("replace config: %w", err)
		}
		return nil
	}, nil
}

// The gateway supplies the master key through the environment. Keep secrets
// encrypted when settings are saved; never persist that key beside ciphertext.
// Standalone UpstreamOps retains its original configuration behavior.
func managedSecrets(cfg *Config, encrypt bool) error {
	if os.Getenv("MANAGED_MODE") != "true" {
		return nil
	}
	key := os.Getenv("APP_SECRET")
	if key == "" {
		return fmt.Errorf("managed mode requires APP_SECRET in the environment")
	}
	cipher, err := crypto.NewCipher(key)
	if err != nil {
		return fmt.Errorf("initialize managed configuration encryption: %w", err)
	}
	const prefix = "enc:v1:"
	fields := []*string{&cfg.Auth.Password, &cfg.Auth.TokenSecret, &cfg.Database.Password, &cfg.Proxy.Password}
	for _, value := range fields {
		if *value == "" {
			continue
		}
		if encrypt {
			encoded, err := cipher.Encrypt(*value)
			if err != nil {
				return fmt.Errorf("encrypt managed configuration secret: %w", err)
			}
			*value = prefix + encoded
		} else if strings.HasPrefix(*value, prefix) {
			decoded, err := cipher.Decrypt(strings.TrimPrefix(*value, prefix))
			if err != nil {
				return fmt.Errorf("decrypt managed configuration secret: %w", err)
			}
			*value = decoded
		}
	}
	if encrypt {
		cfg.Security.AppSecret = ""
	} else {
		cfg.Security.AppSecret = key
	}
	return nil
}

func ResolvePath(requested, used string) string {
	if requested != "" {
		return requested
	}
	if used != "" {
		return used
	}
	for _, candidate := range configSearchPaths() {
		candidate = filepath.Join(candidate, "config.yaml")
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
	}
	if wd, err := os.Getwd(); err == nil && filepath.Base(wd) == "backend" {
		return "../config.yaml"
	}
	return "config.yaml"
}

func configSearchPaths() []string {
	if wd, err := os.Getwd(); err == nil && filepath.Base(wd) == "backend" {
		return []string{"..", "."}
	}
	return []string{"."}
}

func setDefaults(v *viper.Viper) {
	v.SetDefault("app.title", "UpstreamOps")
	v.SetDefault("app.notificationPrefix", "[AI 聚合监控] ")
	v.SetDefault("display.rateChangesScope", string(storage.RateScopeAll))
	v.SetDefault("display.channelRateScope", string(storage.RateScopeAll))

	v.SetDefault("server.port", 8418)
	v.SetDefault("server.mode", "debug")
	v.SetDefault("server.baseURL", "http://localhost:8418")

	v.SetDefault("database.driver", "sqlite")
	v.SetDefault("database.path", "./data/upstream-ops.db")
	v.SetDefault("database.host", "localhost")
	v.SetDefault("database.port", 3306)
	v.SetDefault("database.name", "upstreamops")
	v.SetDefault("database.maxOpenConns", 20)
	v.SetDefault("database.maxIdleConns", 5)

	// CLAUDE.md 默认建议：余额 15 分钟，倍率 30 分钟。
	v.SetDefault("scheduler.balanceCron", "37 */15 * * * *")
	v.SetDefault("scheduler.rateCron", "13 */30 * * * *")
	// 健康采集作为目标级轮询的最小 tick，具体渠道间隔由 health_settings 控制。
	v.SetDefault("scheduler.healthCollectCron", "7/10 * * * * *")
	v.SetDefault("scheduler.healthProbeUsageCron", "17 */15 * * * *")
	v.SetDefault("scheduler.marginCollectCron", "47 */15 * * * *")
	v.SetDefault("scheduler.marginSettleCron", "0 15 * * * *")
	v.SetDefault("scheduler.marginReconcileCron", "0 30 0 * * *")
	v.SetDefault("scheduler.strategyCron", "0 25 * * * *")
	v.SetDefault("scheduler.concurrency", DefaultSchedulerConcurrency)

	// 历史清理：每天凌晨 3:17 跑一次（6 字段 cron 含秒），
	// monitor 14 天 / balance 90 天 / notify 90 天。rate_change_logs 不清理（业务核心数据）。
	v.SetDefault("scheduler.retention.cron", "0 17 3 * * *")
	v.SetDefault("scheduler.retention.monitorLogsDays", 30)
	v.SetDefault("scheduler.retention.balanceSnapshotsDays", 90)
	v.SetDefault("scheduler.retention.notificationLogsDays", 90)
	v.SetDefault("scheduler.retention.eventLogsDays", 180)
	v.SetDefault("scheduler.retention.announcementsDays", 90)
	v.SetDefault("scheduler.retention.marginFactsDays", 365)
	v.SetDefault("scheduler.retention.healthObservationsDays", 14)

	v.SetDefault("auth.enabled", true)
	v.SetDefault("auth.username", "admin")
	v.SetDefault("auth.sessionTTLHours", 168) // 7 天

	v.SetDefault("externalAPI.enabled", false)
	v.SetDefault("externalAPI.host", "0.0.0.0")
	v.SetDefault("externalAPI.port", 8420)
	v.SetDefault("externalAPI.handshakeTimeoutSeconds", 10)
	v.SetDefault("externalAPI.subscribeTimeoutSeconds", 10)
	v.SetDefault("externalAPI.heartbeatSeconds", 30)
	v.SetDefault("externalAPI.writeTimeoutSeconds", 10)
	v.SetDefault("externalAPI.clientQueueSize", 512)
	v.SetDefault("externalAPI.replayLimit", 1000)
	v.SetDefault("externalAPI.allowedOrigins", []string{})

	// 通知去抖：默认开合并、不过滤涨跌幅、balance_low 1h 内不重复、失败重试 3 次。
	// 即"默认行为是合并刷屏 + 不重复 balance_low + 抗短时网络抖动"，不丢任何 rate_changed 事件。
	v.SetDefault("notifications.batchRateChanges", true)
	v.SetDefault("notifications.minChangePct", 0)
	v.SetDefault("notifications.balanceLowCooldownMinutes", 60)
	v.SetDefault("notifications.subscriptionDailyRemainingThresholdPct", 0)
	v.SetDefault("notifications.subscriptionWeeklyRemainingThresholdPct", 0)
	v.SetDefault("notifications.subscriptionMonthlyRemainingThresholdPct", 0)
	v.SetDefault("notifications.subscriptionExpiryThresholdHours", 0)
	v.SetDefault("notifications.subscriptionAlertCooldownMinutes", 1440)
	v.SetDefault("notifications.sendMaxAttempts", 3)
	v.SetDefault("notifications.delegatedEvents", []string{})

	v.SetDefault("proxy.protocol", "http")
	v.SetDefault("proxy.port", 0)
	v.SetDefault("proxy.enabled", false)
	v.SetDefault("proxy.versionCheckEnabled", false)

	v.SetDefault("upstream.timeoutSeconds", DefaultUpstreamTimeoutSeconds)
	v.SetDefault("upstream.userAgent", DefaultUpstreamUserAgent)

	v.SetDefault("log.level", "info")
	v.SetDefault("log.format", "text")
}
