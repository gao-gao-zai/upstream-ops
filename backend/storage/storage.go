package storage

import (
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	sqliteDriver "github.com/glebarez/sqlite"
	mysqlDriver "gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type DBDriver string

const (
	DBDriverSQLite DBDriver = "sqlite"
	DBDriverMySQL  DBDriver = "mysql"

	sqliteMaxOpenConns = 4
)

type DBConfig struct {
	Driver       DBDriver
	Path         string
	Host         string
	Port         int
	User         string
	Password     string
	Name         string
	MaxOpenConns int
	MaxIdleConns int
}

func (c DBConfig) SQLitePath() string {
	if strings.TrimSpace(c.Path) != "" {
		return c.Path
	}
	return "./data/upstream-ops.db"
}

func (c DBConfig) MySQLDSN() string {
	return fmt.Sprintf(
		"%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local",
		c.User, c.Password, c.Host, c.Port, c.Name,
	)
}

// newGormLogger 关掉 GORM 默认 logger 对 ErrRecordNotFound 的告警噪音。
//
// 业务代码（如 Rates.Upsert）显式处理了"找不到就插入"，这种情况下 GORM 默认仍会
// 把 record not found 当 Warn 打出来，造成日志看起来满是错误其实没问题。
// IgnoreRecordNotFoundError = true 可以静默这类预期内的"未找到"。
func newGormLogger() logger.Interface {
	return logger.New(
		log.New(os.Stdout, "\r\n", log.LstdFlags),
		logger.Config{
			SlowThreshold:             200 * time.Millisecond,
			LogLevel:                  logger.Warn,
			IgnoreRecordNotFoundError: true,
			Colorful:                  true,
		},
	)
}

func Open(cfg DBConfig) (*gorm.DB, error) {
	driver := DBDriver(strings.ToLower(string(cfg.Driver)))
	if driver == "" {
		driver = DBDriverSQLite
	}

	var dialector gorm.Dialector
	switch driver {
	case DBDriverSQLite:
		path := cfg.SQLitePath()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, fmt.Errorf("create sqlite dir: %w", err)
		}
		dialector = sqliteDriver.Open(path)
	case DBDriverMySQL:
		dialector = mysqlDriver.Open(cfg.MySQLDSN())
	default:
		return nil, fmt.Errorf("unsupported database driver: %s", cfg.Driver)
	}

	db, err := gorm.Open(dialector, &gorm.Config{
		Logger: newGormLogger(),
	})
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		return nil, fmt.Errorf("get sql.DB: %w", err)
	}

	switch driver {
	case DBDriverSQLite:
		if err := db.Exec("PRAGMA journal_mode=WAL").Error; err != nil {
			return nil, fmt.Errorf("set sqlite journal mode: %w", err)
		}
		if err := db.Exec("PRAGMA busy_timeout=5000").Error; err != nil {
			return nil, fmt.Errorf("set sqlite busy timeout: %w", err)
		}
		sqlDB.SetMaxOpenConns(sqliteMaxOpenConns)
		sqlDB.SetMaxIdleConns(sqliteMaxOpenConns)
	default:
		sqlDB.SetMaxOpenConns(cfg.MaxOpenConns)
		sqlDB.SetMaxIdleConns(cfg.MaxIdleConns)
	}

	return db, nil
}

// AutoMigrate 启动时自动同步表结构。
func AutoMigrate(db *gorm.DB) error {
	if err := dropDeletedAtColumns(db); err != nil {
		return err
	}
	if err := ensureRateSnapshotIndexes(db); err != nil {
		return err
	}
	if err := prepareExternalAPIIdempotencyIndex(db); err != nil {
		return fmt.Errorf("prepare external API idempotency index: %w", err)
	}
	if err := prepareStrategyGroupPriceControlsColumn(db); err != nil {
		return fmt.Errorf("prepare strategy group price controls column: %w", err)
	}
	if err := prepareStrategyModelExclusionsColumn(db); err != nil {
		return fmt.Errorf("prepare strategy model exclusions column: %w", err)
	}
	if err := db.AutoMigrate(
		&Channel{},
		&CatfkOrder{},
		&AuthSession{},
		&CaptchaConfig{},
		&RateSnapshot{},
		&RateChangeLog{},
		&Downstream{},
		&TemporaryGroupRatio{},
		&DownstreamChannelBinding{},
		&DownstreamKeyBinding{},
		&NativeKeyInventory{},
		&NativeKeyAssociation{},
		&NativeLogInbox{},
		&NativeLogFeedState{},
		&NativeNotifyState{},
		&AgentBalanceJournal{},
		&UpstreamAnnouncement{},
		&BalanceSnapshot{},
		&CostSnapshot{},
		&MarginPriceSnapshot{},
		&MarginBindingSnapshot{},
		&MarginKeyUsageSnapshot{},
		&MarginFact{},
		&MarginJobState{},
		&HealthSettings{},
		&HealthProbePlan{},
		&HealthProbeKey{},
		&HealthProbeKeyAssignment{},
		&HealthTarget{},
		&HealthObservation{},
		&HealthProbeUsageRecord{},
		&HealthSnapshot{},
		&HealthStateTransition{},
		&StrategyPolicy{},
		&RecommendationPlan{},
		&RecommendationAction{},
		&StrategyScenarioResult{},
		&StrategyExecutionRun{},
		&StrategyExecutionStep{},
		&NotificationChannel{},
		&NotificationLog{},
		&NotificationCooldown{},
		&GroupIncident{},
		&GroupDelivery{},
		&NativeGroupDelivery{},
		&MonitorLog{},
		&ExternalAPIClient{},
		&ExternalAPIIdempotencyRecord{},
		&ExternalKeyOperation{},
		&EventSequenceCounter{},
		&EventRecord{},
		&EventConsumerOffset{},
		&StrategyTriggerInbox{},
		&User{},
		&Role{},
		&UserRole{},
		&UserChannelGrant{},
		&AuthAuditLog{},
	); err != nil {
		return err
	}
	if err := migrateEventSequences(db); err != nil {
		return err
	}
	if err := migrateHealthProbePlans(db); err != nil {
		return err
	}
	if err := NewHealth(db).BackfillProbeKeys(); err != nil {
		return fmt.Errorf("backfill probe key lifecycle: %w", err)
	}
	if err := backfillExternalAPIIdempotencyKeyHashes(db); err != nil {
		return fmt.Errorf("backfill external API idempotency key hashes: %w", err)
	}
	if err := RedactLegacyExternalKeyResponses(db); err != nil {
		return fmt.Errorf("redact legacy external key receipts: %w", err)
	}
	return backfillInitialRatios(db)
}

func prepareStrategyGroupPriceControlsColumn(db *gorm.DB) error {
	if !db.Migrator().HasTable(&StrategyPolicy{}) {
		return nil
	}
	const column = "group_price_controls_json"
	if !db.Migrator().HasColumn(&StrategyPolicy{}, column) {
		var statement string
		switch db.Dialector.Name() {
		case "mysql":
			statement = "ALTER TABLE strategy_policies ADD COLUMN group_price_controls_json TEXT NULL"
		case "sqlite":
			statement = "ALTER TABLE strategy_policies ADD COLUMN group_price_controls_json TEXT NOT NULL DEFAULT '{}'"
		default:
			return fmt.Errorf("unsupported database dialect %q", db.Dialector.Name())
		}
		if err := db.Exec(statement).Error; err != nil {
			return err
		}
	}
	return db.Exec("UPDATE strategy_policies SET group_price_controls_json = ? WHERE group_price_controls_json IS NULL OR group_price_controls_json = ''", "{}").Error
}

func prepareStrategyModelExclusionsColumn(db *gorm.DB) error {
	if !db.Migrator().HasTable(&StrategyPolicy{}) {
		return nil
	}
	const column = "model_exclusions_json"
	if !db.Migrator().HasColumn(&StrategyPolicy{}, column) {
		var statement string
		switch db.Dialector.Name() {
		case "mysql":
			statement = "ALTER TABLE strategy_policies ADD COLUMN model_exclusions_json TEXT NULL"
		case "sqlite":
			statement = "ALTER TABLE strategy_policies ADD COLUMN model_exclusions_json TEXT NOT NULL DEFAULT '{}'"
		default:
			return fmt.Errorf("unsupported database dialect %q", db.Dialector.Name())
		}
		if err := db.Exec(statement).Error; err != nil {
			return err
		}
	}
	return db.Exec("UPDATE strategy_policies SET model_exclusions_json = ? WHERE model_exclusions_json IS NULL OR model_exclusions_json = ''", "{}").Error
}

// ensureRateSnapshotIndexes removes the pre-MySQL unique model-name index.
// A channel can expose the same model name for multiple stable rate groups;
// group_id is the actual identity when it is present.
func ensureRateSnapshotIndexes(db *gorm.DB) error {
	const indexName = "idx_rate_chan_model"
	if !db.Migrator().HasTable(&RateSnapshot{}) || !db.Migrator().HasIndex(&RateSnapshot{}, indexName) {
		return nil
	}
	indexes, err := db.Migrator().GetIndexes(&RateSnapshot{})
	if err != nil {
		return fmt.Errorf("inspect rate snapshot indexes: %w", err)
	}
	for _, index := range indexes {
		unique, ok := index.Unique()
		if index.Name() == indexName && ok && unique {
			if err := db.Migrator().DropIndex(&RateSnapshot{}, indexName); err != nil {
				return fmt.Errorf("drop unique rate snapshot index: %w", err)
			}
			if err := db.Migrator().CreateIndex(&RateSnapshot{}, indexName); err != nil {
				return fmt.Errorf("create rate snapshot index: %w", err)
			}
		}
	}
	return nil
}

type legacyHealthProbePlanKey struct {
	Group             string
	TargetID          uint
	UpstreamChannelID uint
	UpstreamKeyID     int64
	Model             string
	APIFormat         string
}

func migrateHealthProbePlans(db *gorm.DB) error {
	return db.Transaction(func(tx *gorm.DB) error {
		var targets []HealthTarget
		if err := tx.Where(
			"retired_at IS NULL AND probe_plan_id IS NULL AND auto_backfill_enabled = ? AND upstream_channel_id <> 0 AND upstream_key_id <> 0 AND TRIM(backfill_model) <> '' AND TRIM(backfill_api_format) <> ''",
			true,
		).Order("id ASC").Find(&targets).Error; err != nil {
			return fmt.Errorf("find legacy health probe targets: %w", err)
		}
		if len(targets) == 0 {
			return nil
		}

		var assigned []HealthTarget
		if err := tx.Where("probe_plan_id IS NOT NULL").Find(&assigned).Error; err != nil {
			return fmt.Errorf("find assigned health probe targets: %w", err)
		}
		existingByKey := make(map[legacyHealthProbePlanKey]uint, len(assigned))
		for _, target := range assigned {
			group := strings.TrimSpace(target.BackfillProbeGroup)
			if group == "" || target.ProbePlanID == nil {
				continue
			}
			existingByKey[legacyHealthProbePlanKey{
				Group:             group,
				UpstreamChannelID: target.UpstreamChannelID,
				UpstreamKeyID:     target.UpstreamKeyID,
				Model:             strings.TrimSpace(target.BackfillModel),
				APIFormat:         strings.TrimSpace(target.BackfillAPIFormat),
			}] = *target.ProbePlanID
		}

		createdByKey := make(map[legacyHealthProbePlanKey]uint)
		usedNames := make(map[string]struct{})
		var existingPlans []HealthProbePlan
		if err := tx.Find(&existingPlans).Error; err != nil {
			return fmt.Errorf("list health probe plans: %w", err)
		}
		for _, plan := range existingPlans {
			usedNames[plan.Name] = struct{}{}
		}

		for _, target := range targets {
			group := strings.TrimSpace(target.BackfillProbeGroup)
			key := legacyHealthProbePlanKey{
				Group:             group,
				UpstreamChannelID: target.UpstreamChannelID,
				UpstreamKeyID:     target.UpstreamKeyID,
				Model:             strings.TrimSpace(target.BackfillModel),
				APIFormat:         strings.TrimSpace(target.BackfillAPIFormat),
			}
			if group == "" {
				key.TargetID = target.ID
			}
			planID := existingByKey[key]
			if planID == 0 {
				planID = createdByKey[key]
			}
			if planID == 0 {
				baseName := group
				if baseName == "" {
					baseName = strings.TrimSpace(target.Name) + " 独立探测"
				}
				name := uniqueHealthProbePlanName(baseName, usedNames)
				plan := HealthProbePlan{
					Name:                name,
					Enabled:             true,
					UpstreamChannelID:   target.UpstreamChannelID,
					UpstreamChannelName: target.UpstreamChannelName,
					UpstreamKeyID:       target.UpstreamKeyID,
					UpstreamKeyName:     target.UpstreamKeyName,
					Model:               key.Model,
					APIFormat:           key.APIFormat,
				}
				if err := tx.Create(&plan).Error; err != nil {
					return fmt.Errorf("create migrated health probe plan: %w", err)
				}
				planID = plan.ID
				createdByKey[key] = planID
			}
			if err := tx.Model(&HealthTarget{}).Where("id = ?", target.ID).Update("probe_plan_id", planID).Error; err != nil {
				return fmt.Errorf("assign migrated health probe plan: %w", err)
			}
		}
		return nil
	})
}

func uniqueHealthProbePlanName(base string, used map[string]struct{}) string {
	base = strings.TrimSpace(base)
	if base == "" {
		base = "主动探测"
	}
	if _, exists := used[base]; !exists {
		used[base] = struct{}{}
		return base
	}
	for index := 2; ; index++ {
		name := fmt.Sprintf("%s (%d)", base, index)
		if _, exists := used[name]; exists {
			continue
		}
		used[name] = struct{}{}
		return name
	}
}

func migrateEventSequences(db *gorm.DB) error {
	if err := db.Transaction(func(tx *gorm.DB) error {
		var high uint64
		if err := tx.Model(&EventRecord{}).
			Select("COALESCE(MAX(sequence), 0)").
			Scan(&high).Error; err != nil {
			return fmt.Errorf("read event sequence watermark: %w", err)
		}

		var missing []EventRecord
		if err := tx.Where("sequence = 0").
			Order("occurred_at ASC, created_at ASC, id ASC").
			Find(&missing).Error; err != nil {
			return fmt.Errorf("find events without sequence: %w", err)
		}
		for i := range missing {
			high++
			if err := tx.Model(&EventRecord{}).
				Where("id = ?", missing[i].ID).
				Update("sequence", high).Error; err != nil {
				return fmt.Errorf("backfill event sequence: %w", err)
			}
		}

		var counter EventSequenceCounter
		err := tx.First(&counter, "name = ?", "events").Error
		switch {
		case errors.Is(err, gorm.ErrRecordNotFound):
			counter = EventSequenceCounter{Name: "events", Value: high}
			if err := tx.Create(&counter).Error; err != nil {
				return fmt.Errorf("create event sequence counter: %w", err)
			}
		case err != nil:
			return fmt.Errorf("read event sequence counter: %w", err)
		case counter.Value < high:
			if err := tx.Model(&counter).Update("value", high).Error; err != nil {
				return fmt.Errorf("advance event sequence counter: %w", err)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if !db.Migrator().HasIndex(&EventRecord{}, "idx_event_logs_sequence_unique") {
		if err := db.Exec("CREATE UNIQUE INDEX idx_event_logs_sequence_unique ON event_logs(sequence)").Error; err != nil {
			return fmt.Errorf("create event sequence unique index: %w", err)
		}
	}
	return nil
}

func backfillInitialRatios(db *gorm.DB) error {
	var snapshots []RateSnapshot
	if err := db.Where("initial_ratio IS NULL").Find(&snapshots).Error; err != nil {
		return err
	}
	for _, snapshot := range snapshots {
		initial := snapshot.Ratio
		var first RateChangeLog
		query := db.Where("channel_id = ?", snapshot.ChannelID)
		if snapshot.GroupID != nil {
			query = query.Where("group_id = ?", *snapshot.GroupID)
		} else {
			query = query.Where("group_id IS NULL AND model_name = ?", snapshot.ModelName)
		}
		err := query.Order("changed_at ASC, id ASC").First(&first).Error
		if err == nil && first.OldRatio != nil {
			initial = *first.OldRatio
		} else if err != nil && err != gorm.ErrRecordNotFound {
			return err
		}
		if err := db.Model(&RateSnapshot{}).Where("id = ?", snapshot.ID).
			Update("initial_ratio", initial).Error; err != nil {
			return err
		}
	}
	type groupKey struct {
		ChannelID uint
		GroupID   int64
		HasID     bool
		Name      string
	}
	var missingLogs int64
	if err := db.Model(&RateChangeLog{}).Where("initial_ratio IS NULL").Count(&missingLogs).Error; err != nil {
		return err
	}
	if missingLogs == 0 {
		return nil
	}
	var logs []RateChangeLog
	if err := db.Order("channel_id ASC, model_name ASC, changed_at ASC, id ASC").Find(&logs).Error; err != nil {
		return err
	}
	initials := make(map[groupKey]float64)
	for _, log := range logs {
		key := groupKey{ChannelID: log.ChannelID, Name: log.ModelName}
		if log.GroupID != nil {
			key.GroupID = *log.GroupID
			key.HasID = true
			key.Name = ""
		}
		if _, ok := initials[key]; ok {
			continue
		}
		switch {
		case log.InitialRatio != nil:
			initials[key] = *log.InitialRatio
		case log.OldRatio != nil:
			initials[key] = *log.OldRatio
		default:
			initials[key] = log.NewRatio
		}
	}
	for key, initial := range initials {
		query := db.Model(&RateChangeLog{}).Where("channel_id = ? AND initial_ratio IS NULL", key.ChannelID)
		if key.HasID {
			query = query.Where("group_id = ?", key.GroupID)
		} else {
			query = query.Where("group_id IS NULL AND model_name = ?", key.Name)
		}
		if err := query.
			Update("initial_ratio", initial).Error; err != nil {
			return err
		}
	}
	return nil
}

func dropDeletedAtColumns(db *gorm.DB) error {
	targets := []struct {
		table string
		model any
	}{
		{table: "channels", model: &Channel{}},
		{table: "captcha_configs", model: &CaptchaConfig{}},
		{table: "notification_channels", model: &NotificationChannel{}},
	}

	for _, target := range targets {
		if !db.Migrator().HasTable(target.model) {
			continue
		}
		hasColumn, err := tableHasColumn(db, target.table, "deleted_at")
		if err != nil {
			return fmt.Errorf("inspect %s.deleted_at: %w", target.table, err)
		}
		if !hasColumn {
			continue
		}
		if err := db.Exec("DELETE FROM " + target.table + " WHERE deleted_at IS NOT NULL").Error; err != nil {
			return fmt.Errorf("delete soft-deleted rows from %s: %w", target.table, err)
		}
		if db.Migrator().HasIndex(target.model, "idx_"+target.table+"_deleted_at") {
			if err := db.Migrator().DropIndex(target.model, "idx_"+target.table+"_deleted_at"); err != nil {
				return fmt.Errorf("drop %s deleted_at index: %w", target.table, err)
			}
		}
		if err := db.Migrator().DropColumn(target.model, "deleted_at"); err != nil {
			return fmt.Errorf("drop %s.deleted_at: %w", target.table, err)
		}
		hasColumn, err = tableHasColumn(db, target.table, "deleted_at")
		if err != nil {
			return fmt.Errorf("inspect %s.deleted_at after drop: %w", target.table, err)
		}
		if hasColumn && db.Dialector.Name() == "sqlite" {
			if err := db.Exec("ALTER TABLE " + target.table + " DROP COLUMN deleted_at").Error; err != nil {
				return fmt.Errorf("drop sqlite %s.deleted_at: %w", target.table, err)
			}
		}
	}
	return nil
}

func tableHasColumn(db *gorm.DB, table, column string) (bool, error) {
	columns, err := db.Migrator().ColumnTypes(table)
	if err != nil {
		return false, err
	}
	for _, c := range columns {
		if strings.EqualFold(c.Name(), column) {
			return true, nil
		}
	}
	return false, nil
}
