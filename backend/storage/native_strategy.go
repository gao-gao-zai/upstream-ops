package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Native commands use the existing durable command journal. Client ID zero is
// reserved for internal commands; external clients always have generated IDs.
// No schema or original strategy execution fields are repurposed.
type NativeStrategyJournal struct {
	Body               string `json:"body"`
	Actor              string `json:"actor"`
	ActionID           uint   `json:"action_id"`
	RunID              uint   `json:"run_id"`
	PlanID             uint   `json:"plan_id"`
	ActionIDs          []uint `json:"action_ids"`
	ExpectedFinalHash  string `json:"expected_final_hash"`
	ConfirmationReason string `json:"confirmation_reason,omitempty"`
}

type NativeStrategyRecord struct {
	ExternalAPIIdempotencyRecord
	Journal NativeStrategyJournal
}

func nativeStrategyPath(planID, actionID uint) string {
	return fmt.Sprintf("native-strategy/plans/%d/actions/%d", planID, actionID)
}

func (r *Strategies) NativeStrategyCommand(ctx context.Context, planID uint, actor, commandID string) (*NativeStrategyRecord, error) {
	key := "native-strategy:" + actor + ":" + commandID
	var record ExternalAPIIdempotencyRecord
	err := r.db.WithContext(ctx).Where("client_id = ? AND key_hash = ?", 0, externalAPIIdempotencyKeyHash(key)).First(&record).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var journal NativeStrategyJournal
	if json.Unmarshal([]byte(record.ResponseBody), &journal) != nil || journal.Actor != actor || journal.RunID == 0 {
		return nil, errors.New("策略命令记录无效")
	}
	if record.Key != key || record.Path != nativeStrategyPath(planID, journal.ActionID) || journal.PlanID != planID {
		return nil, errors.New("命令 ID 已用于其他计划")
	}
	return &NativeStrategyRecord{record, journal}, nil
}

func (r *Strategies) PendingNativeStrategy(ctx context.Context, planID uint, actor string) (*NativeStrategyRecord, error) {
	var record ExternalAPIIdempotencyRecord
	err := r.db.WithContext(ctx).Where("client_id = ? AND status = ?", 0, 202).Where(clause.Like{Column: clause.Column{Name: "path"}, Value: fmt.Sprintf("native-strategy/plans/%d/actions/%%", planID)}).First(&record).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var journal NativeStrategyJournal
	if json.Unmarshal([]byte(record.ResponseBody), &journal) != nil || journal.Actor != actor {
		return nil, errors.New("该计划有其他操作者的待确认命令")
	}
	return &NativeStrategyRecord{record, journal}, nil
}

func (r *Strategies) CompletedNativeStrategy(ctx context.Context, planID, actionID uint, actor string) (*NativeStrategyRecord, error) {
	var record ExternalAPIIdempotencyRecord
	err := r.db.WithContext(ctx).Where("client_id = ? AND path = ? AND status = ?", 0, nativeStrategyPath(planID, actionID), 200).
		Where(clause.Like{Column: clause.Column{Name: "key"}, Value: "native-strategy:" + actor + ":%"}).Order("id DESC").First(&record).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var journal NativeStrategyJournal
	if json.Unmarshal([]byte(record.ResponseBody), &journal) != nil || journal.Actor != actor || journal.PlanID != planID || journal.ActionID != actionID || journal.RunID == 0 {
		return nil, errors.New("策略命令记录无效")
	}
	return &NativeStrategyRecord{record, journal}, nil
}

// Reserve the command, run and steps in one transaction before any host write.
// The locked plan and action snapshot prevent competing worker generations
// from reserving different commands against the same recommendation.
func (r *Strategies) ReserveNativeStrategy(ctx context.Context, plan RecommendationPlan, original, selected []RecommendationAction, actor, commandID, body, initialHash, expectedFinalHash string, actionID uint, confirmationReason ...string) (*NativeStrategyRecord, error) {
	var result NativeStrategyRecord
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		query := tx
		if tx.Dialector.Name() != "sqlite" {
			query = query.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		var current RecommendationPlan
		if err := query.First(&current, plan.ID).Error; err != nil {
			return err
		}
		if current.Status != plan.Status || current.PlanDigest != plan.PlanDigest || current.BaseStateHash != plan.BaseStateHash || !current.UpdatedAt.Equal(plan.UpdatedAt) || !current.ValidUntil.After(time.Now()) {
			return errors.New("计划已变化或过期，请重新读取")
		}
		var actions []RecommendationAction
		if err := tx.Where("plan_id = ?", plan.ID).Order("sequence ASC").Find(&actions).Error; err != nil {
			return err
		}
		before, _ := json.Marshal(original)
		after, _ := json.Marshal(actions)
		if string(before) != string(after) {
			return errors.New("计划动作已变化，请重新读取")
		}
		now := time.Now()
		run := StrategyExecutionRun{PlanID: plan.ID, Status: "running", StartedAt: now, InitialStateHash: initialHash}
		if err := tx.Create(&run).Error; err != nil {
			return err
		}
		journal := NativeStrategyJournal{Body: body, Actor: actor, ActionID: actionID, RunID: run.ID, PlanID: plan.ID, ExpectedFinalHash: expectedFinalHash}
		if len(confirmationReason) == 1 {
			journal.ConfirmationReason = confirmationReason[0]
		}
		for _, action := range selected {
			journal.ActionIDs = append(journal.ActionIDs, action.ID)
			step := StrategyExecutionStep{RunID: run.ID, ActionID: action.ID, Sequence: action.Sequence, Status: "running", BeforeHash: initialHash, BeforeJSON: action.BeforeJSON, AfterJSON: action.AfterJSON, StartedAt: now}
			if err := tx.Create(&step).Error; err != nil {
				return err
			}
			changes := map[string]any{"status": "executing", "executed_by": actor, "execution_run_id": run.ID}
			if journal.ConfirmationReason != "" && action.BlockedReason != "" && action.ConfirmedAt == nil {
				if !action.ManualOverrideAllowed {
					return errors.New("策略组包含不可人工覆盖的阻断")
				}
				changes["confirmed_at"], changes["confirmed_by"], changes["confirmation_reason"] = now, actor, journal.ConfirmationReason
			}
			if err := tx.Model(&RecommendationAction{}).Where("id = ? AND plan_id = ?", action.ID, plan.ID).Updates(changes).Error; err != nil {
				return err
			}
		}
		encoded, err := json.Marshal(journal)
		if err != nil {
			return err
		}
		record := ExternalAPIIdempotencyRecord{ClientID: 0, Key: "native-strategy:" + actor + ":" + commandID, Method: "POST", Path: nativeStrategyPath(plan.ID, actionID), BodyHash: externalAPIIdempotencyKeyHash(body), Status: 202, ResponseBody: string(encoded), CreatedAt: now, ExpiresAt: now.Add(7 * 24 * time.Hour)}
		if err := SaveExternalAPIIdempotency(tx, &record); err != nil {
			return err
		}
		if err := tx.Model(&RecommendationPlan{}).Where("id = ?", plan.ID).Updates(map[string]any{"status": "executing", "updated_at": now}).Error; err != nil {
			return err
		}
		result = NativeStrategyRecord{record, journal}
		return nil
	})
	return &result, err
}

// Terminal audit publication is atomic inside Ops; a failed publication leaves
// the original pending journal available for a receipt-only recovery.
func (r *Strategies) FinishNativeStrategy(ctx context.Context, record *NativeStrategyRecord, status, finalHash, planStatus, message string) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		now := time.Now()
		update := tx.Model(&ExternalAPIIdempotencyRecord{}).Where("id = ? AND client_id = ? AND status = ?", record.ID, 0, 202).Update("status", 200)
		if update.Error != nil {
			return update.Error
		}
		if update.RowsAffected != 1 {
			return errors.New("策略命令已由其他请求结算，请重新读取")
		}
		if err := tx.Model(&StrategyExecutionRun{}).Where("id = ?", record.Journal.RunID).Updates(map[string]any{"status": status, "final_state_hash": finalHash, "error_message": message, "finished_at": now}).Error; err != nil {
			return err
		}
		if err := tx.Model(&StrategyExecutionStep{}).Where("run_id = ?", record.Journal.RunID).Updates(map[string]any{"status": status, "after_hash": finalHash, "error_message": message, "finished_at": now}).Error; err != nil {
			return err
		}
		if err := tx.Model(&RecommendationAction{}).Where("id IN ? AND execution_run_id = ?", record.Journal.ActionIDs, record.Journal.RunID).Updates(map[string]any{"status": status, "executed_at": now}).Error; err != nil {
			return err
		}
		return tx.Model(&RecommendationPlan{}).Where("id = ?", record.Journal.PlanID).Updates(map[string]any{"status": planStatus, "blocked_reason": message, "executed_at": now, "updated_at": now}).Error
	})
}

func (r *Strategies) PendingNativeAutomation(ctx context.Context, actor string) ([]NativeStrategyRecord, error) {
	var rows []ExternalAPIIdempotencyRecord
	if err := r.db.WithContext(ctx).Where("client_id = ? AND status = ?", 0, 202).Where(clause.Or(clause.Like{Column: clause.Column{Name: "key"}, Value: "native-strategy:newapi-auto:%"}, clause.Like{Column: clause.Column{Name: "key"}, Value: "native-strategy:newapi-auto-pricing:%"})).Order("id ASC").Limit(50).Find(&rows).Error; err != nil {
		return nil, err
	}
	result := make([]NativeStrategyRecord, 0, len(rows))
	for _, row := range rows {
		var journal NativeStrategyJournal
		if json.Unmarshal([]byte(row.ResponseBody), &journal) != nil || (actor != "" && journal.Actor != actor) || journal.RunID == 0 || row.Path != nativeStrategyPath(journal.PlanID, journal.ActionID) {
			return nil, errors.New("自动路由回执记录无效")
		}
		result = append(result, NativeStrategyRecord{row, journal})
	}
	return result, nil
}

func (r *Strategies) NativeStrategyRun(ctx context.Context, id uint) (*StrategyExecutionRun, error) {
	var run StrategyExecutionRun
	err := r.db.WithContext(ctx).First(&run, id).Error
	return &run, err
}
