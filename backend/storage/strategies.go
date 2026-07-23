package storage

import (
	"encoding/json"
	"errors"
	"time"

	"gorm.io/gorm"
)

type Strategies struct{ db *gorm.DB }

func NewStrategies(db *gorm.DB) *Strategies { return &Strategies{db: db} }

func DefaultStrategyPolicy() StrategyPolicy {
	return StrategyPolicy{
		Name: "默认利润策略", Enabled: true, Mode: "recommend",
		TargetMargin: 0.15, BandLow: 0.13, BandHigh: 0.17, HardFloor: 0.10,
		MaxPrimaryShare: 0.70, MinPrimaryChannels: 2,
		MaxRaisePct: 0.05, MaxLowerPct: 0.02, PriceGain: 0.40,
		RatioPrecision: 4,
		AutoWeight:     true, AutoHealthFailover: false,
		CooldownMinutes:   30,
		EventTriggersJSON: "[]",
		EventTriggers:     []string{},
		EventDebounceSecs: 30,
		Version:           1,
	}
}

func (r *Strategies) EnsureDefaultPolicy() (*StrategyPolicy, error) {
	policy, err := r.Policy()
	if err == nil {
		return policy, nil
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, err
	}
	item := DefaultStrategyPolicy()
	if err := encodeStrategyEventTriggers(&item); err != nil {
		return nil, err
	}
	if err := r.db.Create(&item).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

func (r *Strategies) Policy() (*StrategyPolicy, error) {
	var item StrategyPolicy
	err := r.db.Order("id ASC").First(&item).Error
	if err == nil {
		err = decodeStrategyEventTriggers(&item)
	}
	return &item, err
}

func (r *Strategies) SavePolicy(policy *StrategyPolicy) error {
	if err := encodeStrategyEventTriggers(policy); err != nil {
		return err
	}
	return r.db.Save(policy).Error
}

func decodeStrategyEventTriggers(policy *StrategyPolicy) error {
	policy.EventTriggers = []string{}
	if policy.EventTriggersJSON == "" {
		return nil
	}
	return json.Unmarshal([]byte(policy.EventTriggersJSON), &policy.EventTriggers)
}

func encodeStrategyEventTriggers(policy *StrategyPolicy) error {
	if policy.EventTriggers == nil {
		policy.EventTriggers = []string{}
	}
	value, err := json.Marshal(policy.EventTriggers)
	if err != nil {
		return err
	}
	policy.EventTriggersJSON = string(value)
	return nil
}

func (r *Strategies) CreatePlan(plan *RecommendationPlan, actions []RecommendationAction, scenarios []StrategyScenarioResult) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(plan).Error; err != nil {
			return err
		}
		for i := range actions {
			actions[i].PlanID = plan.ID
		}
		if len(actions) > 0 {
			if err := tx.Create(&actions).Error; err != nil {
				return err
			}
		}
		for i := range scenarios {
			scenarios[i].PlanID = plan.ID
		}
		if len(scenarios) > 0 {
			if err := tx.Create(&scenarios).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

func (r *Strategies) Plan(id uint) (*RecommendationPlan, error) {
	var item RecommendationPlan
	err := r.db.First(&item, id).Error
	return &item, err
}

func (r *Strategies) PlanByDigest(digest string) (*RecommendationPlan, error) {
	var item RecommendationPlan
	err := r.db.Where("plan_digest = ?", digest).First(&item).Error
	return &item, err
}

func (r *Strategies) ListPlans(limit int) ([]RecommendationPlan, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	var list []RecommendationPlan
	err := r.db.Order("created_at DESC, id DESC").Limit(limit).Find(&list).Error
	return list, err
}

func (r *Strategies) Actions(planID uint) ([]RecommendationAction, error) {
	var list []RecommendationAction
	err := r.db.Where("plan_id = ?", planID).Order("sequence ASC").Find(&list).Error
	return list, err
}

func (r *Strategies) Action(planID, actionID uint) (*RecommendationAction, error) {
	var item RecommendationAction
	err := r.db.Where("plan_id = ? AND id = ?", planID, actionID).First(&item).Error
	return &item, err
}

func (r *Strategies) UpdateActionExecution(id uint, status, actor string, runID *uint, at *time.Time) error {
	values := map[string]any{"status": status, "executed_by": actor, "execution_run_id": runID, "executed_at": at}
	return r.db.Model(&RecommendationAction{}).Where("id = ?", id).Updates(values).Error
}

func (r *Strategies) ConfirmAction(id uint, actor, reason string, at time.Time) error {
	return r.db.Model(&RecommendationAction{}).Where("id = ?", id).Updates(map[string]any{
		"confirmed_at":        at,
		"confirmed_by":        actor,
		"confirmation_reason": reason,
	}).Error
}

func (r *Strategies) Scenarios(planID uint) ([]StrategyScenarioResult, error) {
	var list []StrategyScenarioResult
	err := r.db.Where("plan_id = ?", planID).Order("scope_id ASC, scenario_code ASC").Find(&list).Error
	return list, err
}

func (r *Strategies) UpdatePlanStatus(id uint, status, reason string) error {
	return r.db.Model(&RecommendationPlan{}).Where("id = ?", id).
		Updates(map[string]any{"status": status, "blocked_reason": reason, "updated_at": time.Now()}).Error
}

func (r *Strategies) ApprovePlan(id uint, actor string, at time.Time) error {
	return r.db.Model(&RecommendationPlan{}).Where("id = ?", id).
		Updates(map[string]any{"status": "approved", "approved_by": actor, "approved_at": at, "updated_at": at}).Error
}

func (r *Strategies) MarkPlanExecuted(id uint, status string, at time.Time) error {
	return r.db.Model(&RecommendationPlan{}).Where("id = ?", id).
		Updates(map[string]any{"status": status, "executed_at": at, "updated_at": at}).Error
}

func (r *Strategies) LastSuccessfulExecution() (*StrategyExecutionRun, error) {
	var run StrategyExecutionRun
	err := r.db.Where("status = ?", "applied").Order("finished_at DESC, id DESC").First(&run).Error
	return &run, err
}

func (r *Strategies) LastAppliedRunForPlan(planID uint) (*StrategyExecutionRun, error) {
	var run StrategyExecutionRun
	err := r.db.Where("plan_id = ? AND status = ? AND final_state_hash <> ''", planID, "applied").Order("finished_at DESC, id DESC").First(&run).Error
	return &run, err
}

func (r *Strategies) CreateRun(run *StrategyExecutionRun) error { return r.db.Create(run).Error }

func (r *Strategies) SaveRun(run *StrategyExecutionRun) error { return r.db.Save(run).Error }

func (r *Strategies) CreateStep(step *StrategyExecutionStep) error { return r.db.Create(step).Error }

func (r *Strategies) SaveStep(step *StrategyExecutionStep) error { return r.db.Save(step).Error }

func (r *Strategies) ListRuns(limit int) ([]StrategyExecutionRun, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	var list []StrategyExecutionRun
	err := r.db.Order("started_at DESC, id DESC").Limit(limit).Find(&list).Error
	return list, err
}

func (r *Strategies) Steps(runID uint) ([]StrategyExecutionStep, error) {
	var list []StrategyExecutionStep
	err := r.db.Where("run_id = ?", runID).Order("sequence ASC").Find(&list).Error
	return list, err
}
