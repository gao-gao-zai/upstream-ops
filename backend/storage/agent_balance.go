package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/bejix/upstream-ops/backend/agentwire"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type AgentBalanceJournal struct {
	ID               uint      `gorm:"primaryKey"`
	CommandID        string    `gorm:"size:128;not null;uniqueIndex"`
	RequestVersion   string    `gorm:"size:64;not null"`
	PrincipalVersion string    `gorm:"size:64;not null"`
	ActorID          int64     `gorm:"not null;index"`
	RunID            int64     `gorm:"not null"`
	SessionID        int64     `gorm:"not null"`
	OwnerEpoch       int64     `gorm:"not null"`
	ChannelID        int64     `gorm:"not null;index"`
	AccountID        uint      `gorm:"not null;index"`
	Status           string    `gorm:"size:24;not null"`
	StartedAt        time.Time `gorm:"not null;index"`
	FinishedAt       *time.Time
	Balance          *float64
	SampledAt        *time.Time
	ErrorCode        string `gorm:"size:64"`
}

func (AgentBalanceJournal) TableName() string { return "agent_balance_journals" }

func AgentBalanceVersions(account *Channel, session *AuthSession) (string, string) {
	accountData, _ := json.Marshal([]any{account.ID, account.Type, account.SiteURL, account.RelayURLs, account.Username, account.CredentialMode, account.PasswordCipher, account.ProbeIdentityEpoch, account.LoginExtraParams, account.ProxyEnabled, account.RechargeMultiplier, account.RechargeMultiplierMode})
	credentialData, _ := json.Marshal([]any{account.CredentialMode, account.PasswordCipher, session})
	a, b := sha256.Sum256(accountData), sha256.Sum256(credentialData)
	// AuthSession's secret fields are json:"-" and must be bound explicitly.
	if session != nil {
		credentialData, _ = json.Marshal([]any{account.CredentialMode, account.PasswordCipher, session.UserID, session.AccessTokenCipher, session.RefreshTokenCipher, session.CookieCipher, session.CSRFTokenCipher, session.UserAgent, session.ExpiresAt, session.UpdatedAt})
		b = sha256.Sum256(credentialData)
	}
	return hex.EncodeToString(a[:]), hex.EncodeToString(b[:])
}

func (j AgentBalanceJournal) Receipt() *agentwire.AgentBalanceReceipt {
	return &agentwire.AgentBalanceReceipt{CommandID: j.CommandID, ChannelID: j.ChannelID, AccountID: j.AccountID, Status: j.Status, Balance: j.Balance, Currency: "unknown", SampledAt: j.SampledAt, StartedAt: j.StartedAt, FinishedAt: j.FinishedAt, ErrorCode: j.ErrorCode}
}

// ClaimAgentBalance commits an unknown outcome before dispatch. A crash can
// therefore never turn a previous command into a new supplier request.
func ClaimAgentBalance(ctx context.Context, db *gorm.DB, journal *AgentBalanceJournal, baseAccountVersion, credentialVersion string) (bool, error) {
	claimed := false
	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var account Channel
		q := tx
		if tx.Dialector.Name() != "sqlite" {
			q = q.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		if err := q.First(&account, journal.AccountID).Error; err != nil {
			return err
		}
		var current AgentBalanceJournal
		err := tx.Where("command_id = ?", journal.CommandID).First(&current).Error
		if err == nil {
			if current.RequestVersion != journal.RequestVersion || current.PrincipalVersion != journal.PrincipalVersion {
				return errors.New("command_binding_changed")
			}
			*journal = current
			return nil
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		var session AuthSession
		sessionQuery := tx
		if tx.Dialector.Name() != "sqlite" {
			sessionQuery = sessionQuery.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		err = sessionQuery.Where("channel_id = ?", account.ID).First(&session).Error
		var saved *AuthSession
		if err == nil {
			saved = &session
		} else if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		a, c := AgentBalanceVersions(&account, saved)
		if a != baseAccountVersion || c != credentialVersion {
			return errors.New("target_changed")
		}
		var recent AgentBalanceJournal
		err = tx.Where("account_id = ? AND started_at > ?", account.ID, time.Now().Add(-time.Minute)).Order("id DESC").First(&recent).Error
		if err == nil {
			return errors.New("account_cooldown")
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		journal.Status = "unknown"
		journal.ErrorCode = "dispatch_outcome_unknown"
		if err := tx.Create(journal).Error; err != nil {
			return err
		}
		claimed = true
		return nil
	})
	return claimed, err
}

// CompleteAgentBalance stores the aggregate, historical sample and terminal
// receipt in one transaction after rechecking the persistent credential state.
func CompleteAgentBalance(ctx context.Context, db *gorm.DB, journal *AgentBalanceJournal, baseAccountVersion, credentialVersion string, balance float64, sampledAt time.Time) error {
	finishedAt := time.Now().UTC()
	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var account Channel
		q := tx
		if tx.Dialector.Name() != "sqlite" {
			q = q.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		if err := q.First(&account, journal.AccountID).Error; err != nil {
			return err
		}
		var session AuthSession
		sessionQuery := tx
		if tx.Dialector.Name() != "sqlite" {
			sessionQuery = sessionQuery.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		err := sessionQuery.Where("channel_id = ?", account.ID).First(&session).Error
		var saved *AuthSession
		if err == nil {
			saved = &session
		} else if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		a, c := AgentBalanceVersions(&account, saved)
		if a != baseAccountVersion || c != credentialVersion {
			return errors.New("target_changed")
		}
		if err := tx.Model(&Channel{}).Where("id = ?", account.ID).Updates(map[string]any{"last_balance": balance, "last_balance_at": sampledAt}).Error; err != nil {
			return err
		}
		if err := tx.Create(&BalanceSnapshot{ChannelID: account.ID, Balance: balance, SampledAt: sampledAt}).Error; err != nil {
			return err
		}
		result := tx.Model(&AgentBalanceJournal{}).Where("id = ? AND status = ?", journal.ID, "unknown").Updates(map[string]any{"status": "succeeded", "error_code": "", "balance": balance, "sampled_at": sampledAt, "finished_at": finishedAt})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return errors.New("command_state_changed")
		}
		return nil
	})
	if err != nil {
		return err
	}
	journal.Status, journal.ErrorCode, journal.Balance, journal.SampledAt, journal.FinishedAt = "succeeded", "", &balance, &sampledAt, &finishedAt
	return nil
}
