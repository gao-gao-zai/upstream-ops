package storage

import "time"

const (
	EventGroupFault     NotificationEvent = "downstream_group_fault"
	EventGroupRecovered NotificationEvent = "downstream_group_recovered"
)

// GroupIncident keeps one durable state per downstream and exact group. Key is
// a digest so MySQL's case-insensitive collation cannot merge distinct groups.
type GroupIncident struct {
	Key          string `gorm:"primaryKey;size:64"`
	DownstreamID uint
	GroupName    string `gorm:"size:256"`
	Version      uint64
	OpenedAt     *time.Time
	ClosedAt     *time.Time
	Deadline     *time.Time
	AppliedAt    *time.Time
	PlanID       uint
	Alerted      bool
	ProbeOnly    bool
}

// GroupDelivery is a transactional outbox. Only unacknowledged destinations
// remain here. Never copy provider configuration or an upstream error into it.
type GroupDelivery struct {
	ID        uint   `gorm:"primaryKey"`
	Incident  string `gorm:"size:64;index"`
	ChannelID uint
	GroupName string            `gorm:"size:256"`
	Event     NotificationEvent `gorm:"size:64"`
	Subject   string            `gorm:"size:512"`
	Body      string            `gorm:"type:text"`
	DueAt     time.Time         `gorm:"index"`
	Attempts  int
}

// NativeGroupDelivery stores only the current transition per incident. Older
// workers must never mistake a native destination for a deleted Ops channel.
// Version is the incident's sequence fence, independent of the event log.
type NativeGroupDelivery struct {
	Incident     string `gorm:"primaryKey;size:64"`
	Version      uint64
	DownstreamID uint              `gorm:"index"`
	GroupName    string            `gorm:"size:256"`
	Event        NotificationEvent `gorm:"size:64"`
	Reason       string            `gorm:"size:48"`
	ProbeOnly    bool
	OccurredAt   time.Time
	DueAt        time.Time `gorm:"index"`
	Attempts     int
}

// GroupAlertRows uses started_at order to retain the newest evidence on very
// busy instances. Never load API errors, model names, tokens or request bodies.
func (r *Health) GroupAlertRows(start, end time.Time, limit int) ([]HealthObservation, error) {
	var rows []HealthObservation
	err := r.scopedObservations(r.verdictsInWindow(start, end)).
		Select("target_id, source, request_id, downstream_group, success, status_code, error_class, failure_origin, started_at, first_token_ms, match_confidence, collected_at, probe_plan_id").
		Where("source = ? OR (source = ? AND match_confidence = ?)", "downstream", "upstream", finalProbeAttempt).
		Order("started_at DESC, id DESC").Limit(limit).Find(&rows).Error
	return rows, err
}
