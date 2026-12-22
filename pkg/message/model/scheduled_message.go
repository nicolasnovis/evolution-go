package message_model

import "time"

// Status of a scheduled_messages row.
const (
	ScheduledPending   = "pending"   // envelope parked, waiting for WhatsApp to post it (own) or release the key (received)
	ScheduledReady     = "ready"     // revealed: key and time are known, delivery to the webhook in progress
	ScheduledDone      = "done"      // delivered; content and key erased, the row only guards against a repeated notice
	ScheduledCancelled = "cancelled" // unscheduled before its time; content and key erased
	ScheduledFailed    = "failed"    // WhatsApp said it could not post it (own only); a later SUCCESS still reveals it
	ScheduledNotice    = "notice"    // the post/reveal notice came BEFORE the envelope (MessageID is empty)
)

// ScheduledMessage parks a message scheduled natively on WhatsApp until its time.
//
// WHY: WhatsApp delivers a scheduled message in two steps. When it is SCHEDULED, every device gets a
// sealed envelope (conditionalRevealMessage, AES-256-GCM). At the scheduled time the server sends a mex
// notice: "post" to whoever scheduled it (whose envelope already came with the key) and "reveal", with
// the key, to whoever receives it. That can be up to 14 days later, so it has to survive a restart: the
// envelope is delivered only once, and without it the key opens nothing.
type ScheduledMessage struct {
	ID         uint64 `gorm:"primaryKey;autoIncrement"`
	InstanceID string `gorm:"column:instance_id;not null;uniqueIndex:idx_sched_unique,priority:1;index:idx_sched_status,priority:1;index:idx_sched_message,priority:1"`
	// RevealKeyID ("rkid") ties the envelope to the notice. It is a UUID chosen by the sender.
	RevealKeyID string `gorm:"column:reveal_key_id;not null;uniqueIndex:idx_sched_unique,priority:2"`
	// MessageID is the WhatsApp message id, kept on delivery. Empty on a "notice" row.
	MessageID   string     `gorm:"column:message_id;not null;default:'';uniqueIndex:idx_sched_unique,priority:3;index:idx_sched_message,priority:2"`
	FromMe      bool       `gorm:"column:from_me;not null;default:false"`
	Status      string     `gorm:"column:status;not null;index:idx_sched_status,priority:2"`
	ScheduledAt *time.Time `gorm:"column:scheduled_at"` // nil = not told (received messages only learn it from the notice)
	RevealKey   []byte     `gorm:"column:reveal_key"`
	EncIV       []byte     `gorm:"column:enc_iv"`
	EncPayload  []byte     `gorm:"column:enc_payload"`
	// MessageSecret of the envelope: used when the revealed message does not carry its own.
	MessageSecret []byte    `gorm:"column:message_secret"`
	Info          []byte    `gorm:"column:info"` // types.MessageInfo of the envelope, as JSON
	CreatedAt     time.Time `gorm:"column:created_at;index:idx_sched_created"`
	UpdatedAt     time.Time `gorm:"column:updated_at"`
}

func (ScheduledMessage) TableName() string { return "scheduled_messages" }
