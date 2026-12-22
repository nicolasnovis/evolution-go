package message_repository

import (
	"time"

	message_model "github.com/evolution-foundation/evolution-go/pkg/message/model"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// ScheduledMessageRepository stores the messages scheduled natively on WhatsApp until their time.
//
// Every status change is a single conditional UPDATE, and the caller learns from the returned bool whether
// it was the one that made it. That is what keeps a repeated notice, a receipt and a restart from
// delivering the same message twice, or a cancelled message from being delivered.
type ScheduledMessageRepository interface {
	// Store inserts the row. false = it was already there (same instance, reveal key id and message id).
	Store(row *message_model.ScheduledMessage) (bool, error)
	FindByRevealKeyID(instanceID, revealKeyID string) ([]message_model.ScheduledMessage, error)
	FindByMessageID(instanceID, messageID string) ([]message_model.ScheduledMessage, error)
	ListByStatus(instanceID, status string) ([]message_model.ScheduledMessage, error)
	// Claim moves pending/failed to ready, recording the key and the time. true = the caller delivers it.
	Claim(id uint64, revealKey []byte, at time.Time) (bool, error)
	// MarkDone closes a delivered row and erases its content.
	MarkDone(id uint64) error
	// Cancel closes a row that was not revealed yet and erases its content. false = too late.
	Cancel(id uint64) (bool, error)
	MarkFailed(id uint64) error
	DeleteOlderThan(before time.Time) (int64, error)
}

type scheduledMessageRepository struct {
	db *gorm.DB
}

func NewScheduledMessageRepository(db *gorm.DB) ScheduledMessageRepository {
	return &scheduledMessageRepository{db: db}
}

func (r *scheduledMessageRepository) Store(row *message_model.ScheduledMessage) (bool, error) {
	res := r.db.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "instance_id"}, {Name: "reveal_key_id"}, {Name: "message_id"}},
		DoNothing: true,
	}).Create(row)
	return res.RowsAffected == 1, res.Error
}

func (r *scheduledMessageRepository) FindByRevealKeyID(instanceID, revealKeyID string) ([]message_model.ScheduledMessage, error) {
	var rows []message_model.ScheduledMessage
	err := r.db.Where("instance_id = ? AND reveal_key_id = ?", instanceID, revealKeyID).Order("id").Find(&rows).Error
	return rows, err
}

func (r *scheduledMessageRepository) FindByMessageID(instanceID, messageID string) ([]message_model.ScheduledMessage, error) {
	if messageID == "" { // would match the notice rows
		return nil, nil
	}
	var rows []message_model.ScheduledMessage
	err := r.db.Where("instance_id = ? AND message_id = ?", instanceID, messageID).Order("id").Find(&rows).Error
	return rows, err
}

func (r *scheduledMessageRepository) ListByStatus(instanceID, status string) ([]message_model.ScheduledMessage, error) {
	var rows []message_model.ScheduledMessage
	err := r.db.Where("instance_id = ? AND status = ?", instanceID, status).Order("scheduled_at, id").Find(&rows).Error
	return rows, err
}

func (r *scheduledMessageRepository) Claim(id uint64, revealKey []byte, at time.Time) (bool, error) {
	return r.move(id, []string{message_model.ScheduledPending, message_model.ScheduledFailed}, map[string]interface{}{
		"status":       message_model.ScheduledReady,
		"reveal_key":   revealKey,
		"scheduled_at": at,
	})
}

func (r *scheduledMessageRepository) MarkDone(id uint64) error {
	_, err := r.move(id, []string{message_model.ScheduledReady}, erased(message_model.ScheduledDone))
	return err
}

func (r *scheduledMessageRepository) Cancel(id uint64) (bool, error) {
	return r.move(id, []string{message_model.ScheduledPending, message_model.ScheduledFailed}, erased(message_model.ScheduledCancelled))
}

func (r *scheduledMessageRepository) MarkFailed(id uint64) error {
	_, err := r.move(id, []string{message_model.ScheduledPending}, map[string]interface{}{"status": message_model.ScheduledFailed})
	return err
}

func (r *scheduledMessageRepository) DeleteOlderThan(before time.Time) (int64, error) {
	res := r.db.Where("created_at < ?", before).Delete(&message_model.ScheduledMessage{})
	return res.RowsAffected, res.Error
}

// move applies upd only while the row is in one of the `from` statuses.
func (r *scheduledMessageRepository) move(id uint64, from []string, upd map[string]interface{}) (bool, error) {
	res := r.db.Model(&message_model.ScheduledMessage{}).Where("id = ? AND status IN ?", id, from).Updates(upd)
	return res.RowsAffected == 1, res.Error
}

// erased is the update that closes a row without keeping what the message said.
func erased(status string) map[string]interface{} {
	return map[string]interface{}{
		"status": status, "reveal_key": nil, "enc_iv": nil, "enc_payload": nil, "message_secret": nil, "info": nil,
	}
}
