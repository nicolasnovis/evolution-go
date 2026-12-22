package whatsmeow_service

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/gcmutil"
	"google.golang.org/protobuf/proto"

	message_model "github.com/evolution-foundation/evolution-go/pkg/message/model"
	message_repository "github.com/evolution-foundation/evolution-go/pkg/message/repository"
)

// N1 PATCH — messages SCHEDULED natively on WhatsApp ("send later").
//
// What WhatsApp does (checked against WhatsApp Web's own modules, December 2026):
//
//  1. When the message is scheduled, every device of both sides gets it sealed: conditionalRevealMessage,
//     with an encrypted payload and the id of the key that opens it (rkid). The copy sent to the devices of
//     whoever scheduled it also carries the key and the time, in <meta type="scheduled_message">.
//  2. At the scheduled time the server sends a mex notice. Whoever scheduled it gets "post" with a status:
//     only SUCCESS means it went out. Whoever receives it gets "reveal", with the key.
//  3. Unscheduling is a protocolMessage MESSAGE_UNSCHEDULE pointing at the message id.
//
// Before this patch the envelope went to the CRM as a message without content (an empty bubble at the wrong
// time) and nothing arrived at the right time.
//
// Now the envelope never leaves the engine. It is parked in the scheduled_messages table and, once revealed,
// goes through the SAME path as any other message (myEventHandler), with its original id and the scheduled
// time as its timestamp. For the CRM a scheduled message is just a message that arrived at that time.
//
// Never log the key or the content.

const (
	// WhatsApp Web keeps these keys for 30 days (a message can be scheduled up to 14 days ahead).
	scheduledRetention = 30 * 24 * time.Hour
	// The webhook is put in the outbox by a goroutine started at the end of myEventHandler. The row stays
	// "ready" for a moment longer, so a crash in between delivers it again on the next start (the CRM
	// ignores a repeated id) instead of losing it.
	scheduledDoneDelay = 10 * time.Second

	scheduledPostSuccess = "SUCCESS"
)

// scheduledTracker is the state shared by every client of the service (clients are replaced on reconnect).
type scheduledTracker struct {
	repo      message_repository.ScheduledMessageRepository
	doneDelay time.Duration

	mu sync.Mutex
	// ownDue: messages scheduled by the account and still parked, instance -> message id -> time. Receipts
	// come by the thousands, so they are matched here and never in the database.
	ownDue map[string]map[types.MessageID]time.Time
	// inFlight: rows being delivered by this process, so that a reconnect does not deliver them again.
	inFlight  map[uint64]bool
	lastPrune time.Time
}

func newScheduledTracker(repo message_repository.ScheduledMessageRepository) *scheduledTracker {
	return &scheduledTracker{
		repo:      repo,
		doneDelay: scheduledDoneDelay,
		ownDue:    make(map[string]map[types.MessageID]time.Time),
		inFlight:  make(map[uint64]bool),
	}
}

func (s *scheduledTracker) watch(instanceID string, id types.MessageID, due time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ownDue[instanceID] == nil {
		s.ownDue[instanceID] = make(map[types.MessageID]time.Time)
	}
	s.ownDue[instanceID][id] = due
}

func (s *scheduledTracker) unwatch(instanceID string, id types.MessageID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.ownDue[instanceID], id)
}

func (s *scheduledTracker) dueAt(instanceID string, id types.MessageID) (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	due, ok := s.ownDue[instanceID][id]
	return due, ok
}

// begin reserves the row for this delivery; false = it is already being delivered.
func (s *scheduledTracker) begin(id uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inFlight[id] {
		return false
	}
	s.inFlight[id] = true
	return true
}

func (s *scheduledTracker) end(id uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.inFlight, id)
}

// pruneDue says whether it is time to clean old rows (at most once a day).
func (s *scheduledTracker) pruneDue(now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if now.Sub(s.lastPrune) < 24*time.Hour {
		return false
	}
	s.lastPrune = now
	return true
}

func (mycli *MyClient) scheduledLogInfo(format string, args ...interface{}) {
	mycli.loggerWrapper.GetLogger(mycli.userID).LogInfo("[%s] [scheduled] "+format, append([]interface{}{mycli.userID}, args...)...)
}

func (mycli *MyClient) scheduledLogWarn(format string, args ...interface{}) {
	mycli.loggerWrapper.GetLogger(mycli.userID).LogWarn("[%s] [scheduled] "+format, append([]interface{}{mycli.userID}, args...)...)
}

func (mycli *MyClient) scheduledLogError(format string, args ...interface{}) {
	mycli.loggerWrapper.GetLogger(mycli.userID).LogError("[%s] [scheduled] "+format, append([]interface{}{mycli.userID}, args...)...)
}

// interceptScheduled runs before anything else is done with a message. true = handled here, the CRM must not
// hear about it (envelope parked, or a cancellation of something the CRM never saw).
//
// It has to come before the LID/number swap (the parked Info must be the original one) and before the
// automatic "mark as read" (nobody can read a sealed message).
func (mycli *MyClient) interceptScheduled(evt *events.Message) bool {
	if evt == nil || evt.Message == nil {
		return false
	}
	if envelope := evt.Message.GetConditionalRevealMessage(); envelope != nil {
		mycli.parkScheduled(evt, envelope)
		return true
	}
	if pm := evt.Message.GetProtocolMessage(); pm != nil && pm.GetType() == waE2E.ProtocolMessage_MESSAGE_UNSCHEDULE {
		return mycli.cancelScheduled(evt, pm)
	}
	if meta := evt.Info.MsgMetaInfo.ScheduledMessage; meta != nil {
		// The phone's own copy (resent by it) comes OPEN, with the schedule attached.
		if meta.ScheduledTimestamp.After(time.Now()) {
			mycli.parkOpenScheduled(evt, meta)
			return true
		}
		evt.Info.Timestamp = meta.ScheduledTimestamp
		evt.Info.MsgMetaInfo.ScheduledMessage = nil // carries the key: never leaves the engine
		if evt.SourceWebMsg != nil {
			evt.SourceWebMsg.ScheduledMessageMetadata = nil
		}
	}
	return false
}

// parkOpenScheduled parks a scheduled message that came readable. It is sealed again with its own key, so
// there is a single way to open a parked message.
func (mycli *MyClient) parkOpenScheduled(evt *events.Message, meta *types.ScheduledMessageMeta) {
	envelope, err := sealScheduled(evt.Message, meta)
	if err != nil {
		mycli.scheduledLogError("could not park message %s: %v", evt.Info.ID, err)
		return
	}
	mycli.parkScheduled(evt, envelope)
}

func sealScheduled(msg *waE2E.Message, meta *types.ScheduledMessageMeta) (*waE2E.ConditionalRevealMessage, error) {
	plaintext, err := proto.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal message: %w", err)
	}
	iv := make([]byte, 12)
	if _, err = rand.Read(iv); err != nil {
		return nil, fmt.Errorf("failed to generate IV: %w", err)
	}
	payload, err := gcmutil.Encrypt(meta.RevealKey, iv, plaintext, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to encrypt message: %w", err)
	}
	return &waE2E.ConditionalRevealMessage{
		EncPayload:                   payload,
		EncIV:                        iv,
		ConditionalRevealMessageType: waE2E.ConditionalRevealMessage_SCHEDULED_MESSAGE.Enum(),
		RevealKeyID:                  proto.String(meta.RevealKeyID),
	}, nil
}

// parkScheduled stores the envelope until its notice.
func (mycli *MyClient) parkScheduled(evt *events.Message, envelope *waE2E.ConditionalRevealMessage) {
	if mycli.scheduled == nil {
		return
	}
	rkid := envelope.GetRevealKeyID()
	if rkid == "" || evt.Info.ID == "" || len(envelope.GetEncPayload()) == 0 || len(envelope.GetEncIV()) == 0 {
		mycli.scheduledLogWarn("incomplete envelope %s ignored", evt.Info.ID)
		return
	}

	row := message_model.ScheduledMessage{
		InstanceID:    mycli.userID,
		RevealKeyID:   rkid,
		MessageID:     evt.Info.ID,
		FromMe:        evt.Info.IsFromMe,
		Status:        message_model.ScheduledPending,
		EncIV:         envelope.GetEncIV(),
		EncPayload:    envelope.GetEncPayload(),
		MessageSecret: evt.Message.GetMessageContextInfo().GetMessageSecret(),
	}
	if len(row.MessageSecret) == 0 {
		row.MessageSecret = evt.RawMessage.GetMessageContextInfo().GetMessageSecret()
	}
	if meta := evt.Info.MsgMetaInfo.ScheduledMessage; meta != nil && meta.RevealKeyID == rkid {
		row.RevealKey = meta.RevealKey
		due := meta.ScheduledTimestamp
		row.ScheduledAt = &due
	}
	if row.FromMe && len(row.RevealKey) == 0 {
		mycli.scheduledLogWarn("envelope %s was scheduled by this account but came without its key", row.MessageID)
	}

	info := evt.Info
	info.MsgMetaInfo.ScheduledMessage = nil // the key has its own column
	info.VerifiedName = nil                 // raw protobuf, not used by the CRM
	encodedInfo, err := json.Marshal(info)
	if err != nil {
		mycli.scheduledLogError("failed to encode info of %s: %v", row.MessageID, err)
		return
	}
	row.Info = encodedInfo

	created, err := mycli.storeScheduled(&row)
	if err != nil {
		mycli.scheduledLogError("ENVELOPE LOST, failed to store %s: %v", row.MessageID, err)
		return
	}
	if !created {
		mycli.scheduledLogInfo("envelope %s was already parked", row.MessageID)
		return
	}
	mycli.scheduledLogInfo("envelope %s parked (from me: %v, time known: %v)", row.MessageID, row.FromMe, row.ScheduledAt != nil)
	if row.FromMe && row.ScheduledAt != nil {
		mycli.scheduled.watch(mycli.userID, row.MessageID, *row.ScheduledAt)
	}
	if mycli.scheduled.pruneDue(time.Now()) {
		go mycli.pruneScheduled()
	}

	// The notice may have come first. Both sides write and THEN look for the other, so whichever comes
	// last always finds its pair.
	rows, err := mycli.scheduled.repo.FindByRevealKeyID(mycli.userID, rkid)
	if err != nil {
		mycli.scheduledLogError("failed to look for an early notice of %s: %v", row.MessageID, err)
		return
	}
	for _, notice := range rows {
		if notice.Status == message_model.ScheduledNotice {
			mycli.revealScheduled(row, notice.RevealKey, timeOrZero(notice.ScheduledAt))
			return
		}
	}
}

// storeScheduled retries: WhatsApp delivers the envelope only once.
func (mycli *MyClient) storeScheduled(row *message_model.ScheduledMessage) (created bool, err error) {
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(attempt) * 250 * time.Millisecond)
		}
		row.ID = 0
		if created, err = mycli.scheduled.repo.Store(row); err == nil {
			return created, nil
		}
	}
	return false, err
}

// handleScheduledPost: the server posted (or failed to post) a message scheduled by this account.
func (mycli *MyClient) handleScheduledPost(evt *events.ScheduledMessagePost) {
	if mycli.scheduled == nil {
		return
	}
	if !strings.EqualFold(evt.Status, scheduledPostSuccess) {
		mycli.scheduledLogWarn("WhatsApp did not post a scheduled message, status %q", evt.Status)
		rows, err := mycli.scheduled.repo.FindByRevealKeyID(mycli.userID, evt.RevealKeyID)
		if err != nil {
			mycli.scheduledLogError("failed to look for a scheduled message: %v", err)
			return
		}
		for _, row := range rows {
			if row.FromMe {
				if err = mycli.scheduled.repo.MarkFailed(row.ID); err != nil {
					mycli.scheduledLogError("failed to mark %s as not posted: %v", row.MessageID, err)
				}
			}
		}
		return
	}
	mycli.applyScheduledNotice(evt.RevealKeyID, nil, time.Time{})
}

// handleScheduledReveal: the server released the key of a message scheduled by someone else.
func (mycli *MyClient) handleScheduledReveal(evt *events.ScheduledMessageReveal) {
	if mycli.scheduled == nil {
		return
	}
	mycli.applyScheduledNotice(evt.RevealKeyID, evt.RevealKey, evt.ScheduledTimestamp.Time)
}

// applyScheduledNotice reveals what is parked under rkid. key and at are empty in a "post" (the envelope of
// whoever scheduled it already has both).
func (mycli *MyClient) applyScheduledNotice(rkid string, key []byte, at time.Time) {
	find := func() ([]message_model.ScheduledMessage, bool) {
		rows, err := mycli.scheduled.repo.FindByRevealKeyID(mycli.userID, rkid)
		if err != nil {
			mycli.scheduledLogError("failed to look for a scheduled message: %v", err)
		}
		parked := rows[:0]
		for _, row := range rows {
			if row.Status != message_model.ScheduledNotice {
				parked = append(parked, row)
			}
		}
		return parked, len(parked) > 0
	}

	rows, found := find()
	if !found {
		// Envelope not here yet: keep the notice (see the end of parkScheduled) and look again.
		notice := message_model.ScheduledMessage{
			InstanceID:  mycli.userID,
			RevealKeyID: rkid,
			Status:      message_model.ScheduledNotice,
			RevealKey:   key,
		}
		if !at.IsZero() {
			notice.ScheduledAt = &at
		}
		if _, err := mycli.storeScheduled(&notice); err != nil {
			mycli.scheduledLogError("NOTICE LOST, failed to store it: %v", err)
			return
		}
		if rows, found = find(); !found {
			mycli.scheduledLogInfo("notice kept, its envelope has not arrived")
			return
		}
	}
	for _, row := range rows {
		mycli.revealScheduled(row, key, at)
	}
}

// confirmScheduledByReceipt covers a "post" notice that never came: if someone else already got or read the
// message after its time, it was posted. Before the time a receipt only says the envelope was delivered.
func (mycli *MyClient) confirmScheduledByReceipt(evt *events.Receipt) {
	if mycli.scheduled == nil || evt.IsFromMe {
		return
	}
	switch evt.Type {
	case types.ReceiptTypeDelivered, types.ReceiptTypeRead, types.ReceiptTypePlayed:
	default:
		return
	}
	for _, id := range evt.MessageIDs {
		due, ok := mycli.scheduled.dueAt(mycli.userID, id)
		if !ok || evt.Timestamp.Before(due) {
			continue
		}
		rows, err := mycli.scheduled.repo.FindByMessageID(mycli.userID, id)
		if err != nil {
			mycli.scheduledLogError("failed to look for %s: %v", id, err)
			continue
		}
		for _, row := range rows {
			if row.FromMe && row.Status == message_model.ScheduledPending {
				mycli.scheduledLogInfo("message %s confirmed by a receipt, without the post notice", id)
				mycli.revealScheduled(row, nil, time.Time{})
			}
		}
	}
}

// revealScheduled opens a parked message and delivers it. Safe to call again: only one caller wins Claim.
func (mycli *MyClient) revealScheduled(row message_model.ScheduledMessage, key []byte, at time.Time) {
	if row.Status != message_model.ScheduledPending && row.Status != message_model.ScheduledFailed {
		mycli.scheduledLogInfo("repeated notice for %s ignored (%s)", row.MessageID, row.Status)
		return
	}
	inner, usedKey, err := openScheduled(&row, key)
	if err != nil {
		mycli.scheduledLogError("could not open message %s: %v", row.MessageID, err)
		return
	}
	if at.IsZero() {
		if at = timeOrZero(row.ScheduledAt); at.IsZero() {
			at = time.Now()
		}
	}
	if now := time.Now(); at.After(now) { // posted early: never date a message in the future
		at = now
	}
	claimed, err := mycli.scheduled.repo.Claim(row.ID, usedKey, at)
	if err != nil {
		mycli.scheduledLogError("failed to claim %s: %v", row.MessageID, err)
		return
	}
	if !claimed {
		mycli.scheduledLogInfo("message %s was already revealed or cancelled", row.MessageID)
		return
	}
	mycli.scheduled.unwatch(mycli.userID, row.MessageID)
	mycli.deliverScheduled(row, inner, at)
}

// openScheduled tries the key it was given and the one stored with the envelope. GCM authenticates the
// payload, so a wrong key (a notice about another message) never yields a message.
func openScheduled(row *message_model.ScheduledMessage, key []byte) (*waE2E.Message, []byte, error) {
	envelope := &waE2E.ConditionalRevealMessage{EncPayload: row.EncPayload, EncIV: row.EncIV}
	err := errors.New("no reveal key")
	for _, candidate := range [][]byte{row.RevealKey, key} {
		if len(candidate) == 0 {
			continue
		}
		var inner *waE2E.Message
		if inner, err = whatsmeow.DecryptConditionalRevealMessage(envelope, candidate); err == nil {
			return inner, candidate, nil
		}
	}
	return nil, nil, err
}

// deliverScheduled hands the revealed message to the regular path, as if it had just arrived.
func (mycli *MyClient) deliverScheduled(row message_model.ScheduledMessage, inner *waE2E.Message, at time.Time) {
	if !mycli.scheduled.begin(row.ID) {
		return
	}
	defer func() {
		// Also runs on a reconnect goroutine, where nobody else would recover.
		if r := recover(); r != nil {
			mycli.scheduled.end(row.ID)
			mycli.scheduledLogError("panic delivering %s: %v\n%s", row.MessageID, r, debug.Stack())
		}
	}()

	var info types.MessageInfo
	if err := json.Unmarshal(row.Info, &info); err != nil {
		mycli.scheduled.end(row.ID)
		mycli.scheduledLogError("failed to decode info of %s: %v", row.MessageID, err)
		return
	}
	info.Timestamp = at

	if len(row.MessageSecret) > 0 && len(inner.GetMessageContextInfo().GetMessageSecret()) == 0 {
		if inner.MessageContextInfo == nil {
			inner.MessageContextInfo = &waE2E.MessageContextInfo{}
		}
		inner.MessageContextInfo.MessageSecret = row.MessageSecret
	}
	// Needed later to open edits and poll votes. whatsmeow only saw the secret of the envelope.
	if mycli.WAClient != nil && mycli.WAClient.Store != nil && mycli.WAClient.Store.MsgSecrets != nil {
		mycli.WAClient.DangerousInternals().StoreMessageSecret(context.Background(), &info, inner)
	}

	mycli.scheduledLogInfo("message %s revealed, delivering", row.MessageID)
	evt := &events.Message{Info: info, RawMessage: inner}
	mycli.myEventHandler(evt.UnwrapRaw())

	time.AfterFunc(mycli.scheduled.doneDelay, func() {
		if err := mycli.scheduled.repo.MarkDone(row.ID); err != nil {
			mycli.scheduledLogError("failed to close %s: %v", row.MessageID, err)
		}
		mycli.scheduled.end(row.ID)
	})
}

// cancelScheduled handles MESSAGE_UNSCHEDULE. true = the message was still parked, so the CRM never saw it
// and does not need to know. Otherwise it is already in the conversation and becomes a regular "delete for
// everyone", which is what WhatsApp Web does.
func (mycli *MyClient) cancelScheduled(evt *events.Message, pm *waE2E.ProtocolMessage) bool {
	id := pm.GetKey().GetID()
	if mycli.scheduled == nil || id == "" {
		return true
	}
	rows, err := mycli.scheduled.repo.FindByMessageID(mycli.userID, id)
	if err != nil {
		mycli.scheduledLogError("failed to look for cancelled %s: %v", id, err)
	}
	dropped := false
	for _, row := range rows {
		if !mycli.sameScheduledAuthor(&row, &evt.Info) {
			mycli.scheduledLogWarn("cancellation of %s did not come from its author, ignored", id)
			return true
		}
		cancelled, err := mycli.scheduled.repo.Cancel(row.ID)
		if err != nil {
			mycli.scheduledLogError("failed to cancel %s: %v", id, err)
			continue
		}
		dropped = dropped || cancelled || row.Status == message_model.ScheduledCancelled
	}
	if dropped {
		mycli.scheduled.unwatch(mycli.userID, id)
		mycli.scheduledLogInfo("message %s cancelled before its time", id)
		return true
	}
	evt.Message = &waE2E.Message{
		ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_REVOKE.Enum(), Key: pm.GetKey()},
	}
	return false
}

// sameScheduledAuthor compares authors by any of their identities (LID or number).
func (mycli *MyClient) sameScheduledAuthor(row *message_model.ScheduledMessage, by *types.MessageInfo) bool {
	if row.FromMe != by.IsFromMe {
		return false
	}
	if row.FromMe || len(row.Info) == 0 { // erased row: nothing left to protect
		return true
	}
	var parked types.MessageInfo
	if err := json.Unmarshal(row.Info, &parked); err != nil {
		return false
	}
	known := mycli.scheduledIdentities(&parked)
	for jid := range mycli.scheduledIdentities(by) {
		if known[jid] {
			return true
		}
	}
	return false
}

func (mycli *MyClient) scheduledIdentities(info *types.MessageInfo) map[string]bool {
	ids := make(map[string]bool, 3)
	for _, jid := range []types.JID{info.Sender, info.SenderAlt} {
		if jid.IsEmpty() {
			continue
		}
		ids[jid.ToNonAD().String()] = true
		if jid.Server == types.HiddenUserServer {
			if pn, ok := mycli.lookupPNForLID(jid.ToNonAD().String()); ok {
				ids[pn] = true
			}
		}
	}
	return ids
}

// resumeScheduled runs when the instance connects: it rebuilds the receipt index and delivers what was
// revealed but not finished when the previous process stopped.
func (mycli *MyClient) resumeScheduled() {
	if mycli.scheduled == nil {
		return
	}
	pending, err := mycli.scheduled.repo.ListByStatus(mycli.userID, message_model.ScheduledPending)
	if err != nil {
		mycli.scheduledLogError("failed to list parked messages: %v", err)
	}
	for _, row := range pending {
		if row.FromMe && row.ScheduledAt != nil {
			mycli.scheduled.watch(mycli.userID, row.MessageID, *row.ScheduledAt)
		}
	}
	ready, err := mycli.scheduled.repo.ListByStatus(mycli.userID, message_model.ScheduledReady)
	if err != nil {
		mycli.scheduledLogError("failed to list unfinished messages: %v", err)
		return
	}
	for _, row := range ready {
		inner, _, err := openScheduled(&row, nil)
		if err != nil {
			mycli.scheduledLogError("could not open message %s: %v", row.MessageID, err)
			continue
		}
		mycli.deliverScheduled(row, inner, timeOrZero(row.ScheduledAt))
	}
}

func (mycli *MyClient) pruneScheduled() {
	if n, err := mycli.scheduled.repo.DeleteOlderThan(time.Now().Add(-scheduledRetention)); err != nil {
		mycli.scheduledLogWarn("failed to clean old rows: %v", err)
	} else if n > 0 {
		mycli.scheduledLogInfo("%d old rows cleaned", n)
	}
}

// parkScheduledInHistory takes the scheduled messages out of a history chunk. In the history, the ones
// scheduled by the account come OPEN (they would show up in the CRM before their time) and the ones received
// come sealed (empty bubble).
//
// The original is never changed: whatsmeow is still reading it in the background. Returns the same pointer
// when there is nothing scheduled, which is nearly always.
func (mycli *MyClient) parkScheduledInHistory(full *waHistorySync.HistorySync) *waHistorySync.HistorySync {
	if full == nil || mycli.scheduled == nil || !historyHasScheduled(full) {
		return full
	}
	clean := proto.Clone(full).(*waHistorySync.HistorySync)
	conversations := clean.Conversations[:0]
	for _, conv := range clean.Conversations {
		before := len(conv.Messages)
		kept := conv.Messages[:0]
		for _, msg := range conv.Messages {
			if mycli.keepHistoryMessage(conv.GetID(), msg) {
				kept = append(kept, msg)
			}
		}
		conv.Messages = kept
		// A conversation with no messages tells the CRM "there is nothing older here", which is not true.
		if len(kept) > 0 || before == 0 {
			conversations = append(conversations, conv)
		}
	}
	clean.Conversations = conversations
	return clean
}

func historyHasScheduled(full *waHistorySync.HistorySync) bool {
	for _, conv := range full.GetConversations() {
		for _, msg := range conv.GetMessages() {
			web := msg.GetMessage()
			if web.GetScheduledMessageMetadata() != nil || historyEnvelope(web.GetMessage()) != nil {
				return true
			}
		}
	}
	return false
}

func historyEnvelope(msg *waE2E.Message) *waE2E.ConditionalRevealMessage {
	if envelope := msg.GetConditionalRevealMessage(); envelope != nil {
		return envelope
	}
	return msg.GetDeviceSentMessage().GetMessage().GetConditionalRevealMessage()
}

// keepHistoryMessage returns false when the message was parked and must leave the chunk. A message whose
// time has already come stays, open and with the scheduled time.
func (mycli *MyClient) keepHistoryMessage(chat string, msg *waHistorySync.HistorySyncMsg) bool {
	web := msg.GetMessage()
	envelope := historyEnvelope(web.GetMessage())
	if envelope == nil && web.GetScheduledMessageMetadata() == nil {
		return true
	}
	chatJID, err := types.ParseJID(chat)
	if err != nil {
		return envelope == nil
	}
	evt, err := mycli.WAClient.ParseWebMessage(chatJID, web)
	future := time.Unix(int64(web.GetScheduledMessageMetadata().GetScheduledTime()), 0).After(time.Now())
	web.ScheduledMessageMetadata = nil // carries the key: never leaves the engine
	if err != nil {
		mycli.scheduledLogWarn("could not read a scheduled message from the history: %v", err)
		return envelope == nil && !future
	}
	meta := evt.Info.MsgMetaInfo.ScheduledMessage

	due := meta != nil && !meta.ScheduledTimestamp.After(time.Now())
	switch {
	case envelope != nil && due:
		inner, err := whatsmeow.DecryptConditionalRevealMessage(envelope, meta.RevealKey)
		if err != nil {
			mycli.scheduledLogError("could not open %s from the history: %v", evt.Info.ID, err)
			return false
		}
		web.Message = inner
	case envelope != nil:
		mycli.parkScheduled(evt, envelope)
		return false
	case meta != nil && !due:
		mycli.parkOpenScheduled(evt, meta)
		return false
	case future: // incomplete metadata: it cannot be parked, but it must not show up before its time
		mycli.scheduledLogWarn("message %s left out of the history: scheduled, but without its key", evt.Info.ID)
		return false
	}
	if meta != nil {
		web.MessageTimestamp = proto.Uint64(uint64(meta.ScheduledTimestamp.Unix()))
	}
	return true
}

func timeOrZero(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return *t
}
