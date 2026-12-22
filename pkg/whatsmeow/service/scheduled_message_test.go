package whatsmeow_service

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mau.fi/util/jsontime"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"

	message_model "github.com/evolution-foundation/evolution-go/pkg/message/model"
	message_repository "github.com/evolution-foundation/evolution-go/pkg/message/repository"
)

// These scenarios run against an in-memory repository. With SCHEDULED_TEST_DSN set they ALSO run, unchanged,
// against a real Postgres (the table is dropped and recreated: throwaway database only).

type memScheduledRepo struct {
	mu     sync.Mutex
	nextID uint64
	rows   map[uint64]*message_model.ScheduledMessage
}

func (r *memScheduledRepo) Store(row *message_model.ScheduledMessage) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, o := range r.rows {
		if o.InstanceID == row.InstanceID && o.RevealKeyID == row.RevealKeyID && o.MessageID == row.MessageID {
			return false, nil
		}
	}
	r.nextID++
	row.ID, row.CreatedAt = r.nextID, time.Now()
	saved := *row
	r.rows[row.ID] = &saved
	return true, nil
}

func (r *memScheduledRepo) find(match func(*message_model.ScheduledMessage) bool) ([]message_model.ScheduledMessage, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []message_model.ScheduledMessage
	for id := uint64(1); id <= r.nextID; id++ {
		if row := r.rows[id]; row != nil && match(row) {
			out = append(out, *row)
		}
	}
	return out, nil
}

func (r *memScheduledRepo) FindByRevealKeyID(instanceID, rkid string) ([]message_model.ScheduledMessage, error) {
	return r.find(func(m *message_model.ScheduledMessage) bool {
		return m.InstanceID == instanceID && m.RevealKeyID == rkid
	})
}

func (r *memScheduledRepo) FindByMessageID(instanceID, id string) ([]message_model.ScheduledMessage, error) {
	return r.find(func(m *message_model.ScheduledMessage) bool {
		return id != "" && m.InstanceID == instanceID && m.MessageID == id
	})
}

func (r *memScheduledRepo) ListByStatus(instanceID, status string) ([]message_model.ScheduledMessage, error) {
	return r.find(func(m *message_model.ScheduledMessage) bool { return m.InstanceID == instanceID && m.Status == status })
}

func (r *memScheduledRepo) move(id uint64, to string, erase bool, from ...string) (*message_model.ScheduledMessage, bool) {
	row := r.rows[id]
	if row == nil || !strings.Contains(strings.Join(from, ","), row.Status) {
		return nil, false
	}
	row.Status = to
	if erase {
		row.RevealKey, row.EncIV, row.EncPayload, row.MessageSecret, row.Info = nil, nil, nil, nil, nil
	}
	return row, true
}

func (r *memScheduledRepo) Claim(id uint64, key []byte, at time.Time) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	row, ok := r.move(id, message_model.ScheduledReady, false, message_model.ScheduledPending, message_model.ScheduledFailed)
	if ok {
		row.RevealKey, row.ScheduledAt = key, &at
	}
	return ok, nil
}

func (r *memScheduledRepo) MarkDone(id uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.move(id, message_model.ScheduledDone, true, message_model.ScheduledReady)
	return nil
}

func (r *memScheduledRepo) Cancel(id uint64) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.move(id, message_model.ScheduledCancelled, true, message_model.ScheduledPending, message_model.ScheduledFailed)
	return ok, nil
}

func (r *memScheduledRepo) MarkFailed(id uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.move(id, message_model.ScheduledFailed, false, message_model.ScheduledPending)
	return nil
}

func (r *memScheduledRepo) DeleteOlderThan(before time.Time) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var n int64
	for id, row := range r.rows {
		if row.CreatedAt.Before(before) {
			delete(r.rows, id)
			n++
		}
	}
	return n, nil
}

// ---- fixture ----

const (
	schedRKID  = "00000000-0000-4000-8000-000000000001"
	schedMsgID = "3EB0SCHEDULED0001"
)

var (
	schedKey     = bytes.Repeat([]byte{0x5a}, 32)
	schedContact = types.NewJID("5500000000001", types.DefaultUserServer)
	schedOwn     = types.NewJID("5500000000000", types.DefaultUserServer)
	schedGroup   = types.NewJID("120363000000000001", types.GroupServer)
)

type schedEnv struct {
	t    *testing.T
	env  *testEnv
	repo message_repository.ScheduledMessageRepository
	cli  *MyClient
}

// restart mimics the process going away: same database, nothing in memory.
func (e *schedEnv) restart() {
	e.cli = e.env.newClient(true)
	e.cli.scheduled = newScheduledTracker(e.repo)
	e.cli.scheduled.doneDelay = 0
}

func eachScheduledRepo(t *testing.T, scenario func(t *testing.T, e *schedEnv)) {
	run := func(name string, repo message_repository.ScheduledMessageRepository) {
		t.Run(name, func(t *testing.T) {
			e := &schedEnv{t: t, env: newTestEnv(t), repo: repo}
			e.restart()
			scenario(t, e)
		})
	}
	run("memory", &memScheduledRepo{rows: map[uint64]*message_model.ScheduledMessage{}})
	if dsn := os.Getenv("SCHEDULED_TEST_DSN"); dsn != "" {
		db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if conn, err := db.DB(); err == nil {
				_ = conn.Close()
			}
		}()
		if err = db.Migrator().DropTable(&message_model.ScheduledMessage{}); err != nil {
			t.Fatal(err)
		}
		for range 2 { // the engine migrates on every start
			if err = db.AutoMigrate(&message_model.ScheduledMessage{}); err != nil {
				t.Fatal(err)
			}
		}
		run("postgres", message_repository.NewScheduledMessageRepository(db))
	}
}

func schedText(text string) *waE2E.Message {
	return &waE2E.Message{Conversation: proto.String(text)}
}

// sealed builds the event of an envelope as whatsmeow delivers it.
func (e *schedEnv) sealed(src types.MessageSource, inner *waE2E.Message, at time.Time) *events.Message {
	e.t.Helper()
	meta := &types.ScheduledMessageMeta{ScheduledTimestamp: at, RevealKeyID: schedRKID, RevealKey: schedKey}
	envelope, err := sealScheduled(inner, meta)
	if err != nil {
		e.t.Fatal(err)
	}
	evt := &events.Message{
		Info: types.MessageInfo{MessageSource: src, ID: schedMsgID, PushName: "Contact", Type: "text", Timestamp: time.Now().Add(-time.Hour)},
		RawMessage: &waE2E.Message{
			ConditionalRevealMessage: envelope,
			MessageContextInfo:       &waE2E.MessageContextInfo{MessageSecret: bytes.Repeat([]byte{9}, 32)},
		},
	}
	if src.IsFromMe { // only the devices of whoever scheduled it get the key
		evt.Info.MsgMetaInfo.ScheduledMessage = meta
	}
	return evt.UnwrapRaw()
}

func ownChat() types.MessageSource {
	return types.MessageSource{Chat: schedContact, Sender: schedOwn, IsFromMe: true}
}

func directChat() types.MessageSource {
	return types.MessageSource{Chat: schedContact, Sender: schedContact}
}

func groupChat() types.MessageSource {
	return types.MessageSource{Chat: schedGroup, Sender: schedContact, IsGroup: true}
}

func schedReveal(at time.Time) *events.ScheduledMessageReveal {
	return &events.ScheduledMessageReveal{RevealKeyID: schedRKID, RevealKey: schedKey, ScheduledTimestamp: jsontime.U(at)}
}

func schedPost(status string) *events.ScheduledMessagePost {
	return &events.ScheduledMessagePost{RevealKeyID: schedRKID, Status: status}
}

func schedUnschedule(src types.MessageSource) *events.Message {
	evt := &events.Message{
		Info: types.MessageInfo{MessageSource: src, ID: "3EB0UNSCHEDULE001", Timestamp: time.Now()},
		RawMessage: &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_MESSAGE_UNSCHEDULE.Enum(),
			Key:  &waCommon.MessageKey{ID: proto.String(schedMsgID), FromMe: proto.Bool(src.IsFromMe), RemoteJID: proto.String(src.Chat.String())},
		}},
	}
	return evt.UnwrapRaw()
}

type schedWebhook struct {
	Event string `json:"event"`
	Data  struct {
		Info struct {
			ID        string
			Chat      string
			IsFromMe  bool
			IsGroup   bool
			Timestamp time.Time
		}
		Message map[string]json.RawMessage
	} `json:"data"`
	raw string
}

// delivered waits until n webhooks went out and then a bit more, to catch an extra one.
func (e *schedEnv) delivered(n int) []schedWebhook {
	e.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		if _, got := e.env.svc.counts(); got >= n || time.Now().After(deadline) {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	time.Sleep(40 * time.Millisecond)
	e.env.svc.mu.Lock()
	defer e.env.svc.mu.Unlock()
	if len(e.env.svc.payloads) != n {
		e.t.Fatalf("expected %d webhooks, got %d: %s", n, len(e.env.svc.payloads), bytes.Join(e.env.svc.payloads, []byte("\n")))
	}
	out := make([]schedWebhook, n)
	for i, payload := range e.env.svc.payloads {
		if err := json.Unmarshal(payload, &out[i]); err != nil {
			e.t.Fatal(err)
		}
		out[i].raw = string(payload)
		if strings.Contains(out[i].raw, base64.StdEncoding.EncodeToString(schedKey)) {
			e.t.Fatal("the reveal key left the engine")
		}
		if strings.Contains(strings.ToLower(out[i].raw), "conditionalrevealmessage") {
			e.t.Fatal("the envelope left the engine")
		}
	}
	return out
}

func (e *schedEnv) expectMessage(w schedWebhook, src types.MessageSource, at time.Time) {
	e.t.Helper()
	info := w.Data.Info
	if w.Event != "Message" && w.Event != "SendMessage" {
		e.t.Fatalf("unexpected event %q", w.Event)
	}
	if info.ID != schedMsgID || info.Chat != src.Chat.String() || info.IsFromMe != src.IsFromMe || info.IsGroup != src.IsGroup {
		e.t.Fatalf("wrong info: %+v", info)
	}
	if d := info.Timestamp.Sub(at); d < -time.Second || d > time.Second {
		e.t.Fatalf("wrong time: got %v, want %v", info.Timestamp, at)
	}
}

func (e *schedEnv) status() string {
	e.t.Helper()
	rows, err := e.repo.FindByMessageID(testInstanceID, schedMsgID)
	if err != nil || len(rows) != 1 {
		e.t.Fatalf("rows=%d err=%v", len(rows), err)
	}
	return rows[0].Status
}

func (e *schedEnv) waitStatus(want string) {
	e.t.Helper()
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(2 * time.Millisecond) {
		if e.status() == want {
			return
		}
	}
	e.t.Fatalf("status %q, want %q", e.status(), want)
}

// ---- scenarios ----

func TestScheduledByMe(t *testing.T) {
	eachScheduledRepo(t, func(t *testing.T, e *schedEnv) {
		at := time.Now().Add(-2 * time.Second)
		e.cli.myEventHandler(e.sealed(ownChat(), schedText("see you tomorrow"), at))
		e.delivered(0) // nothing before its time

		e.cli.myEventHandler(schedPost("SUCCESS"))
		got := e.delivered(1)[0]
		e.expectMessage(got, ownChat(), at)
		if string(got.Data.Message["conversation"]) != `"see you tomorrow"` {
			t.Fatalf("wrong content: %s", got.raw)
		}
		e.waitStatus(message_model.ScheduledDone)
		rows, _ := e.repo.FindByMessageID(testInstanceID, schedMsgID)
		if len(rows[0].EncPayload)+len(rows[0].RevealKey)+len(rows[0].Info) != 0 {
			t.Fatal("content must be erased after the delivery")
		}
		e.cli.myEventHandler(schedPost("SUCCESS"))
		e.delivered(1)
	})
}

func TestScheduledReceivedDirectAndGroup(t *testing.T) {
	media := func() *waE2E.Message {
		return &waE2E.Message{ImageMessage: &waE2E.ImageMessage{
			Caption: proto.String("photo of the order"), Mimetype: proto.String("image/jpeg"),
			URL: proto.String("https://mmg.whatsapp.net/x"), DirectPath: proto.String("/x"),
			MediaKey: bytes.Repeat([]byte{3}, 32), FileSHA256: bytes.Repeat([]byte{4}, 32),
		}}
	}
	for name, tc := range map[string]struct {
		src   types.MessageSource
		inner *waE2E.Message
		field string
	}{
		"direct text":  {directChat(), schedText("hi"), "conversation"},
		"group text":   {groupChat(), schedText("hi"), "conversation"},
		"direct media": {directChat(), media(), "imageMessage"},
		"group media":  {groupChat(), media(), "imageMessage"},
	} {
		t.Run(name, func(t *testing.T) {
			eachScheduledRepo(t, func(t *testing.T, e *schedEnv) {
				at := time.Now().Add(-3 * time.Second)
				e.cli.myEventHandler(e.sealed(tc.src, tc.inner, at))
				e.delivered(0)
				e.cli.myEventHandler(schedReveal(at))
				got := e.delivered(1)[0]
				e.expectMessage(got, tc.src, at)
				if got.Data.Message[tc.field] == nil {
					t.Fatalf("no %s in %s", tc.field, got.raw)
				}
				if tc.field == "imageMessage" && !strings.Contains(got.raw, "photo of the order") {
					t.Fatalf("caption lost: %s", got.raw)
				}
				for range 3 { // repeated notice
					e.cli.myEventHandler(schedReveal(at))
				}
				e.delivered(1)
			})
		})
	}
}

func TestScheduledSurvivesRestart(t *testing.T) {
	eachScheduledRepo(t, func(t *testing.T, e *schedEnv) {
		at := time.Now().Add(-time.Second)
		e.cli.myEventHandler(e.sealed(directChat(), schedText("hi"), at))
		e.restart()
		e.cli.myEventHandler(schedReveal(at))
		e.expectMessage(e.delivered(1)[0], directChat(), at)
	})
}

func TestScheduledResumesUnfinishedDelivery(t *testing.T) {
	eachScheduledRepo(t, func(t *testing.T, e *schedEnv) {
		at := time.Now().Add(-time.Second)
		e.cli.myEventHandler(e.sealed(directChat(), schedText("hi"), at))
		rows, _ := e.repo.FindByMessageID(testInstanceID, schedMsgID)
		if ok, err := e.repo.Claim(rows[0].ID, schedKey, at); !ok || err != nil { // died right after claiming
			t.Fatalf("claim: %v %v", ok, err)
		}
		e.restart()
		e.cli.resumeScheduled()
		e.expectMessage(e.delivered(1)[0], directChat(), at)
		e.waitStatus(message_model.ScheduledDone)
		e.cli.resumeScheduled()
		e.delivered(1)
	})
}

func TestScheduledReconnectDuringDeliveryDoesNotRepeat(t *testing.T) {
	eachScheduledRepo(t, func(t *testing.T, e *schedEnv) {
		e.cli.scheduled.doneDelay = time.Second
		at := time.Now().Add(-time.Second)
		e.cli.myEventHandler(e.sealed(directChat(), schedText("hi"), at))
		e.cli.myEventHandler(schedReveal(at))
		e.cli.resumeScheduled()
		e.delivered(1)
		e.waitStatus(message_model.ScheduledDone)
	})
}

func TestScheduledNoticeBeforeEnvelope(t *testing.T) {
	eachScheduledRepo(t, func(t *testing.T, e *schedEnv) {
		at := time.Now().Add(-time.Second)
		e.cli.myEventHandler(schedReveal(at))
		e.delivered(0)
		e.restart()
		e.cli.myEventHandler(e.sealed(groupChat(), schedText("hi"), at))
		e.expectMessage(e.delivered(1)[0], groupChat(), at)
		e.cli.myEventHandler(schedReveal(at))
		e.delivered(1)
	})
}

func TestScheduledNoticeAndEnvelopeTogether(t *testing.T) {
	eachScheduledRepo(t, func(t *testing.T, e *schedEnv) {
		at := time.Now().Add(-time.Second)
		envelope := e.sealed(directChat(), schedText("hi"), at)
		var wg sync.WaitGroup
		wg.Go(func() { e.cli.myEventHandler(envelope) })
		for range 4 {
			wg.Go(func() { e.cli.myEventHandler(schedReveal(at)) })
		}
		wg.Wait()
		e.delivered(1)
	})
}

func TestScheduledCancelled(t *testing.T) {
	for name, src := range map[string]types.MessageSource{"by me": ownChat(), "by the contact": directChat(), "in a group": groupChat()} {
		t.Run(name, func(t *testing.T) {
			eachScheduledRepo(t, func(t *testing.T, e *schedEnv) {
				at := time.Now().Add(-time.Second)
				e.cli.myEventHandler(e.sealed(src, schedText("hi"), at))
				e.restart()
				e.cli.myEventHandler(schedUnschedule(src))
				if got := e.status(); got != message_model.ScheduledCancelled {
					t.Fatalf("status %q", got)
				}
				e.cli.myEventHandler(schedUnschedule(src)) // repeated
				e.cli.myEventHandler(schedReveal(at))
				e.cli.myEventHandler(schedPost("SUCCESS"))
				e.delivered(0)
			})
		})
	}
}

func TestScheduledCancelledByLIDOfTheSameAuthor(t *testing.T) {
	eachScheduledRepo(t, func(t *testing.T, e *schedEnv) {
		lid := types.NewJID("100000000000001", types.HiddenUserServer)
		src := directChat()
		src.SenderAlt = lid
		e.cli.myEventHandler(e.sealed(src, schedText("hi"), time.Now()))
		e.cli.myEventHandler(schedUnschedule(types.MessageSource{Chat: lid, Sender: lid, SenderAlt: schedContact}))
		if got := e.status(); got != message_model.ScheduledCancelled {
			t.Fatalf("status %q", got)
		}
	})
}

func TestScheduledCancellationFromSomeoneElseIsIgnored(t *testing.T) {
	eachScheduledRepo(t, func(t *testing.T, e *schedEnv) {
		at := time.Now().Add(-time.Second)
		e.cli.myEventHandler(e.sealed(groupChat(), schedText("hi"), at))
		other := groupChat()
		other.Sender = types.NewJID("5500000000002", types.DefaultUserServer)
		e.cli.myEventHandler(schedUnschedule(other))
		e.delivered(0)
		e.cli.myEventHandler(schedReveal(at))
		e.delivered(1)
	})
}

func TestScheduledCancelledAfterRevealBecomesRevoke(t *testing.T) {
	eachScheduledRepo(t, func(t *testing.T, e *schedEnv) {
		at := time.Now().Add(-time.Second)
		e.cli.myEventHandler(e.sealed(directChat(), schedText("hi"), at))
		e.cli.myEventHandler(schedReveal(at))
		e.delivered(1)
		e.waitStatus(message_model.ScheduledDone)
		e.cli.myEventHandler(schedUnschedule(directChat()))
		got := e.delivered(2)[1]
		var pm struct {
			Type any
			Key  struct{ ID string }
		}
		if err := json.Unmarshal(got.Data.Message["protocolMessage"], &pm); err != nil || pm.Key.ID != schedMsgID {
			t.Fatalf("revoke without its target: %s (%v)", got.raw, err)
		}
	})
}

func TestScheduledNotPosted(t *testing.T) {
	eachScheduledRepo(t, func(t *testing.T, e *schedEnv) {
		at := time.Now().Add(-time.Second)
		e.cli.myEventHandler(e.sealed(ownChat(), schedText("hi"), at))
		e.cli.myEventHandler(schedPost("FAILED"))
		e.delivered(0)
		if got := e.status(); got != message_model.ScheduledFailed {
			t.Fatalf("status %q", got)
		}
		e.cli.myEventHandler(schedPost("SUCCESS")) // a retry worked
		e.delivered(1)
	})
}

func TestScheduledConfirmedByReceipt(t *testing.T) {
	eachScheduledRepo(t, func(t *testing.T, e *schedEnv) {
		at := time.Now().Add(-time.Minute)
		e.cli.myEventHandler(e.sealed(ownChat(), schedText("hi"), at))
		e.restart()
		e.cli.resumeScheduled() // rebuilds the index
		receipt := func(when time.Time) *events.Receipt {
			return &events.Receipt{
				MessageSource: types.MessageSource{Chat: schedContact, Sender: schedContact},
				MessageIDs:    []types.MessageID{schedMsgID}, Timestamp: when, Type: types.ReceiptTypeDelivered,
			}
		}
		e.cli.confirmScheduledByReceipt(receipt(at.Add(-time.Hour))) // the envelope was delivered
		e.delivered(0)
		e.cli.confirmScheduledByReceipt(receipt(at.Add(time.Second)))
		e.expectMessage(e.delivered(1)[0], ownChat(), at)
		e.cli.myEventHandler(schedPost("SUCCESS"))
		e.delivered(1)
	})
}

func TestScheduledPostedEarlyIsNotDatedInTheFuture(t *testing.T) {
	eachScheduledRepo(t, func(t *testing.T, e *schedEnv) {
		e.cli.myEventHandler(e.sealed(ownChat(), schedText("hi"), time.Now().Add(48*time.Hour)))
		e.cli.myEventHandler(schedPost("SUCCESS"))
		e.expectMessage(e.delivered(1)[0], ownChat(), time.Now())
	})
}

func TestScheduledWrongKeyKeepsItParked(t *testing.T) {
	eachScheduledRepo(t, func(t *testing.T, e *schedEnv) {
		at := time.Now().Add(-time.Second)
		e.cli.myEventHandler(e.sealed(directChat(), schedText("hi"), at))
		wrong := schedReveal(at)
		wrong.RevealKey = bytes.Repeat([]byte{1}, 32)
		e.cli.myEventHandler(wrong)
		e.delivered(0)
		e.cli.myEventHandler(schedReveal(at))
		e.delivered(1)
	})
}

// The phone resends its own scheduled message OPEN, with the schedule attached.
func TestScheduledOpenCopy(t *testing.T) {
	open := func(at time.Time) *events.Message {
		evt := &events.Message{
			Info:       types.MessageInfo{MessageSource: ownChat(), ID: schedMsgID, Timestamp: time.Now().Add(-time.Hour)},
			RawMessage: schedText("hi"),
			SourceWebMsg: &waWeb.WebMessageInfo{ScheduledMessageMetadata: &waWeb.ScheduledMessageMetadata{
				RevealKey: schedKey, RevealKeyID: proto.String(schedRKID), ScheduledTime: proto.Uint64(uint64(at.Unix())),
			}},
		}
		evt.Info.MsgMetaInfo.ScheduledMessage = &types.ScheduledMessageMeta{ScheduledTimestamp: at, RevealKeyID: schedRKID, RevealKey: schedKey}
		return evt.UnwrapRaw()
	}
	eachScheduledRepo(t, func(t *testing.T, e *schedEnv) {
		e.cli.myEventHandler(open(time.Now().Add(time.Hour)))
		e.delivered(0)
		if got := e.status(); got != message_model.ScheduledPending {
			t.Fatalf("status %q", got)
		}
	})
	eachScheduledRepo(t, func(t *testing.T, e *schedEnv) {
		at := time.Now().Add(-time.Minute)
		e.cli.myEventHandler(open(at))
		e.expectMessage(e.delivered(1)[0], ownChat(), at)
	})
}

func TestScheduledInHistory(t *testing.T) {
	eachScheduledRepo(t, func(t *testing.T, e *schedEnv) {
		now := time.Now()
		web := func(id string, fromMe bool, msg *waE2E.Message, at time.Time) *waHistorySync.HistorySyncMsg {
			w := &waWeb.WebMessageInfo{
				Key:              &waCommon.MessageKey{ID: proto.String(id), FromMe: proto.Bool(fromMe), RemoteJID: proto.String(schedContact.String())},
				Message:          msg,
				MessageTimestamp: proto.Uint64(uint64(now.Add(-24 * time.Hour).Unix())),
			}
			if !at.IsZero() {
				w.ScheduledMessageMetadata = &waWeb.ScheduledMessageMetadata{
					RevealKey: schedKey, RevealKeyID: proto.String("rkid-" + id), ScheduledTime: proto.Uint64(uint64(at.Unix())),
				}
			}
			return &waHistorySync.HistorySyncMsg{Message: w}
		}
		envelope, err := sealScheduled(schedText("sealed"), &types.ScheduledMessageMeta{RevealKeyID: schedRKID, RevealKey: schedKey})
		if err != nil {
			t.Fatal(err)
		}
		past := now.Add(-time.Hour)
		full := &waHistorySync.HistorySync{
			SyncType: waHistorySync.HistorySync_RECENT.Enum(),
			Conversations: []*waHistorySync.Conversation{
				{ID: proto.String(schedContact.String()), Messages: []*waHistorySync.HistorySyncMsg{
					web("NORMAL", false, schedText("normal"), time.Time{}),
					web("OWNFUTURE", true, schedText("too early"), now.Add(time.Hour)),
					web("OWNPAST", true, schedText("already posted"), past),
					web(schedMsgID, false, &waE2E.Message{ConditionalRevealMessage: envelope}, time.Time{}),
				}},
				{ID: proto.String("5500000000003@s.whatsapp.net"), Messages: []*waHistorySync.HistorySyncMsg{
					web("ONLYFUTURE", true, schedText("too early"), now.Add(time.Hour)),
				}},
				{ID: proto.String("5500000000004@s.whatsapp.net")},
			},
		}
		original := proto.Clone(full)

		clean := e.cli.parkScheduledInHistory(full)
		if !proto.Equal(original, full) {
			t.Fatal("the original history was changed")
		}
		if len(clean.Conversations) != 2 {
			t.Fatalf("expected 2 conversations, got %d", len(clean.Conversations))
		}
		msgs := clean.Conversations[0].Messages
		if len(msgs) != 2 || msgs[0].Message.GetKey().GetID() != "NORMAL" || msgs[1].Message.GetKey().GetID() != "OWNPAST" {
			t.Fatalf("wrong messages left: %v", msgs)
		}
		if msgs[1].Message.GetMessageTimestamp() != uint64(past.Unix()) || msgs[1].Message.ScheduledMessageMetadata != nil {
			t.Fatalf("posted message with wrong time or with its key: %v", msgs[1])
		}
		if pending, _ := e.repo.ListByStatus(testInstanceID, message_model.ScheduledPending); len(pending) != 3 {
			t.Fatalf("expected 3 parked messages, got %d", len(pending))
		}

		// What was parked from the history is revealed like any other.
		e.cli.myEventHandler(schedReveal(past))
		if got := e.delivered(1)[0]; !strings.Contains(got.raw, "sealed") {
			t.Fatalf("wrong content: %s", got.raw)
		}
	})
}

func TestHistoryWithoutScheduledIsUntouched(t *testing.T) {
	e := &schedEnv{t: t, env: newTestEnv(t), repo: &memScheduledRepo{rows: map[uint64]*message_model.ScheduledMessage{}}}
	e.restart()
	full := &waHistorySync.HistorySync{Conversations: []*waHistorySync.Conversation{{Messages: []*waHistorySync.HistorySyncMsg{
		{Message: &waWeb.WebMessageInfo{Message: schedText("hi")}},
	}}}}
	if e.cli.parkScheduledInHistory(full) != full {
		t.Fatal("a history without scheduled messages must not be copied")
	}
}

type flakyScheduledRepo struct {
	memScheduledRepo
	failures int
}

func (r *flakyScheduledRepo) Store(row *message_model.ScheduledMessage) (bool, error) {
	if r.failures > 0 {
		r.failures--
		return false, errors.New("database is away")
	}
	return r.memScheduledRepo.Store(row)
}

func TestScheduledStoreIsRetried(t *testing.T) {
	repo := &flakyScheduledRepo{memScheduledRepo: memScheduledRepo{rows: map[uint64]*message_model.ScheduledMessage{}}, failures: 2}
	e := &schedEnv{t: t, env: newTestEnv(t), repo: repo}
	e.restart()
	at := time.Now().Add(-time.Second)
	e.cli.myEventHandler(e.sealed(directChat(), schedText("hi"), at))
	e.cli.myEventHandler(schedReveal(at))
	e.delivered(1)
}

func TestScheduledRowsAreCleanedAfterRetention(t *testing.T) {
	eachScheduledRepo(t, func(t *testing.T, e *schedEnv) {
		e.cli.myEventHandler(e.sealed(directChat(), schedText("hi"), time.Now()))
		if n, err := e.repo.DeleteOlderThan(time.Now().Add(-time.Hour)); n != 0 || err != nil {
			t.Fatalf("recent row removed: %d %v", n, err)
		}
		if n, err := e.repo.DeleteOlderThan(time.Now().Add(time.Hour)); n != 1 || err != nil {
			t.Fatalf("old row kept: %d %v", n, err)
		}
	})
}
