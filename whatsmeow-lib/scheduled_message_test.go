package whatsmeow

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"testing"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/gcmutil"
	"google.golang.org/protobuf/proto"
)

// Bytes chosen so that the base64 of the key has both "+" and "/" (the ones that change in URL-safe).
var testRevealKey = bytes.Repeat([]byte{0xfb, 0xff, 0xbe, 0x01}, 8)

func dispatchMex(t *testing.T, payload string) []any {
	t.Helper()
	cli := NewClient(&store.Device{}, nil)
	var got []any
	cli.AddEventHandler(func(evt any) { got = append(got, evt) })
	cli.handleMexNotification(t.Context(), &waBinary.Node{
		Tag:     "notification",
		Attrs:   waBinary.Attrs{"type": "mex"},
		Content: []waBinary.Node{{Tag: "update", Content: []byte(payload)}},
	})
	return got
}

func TestScheduledRevealNotice(t *testing.T) {
	std := base64.StdEncoding.EncodeToString(testRevealKey)
	if !bytes.ContainsAny([]byte(std), "+") || !bytes.ContainsAny([]byte(std), "/") {
		t.Fatalf("test key does not exercise the alphabet: %s", std)
	}
	for name, tc := range map[string]struct{ rk, st, sender string }{
		"standard":         {std, `1790000000`, "100000000000001@lid"},
		"url-safe":         {base64.URLEncoding.EncodeToString(testRevealKey), `1790000000`, "100000000000001@lid"},
		"url-safe raw":     {base64.RawURLEncoding.EncodeToString(testRevealKey), `"1790000000"`, "100000000000001@lid"},
		"strange sender":   {std, `1790000000`, "a.b.c:d@lid"},
		"time not present": {std, `null`, ""},
	} {
		t.Run(name, func(t *testing.T) {
			got := dispatchMex(t, fmt.Sprintf(`{"data":{"xwa2_notify_scheduled_message_reveal":{"chat_jid":"120363000000000001@g.us","sender_user_jid":%q,"rk":%q,"rkid":"rkid-1","st":%s}}}`, tc.sender, tc.rk, tc.st))
			if len(got) != 1 {
				t.Fatalf("expected 1 event, got %d", len(got))
			}
			evt, ok := got[0].(*events.ScheduledMessageReveal)
			if !ok || evt.RevealKeyID != "rkid-1" || !bytes.Equal(evt.RevealKey, testRevealKey) {
				t.Fatalf("wrong event: %#v", got[0])
			}
			if name == "time not present" {
				if !evt.ScheduledTimestamp.IsZero() {
					t.Fatalf("time should be empty, got %v", evt.ScheduledTimestamp)
				}
			} else if evt.ScheduledTimestamp.Unix() != 1790000000 {
				t.Fatalf("wrong time: %v", evt.ScheduledTimestamp)
			}
		})
	}
	if got := dispatchMex(t, `{"data":{"xwa2_notify_scheduled_message_reveal":{"chat_jid":"120363000000000001@g.us","rk":"AAAA","rkid":"rkid-1","st":1}}}`); len(got) != 0 {
		t.Fatalf("a short key must be refused, got %#v", got)
	}
}

func TestScheduledPostNotice(t *testing.T) {
	got := dispatchMex(t, `{"data":{"xwa2_notify_scheduled_message_post":{"chat_jid":"100000000000001@lid","rkid":"rkid-1","status":"SUCCESS"}}}`)
	if len(got) != 1 {
		t.Fatalf("expected 1 event, got %d", len(got))
	}
	if evt, ok := got[0].(*events.ScheduledMessagePost); !ok || evt.RevealKeyID != "rkid-1" || evt.Status != "SUCCESS" {
		t.Fatalf("wrong event: %#v", got[0])
	}
}

func TestScheduledMetaNode(t *testing.T) {
	cli := NewClient(&store.Device{}, nil)
	parse := func(attrs waBinary.Attrs, content any) (string, []byte, int64, error) {
		info, err := cli.parseMsgMetaInfo(waBinary.Node{Tag: "message", Content: []waBinary.Node{{
			Tag: "meta", Attrs: attrs,
			Content: []waBinary.Node{{Tag: "key", Attrs: waBinary.Attrs{"rkid": "rkid-1"}, Content: content}},
		}}})
		if info.ScheduledMessage == nil {
			return "", nil, 0, err
		}
		return info.ScheduledMessage.RevealKeyID, info.ScheduledMessage.RevealKey, info.ScheduledMessage.ScheduledTimestamp.Unix(), err
	}
	scheduled := waBinary.Attrs{"type": "scheduled_message", "st": "1790000000"}
	for name, content := range map[string][]byte{"raw": testRevealKey, "hex": []byte(hex.EncodeToString(testRevealKey))} {
		rkid, key, st, err := parse(scheduled, content)
		if err != nil || rkid != "rkid-1" || !bytes.Equal(key, testRevealKey) || st != 1790000000 {
			t.Fatalf("%s: rkid=%q key=%x st=%d err=%v", name, rkid, key, st, err)
		}
	}
	// The cancellation stanza has no time and no key: no schedule, and only a warning for the caller.
	if rkid, _, _, err := parse(waBinary.Attrs{"type": "scheduled_message"}, nil); rkid != "" || err == nil {
		t.Fatalf("cancellation parsed as a schedule: rkid=%q err=%v", rkid, err)
	}
}

func TestDecryptConditionalRevealMessage(t *testing.T) {
	plaintext, _ := proto.Marshal(&waE2E.Message{Conversation: proto.String("hello")})
	iv := bytes.Repeat([]byte{7}, 12)
	payload, err := gcmutil.Encrypt(testRevealKey, iv, plaintext, nil)
	if err != nil {
		t.Fatal(err)
	}
	envelope := &waE2E.ConditionalRevealMessage{EncPayload: payload, EncIV: iv}
	msg, err := DecryptConditionalRevealMessage(envelope, testRevealKey)
	if err != nil || msg.GetConversation() != "hello" {
		t.Fatalf("msg=%v err=%v", msg, err)
	}
	if _, err = DecryptConditionalRevealMessage(envelope, bytes.Repeat([]byte{1}, 32)); err == nil {
		t.Fatal("a wrong key must not open the message")
	}
}
