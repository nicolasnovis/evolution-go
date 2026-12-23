package whatsmeow_service

import (
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types/events"
)

func qrCode(ref, secret string) string {
	return "https://wa.me/settings/linked_devices#" + ref + ",noise,identity," + secret + ",1"
}

func rotation(from, to string) *events.RotateADVSecret {
	return &events.RotateADVSecret{OldSecret: from, NewSecret: to}
}

func TestSecretRotationRepublishesCurrentCodeAndFixesTheNextOnes(t *testing.T) {
	mycli := newTestEnv(t).newClient(false)
	codes := []string{qrCode("ref1", "old+/="), qrCode("ref2", "old+/="), qrCode("ref3", "old+/=")}

	// Through the real event handler, twice in the same round.
	mycli.myEventHandler(rotation("old+/=", "mid+/="))
	mycli.myEventHandler(rotation("mid+/=", "new+/="))

	var shown []string
	start := time.Now()
	if !mycli.holdQRCode(codes, 150*time.Millisecond, func(c string) bool { shown = append(shown, c); return true }) {
		t.Fatal("rotation ended the round")
	}
	if d := time.Since(start); d < 140*time.Millisecond || d > time.Second {
		t.Fatalf("rotation changed the code lifetime: %s", d)
	}
	if len(shown) != 2 || shown[0] != qrCode("ref1", "mid+/=") || shown[1] != qrCode("ref1", "new+/=") {
		t.Fatalf("republished %v", shown)
	}
	for i, ref := range []string{"ref1", "ref2", "ref3"} {
		if codes[i] != qrCode(ref, "new+/=") {
			t.Fatalf("code %d still has a dead secret: %s", i, codes[i])
		}
	}
}

func TestSecretRotationOfAnotherBatchIsIgnored(t *testing.T) {
	mycli := newTestEnv(t).newClient(false)
	codes := []string{qrCode("ref1", "current")}
	mycli.queueQRSecretRotation(rotation("stale", "other"))
	mycli.holdQRCode(codes, 50*time.Millisecond, func(string) bool { t.Fatal("republished an unchanged code"); return true })
	if codes[0] != qrCode("ref1", "current") {
		t.Fatalf("code changed: %s", codes[0])
	}
}

func TestHoldQRCodeStops(t *testing.T) {
	mycli := newTestEnv(t).newClient(false)
	mycli.queueQRSecretRotation(rotation("old", "new"))
	if mycli.holdQRCode([]string{qrCode("ref1", "old")}, 5*time.Second, func(string) bool { return false }) {
		t.Fatal("kept rotating after the round was over")
	}
	mycli.markStopped()
	if mycli.holdQRCode([]string{qrCode("ref1", "new")}, 5*time.Second, func(string) bool { return true }) {
		t.Fatal("kept rotating after the client stopped")
	}
}

func TestQueueSecretRotationNeverBlocksTheEventDispatch(t *testing.T) {
	mycli := newTestEnv(t).newClient(false)
	done := make(chan struct{})
	go func() {
		for i := 0; i < qrSecretRotationBuffer*3; i++ {
			mycli.queueQRSecretRotation(rotation("a", "b"))
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("blocked")
	}
}

func TestPublishQRCodeStoresAndAnnouncesTheCode(t *testing.T) {
	e := newTestEnv(t)
	mycli := e.newClient(false)
	mycli.publishQRCode(qrCode("ref1", "new"))
	calls := e.repo.snapshot()
	if len(calls) != 1 || calls[0].method != "UpdateQrcode" || !strings.HasSuffix(calls[0].arg, "|"+qrCode("ref1", "new")) {
		t.Fatalf("stored %+v", calls)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, n := e.svc.counts(); n == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("QRCode webhook not sent")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
