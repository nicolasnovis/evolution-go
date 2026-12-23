package whatsmeow_service

import (
	"strings"
	"time"

	"go.mau.fi/whatsmeow/types/events"
)

// Every QR code carries the client's ADV secret, and the whole batch is built
// up front with the secret of that moment. During pairing the server may ask
// for a new one (notification "companion_reg_refresh"): whatsmeow replaces the
// secret in the store at once and emits *events.RotateADVSecret. From then on a
// code with the OLD secret can never pair: the pair-success HMAC is checked
// against the new one. whatsmeow's own GetQRChannel rewrites its codes; we do
// not use it (see handleQRCodes), so we must do the same here.

// qrSecretRotationBuffer: rotations are rare (a handful per round at most).
const qrSecretRotationBuffer = 8

// queueQRSecretRotation hands a rotation to the QR goroutine. It never blocks:
// it runs on whatsmeow's event dispatch. Never log the event itself, it carries
// the pairing secret.
func (mycli *MyClient) queueQRSecretRotation(evt *events.RotateADVSecret) {
	select {
	case mycli.qrSecretRotated <- evt:
		mycli.loggerWrapper.GetLogger(mycli.userID).LogInfo("[%s] WhatsApp rotated the pairing secret — refreshing the QR code", mycli.userID)
	default:
		mycli.loggerWrapper.GetLogger(mycli.userID).LogWarn("[%s] Pairing secret rotation dropped (queue full) — current QR codes may be dead", mycli.userID)
	}
}

// rotateQRSecret rewrites the codes in place and reports whether the first one
// (the one on screen) changed.
func rotateQRSecret(codes []string, evt *events.RotateADVSecret) bool {
	if len(codes) == 0 || evt.OldSecret == "" {
		return false
	}
	onScreen := codes[0]
	for i, code := range codes {
		codes[i] = strings.Replace(code, evt.OldSecret, evt.NewSecret, 1)
	}
	return codes[0] != onScreen
}

// holdQRCode keeps codes[0] on screen for its lifetime. When the secret rotates
// it rewrites the remaining codes and calls republish with the new version of
// the current one. The lifetime is NOT extended: it belongs to the server's
// ref inside the code, which stays the same. Returns false when the client was
// stopped or republish says the round is over.
func (mycli *MyClient) holdQRCode(codes []string, lifetime time.Duration, republish func(code string) bool) bool {
	timer := time.NewTimer(lifetime)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			return true
		case <-mycli.stopped:
			// This client was killed/replaced while its code was on screen.
			return false
		case evt := <-mycli.qrSecretRotated:
			if rotateQRSecret(codes, evt) && !republish(codes[0]) {
				return false
			}
		}
	}
}
