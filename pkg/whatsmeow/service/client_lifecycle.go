package whatsmeow_service

import (
	"time"

	"go.mau.fi/whatsmeow"

	"github.com/evolution-foundation/evolution-go/pkg/internal/client_registry"
)

// Client lifecycle helpers.
//
// An instance may go through several *MyClient over its life (reconnects,
// explicit connects, QR rounds). Only one of them is the CURRENT client: the
// one in myClientPointer[id]. Every other one is stale and must neither act on
// the instance (status, QR, restarts) nor touch the shared maps, which by then
// belong to the current client. Each client owns its kill channel and its kill
// loop listens only to it, so a signal can never cross from one client to
// another.

// orphanCheckInterval is how often an idle kill loop checks whether its client
// is still the current one.
const orphanCheckInterval = time.Second

// registerClient publishes mycli as the current client of id — its whatsmeow
// client, the MyClient and its own kill channel — in a single critical
// section, so readers never see a mix of an old and a new client.
func registerClient(clients map[string]*whatsmeow.Client, myClients map[string]*MyClient, kills map[string]chan bool, id string, mycli *MyClient) {
	client_registry.Mu.Lock()
	clients[id] = mycli.WAClient
	kills[id] = mycli.killChan
	myClients[id] = mycli
	client_registry.Mu.Unlock()
}

// isCurrentClient reports whether mycli is still the registered client of id.
func isCurrentClient(myClients map[string]*MyClient, id string, mycli *MyClient) bool {
	if mycli == nil {
		return false
	}
	client_registry.Mu.RLock()
	defer client_registry.Mu.RUnlock()
	return myClients[id] == mycli
}

// deleteEntriesIfSame removes each runtime entry of id only if it still holds
// the given value (nil values are skipped). It is a compare-and-delete: a
// teardown that snapshotted the old client can never remove the entries of a
// newer client registered in the meantime. Returns whether the myClients
// entry matched (i.e. mycli was still current).
func deleteEntriesIfSame(
	clients map[string]*whatsmeow.Client,
	myClients map[string]*MyClient,
	kills map[string]chan bool,
	id string,
	client *whatsmeow.Client,
	mycli *MyClient,
	kill chan bool,
) bool {
	client_registry.Mu.Lock()
	defer client_registry.Mu.Unlock()

	wasCurrent := false
	if mycli != nil {
		if cur, ok := myClients[id]; ok && cur == mycli {
			delete(myClients, id)
			wasCurrent = true
		}
	}
	if client != nil {
		if cur, ok := clients[id]; ok && cur == client {
			delete(clients, id)
		}
	}
	if kill != nil {
		if cur, ok := kills[id]; ok && cur == kill {
			delete(kills, id)
		}
	}
	return wasCurrent
}

// unregisterClient removes mycli's own entries (client, MyClient, kill
// channel) and nothing else. Returns whether mycli was still current.
func unregisterClient(clients map[string]*whatsmeow.Client, myClients map[string]*MyClient, kills map[string]chan bool, id string, mycli *MyClient) bool {
	return deleteEntriesIfSame(clients, myClients, kills, id, mycli.WAClient, mycli, mycli.killChan)
}

// abandonClient undoes the registration of a client whose setup failed before
// its kill loop started: removes its own entries (only if still its own) and
// retires it, so the next connect starts a fresh client.
func abandonClient(clients map[string]*whatsmeow.Client, myClients map[string]*MyClient, kills map[string]chan bool, id string, mycli *MyClient) {
	unregisterClient(clients, myClients, kills, id, mycli)
	mycli.retire()
}

// waitForKill parks a client's kill loop until the client must stop.
//
// It returns (restart, false) when a kill signal arrives on the client's own
// channel; a closed channel (instance deleted) counts as a kill without
// restart. Every checkEvery it asks isCurrent; once the client is no longer
// current it returns (false, true) — the orphan case — so a replaced client's
// loop cannot linger forever.
func waitForKill(kill <-chan bool, checkEvery time.Duration, isCurrent func() bool) (restart bool, orphaned bool) {
	ticker := time.NewTicker(checkEvery)
	defer ticker.Stop()
	for {
		select {
		case r, ok := <-kill:
			if !ok {
				return false, false
			}
			return r, false
		case <-ticker.C:
			if !isCurrent() {
				return false, true
			}
		}
	}
}

// isCurrent reports whether mycli is still its instance's registered client.
func (mycli *MyClient) isCurrent() bool {
	return isCurrentClient(mycli.myClientPointer, mycli.userID, mycli)
}

// hasSession reports whether the client holds a paired device identity. A
// client without one is in pairing (QR/passkey): its socket closing is not a
// session drop and must not trigger a reconnect.
func (mycli *MyClient) hasSession() bool {
	return mycli.WAClient != nil && mycli.WAClient.Store != nil && mycli.WAClient.Store.ID != nil
}

// markStopped closes mycli.stopped once, releasing side goroutines (QR
// rotation, presence updates) bound to this client's lifetime.
func (mycli *MyClient) markStopped() {
	if mycli.stopped == nil {
		return
	}
	mycli.stoppedOnce.Do(func() { close(mycli.stopped) })
}

// retire shuts down a client that is no longer current: closes its own socket,
// detaches its event handler (so late events from it are not processed) and
// releases its side goroutines. It never touches the shared maps, the
// instance status, nor restarts anything — that is the current client's
// business. Must not be called from inside one of mycli's event handlers
// (RemoveEventHandler would deadlock on the dispatch lock).
func (mycli *MyClient) retire() {
	if mycli.WAClient != nil {
		if mycli.WAClient.IsConnected() {
			mycli.WAClient.Disconnect()
		}
		if mycli.eventHandlerID != 0 {
			mycli.WAClient.RemoveEventHandler(mycli.eventHandlerID)
		}
	}
	mycli.markStopped()
}
