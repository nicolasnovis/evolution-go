package whatsmeow_service

import (
	"sync"
	"testing"
	"time"

	"github.com/patrickmn/go-cache"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	"github.com/evolution-foundation/evolution-go/pkg/internal/client_registry"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/passkey/ceremony"
)

// ---- fakes (no database, no WhatsApp) ----

type repoCall struct {
	method string
	arg    string
}

type fakeInstanceRepo struct {
	instance_repository.InstanceRepository // unimplemented methods panic if hit
	mu                                     sync.Mutex
	calls                                  []repoCall
}

func (r *fakeInstanceRepo) UpdateConnected(id string, status bool, reason string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, repoCall{"UpdateConnected", reason})
	return nil
}

func (r *fakeInstanceRepo) UpdateQrcode(id string, qr string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, repoCall{"UpdateQrcode", qr})
	return nil
}

func (r *fakeInstanceRepo) snapshot() []repoCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]repoCall(nil), r.calls...)
}

type fakeService struct {
	WhatsmeowService // unimplemented methods panic if hit
	mu               sync.Mutex
	reconnects       []string
	webhooks         []string
	payloads         [][]byte
}

func (s *fakeService) ReconnectClient(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reconnects = append(s.reconnects, id)
	return nil
}

func (s *fakeService) CallWebhook(_ *instance_model.Instance, queue string, payload []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.webhooks = append(s.webhooks, queue)
	s.payloads = append(s.payloads, payload)
}

func (s *fakeService) SendToGlobalQueues(string, []byte, string) {}

func (s *fakeService) counts() (reconnects, webhooks int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.reconnects), len(s.webhooks)
}

// testEnv mimics the process-wide maps shared by every client of the service.
type testEnv struct {
	t         *testing.T
	clients   map[string]*whatsmeow.Client
	myClients map[string]*MyClient
	kills     map[string]chan bool
	repo      *fakeInstanceRepo
	svc       *fakeService
	logs      *logger_wrapper.LoggerManager
	cfg       *config.Config
}

const testInstanceID = "instance-test-0001"

func newTestEnv(t *testing.T) *testEnv {
	cfg := &config.Config{LogDirectory: t.TempDir(), LogType: "json"}
	return &testEnv{
		t:         t,
		clients:   map[string]*whatsmeow.Client{},
		myClients: map[string]*MyClient{},
		kills:     map[string]chan bool{},
		repo:      &fakeInstanceRepo{},
		svc:       &fakeService{},
		logs:      logger_wrapper.NewLoggerManager(cfg),
		cfg:       cfg,
	}
}

// newClient builds an offline client (never connected). paired=true gives
// the device an identity, like a logged-in session; false is a pairing device.
func (e *testEnv) newClient(paired bool) *MyClient {
	dev := &store.Device{}
	if paired {
		jid := types.NewJID("5500000000000", types.DefaultUserServer)
		jid.Device = 1
		dev.ID = &jid
	}
	wa := whatsmeow.NewClient(dev, nil)
	mycli := &MyClient{
		service:            e.svc,
		WAClient:           wa,
		userID:             testInstanceID,
		token:              "token-test",
		Instance:           &instance_model.Instance{Id: testInstanceID, Name: "test", Token: "token-test"},
		instanceRepository: e.repo,
		clientPointer:      e.clients,
		myClientPointer:    e.myClients,
		killChannel:        e.kills,
		userInfoCache:      cache.New(time.Minute, time.Minute),
		config:             e.cfg,
		loggerWrapper:      e.logs,
		killChan:           make(chan bool),
		stopped:            make(chan struct{}),
		qrSecretRotated:    make(chan *events.RotateADVSecret, qrSecretRotationBuffer),
	}
	mycli.eventHandlerID = wa.AddEventHandler(func(any) {})
	return mycli
}

// register publishes the client the way StartClient does.
func (e *testEnv) register(mycli *MyClient) {
	registerClient(e.clients, e.myClients, e.kills, testInstanceID, mycli)
}

// expectKill waits for a kill signal on ch and returns its value.
func expectKill(t *testing.T, ch chan bool) bool {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(2 * time.Second):
		t.Fatal("expected a kill signal, none arrived")
		return false
	}
}

func expectNoKill(t *testing.T, ch chan bool, wait time.Duration) {
	t.Helper()
	select {
	case v := <-ch:
		t.Fatalf("unexpected kill signal (restart=%v)", v)
	case <-time.After(wait):
	}
}

func isClosed(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// ---- kill loop ----

func TestWaitForKillReturnsRestartValue(t *testing.T) {
	ch := make(chan bool)
	go func() { ch <- true }()
	restart, orphaned := waitForKill(ch, time.Hour, func() bool { return true })
	if !restart || orphaned {
		t.Fatalf("got restart=%v orphaned=%v, want true/false", restart, orphaned)
	}
}

func TestWaitForKillClosedChannelIsKillWithoutRestart(t *testing.T) {
	ch := make(chan bool)
	close(ch)
	restart, orphaned := waitForKill(ch, time.Hour, func() bool { return true })
	if restart || orphaned {
		t.Fatalf("got restart=%v orphaned=%v, want false/false", restart, orphaned)
	}
}

func TestWaitForKillDetectsOrphan(t *testing.T) {
	done := make(chan struct{})
	var restart, orphaned bool
	go func() {
		restart, orphaned = waitForKill(make(chan bool), 10*time.Millisecond, func() bool { return false })
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("orphaned loop never exited")
	}
	if restart || !orphaned {
		t.Fatalf("got restart=%v orphaned=%v, want false/true", restart, orphaned)
	}
}

// The incident: a replaced client's loop used to listen on the NEW client's
// channel and, on exit, delete the new client's entries. Now the orphan exits
// on its own and leaves the registry to the new client.
func TestOrphanLoopExitsWithoutTouchingRegistry(t *testing.T) {
	e := newTestEnv(t)
	old := e.newClient(false)
	e.register(old)
	fresh := e.newClient(false)
	e.register(fresh)

	restart, orphaned := waitForKill(old.killChan, 10*time.Millisecond, old.isCurrent)
	if restart || !orphaned {
		t.Fatalf("old loop: restart=%v orphaned=%v, want false/true", restart, orphaned)
	}
	old.retire()

	if e.myClients[testInstanceID] != fresh {
		t.Fatal("orphan removed or replaced the current MyClient")
	}
	if e.clients[testInstanceID] != fresh.WAClient {
		t.Fatal("orphan removed or replaced the current whatsmeow client")
	}
	if e.kills[testInstanceID] != fresh.killChan {
		t.Fatal("orphan removed or replaced the current kill channel")
	}
	if !isClosed(old.stopped) {
		t.Fatal("orphan did not release its side goroutines")
	}
	if isClosed(fresh.stopped) {
		t.Fatal("orphan stopped the current client")
	}
	if n, _ := e.svc.counts(); n != 0 {
		t.Fatal("orphan triggered a reconnect")
	}
}

func TestEachClientHasItsOwnKillChannel(t *testing.T) {
	e := newTestEnv(t)
	old := e.newClient(false)
	e.register(old)
	fresh := e.newClient(false)
	e.register(fresh)

	if old.killChan == fresh.killChan {
		t.Fatal("clients share a kill channel")
	}
	// A sender going through the map reaches the current client only.
	go func() { e.kills[testInstanceID] <- true }()
	if !expectKill(t, fresh.killChan) {
		t.Fatal("wrong restart value")
	}
	expectNoKill(t, old.killChan, 50*time.Millisecond)
}

func TestUnregisterStaleClientKeepsCurrentEntries(t *testing.T) {
	e := newTestEnv(t)
	old := e.newClient(false)
	e.register(old)
	fresh := e.newClient(false)
	e.register(fresh)

	if unregisterClient(e.clients, e.myClients, e.kills, testInstanceID, old) {
		t.Fatal("stale client reported as current")
	}
	if e.myClients[testInstanceID] != fresh || e.clients[testInstanceID] != fresh.WAClient || e.kills[testInstanceID] != fresh.killChan {
		t.Fatal("unregistering a stale client removed the current client's entries")
	}

	if !unregisterClient(e.clients, e.myClients, e.kills, testInstanceID, fresh) {
		t.Fatal("current client reported as stale")
	}
	if len(e.myClients)+len(e.clients)+len(e.kills) != 0 {
		t.Fatal("current client's entries were not removed")
	}
}

// ---- QR teardown / rotation ----

func TestTeardownQRFromReplacedClientDoesNothing(t *testing.T) {
	e := newTestEnv(t)
	old := e.newClient(false)
	e.register(old)
	fresh := e.newClient(false)
	e.register(fresh)

	done := make(chan struct{})
	go func() { old.teardownQR("Maximum QR code count (5) reached", true); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("teardownQR of a replaced client blocked")
	}

	if calls := e.repo.snapshot(); len(calls) != 0 {
		t.Fatalf("replaced client wrote instance state: %+v", calls)
	}
	expectNoKill(t, fresh.killChan, 50*time.Millisecond)
	expectNoKill(t, old.killChan, 10*time.Millisecond)
	time.Sleep(20 * time.Millisecond) // let any stray webhook goroutine run
	if _, n := e.svc.counts(); n != 0 {
		t.Fatal("replaced client emitted a QRTimeout webhook")
	}
}

func TestTeardownQRKillsOnlyItsOwnLoop(t *testing.T) {
	e := newTestEnv(t)
	cur := e.newClient(false)
	e.register(cur)

	go cur.teardownQR("", false)
	if restart := expectKill(t, cur.killChan); restart {
		t.Fatal("QR teardown asked for a restart")
	}
	calls := e.repo.snapshot()
	if len(calls) == 0 || calls[0] != (repoCall{"UpdateQrcode", ""}) {
		t.Fatalf("QR not cleared: %+v", calls)
	}
}

func TestTeardownQRWithoutLoopDoesNotBlockForever(t *testing.T) {
	e := newTestEnv(t)
	cur := e.newClient(false)
	e.register(cur)

	done := make(chan struct{})
	go func() { cur.teardownQR("", false); close(done) }()
	select {
	case <-done: // gave up after KillSendTimeout
	case <-time.After(10 * time.Second):
		t.Fatal("teardownQR blocked with nobody listening")
	}
}

func TestQRRotationOfReplacedClientPublishesNothing(t *testing.T) {
	e := newTestEnv(t)
	old := e.newClient(false)
	e.register(old)
	fresh := e.newClient(false)
	e.register(fresh)

	old.handleQRCodes([]string{"code-a", "code-b"})
	expectNoKill(t, fresh.killChan, 100*time.Millisecond)
	if calls := e.repo.snapshot(); len(calls) != 0 {
		t.Fatalf("replaced client touched the instance QR: %+v", calls)
	}
}

func TestQRRotationOnClosedSocketClearsQRInsteadOfPublishing(t *testing.T) {
	e := newTestEnv(t)
	cur := e.newClient(false) // never connected
	e.register(cur)

	cur.handleQRCodes([]string{"code-a"})
	if restart := expectKill(t, cur.killChan); restart {
		t.Fatal("dead pairing socket asked for a restart")
	}
	for _, c := range e.repo.snapshot() {
		if c.method == "UpdateQrcode" && c.arg != "" {
			t.Fatal("published a QR from a closed socket")
		}
	}
}

// ---- events.Disconnected ----

func TestDisconnectedOnPairingSocketDoesNotReconnect(t *testing.T) {
	e := newTestEnv(t)
	cur := e.newClient(false)
	e.register(cur)

	cur.myEventHandler(&events.Disconnected{})

	if restart := expectKill(t, cur.killChan); restart {
		t.Fatal("pairing disconnect asked its loop for a restart")
	}
	if n, _ := e.svc.counts(); n != 0 {
		t.Fatal("pairing disconnect triggered ReconnectClient (the QR loop)")
	}
	cleared := false
	for _, c := range e.repo.snapshot() {
		if c == (repoCall{"UpdateQrcode", ""}) {
			cleared = true
		}
	}
	if !cleared {
		t.Fatal("dead QR was not cleared")
	}
}

func TestDisconnectedFromReplacedClientIsIgnored(t *testing.T) {
	e := newTestEnv(t)
	old := e.newClient(true)
	e.register(old)
	fresh := e.newClient(true)
	e.register(fresh)

	old.myEventHandler(&events.Disconnected{})
	time.Sleep(50 * time.Millisecond)

	if r, w := e.svc.counts(); r != 0 || w != 0 {
		t.Fatalf("stale Disconnected acted: reconnects=%d webhooks=%d", r, w)
	}
	if calls := e.repo.snapshot(); len(calls) != 0 {
		t.Fatalf("stale Disconnected wrote instance state: %+v", calls)
	}
	expectNoKill(t, fresh.killChan, 20*time.Millisecond)
}

func TestDisconnectedOnLoggedInSessionStillReconnects(t *testing.T) {
	e := newTestEnv(t)
	cur := e.newClient(true)
	e.register(cur)

	cur.myEventHandler(&events.Disconnected{})

	deadline := time.Now().Add(2 * time.Second)
	for {
		if n, _ := e.svc.counts(); n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("session drop did not trigger ReconnectClient")
		}
		time.Sleep(10 * time.Millisecond)
	}
	expectNoKill(t, cur.killChan, 20*time.Millisecond)
}

// ---- presence updates ----

func TestPresenceUpdatesDoNotStealKillSignals(t *testing.T) {
	e := newTestEnv(t)
	cur := e.newClient(true)
	e.register(cur)

	done := make(chan struct{})
	go func() { schedulePresenceUpdates(cur); close(done) }()
	time.Sleep(20 * time.Millisecond)

	// Nobody but the (absent) kill loop may take this signal.
	sent := make(chan bool, 1)
	go func() {
		select {
		case cur.killChan <- true:
			sent <- true
		case <-time.After(100 * time.Millisecond):
			sent <- false
		}
	}()
	if <-sent {
		t.Fatal("presence goroutine consumed a kill signal")
	}

	cur.markStopped()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("presence goroutine did not stop with its client")
	}
}

// ---- registration ----

func TestRegisterClientPublishesAllEntriesTogether(t *testing.T) {
	e := newTestEnv(t)
	old := e.newClient(false)
	e.register(old)
	fresh := e.newClient(false)
	registerClient(e.clients, e.myClients, e.kills, testInstanceID, fresh)

	if e.clients[testInstanceID] != fresh.WAClient || e.myClients[testInstanceID] != fresh || e.kills[testInstanceID] != fresh.killChan {
		t.Fatal("registerClient did not publish client, MyClient and kill channel together")
	}
}

// A Connect() failure after registration must not leave a "current" client
// without a kill loop behind.
func TestAbandonClientAfterFailedConnectClearsRegistry(t *testing.T) {
	e := newTestEnv(t)
	cur := e.newClient(false)
	e.register(cur)

	abandonClient(e.clients, e.myClients, e.kills, testInstanceID, cur)

	if len(e.clients)+len(e.myClients)+len(e.kills) != 0 {
		t.Fatal("failed client still registered")
	}
	if !isClosed(cur.stopped) {
		t.Fatal("failed client not marked stopped")
	}
	// Kill senders find nothing to wait for.
	start := time.Now()
	if client_registry.SendKill(e.kills[testInstanceID], true, time.Second) {
		t.Fatal("kill delivered to an abandoned client")
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Fatal("kill sender waited for an abandoned client")
	}
}

func TestAbandonClientKeepsNewerClient(t *testing.T) {
	e := newTestEnv(t)
	old := e.newClient(false)
	e.register(old)
	fresh := e.newClient(false)
	e.register(fresh)

	abandonClient(e.clients, e.myClients, e.kills, testInstanceID, old)

	if e.myClients[testInstanceID] != fresh || e.clients[testInstanceID] != fresh.WAClient || e.kills[testInstanceID] != fresh.killChan {
		t.Fatal("abandoning a stale client removed the current client's entries")
	}
	if isClosed(fresh.stopped) {
		t.Fatal("abandoning a stale client stopped the current one")
	}
}

func TestDisconnectedOnPairingSocketClearsPasskeyCeremony(t *testing.T) {
	e := newTestEnv(t)
	cur := e.newClient(false)
	cur.passkeyCeremony = ceremony.NewStore()
	cur.passkeyCeremony.Start(testInstanceID, []byte(`{}`))
	if !cur.passkeyCeremony.HasActiveByInstance(testInstanceID) {
		t.Skip("ceremony store does not report a freshly started ceremony as active")
	}
	e.register(cur)

	cur.myEventHandler(&events.Disconnected{})
	expectKill(t, cur.killChan)

	if cur.passkeyCeremony.HasActiveByInstance(testInstanceID) {
		t.Fatal("dead passkey ceremony left behind; next client would pause its QR rotation")
	}
}
