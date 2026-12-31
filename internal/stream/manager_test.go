package stream

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/21S1298001/mahiron/internal/bml"
	"github.com/21S1298001/mahiron/internal/config"
	"github.com/21S1298001/mahiron/internal/job/run"
	"github.com/21S1298001/mahiron/internal/model"
	"github.com/21S1298001/mahiron/internal/stream/channel"
	"github.com/21S1298001/mahiron/internal/stream/internal/streamtest"
	"github.com/21S1298001/mahiron/internal/stream/remote"
	"github.com/21S1298001/mahiron/internal/stream/schedule"
	"github.com/21S1298001/mahiron/internal/stream/source"
	"github.com/21S1298001/mahiron/internal/tuner"
	"github.com/21S1298001/mahiron/ts"
)

func testManager(t *testing.T, devices *fakeTunerDeviceRecorder) *Manager {
	t.Helper()
	return testManagerWithDescrambler(t, devices, nil)
}

func TestConfiguredRemoteTunersFiltersByRemoteRouteType(t *testing.T) {
	disabled := true
	manager := NewManager(ManagerConfig{
		Channels: config.ChannelsConfig{
			{Type: "GR", Channel: "27", Routes: []config.ChannelRouteConfig{{Type: "GR", Channel: "27", Remote: "living"}}},
			{Type: "BS", Channel: "101", Routes: []config.ChannelRouteConfig{{Type: "BS", Channel: "101", Remote: "living", IsDisabled: &disabled}}},
			{Type: "CS", Channel: "CS1", IsDisabled: &disabled, Routes: []config.ChannelRouteConfig{{Type: "CS", Channel: "CS1", Remote: "living"}}},
		},
	})

	statuses := manager.configuredRemoteTuners("living", []tuner.Status{
		{Name: "GR", Types: []string{"GR"}},
		{Name: "BS", Types: []string{"BS"}},
		{Name: "mixed", Types: []string{"BS", "GR"}},
	})
	if len(statuses) != 2 || statuses[0].Name != "GR" || statuses[1].Name != "mixed" {
		t.Fatalf("statuses = %+v, want GR-compatible tuners only", statuses)
	}
}

func testManagerWithDescrambler(t *testing.T, devices *fakeTunerDeviceRecorder, descramblers *fakeDescramblerRecorder) *Manager {
	t.Helper()
	no := false
	factory := source.DescramblerFactory(nil)
	if descramblers != nil {
		factory = descramblers.NewDescrambler
	}
	return NewManager(ManagerConfig{
		Channels: config.ChannelsConfig{
			{
				Name:       "NHK",
				Type:       "GR",
				Channel:    "27",
				IsDisabled: &no,
			},
			{
				Name:       "BS",
				Type:       "BS",
				Channel:    "101",
				IsDisabled: &no,
			},
		},
		DescramblerFactory: factory,
		TunerManager: fakeTunerManager{
			decoderCommand: "descrambler",
			devices:        devices,
		},
	})
}

func TestEnsureUserContextUsesJobNameForInternalAgent(t *testing.T) {
	ctx := run.WithJob(context.Background(), run.JobInfo{Name: "EPG Gather NID 6"})
	user, ok := tuner.UserFromContext(ensureUserContext(ctx, "GR", "27"))
	if !ok {
		t.Fatal("user context not set")
	}
	if user.Agent != "EPG Gather NID 6" {
		t.Fatalf("agent = %q, want EPG Gather NID 6", user.Agent)
	}
}

func TestEnsureUserContextKeepsExplicitUser(t *testing.T) {
	ctx := run.WithJob(context.Background(), run.JobInfo{Name: "EPG Gather NID 6"})
	ctx = tuner.WithUser(ctx, tuner.User{ID: "viewer", Agent: "Viewer"})
	user, ok := tuner.UserFromContext(ensureUserContext(ctx, "GR", "27"))
	if !ok {
		t.Fatal("user context not set")
	}
	if user.Agent != "Viewer" {
		t.Fatalf("agent = %q, want Viewer", user.Agent)
	}
}

func TestManagerSharesSessionsByTypeAndChannel(t *testing.T) {
	manager := testManager(t, &fakeTunerDeviceRecorder{})

	first, err := manager.GetOrCreate(context.Background(), "GR", "27", "")
	if err != nil {
		t.Fatal(err)
	}
	second, err := manager.GetOrCreate(context.Background(), "GR", "27", "")
	if err != nil {
		t.Fatal(err)
	}
	other, err := manager.GetOrCreate(context.Background(), "BS", "101", "")
	if err != nil {
		t.Fatal(err)
	}

	if first != second {
		t.Fatal("same type+channel should return the same session")
	}
	if first == other {
		t.Fatal("different type+channel should return a different session")
	}
}

func TestManagerSelectsRouteByFreeChannelType(t *testing.T) {
	no := false
	priorityDirect := 10
	priorityCATV := 20
	routeManager := &routeSelectingTunerManager{
		availableType: "CATV_BS",
	}
	manager := NewManager(ManagerConfig{
		Channels: config.ChannelsConfig{
			{
				Name:       "NHK BS",
				Type:       "BS",
				Channel:    "101",
				IsDisabled: &no,
				Routes: []config.ChannelRouteConfig{
					{Id: "bs-direct", Type: "BS", Channel: "101", IsDisabled: &no, Priority: &priorityDirect},
					{Id: "catv-bs", Type: "CATV_BS", Channel: "C101", IsDisabled: &no, Priority: &priorityCATV},
				},
			},
		},
		TunerManager: routeManager,
	})

	session, err := manager.GetOrCreate(context.Background(), "BS", "101", "")
	if err != nil {
		t.Fatal(err)
	}

	if got, want := routeManager.channelType, "CATV_BS"; got != want {
		t.Fatalf("device channel type = %q, want %q", got, want)
	}
	if got, want := routeManager.channelID, "C101"; got != want {
		t.Fatalf("device channel = %q, want %q", got, want)
	}
	localSession := session.(*channel.ChannelSession)
	if got, want := localSession.Type(), "BS"; got != want {
		t.Fatalf("session type = %q, want public type %q", got, want)
	}
}

func TestManagerSharesLocalRouteAcrossLogicalChannels(t *testing.T) {
	no := false
	devices := &fakeTunerDeviceRecorder{}
	manager := NewManager(ManagerConfig{
		Channels: config.ChannelsConfig{
			{
				Name: "NHK 1", Type: "GR", Channel: "27", IsDisabled: &no,
				Routes: []config.ChannelRouteConfig{{Id: "catv-27", Type: "CATV", Channel: "C27", IsDisabled: &no}},
			},
			{
				Name: "NHK 2", Type: "GR", Channel: "28", IsDisabled: &no,
				Routes: []config.ChannelRouteConfig{{Id: "catv-27", Type: "CATV", Channel: "C27", IsDisabled: &no}},
			},
		},
		TunerManager: fakeTunerManager{devices: devices},
	})

	first, err := manager.GetOrCreate(context.Background(), "GR", "27", "")
	if err != nil {
		t.Fatal(err)
	}
	second, err := manager.GetOrCreate(context.Background(), "GR", "28", "")
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Fatal("different logical channels should keep distinct public sessions")
	}

	var firstOut bytes.Buffer
	var secondOut bytes.Buffer
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if err := first.ChannelStream(context.Background(), false, &firstOut); err != nil {
			t.Errorf("first stream: %v", err)
		}
	}()
	go func() {
		defer wg.Done()
		if err := second.ChannelStream(context.Background(), false, &secondOut); err != nil {
			t.Errorf("second stream: %v", err)
		}
	}()
	wg.Wait()

	if got := devices.starts(); got != 1 {
		t.Fatalf("tuner device starts = %d, want 1", got)
	}
	if firstOut.String() == "" || secondOut.String() == "" {
		t.Fatalf("both logical streams should receive data: first=%q second=%q", firstOut.String(), secondOut.String())
	}
}

func TestManagerCoalescesConcurrentLocalRouteCreation(t *testing.T) {
	no := false
	tuners := &slowTunerManager{delay: 20 * time.Millisecond}
	manager := NewManager(ManagerConfig{
		Channels: config.ChannelsConfig{
			{
				Name: "NHK 1", Type: "GR", Channel: "27", IsDisabled: &no,
				Routes: []config.ChannelRouteConfig{{Id: "catv-27", Type: "CATV", Channel: "C27", IsDisabled: &no}},
			},
			{
				Name: "NHK 2", Type: "GR", Channel: "28", IsDisabled: &no,
				Routes: []config.ChannelRouteConfig{{Id: "catv-27", Type: "CATV", Channel: "C27", IsDisabled: &no}},
			},
		},
		TunerManager: tuners,
	})

	var first Session
	var second Session
	var firstErr error
	var secondErr error
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		first, firstErr = manager.GetOrCreate(context.Background(), "GR", "27", "")
	}()
	go func() {
		defer wg.Done()
		second, secondErr = manager.GetOrCreate(context.Background(), "GR", "28", "")
	}()
	wg.Wait()

	if firstErr != nil {
		t.Fatal(firstErr)
	}
	if secondErr != nil {
		t.Fatal(secondErr)
	}
	if first == nil || second == nil || first == second {
		t.Fatalf("sessions = %T/%T, want distinct non-nil sessions", first, second)
	}
	if got := tuners.acquires(); got != 1 {
		t.Fatalf("tuner acquires = %d, want 1", got)
	}
}

func TestManagerKeepsSharedRouteRunningUntilAllLogicalConsumersDetach(t *testing.T) {
	no := false
	device := &fakeLiveTunerDevice{}
	manager := NewManager(ManagerConfig{
		Channels: config.ChannelsConfig{
			{
				Name: "NHK 1", Type: "GR", Channel: "27", IsDisabled: &no,
				Routes: []config.ChannelRouteConfig{{Id: "catv-27", Type: "CATV", Channel: "C27", IsDisabled: &no}},
			},
			{
				Name: "NHK 2", Type: "GR", Channel: "28", IsDisabled: &no,
				Routes: []config.ChannelRouteConfig{{Id: "catv-27", Type: "CATV", Channel: "C27", IsDisabled: &no}},
			},
		},
		TunerManager: fakeLiveTunerManager{device: device},
	})

	first, err := manager.GetOrCreate(context.Background(), "GR", "27", "")
	if err != nil {
		t.Fatal(err)
	}
	second, err := manager.GetOrCreate(context.Background(), "GR", "28", "")
	if err != nil {
		t.Fatal(err)
	}

	firstCtx, firstCancel := context.WithCancel(context.Background())
	secondCtx, secondCancel := context.WithCancel(context.Background())
	firstDone := make(chan error, 1)
	secondDone := make(chan error, 1)
	go func() { firstDone <- first.ChannelStream(firstCtx, false, io.Discard) }()
	go func() { secondDone <- second.ChannelStream(secondCtx, false, io.Discard) }()

	time.Sleep(20 * time.Millisecond)
	firstCancel()
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("first stream did not stop")
	}
	if got := device.stopCount(); got != 0 {
		t.Fatalf("shared route stopped while second consumer was active: stops = %d", got)
	}

	secondCancel()
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("second stream did not stop")
	}
	if got := device.startCount(); got != 1 {
		t.Fatalf("tuner device starts = %d, want 1", got)
	}
	if !eventually(time.Second, func() bool { return device.stopCount() == 1 }) {
		t.Fatalf("tuner device stops = %d, want 1", device.stopCount())
	}
}

func TestManagerPassesTunerUserPriorityToAllocator(t *testing.T) {
	no := false
	tuners := &priorityCapturingTunerManager{}
	manager := NewManager(ManagerConfig{
		Channels: config.ChannelsConfig{
			{Name: "NHK", Type: "GR", Channel: "27", IsDisabled: &no},
		},
		TunerManager: tuners,
	})

	ctx := tuner.WithUser(context.Background(), tuner.User{ID: "viewer", Priority: 7})
	if _, err := manager.GetOrCreate(ctx, "GR", "27", ""); err != nil {
		t.Fatal(err)
	}
	if got, want := tuners.priority, 7; got != want {
		t.Fatalf("allocator priority = %d, want %d", got, want)
	}
}

func TestBackgroundAcquireRetriesWithoutBlockingAllocator(t *testing.T) {
	tuners := &recordingEPGAllocator{}
	manager := NewManager(ManagerConfig{Channels: config.ChannelsConfig{{Type: "GR", Channel: "27"}}, TunerManager: tuners})
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	if _, err := manager.getOrCreateSignaling(ctx, "GR", "27", true); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("background acquisition: %v", err)
	}
	if len(tuners.waits) < 2 {
		t.Fatalf("attempts=%v", tuners.waits)
	}
	for _, wait := range tuners.waits {
		if wait {
			t.Fatal("one allocator blocked fallback routes")
		}
	}
}

// fakeDeadSession is a Session with a distinguishing id field so two
// instances compare unequal, letting tests verify identity-guarded eviction.
type fakeDeadSession struct{ id string }

func (fakeDeadSession) ChannelStream(context.Context, bool, io.Writer) error { return nil }
func (fakeDeadSession) ProgramStream(context.Context, model.Event, bool, io.Writer) error {
	return nil
}
func (fakeDeadSession) ServiceStream(context.Context, uint16, bool, io.Writer) error { return nil }
func (fakeDeadSession) ScanServices(context.Context) ([]model.Service, error)        { return nil, nil }
func (fakeDeadSession) CollectSchedule(context.Context, func(model.ScheduleUpdate) error, func(model.PresentFollowing) error) error {
	return nil
}
func (fakeDeadSession) ObserveLogos(context.Context, func(model.Logo) error) error {
	return nil
}
func (fakeDeadSession) ObserveDataBroadcast(context.Context, uint16, bool, func(bml.Event) error) error {
	return nil
}
func (fakeDeadSession) DataBroadcastSnapshot(serviceID uint16) bml.Snapshot {
	return bml.Snapshot{ServiceID: serviceID}
}
func (fakeDeadSession) DataBroadcastModule(uint16, byte, uint16) (bml.Module, bool) {
	return bml.Module{}, false
}
func (fakeDeadSession) DataBroadcastModuleVersion(uint16, byte, uint32, uint16, byte) (bml.Module, bool) {
	return bml.Module{}, false
}
func (fakeDeadSession) Transport() string { return config.TransportTS }

func (fakeDeadSession) Stop(context.Context) error { return nil }
func (fakeDeadSession) Alive() bool                { return false }

func TestManagerGetOrCreateRetriesDeadRegistryEntry(t *testing.T) {
	devices := &fakeTunerDeviceRecorder{}
	manager := testManager(t, devices)
	key := sessionKey{typ: "GR", channel: "27", transport: config.TransportTS}
	stale := fakeDeadSession{id: "stale"}
	manager.registry.mu.Lock()
	manager.registry.sessions[key] = sessionEntry{session: stale}
	manager.registry.mu.Unlock()

	session, err := manager.GetOrCreate(context.Background(), "GR", "27", "")
	if err != nil {
		t.Fatal(err)
	}
	if session == Session(stale) {
		t.Fatal("expected a fresh session, got the stale dead one")
	}

	manager.registry.mu.Lock()
	entry, stillPresent := manager.registry.sessions[key]
	manager.registry.mu.Unlock()
	if stillPresent && entry.session == Session(stale) {
		t.Fatal("stale session entry was not evicted from the registry")
	}
}

func TestSessionRegistryRemoveIfSameKeepsNewerSession(t *testing.T) {
	registry := newSessionRegistry()
	key := sessionKey{typ: "GR", channel: "27", transport: config.TransportTS}
	oldSession := fakeDeadSession{id: "old"}
	newSession := fakeDeadSession{id: "new"}

	registry.mu.Lock()
	registry.sessions[key] = sessionEntry{session: newSession}
	registry.mu.Unlock()

	registry.removeIfSame(key, oldSession)

	registry.mu.Lock()
	entry, ok := registry.sessions[key]
	registry.mu.Unlock()
	if !ok || entry.session != Session(newSession) {
		t.Fatal("removeIfSame evicted a session that did not match the stale reference")
	}
}

func TestManagerDoesNotBlockHasSessionDuringAcquire(t *testing.T) {
	no := false
	tuners := newBlockingTunerManager("27")
	manager := NewManager(ManagerConfig{
		Channels:     config.ChannelsConfig{{Name: "NHK", Type: "GR", Channel: "27", IsDisabled: &no}},
		TunerManager: tuners,
	})

	acquireDone := make(chan error, 1)
	go func() {
		_, err := manager.getOrCreateSignaling(context.Background(), "GR", "27", true)
		acquireDone <- err
	}()
	tuners.waitEntered(t, "27")

	hasSessionDone := make(chan bool, 1)
	go func() { hasSessionDone <- manager.HasSession("GR", "27") }()
	select {
	case ok := <-hasSessionDone:
		if ok {
			t.Fatal("HasSession = true while session is still being created")
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("HasSession blocked while session source acquisition was in progress")
	}

	tuners.releaseBlocked()
	if err := <-acquireDone; err != nil {
		t.Fatal(err)
	}
}

func TestManagerAllowsDifferentSessionCreationDuringAcquire(t *testing.T) {
	no := false
	tuners := newBlockingTunerManager("27")
	manager := NewManager(ManagerConfig{
		Channels: config.ChannelsConfig{
			{Name: "NHK 1", Type: "GR", Channel: "27", IsDisabled: &no},
			{Name: "NHK 2", Type: "GR", Channel: "28", IsDisabled: &no},
		},
		TunerManager: tuners,
	})

	firstDone := make(chan error, 1)
	go func() {
		_, err := manager.getOrCreateSignaling(context.Background(), "GR", "27", true)
		firstDone <- err
	}()
	tuners.waitEntered(t, "27")

	secondDone := make(chan error, 1)
	go func() {
		_, err := manager.GetOrCreate(context.Background(), "GR", "28", "")
		secondDone <- err
	}()
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("different session creation blocked while another source acquisition was in progress")
	}

	tuners.releaseBlocked()
	if err := <-firstDone; err != nil {
		t.Fatal(err)
	}
}

func TestManagerCoalescesConcurrentSameSessionCreation(t *testing.T) {
	no := false
	tuners := newBlockingTunerManager("27")
	manager := NewManager(ManagerConfig{
		Channels:     config.ChannelsConfig{{Name: "NHK", Type: "GR", Channel: "27", IsDisabled: &no}},
		TunerManager: tuners,
	})

	var first Session
	var second Session
	firstDone := make(chan error, 1)
	go func() {
		var err error
		first, err = manager.getOrCreateSignaling(context.Background(), "GR", "27", true)
		firstDone <- err
	}()
	tuners.waitEntered(t, "27")

	secondDone := make(chan error, 1)
	go func() {
		var err error
		second, err = manager.getOrCreateSignaling(context.Background(), "GR", "27", true)
		secondDone <- err
	}()

	tuners.releaseBlocked()
	if err := <-firstDone; err != nil {
		t.Fatal(err)
	}
	if err := <-secondDone; err != nil {
		t.Fatal(err)
	}
	if first == nil || first != second {
		t.Fatalf("sessions = %T/%T, want same non-nil session", first, second)
	}
	if got := tuners.acquireCount(); got != 1 {
		t.Fatalf("tuner acquires = %d, want 1", got)
	}
}

func TestManagerShutdownWaitsForInflightSessionWithoutHoldingLock(t *testing.T) {
	no := false
	device := &fakeLiveTunerDevice{}
	tuners := newBlockingTunerManager("27")
	tuners.devices["27"] = device
	manager := NewManager(ManagerConfig{
		Channels:     config.ChannelsConfig{{Name: "NHK", Type: "GR", Channel: "27", IsDisabled: &no}},
		TunerManager: tuners,
	})

	createDone := make(chan error, 1)
	go func() {
		_, err := manager.getOrCreateSignaling(context.Background(), "GR", "27", true)
		createDone <- err
	}()
	tuners.waitEntered(t, "27")

	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- manager.Shutdown(context.Background()) }()
	if !eventually(time.Second, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()
		_, err := manager.GetOrCreate(ctx, "GR", "27", "")
		return errors.Is(err, ErrStreamManagerShutdown)
	}) {
		t.Fatal("manager did not reject new sessions after shutdown started")
	}
	hasSessionDone := make(chan bool, 1)
	go func() { hasSessionDone <- manager.HasSession("GR", "27") }()
	select {
	case <-hasSessionDone:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("HasSession blocked while Shutdown waited for in-flight session creation")
	}

	tuners.releaseBlocked()
	if err := <-createDone; err != nil {
		t.Fatal(err)
	}
	if err := <-shutdownDone; err != nil {
		t.Fatal(err)
	}
	if got := device.stopCount(); got != 1 {
		t.Fatalf("tuner device stops = %d, want 1", got)
	}
}

func TestManagerSelectsRemoteRouteWhenLocalUnavailable(t *testing.T) {
	packet := streamtest.TestPacket(0x0100, 1)
	no := false
	priorityLocal := 10
	priorityRemote := 20
	previousNewRemoteClient := newRemoteClient
	t.Cleanup(func() { newRemoteClient = previousNewRemoteClient })
	newRemoteClient = func(cfg config.RemoteConfig) *remote.Client {
		return remote.NewClient(cfg, remote.WithHTTPClient(&http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Path {
			case "/api/tuners":
				return streamtest.StringResponse(http.StatusOK, `[{"types":["GR"],"isAvailable":true,"isFree":true,"isFault":false}]`), nil
			case "/api/channels/GR/27/stream":
				return streamtest.StringResponse(http.StatusOK, string(packet)), nil
			default:
				return streamtest.StringResponse(http.StatusNotFound, ""), nil
			}
		})}))
	}

	manager := NewManager(ManagerConfig{
		Channels: config.ChannelsConfig{
			{
				Name: "NHK", Type: "GR", Channel: "27", IsDisabled: &no,
				Routes: []config.ChannelRouteConfig{
					{Id: "local", Type: "GR", Channel: "27", IsDisabled: &no, Priority: &priorityLocal},
					{Id: "remote", Remote: "living", Type: "GR", Channel: "27", IsDisabled: &no, Priority: &priorityRemote},
				},
			},
		},
		Remotes: config.RemotesConfig{{Name: "living", URL: "http://remote.local/api"}},
		TunerManager: &routeSelectingTunerManager{
			availableType: "BS",
		},
	})

	session, err := manager.GetOrCreate(context.Background(), "GR", "27", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := session.(*remote.Session); !ok {
		t.Fatalf("session type = %T, want *remote.Session", session)
	}
	adapter := NewEPGGatherAdapter(manager)
	if adapter.StoredEPG("GR", "27") {
		t.Fatal("mixed routes must acquire a session")
	}
	scheduleSource, err := adapter.OpenSchedule(t.Context(), "GR", "27")
	if err != nil || !scheduleSource.IsStored() {
		t.Fatalf("mixed remote schedule: stored=%v err=%v", scheduleSource.IsStored(), err)
	}

	var out bytes.Buffer
	if err := session.ChannelStream(context.Background(), false, &out); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out.Bytes(), packet) {
		t.Fatalf("remote stream length = %d, want %d", out.Len(), len(packet))
	}
}

func TestManagerSelectsRemoteRouteWhenRemoteAlreadyTunedToSameRoute(t *testing.T) {
	packet := streamtest.TestPacket(0x0100, 1)
	no := false
	previousNewRemoteClient := newRemoteClient
	t.Cleanup(func() { newRemoteClient = previousNewRemoteClient })
	newRemoteClient = func(cfg config.RemoteConfig) *remote.Client {
		return remote.NewClient(cfg, remote.WithHTTPClient(&http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Path {
			case "/api/tuners":
				return streamtest.StringResponse(http.StatusOK, `[{
					"types":["CATV"],
					"isAvailable":true,
					"isFree":false,
					"isFault":false,
					"tunedChannelType":"CATV",
					"tunedChannel":"C27"
				}]`), nil
			case "/api/channels/CATV/C27/stream":
				return streamtest.StringResponse(http.StatusOK, string(packet)), nil
			default:
				return streamtest.StringResponse(http.StatusNotFound, ""), nil
			}
		})}))
	}

	manager := NewManager(ManagerConfig{
		Channels: config.ChannelsConfig{
			{
				Name: "NHK", Type: "GR", Channel: "27", IsDisabled: &no,
				Routes: []config.ChannelRouteConfig{
					{Id: "remote-catv", Remote: "living", Type: "CATV", Channel: "C27", IsDisabled: &no},
				},
			},
		},
		Remotes:      config.RemotesConfig{{Name: "living", URL: "http://remote.local/api"}},
		TunerManager: &routeSelectingTunerManager{availableType: "BS"},
	})

	session, err := manager.GetOrCreate(context.Background(), "GR", "27", "")
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := session.ChannelStream(context.Background(), false, &out); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out.Bytes(), packet) {
		t.Fatalf("remote stream length = %d, want %d", out.Len(), len(packet))
	}
}

func TestManagerFallsBackWhenRemoteRouteUnavailable(t *testing.T) {
	no := false
	priorityRemote := 10
	priorityLocal := 20
	requests := make(chan string, 4)
	previousNewRemoteClient := newRemoteClient
	t.Cleanup(func() { newRemoteClient = previousNewRemoteClient })
	newRemoteClient = func(cfg config.RemoteConfig) *remote.Client {
		return remote.NewClient(cfg, remote.WithHTTPClient(&http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			requests <- r.URL.Path
			if r.URL.Path != "/tuners" {
				return streamtest.StringResponse(http.StatusNotFound, ""), nil
			}
			return streamtest.StringResponse(http.StatusOK, `[{
				"types":["GR"],
				"isAvailable":true,
				"isFree":false,
				"isFault":false,
				"tunedChannelType":"GR",
				"tunedChannel":"28"
			}]`), nil
		})}))
	}

	manager := NewManager(ManagerConfig{
		Channels: config.ChannelsConfig{
			{
				Name: "NHK", Type: "GR", Channel: "27", IsDisabled: &no,
				Routes: []config.ChannelRouteConfig{
					{Id: "remote", Remote: "living", Type: "GR", Channel: "27", IsDisabled: &no, Priority: &priorityRemote},
					{Id: "local", Type: "GR", Channel: "27", IsDisabled: &no, Priority: &priorityLocal},
				},
			},
		},
		Remotes: config.RemotesConfig{{Name: "living", URL: "http://remote.local"}},
		TunerManager: &routeSelectingTunerManager{
			availableType: "GR",
		},
	})

	session, err := manager.GetOrCreate(context.Background(), "GR", "27", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := session.(*channel.ChannelSession); !ok {
		t.Fatalf("session type = %T, want *channel.ChannelSession", session)
	}
	select {
	case request := <-requests:
		if request != "/channels/GR/27/stream" {
			t.Fatalf("remote precheck request = %q, want /channels/GR/27/stream", request)
		}
	default:
		t.Fatal("remote route was not prechecked")
	}
}

func TestManagerStartsRemoteProgramEventSyncOutsideSessionLifecycle(t *testing.T) {
	no := false
	requests := make(chan string, 1)
	previousNewRemoteClient := newRemoteClient
	t.Cleanup(func() { newRemoteClient = previousNewRemoteClient })
	newRemoteClient = func(cfg config.RemoteConfig) *remote.Client {
		return remote.NewClient(cfg, remote.WithHTTPClient(&http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodHead && r.URL.Path == "/api/channels/GR/27/stream" {
				return streamtest.StringResponse(http.StatusOK, ``), nil
			}
			if r.URL.Path == "/api/tuners" {
				return streamtest.StringResponse(http.StatusOK, `[{"types":["GR"],"isAvailable":true,"isFree":true,"isFault":false}]`), nil
			}
			requests <- r.URL.Path + "?" + r.URL.RawQuery
			<-r.Context().Done()
			return nil, r.Context().Err()
		})}))
	}

	manager := NewManager(ManagerConfig{
		Channels: config.ChannelsConfig{{
			Name:       "NHK",
			Type:       "GR",
			Channel:    "27",
			IsDisabled: &no,
			Routes: []config.ChannelRouteConfig{
				{Id: "remote", Remote: "living", Type: "GR", Channel: "27", IsDisabled: &no},
			},
		}},
		ProgramUpdater: func(string) ProgramUpdater { return &streamtest.RecordingProgramUpdater{} },
		Remotes:        config.RemotesConfig{{Name: "living", URL: "http://remote.local/api"}},
	})

	ctx, cancel := context.WithCancel(context.Background())
	manager.StartRemoteProgramEventSync(ctx)
	select {
	case request := <-requests:
		if request != "/api/events/stream?" {
			t.Fatalf("event sync request = %q, want one unfiltered stream", request)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for remote event sync request")
	}

	session, err := manager.GetOrCreate(context.Background(), "GR", "27", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := session.(*remote.Session); !ok {
		t.Fatalf("session type = %T, want *remote.Session", session)
	}
	select {
	case request := <-requests:
		t.Fatalf("unexpected additional event sync request after session creation: %q", request)
	case <-time.After(50 * time.Millisecond):
	}

	cancel()
	if err := manager.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestChannelStreamRawTS(t *testing.T) {
	devices := &fakeTunerDeviceRecorder{}
	manager := testManager(t, devices)
	session, err := manager.GetOrCreate(context.Background(), "GR", "27", "")
	if err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	if err := session.ChannelStream(context.Background(), false, &out); err != nil {
		t.Fatal(err)
	}

	if got, want := out.Len(), 2*ts.PacketSize; got != want {
		t.Fatalf("raw stream bytes = %d, want %d", got, want)
	}
	if got := devices.starts(); got != 1 {
		t.Fatalf("tuner device starts = %d, want 1", got)
	}
}

func TestChannelStreamWithoutUserContextGetsLowestPriority(t *testing.T) {
	devices := &fakeTunerDeviceRecorder{}
	manager := testManager(t, devices)
	session, err := manager.GetOrCreate(context.Background(), "GR", "27", "")
	if err != nil {
		t.Fatal(err)
	}

	ctx := run.WithJob(context.Background(), run.JobInfo{Name: "EPG Gather NID 6"})
	var out bytes.Buffer
	if err := session.ChannelStream(ctx, false, &out); err != nil {
		t.Fatal(err)
	}

	user := devices.lastDevice().lastUser()
	if user.Priority != -1 {
		t.Fatalf("tracked tuner user priority = %d, want -1", user.Priority)
	}
	if user.Agent != "EPG Gather NID 6" {
		t.Fatalf("tracked tuner user agent = %q, want %q", user.Agent, "EPG Gather NID 6")
	}
}

func TestConcurrentChannelStreamsStartOneTunerDevice(t *testing.T) {
	devices := &fakeTunerDeviceRecorder{}
	manager := testManager(t, devices)
	session, err := manager.GetOrCreate(context.Background(), "GR", "27", "")
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	var first bytes.Buffer
	var second bytes.Buffer
	wg.Add(2)
	go func() {
		defer wg.Done()
		if err := session.ChannelStream(context.Background(), false, &first); err != nil {
			t.Errorf("first stream: %v", err)
		}
	}()
	go func() {
		defer wg.Done()
		if err := session.ChannelStream(context.Background(), false, &second); err != nil {
			t.Errorf("second stream: %v", err)
		}
	}()
	wg.Wait()

	if got := devices.starts(); got != 1 {
		t.Fatalf("tuner device starts = %d, want 1", got)
	}
	if first.String() == "" || second.String() == "" {
		t.Fatalf("both subscribers should receive data: first=%q second=%q", first.String(), second.String())
	}
}

func TestDecodedStreamSharesOneTunerDevice(t *testing.T) {
	devices := &fakeTunerDeviceRecorder{}
	descramblers := &fakeDescramblerRecorder{}
	manager := testManagerWithDescrambler(t, devices, descramblers)
	session, err := manager.GetOrCreate(context.Background(), "GR", "27", "")
	if err != nil {
		t.Fatal(err)
	}

	var rawOut bytes.Buffer
	var decodedOut bytes.Buffer
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if err := session.ChannelStream(context.Background(), false, &rawOut); err != nil {
			t.Errorf("raw stream: %v", err)
		}
	}()
	go func() {
		defer wg.Done()
		if err := session.ChannelStream(context.Background(), true, &decodedOut); err != nil {
			t.Errorf("decoded stream: %v", err)
		}
	}()
	wg.Wait()

	if got := devices.starts(); got != 1 {
		t.Fatalf("tuner device starts = %d, want 1", got)
	}
	if got, want := rawOut.Len(), 2*ts.PacketSize; got != want {
		t.Fatalf("raw stream bytes = %d, want %d", got, want)
	}
	if !bytes.Equal(decodedOut.Bytes(), rawOut.Bytes()) {
		t.Fatal("decoded stream does not match passthrough descrambler output")
	}
	if got := descramblers.starts(); got != 1 {
		t.Fatalf("descrambler starts = %d, want 1", got)
	}
}

type fakeTunerDeviceRecorder struct {
	mu      sync.Mutex
	devices []*fakeTunerDevice
}

func (r *fakeTunerDeviceRecorder) NewDevice(*config.ChannelConfig) source.TunerDevice {
	r.mu.Lock()
	defer r.mu.Unlock()
	device := &fakeTunerDevice{
		done: make(chan struct{}),
	}
	r.devices = append(r.devices, device)
	return device
}

func (r *fakeTunerDeviceRecorder) starts() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	count := 0
	for _, device := range r.devices {
		count += device.startCount()
	}
	return count
}

func (r *fakeTunerDeviceRecorder) lastDevice() *fakeTunerDevice {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.devices[len(r.devices)-1]
}

func eventually(timeout time.Duration, ok func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ok() {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return ok()
}

type fakeDescramblerRecorder struct {
	mu         sync.Mutex
	startCount int
}

func (r *fakeDescramblerRecorder) NewDescrambler(string) source.Descrambler {
	return fakeDescrambler{recorder: r}
}

func (r *fakeDescramblerRecorder) starts() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.startCount
}

type fakeDescrambler struct {
	recorder *fakeDescramblerRecorder
}

func (d fakeDescrambler) Descramble(_ context.Context, src io.Reader, dst io.Writer) error {
	d.recorder.mu.Lock()
	d.recorder.startCount++
	d.recorder.mu.Unlock()

	_, err := io.Copy(dst, src)
	return err
}

type fakeTunerDevice struct {
	done   chan struct{}
	err    error
	mu     sync.Mutex
	starts int
	users  []tuner.User
}

func (d *fakeTunerDevice) AddUser(user tuner.User) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.users = append(d.users, user)
}

func (d *fakeTunerDevice) RemoveUser(string) {}

func (d *fakeTunerDevice) lastUser() tuner.User {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.users[len(d.users)-1]
}

type routeSelectingTunerManager struct {
	availableType string
	channelType   string
	channelID     string
}

func (m *routeSelectingTunerManager) NewDeviceByType(channelType string, channel *config.ChannelConfig) (tuner.Device, error) {
	if channelType != m.availableType {
		return nil, tuner.ErrTunerNotFound
	}
	m.channelType = channel.Type
	m.channelID = channel.Channel
	return &fakeTunerDevice{done: make(chan struct{})}, nil
}

type priorityCapturingTunerManager struct {
	priority int
	wait     bool
}

func (m *priorityCapturingTunerManager) NewDeviceByType(string, *config.ChannelConfig) (tuner.Device, error) {
	return &fakeTunerDevice{done: make(chan struct{})}, nil
}

func (m *priorityCapturingTunerManager) AcquireDevice(ctx context.Context, _ string, _, _ *config.ChannelConfig, wait bool) (tuner.Device, tuner.DecoderCommands, error) {
	user, _ := tuner.UserFromContext(ctx)
	m.priority = user.Priority
	m.wait = wait
	return &fakeTunerDevice{done: make(chan struct{})}, tuner.DecoderCommands{}, nil
}

type blockingTunerManager struct {
	blockChannel string
	devices      map[string]tuner.Device
	entered      chan string
	release      chan struct{}
	mu           sync.Mutex
	count        int
}

func newBlockingTunerManager(blockChannel string) *blockingTunerManager {
	return &blockingTunerManager{
		blockChannel: blockChannel,
		devices:      map[string]tuner.Device{},
		entered:      make(chan string, 8),
		release:      make(chan struct{}),
	}
}

func (m *blockingTunerManager) NewDeviceByType(string, *config.ChannelConfig) (tuner.Device, error) {
	return &fakeTunerDevice{done: make(chan struct{})}, nil
}

func (m *blockingTunerManager) AcquireDevice(ctx context.Context, _ string, requested, _ *config.ChannelConfig, _ bool) (tuner.Device, tuner.DecoderCommands, error) {
	m.mu.Lock()
	m.count++
	m.mu.Unlock()
	if requested.Channel == m.blockChannel {
		m.entered <- requested.Channel
		select {
		case <-m.release:
		case <-ctx.Done():
			return nil, tuner.DecoderCommands{}, ctx.Err()
		}
	}
	if device := m.devices[requested.Channel]; device != nil {
		return device, tuner.DecoderCommands{}, nil
	}
	return &fakeTunerDevice{done: make(chan struct{})}, tuner.DecoderCommands{}, nil
}

func (m *blockingTunerManager) waitEntered(t *testing.T, channel string) {
	t.Helper()
	select {
	case got := <-m.entered:
		if got != channel {
			t.Fatalf("entered channel = %q, want %q", got, channel)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for channel %q acquisition", channel)
	}
}

func (m *blockingTunerManager) releaseBlocked() {
	close(m.release)
}

func (m *blockingTunerManager) acquireCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.count
}

type fakeTunerManager struct {
	decoderCommand string
	devices        *fakeTunerDeviceRecorder
}

func (m fakeTunerManager) NewDeviceByType(_ string, channel *config.ChannelConfig) (tuner.Device, error) {
	return m.devices.NewDevice(channel), nil
}

func (m fakeTunerManager) DecoderCommandByType(string) string {
	return m.decoderCommand
}

type slowTunerManager struct {
	delay time.Duration
	mu    sync.Mutex
	count int
}

func (m *slowTunerManager) NewDeviceByType(string, *config.ChannelConfig) (tuner.Device, error) {
	m.mu.Lock()
	m.count++
	m.mu.Unlock()
	time.Sleep(m.delay)
	return &fakeTunerDevice{done: make(chan struct{})}, nil
}

func (m *slowTunerManager) acquires() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.count
}

func (d *fakeTunerDevice) Start(_ context.Context, dst io.Writer) error {
	d.mu.Lock()
	d.starts++
	d.mu.Unlock()
	go func() {
		time.Sleep(10 * time.Millisecond)
		_, err := dst.Write(streamtest.TestPacket(0x0100, 0))
		if err == nil {
			time.Sleep(20 * time.Millisecond)
			_, err = dst.Write(streamtest.TestPacket(0x0100, 1))
		}
		d.mu.Lock()
		d.err = err
		d.mu.Unlock()
		close(d.done)
	}()
	return nil
}

func (d *fakeTunerDevice) Stop(context.Context) error {
	return nil
}

func (d *fakeTunerDevice) Done() <-chan struct{} {
	return d.done
}

func (d *fakeTunerDevice) Err() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.err
}

func (d *fakeTunerDevice) startCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.starts
}

type fakeLiveTunerManager struct {
	device *fakeLiveTunerDevice
}

func (m fakeLiveTunerManager) NewDeviceByType(string, *config.ChannelConfig) (tuner.Device, error) {
	return m.device, nil
}

type fakeLiveTunerDevice struct {
	cancel context.CancelFunc
	done   chan struct{}
	err    error
	mu     sync.Mutex
	starts int
	stops  int
}

func (d *fakeLiveTunerDevice) Start(ctx context.Context, dst io.Writer) error {
	d.mu.Lock()
	d.starts++
	deviceCtx, cancel := context.WithCancel(ctx)
	d.cancel = cancel
	d.done = make(chan struct{})
	d.mu.Unlock()

	go func() {
		defer close(d.done)
		for {
			select {
			case <-deviceCtx.Done():
				return
			default:
			}
			if _, err := dst.Write([]byte("ts")); err != nil && !errors.Is(err, io.ErrClosedPipe) {
				d.mu.Lock()
				d.err = err
				d.mu.Unlock()
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	return nil
}

func (d *fakeLiveTunerDevice) Stop(context.Context) error {
	d.mu.Lock()
	d.stops++
	cancel := d.cancel
	d.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return nil
}

func (d *fakeLiveTunerDevice) Done() <-chan struct{} {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.done
}

func (d *fakeLiveTunerDevice) Err() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.err
}

func (d *fakeLiveTunerDevice) startCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.starts
}

func (d *fakeLiveTunerDevice) stopCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.stops
}

func TestStoredEPGDoesNotCheckOrAcquireRemoteTuner(t *testing.T) {
	previous := newRemoteClient
	t.Cleanup(func() { newRemoteClient = previous })
	calls := 0
	newRemoteClient = func(cfg config.RemoteConfig) *remote.Client {
		return remote.NewClient(cfg, remote.WithHTTPClient(&http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			if r.URL.Path != "/api/programs" || r.Method != http.MethodGet {
				t.Errorf("stored EPG accessed tuner/stream: %s %s", r.Method, r.URL.Path)
				return streamtest.StringResponse(http.StatusServiceUnavailable, ""), nil
			}
			return streamtest.StringResponse(http.StatusOK, `[]`), nil
		})}))
	}
	manager := NewManager(ManagerConfig{Channels: config.ChannelsConfig{{Type: "CUSTOM", Channel: "A", Routes: []config.ChannelRouteConfig{{Remote: "remote", Type: "GR", Channel: "27"}}}}, Remotes: config.RemotesConfig{{Name: "remote", URL: "http://remote.local/api"}}})
	adapter := NewEPGGatherAdapter(manager)
	source, err := adapter.OpenSchedule(t.Context(), "CUSTOM", "A")
	if err != nil || !source.IsStored() {
		t.Fatalf("open stored: stored=%v err=%v", source.IsStored(), err)
	}
	if _, err := source.List(t.Context(), 4, 101); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("requests=%d", calls)
	}
	if manager.HasSession("CUSTOM", "A") {
		t.Fatal("stored synchronization allocated a session")
	}
}

type recordingEPGAllocator struct {
	routeSelectingTunerManager
	waits []bool
}

func (m *recordingEPGAllocator) AcquireDevice(_ context.Context, _ string, _ *config.ChannelConfig, _ *config.ChannelConfig, wait bool) (tuner.Device, tuner.DecoderCommands, error) {
	m.waits = append(m.waits, wait)
	return nil, tuner.DecoderCommands{}, tuner.ErrTunerUnavailable
}

func TestEPGAcquisitionWaitIsModeSpecific(t *testing.T) {
	for _, wait := range []bool{true, false} {
		devices := &recordingEPGAllocator{}
		manager := NewManager(ManagerConfig{Channels: config.ChannelsConfig{{Type: "GR", Channel: "27"}}, TunerManager: devices})
		adapter := NewEPGGatherAdapter(manager)
		adapter.WaitForTuner = wait
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		_, err := adapter.OpenSchedule(ctx, "GR", "27")
		cancel()
		if err == nil || len(devices.waits) == 0 || devices.waits[0] {
			t.Fatalf("wait=%v acquisitions=%v err=%v", wait, devices.waits, err)
		}
		if wait && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("waiting acquisition: %v", err)
		}
		if !wait && !errors.Is(err, tuner.ErrTunerUnavailable) {
			t.Fatalf("nonblocking acquisition: %v", err)
		}
	}
}

func TestEPGSubscriptionPreservesPriority(t *testing.T) {
	for _, explicit := range []bool{false, true} {
		t.Run(map[bool]string{false: "background", true: "explicit"}[explicit], func(t *testing.T) {
			previous := newRemoteClient
			t.Cleanup(func() { newRemoteClient = previous })
			var priority string
			newRemoteClient = func(cfg config.RemoteConfig) *remote.Client {
				return remote.NewClient(cfg, remote.WithHTTPClient(&http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
					if r.Method == http.MethodGet {
						priority = r.Header.Get("X-Mirakurun-Priority")
					}
					return streamtest.StringResponse(http.StatusOK, ""), nil
				})}))
			}
			manager := NewManager(ManagerConfig{
				Channels: config.ChannelsConfig{{Type: "BS4K", Channel: "45328", Transport: config.TransportTLV, Routes: []config.ChannelRouteConfig{{Remote: "pix", Type: "BS4K", Channel: "45328"}}}},
				Remotes:  config.RemotesConfig{{Name: "pix", URL: "http://remote.local/api"}},
			})
			acquireCtx, cancelAcquire := context.WithCancel(t.Context())
			source, err := NewEPGGatherAdapter(manager).OpenSchedule(acquireCtx, "BS4K", "45328")
			cancelAcquire()
			if err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			want := "-1"
			if explicit {
				ctx = tuner.WithUser(ctx, tuner.User{ID: "explicit", Priority: 42})
				want = "42"
			}
			if err := source.Collect(ctx, func(model.ScheduleUpdate) error { return nil }, nil); err != nil {
				t.Fatal(err)
			}
			if priority != want {
				t.Fatalf("stream priority=%q, want %q", priority, want)
			}
		})
	}
}

func (s fakeDeadSession) ScheduleSource() schedule.Source {
	return schedule.LiveSource(s.CollectSchedule)
}

// This wrapper deliberately has no remote.Session concrete type. Mixed-route
// acquisition must use the selected session's declared schedule source.
type storedScheduleSession struct{ fakeDeadSession }

func (storedScheduleSession) ScheduleSource() schedule.Source {
	return schedule.StoredSource(func(_ context.Context, nid, sid uint16) ([]model.Event, error) {
		return []model.Event{{Key: model.ServiceKey{NetworkID: nid, ServiceID: sid}, EventID: 42}}, nil
	})
}

func TestEPGSelectedSessionDeclaresStoredSource(t *testing.T) {
	manager := NewManager(ManagerConfig{Channels: config.ChannelsConfig{{Type: "GR", Channel: "27"}}})
	manager.registry.sessions[sessionKey{typ: "GR", channel: "27", transport: config.TransportTS}] = sessionEntry{session: storedScheduleSession{}}
	adapter := NewEPGGatherAdapter(manager)
	if adapter.StoredEPG("GR", "27") {
		t.Fatal("test requires session acquisition")
	}
	source, err := adapter.OpenSchedule(t.Context(), "GR", "27")
	if err != nil {
		t.Fatal(err)
	}
	if !source.IsStored() {
		t.Fatal("selected session's stored source was lost")
	}
	events, err := source.List(t.Context(), 4, 101)
	if err != nil || len(events) != 1 || events[0].EventID != 42 || events[0].Key.NetworkID != 4 || events[0].Key.ServiceID != 101 {
		t.Fatalf("events=%v err=%v", events, err)
	}
}

func (storedScheduleSession) Alive() bool { return true }

// remoteRoutesManager serves GR/27 from remotes a and b, in that order, and
// answers each availability check with the remote's current status.
func remoteRoutesManager(t *testing.T, status func(host string) int, open func(host string, r *http.Request) io.ReadCloser, more ...config.ChannelConfig) *Manager {
	t.Helper()
	previous := newRemoteClient
	t.Cleanup(func() { newRemoteClient = previous })
	newRemoteClient = func(cfg config.RemoteConfig) *remote.Client {
		return remote.NewClient(cfg, remote.WithHTTPClient(&http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			response := streamtest.StringResponse(status(r.URL.Host), "")
			if r.Method == http.MethodGet && response.StatusCode == http.StatusOK {
				response.Body = open(r.URL.Host, r)
			}
			return response, nil
		})}))
	}
	return NewManager(ManagerConfig{
		Channels: append(config.ChannelsConfig{{Type: "GR", Channel: "27", Routes: []config.ChannelRouteConfig{{Remote: "a", Type: "GR", Channel: "27"}, {Remote: "b", Type: "GR", Channel: "27"}}}}, more...),
		Remotes:  config.RemotesConfig{{Name: "a", URL: "http://a/api"}, {Name: "b", URL: "http://b/api"}},
	})
}

func TestRemoteSessionReselectsRouteAfterLastUse(t *testing.T) {
	for _, decode := range []bool{false, true} {
		t.Run(map[bool]string{false: "raw", true: "decoded"}[decode], func(t *testing.T) {
			var busy atomic.Bool
			packet := streamtest.TestPacket(0x0100, 1)
			manager := remoteRoutesManager(t, func(host string) int {
				if host == "a" && busy.Load() {
					return http.StatusServiceUnavailable
				}
				return http.StatusOK
			}, func(string, *http.Request) io.ReadCloser { return io.NopCloser(bytes.NewReader(packet)) })
			for _, want := range []string{"a", "b", "a"} {
				busy.Store(want == "b")
				session, err := manager.GetOrCreate(t.Context(), "GR", "27", "")
				if err != nil {
					t.Fatal(err)
				}
				if got := session.(*remote.Session).Input().(source.RemoteInput).RemoteName(); got != want {
					t.Fatalf("remote = %s, want %s", got, want)
				}
				if err := session.ChannelStream(t.Context(), decode, io.Discard); err != nil {
					t.Fatal(err)
				}
				if manager.HasSession("GR", "27") {
					t.Fatal("idle remote session stayed registered")
				}
			}
		})
	}
}

func TestRemoteSessionStaysWhileAnotherStreamUsesIt(t *testing.T) {
	manager := remoteRoutesManager(t, func(string) int { return http.StatusOK }, func(_ string, r *http.Request) io.ReadCloser {
		body, w := io.Pipe()
		context.AfterFunc(r.Context(), func() { _ = w.CloseWithError(r.Context().Err()) })
		return body
	})
	session, err := manager.GetOrCreate(t.Context(), "GR", "27", "")
	if err != nil {
		t.Fatal(err)
	}
	stream := func(decode bool) (context.CancelFunc, <-chan error) {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- session.ChannelStream(ctx, decode, io.Discard) }()
		return cancel, done
	}
	stopDecoded, decodedDone := stream(true)
	stopRaw, rawDone := stream(false)
	time.Sleep(20 * time.Millisecond)
	stopRaw()
	if err := <-rawDone; err != nil {
		t.Fatal(err)
	}
	if got, ok := manager.GetExisting("GR", "27"); !ok || got != session {
		t.Fatal("session was dropped while its decoded stream was in use")
	}
	stopDecoded()
	if err := <-decodedDone; err != nil {
		t.Fatal(err)
	}
	if manager.HasSession("GR", "27") {
		t.Fatal("session outlived its last stream")
	}
}

func TestJoinedCreateRetriesWhenItsCreatorLeaves(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	manager := remoteRoutesManager(t, func(string) int {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
			return http.StatusInternalServerError
		}
		return http.StatusOK
	}, func(string, *http.Request) io.ReadCloser { return http.NoBody })
	creatorCtx, leave := context.WithCancel(t.Context())
	creatorDone := make(chan error, 1)
	go func() {
		_, err := manager.GetOrCreate(creatorCtx, "GR", "27", "")
		creatorDone <- err
	}()
	<-entered
	joinedDone := make(chan error, 1)
	go func() {
		_, err := manager.GetOrCreate(t.Context(), "GR", "27", "")
		joinedDone <- err
	}()
	time.Sleep(20 * time.Millisecond) // let it join the create
	leave()
	close(release)
	if err := <-creatorDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("creator: %v", err)
	}
	if err := <-joinedDone; err != nil {
		t.Fatalf("joined request failed with its creator: %v", err)
	}
}

func TestNonWaitingRequestDoesNotJoinWaitingOne(t *testing.T) {
	manager := remoteRoutesManager(t, func(string) int { return http.StatusServiceUnavailable }, nil)
	ctx, cancel := context.WithCancel(t.Context())
	waiting := make(chan error, 1)
	go func() {
		_, err := manager.getOrCreateSignaling(ctx, "GR", "27", true)
		waiting <- err
	}()
	time.Sleep(20 * time.Millisecond)
	requestCtx, cancelRequest := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelRequest()
	if _, err := manager.GetOrCreate(requestCtx, "GR", "27", ""); !errors.Is(err, tuner.ErrTunerUnavailable) {
		t.Fatalf("request: %v", err)
	}
	cancel()
	if err := <-waiting; !errors.Is(err, context.Canceled) {
		t.Fatalf("waiting: %v", err)
	}
}

// mixedTransportManager serves BS4K/1 as TLV from remote a and TS from b.
func mixedTransportManager(t *testing.T, status func(host string) int) *Manager {
	t.Helper()
	return remoteRoutesManager(t, status, nil, config.ChannelConfig{Type: "BS4K", Channel: "1", Routes: []config.ChannelRouteConfig{
		{Remote: "a", Type: "BS4K", Channel: "1", Transport: config.TransportTLV},
		{Remote: "b", Type: "BS4K", Channel: "1", Transport: config.TransportTS},
	}})
}

func TestMixedTransportSelection(t *testing.T) {
	for _, tc := range []struct {
		name, transport string
		a, b            int
		want            string
		err             error
	}{
		{"prefers the first route", "", 200, 200, config.TransportTLV, nil},
		{"falls back when busy", "", 503, 200, config.TransportTS, nil},
		{"falls back when broken", "", 500, 200, config.TransportTS, nil},
		{"explicit ts", config.TransportTS, 200, 200, config.TransportTS, nil},
		{"explicit tlv never falls back", config.TransportTLV, 503, 200, "", ErrTunerUnavailable},
		{"busy wins over missing", "", 503, 404, "", ErrTunerUnavailable},
		{"missing everywhere", "", 404, 404, "", ErrChannelNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manager := mixedTransportManager(t, func(host string) int {
				if host == "a" {
					return tc.a
				}
				return tc.b
			})
			session, err := manager.GetOrCreate(t.Context(), "BS4K", "1", tc.transport)
			if !errors.Is(err, tc.err) {
				t.Fatalf("err = %v, want %v", err, tc.err)
			}
			if err == nil && session.Transport() != tc.want {
				t.Fatalf("transport = %q, want %q", session.Transport(), tc.want)
			}
		})
	}
	t.Run("format the channel lacks", func(t *testing.T) {
		manager := remoteRoutesManager(t, func(string) int { return http.StatusOK }, nil)
		if _, err := manager.GetOrCreate(t.Context(), "GR", "27", config.TransportTLV); !errors.Is(err, ErrChannelNotFound) {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestMixedTransportSessionsCoexistAndReturnToTLV(t *testing.T) {
	var busy atomic.Bool
	busy.Store(true)
	manager := mixedTransportManager(t, func(host string) int {
		if host == "a" && busy.Load() {
			return http.StatusServiceUnavailable
		}
		return http.StatusOK
	})
	fallback, err := manager.GetOrCreate(t.Context(), "BS4K", "1", "")
	if err != nil || fallback.Transport() != config.TransportTS {
		t.Fatalf("fallback = %v, %v", fallback, err)
	}
	if manager.HasSession("BS4K", "1") {
		t.Fatal("a TS session counted as the channel's signaling source")
	}
	busy.Store(false)
	preferred, err := manager.GetOrCreate(t.Context(), "BS4K", "1", "")
	if err != nil || preferred.Transport() != config.TransportTLV {
		t.Fatalf("preferred = %v, %v", preferred, err)
	}
	if got, ok := manager.GetExisting("BS4K", "1"); !ok || got != fallback {
		t.Fatal("the TS session did not stay open beside the TLV one")
	}
}

func TestSignalingStaysOnTLV(t *testing.T) {
	manager := mixedTransportManager(t, func(host string) int {
		if host == "a" {
			return http.StatusServiceUnavailable
		}
		return http.StatusOK
	})
	if _, err := manager.getOrCreateSignaling(t.Context(), "BS4K", "1", false); !errors.Is(err, ErrTunerUnavailable) {
		t.Fatalf("signaling err = %v", err)
	}
	if err := manager.CheckAvailable(t.Context(), "BS4K", "1", ""); err != nil {
		t.Fatalf("any format: %v", err)
	}
	if err := manager.CheckAvailable(t.Context(), "BS4K", "1", config.TransportTLV); !errors.Is(err, ErrTunerUnavailable) {
		t.Fatalf("tlv: %v", err)
	}
}

func TestJoinedCreateRetriesWithItsHigherPriority(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	// Only the job's own check, the first one, finds the tuner busy.
	manager := mixedTransportManager(t, func(host string) int {
		if host == "a" && calls.Add(1) == 1 {
			close(entered)
			<-release
			return http.StatusServiceUnavailable
		}
		return http.StatusOK
	})
	jobDone := make(chan error, 1)
	go func() {
		_, err := manager.getOrCreateSignaling(tuner.WithUser(t.Context(), tuner.User{ID: "job", Priority: -1}), "BS4K", "1", false)
		jobDone <- err
	}()
	<-entered
	type result struct {
		session Session
		err     error
	}
	viewerDone := make(chan result, 1)
	go func() {
		session, err := manager.GetOrCreate(tuner.WithUser(t.Context(), tuner.User{ID: "viewer"}), "BS4K", "1", "")
		viewerDone <- result{session, err}
	}()
	time.Sleep(20 * time.Millisecond) // let it join the create
	close(release)
	if err := <-jobDone; !errors.Is(err, ErrTunerUnavailable) {
		t.Fatalf("job: %v", err)
	}
	if got := <-viewerDone; got.err != nil || got.session.Transport() != config.TransportTLV {
		t.Fatalf("viewer = %v, %v", got.session, got.err)
	}
}

func TestOnlySignalingFormatUpdatesEvents(t *testing.T) {
	manager := mixedTransportManager(t, nil)
	manager.eitUpdater = &streamtest.RecordingProgramUpdater{}
	for key, want := range map[sessionKey]bool{
		{typ: "BS4K", channel: "1", transport: config.TransportTLV}: true,
		{typ: "BS4K", channel: "1", transport: config.TransportTS}:  false,
		{typ: "GR", channel: "27", transport: config.TransportTS}:   true,
	} {
		if events, _ := manager.updatersFor(key); (events != nil) != want {
			t.Errorf("%+v: updates events = %v, want %v", key, events != nil, want)
		}
	}
}

// The remote answers streams with the tuner user "upstream-1" and lists tuners.
func remoteTunersManager(t *testing.T, transport, tuners string, events bool) *Manager {
	t.Helper()
	previous := newRemoteClient
	t.Cleanup(func() { newRemoteClient = previous })
	newRemoteClient = func(cfg config.RemoteConfig) *remote.Client {
		return remote.NewClient(cfg, remote.WithHTTPClient(&http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			switch {
			case r.URL.Path == "/api/tuners":
				return streamtest.StringResponse(http.StatusOK, tuners), nil
			case r.URL.Path == "/api/events/stream":
				if !events {
					return streamtest.StringResponse(http.StatusNotFound, ""), nil
				}
				<-r.Context().Done()
				return nil, r.Context().Err()
			}
			response := streamtest.StringResponse(http.StatusOK, "")
			response.Header = http.Header{"X-Mirakurun-Tuner-User-Id": {"upstream-1"}}
			if r.Method == http.MethodGet {
				body, writer := io.Pipe()
				context.AfterFunc(r.Context(), func() { _ = writer.CloseWithError(r.Context().Err()) })
				response.Body = body
			}
			return response, nil
		})}))
	}
	return NewManager(ManagerConfig{
		Channels: config.ChannelsConfig{{Type: "GR", Channel: "27", Routes: []config.ChannelRouteConfig{{Remote: "a", Type: "SKY", Channel: "C1", Transport: transport}}}},
		Remotes:  config.RemotesConfig{{Name: "a", URL: "http://a/api"}},
	})
}

func TestRemoteTunerStatusesShowLocalUsers(t *testing.T) {
	tests := []struct {
		name, tuners string
		events       bool
		want         []string // tuner name, channel and users of each tuner
	}{
		{"upstream user", `[{"index":0,"name":"t0","types":["SKY"],"isUsing":true,"users":[{"id":"other","streamSetting":{"channel":{"type":"SKY","channel":"C1"}}}]},{"index":1,"name":"t1","types":["SKY"],"isUsing":true,"users":[{"id":"upstream-1"}]}]`, true, []string{"t0 C1 0", "t1 C1 1"}},
		{"channel of the users", `[{"index":0,"name":"t0","types":["SKY"],"isUsing":true,"users":[{"id":"x","streamSetting":{"channel":{"type":"SKY","channel":"C2"}}}]},{"index":1,"name":"t1","types":["SKY"],"isUsing":true,"users":[{"id":"y","streamSetting":{"channel":{"type":"SKY","channel":"C1"}}}]}]`, true, []string{"t0 C2 0", "t1 C1 1"}},
		{"only tuner, polled", `[{"index":0,"name":"t0","types":["SKY"],"isAvailable":true,"isFree":true}]`, false, []string{"t0 C1 1"}},
		{"only tuner, faulty", `[{"index":0,"name":"t0","types":["SKY"],"isAvailable":true,"isFault":true}]`, false, []string{"t0  0", " C1 1"}},
		{"only tuner, known free", `[{"index":0,"name":"t0","types":["SKY"],"isAvailable":true,"isFree":true}]`, true, []string{"t0  0", " C1 1"}},
		{"unlisted tuner", `[{"index":0,"name":"t0","types":["SKY"],"isUsing":true,"currentChannelType":"SKY","currentChannel":"C2"}]`, true, []string{"t0 C2 0", " C1 1"}},
		{"undecidable", `[{"index":0,"name":"t0","types":["SKY"],"isAvailable":true,"isUsing":true},{"index":1,"name":"t1","types":["SKY"],"isAvailable":true,"isUsing":true}]`, false, []string{"t0  0", "t1  0", " C1 1"}},
	}
	for _, tt := range tests {
		for _, transport := range []string{config.TransportTS, config.TransportTLV} {
			t.Run(tt.name+" "+transport, func(t *testing.T) {
				manager := remoteTunersManager(t, transport, tt.tuners, tt.events)
				manager.StartRemoteProgramEventSync(t.Context())
				ctx, cancel := context.WithCancel(tuner.WithUser(t.Context(), tuner.User{ID: "viewer"}))
				session, err := manager.GetOrCreate(ctx, "GR", "27", "")
				if err != nil {
					t.Fatal(err)
				}
				done := make(chan struct{})
				go func() {
					defer close(done)
					_ = session.ChannelStream(ctx, false, io.Discard)
				}()
				var got []string
				deadline := time.Now().Add(2 * time.Second)
				for !slices.Equal(got, tt.want) && time.Now().Before(deadline) {
					time.Sleep(5 * time.Millisecond)
					got = nil
					for _, item := range manager.RemoteTunerStatuses(ctx) {
						got = append(got, fmt.Sprintf("%s %s %d", item.Status.Name, item.Status.CurrentChannel, len(item.Status.Users)))
						if len(item.Status.Users) > 0 && (!item.Status.IsUsing || item.Status.IsFree) {
							t.Errorf("tuner with a user is not in use: %+v", item.Status)
						}
					}
				}
				if !slices.Equal(got, tt.want) {
					t.Errorf("tuners = %q, want %q", got, tt.want)
				}
				cancel()
				<-done
				for _, item := range manager.RemoteTunerStatuses(t.Context()) {
					if len(item.Status.Users) != 0 || item.Status.Name == "" {
						t.Errorf("tuner kept its user after the stream: %+v", item.Status)
					}
				}
			})
		}
	}
}
