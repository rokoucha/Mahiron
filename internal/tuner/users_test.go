package tuner

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/21S1298001/mahiron/internal/config"
)

type userTrackingDevice interface {
	AddUser(User)
	RemoveUser(string)
}

func newSingleTunerManager() (*Manager, *config.ChannelConfig) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "only", Types: []string{"GR"}, Command: "true"},
	}})
	return mgr, &config.ChannelConfig{Type: "GR", Channel: "27"}
}

// acquireAttached reserves the only tuner for user and attaches it, the way a
// stream request does.
func acquireAttached(t *testing.T, mgr *Manager, channel *config.ChannelConfig, user User) Device {
	t.Helper()
	device, _, err := mgr.AcquireDevice(WithUser(context.Background(), user), "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	device.(userTrackingDevice).AddUser(user)
	return device
}

func TestSetUserPriorityRaisesProtection(t *testing.T) {
	mgr, channel := newSingleTunerManager()
	viewer := User{ID: "viewer", Priority: 0}
	defer mgr.UserRegistry().Register(viewer)()
	device := acquireAttached(t, mgr, channel, viewer)
	defer func() { _ = device.Stop(context.Background()) }()

	if err := mgr.SetUserPriority("viewer", 2); err != nil {
		t.Fatal(err)
	}
	requestCtx := WithUser(context.Background(), User{ID: "request", Priority: 1})
	if _, _, err := mgr.AcquireDevice(requestCtx, "GR", channel, channel, false); !errors.Is(err, ErrTunerUnavailable) {
		t.Fatalf("acquire error = %v, want ErrTunerUnavailable", err)
	}
	status, _ := mgr.Status(0)
	if len(status.Users) != 1 || status.Users[0].Priority != 2 {
		t.Fatalf("status users = %+v, want priority 2", status.Users)
	}
}

func TestSetUserPriorityLowersProtectionAndWakesWaiters(t *testing.T) {
	mgr, channel := newSingleTunerManager()
	recorder := User{ID: "recorder", Priority: 2}
	defer mgr.UserRegistry().Register(recorder)()
	held := acquireAttached(t, mgr, channel, recorder)
	defer func() { _ = held.Stop(context.Background()) }()

	ctx, cancel := context.WithTimeout(WithUser(context.Background(), User{ID: "request", Priority: 1}), 5*time.Second)
	defer cancel()
	type result struct {
		device Device
		err    error
	}
	done := make(chan result, 1)
	go func() {
		device, _, err := mgr.AcquireDevice(ctx, "GR", channel, channel, true)
		done <- result{device, err}
	}()
	select {
	case got := <-done:
		t.Fatalf("waiting acquire returned before the priority dropped: %v", got.err)
	case <-time.After(50 * time.Millisecond):
	}

	if err := mgr.SetUserPriority("recorder", 0); err != nil {
		t.Fatal(err)
	}
	got := <-done
	if got.err != nil {
		t.Fatalf("waiting acquire error = %v", got.err)
	}
	_ = got.device.Stop(context.Background())
}

func TestSetUserPriorityRejectsUnregisteredUser(t *testing.T) {
	mgr, channel := newSingleTunerManager()
	// Attached but not registered, like an internal job or a finished request.
	device := acquireAttached(t, mgr, channel, User{ID: "internal", Priority: -1})
	defer func() { _ = device.Stop(context.Background()) }()

	if err := mgr.SetUserPriority("internal", 3); !errors.Is(err, ErrUserNotFound) {
		t.Fatalf("SetUserPriority error = %v, want ErrUserNotFound", err)
	}
	release := mgr.UserRegistry().Register(User{ID: "finished", Priority: 0})
	release()
	if err := mgr.SetUserPriority("finished", 3); !errors.Is(err, ErrUserNotFound) {
		t.Fatalf("SetUserPriority after release error = %v, want ErrUserNotFound", err)
	}
}

func TestChangedPriorityIsNotRevertedByStaleContext(t *testing.T) {
	mgr, channel := newSingleTunerManager()
	viewer := User{ID: "viewer", Priority: 0}
	defer mgr.UserRegistry().Register(viewer)()
	device := acquireAttached(t, mgr, channel, viewer)
	defer func() { _ = device.Stop(context.Background()) }()

	if err := mgr.SetUserPriority("viewer", 2); err != nil {
		t.Fatal(err)
	}
	// The same request attaches again with the priority it was opened with.
	device.(userTrackingDevice).AddUser(viewer)
	status, _ := mgr.Status(0)
	if len(status.Users) != 1 || status.Users[0].Priority != 2 {
		t.Fatalf("status users = %+v, want priority 2", status.Users)
	}
	requestCtx := WithUser(context.Background(), User{ID: "request", Priority: 1})
	if _, _, err := mgr.AcquireDevice(requestCtx, "GR", channel, channel, false); !errors.Is(err, ErrTunerUnavailable) {
		t.Fatalf("acquire error = %v, want ErrTunerUnavailable", err)
	}
}

func TestSetUserPriorityUpdatesReservationBeforeAttach(t *testing.T) {
	mgr, channel := newSingleTunerManager()
	creator := User{ID: "creator", Priority: 2}
	defer mgr.UserRegistry().Register(creator)()
	if _, _, err := mgr.AcquireDevice(WithUser(context.Background(), creator), "GR", channel, channel, false); err != nil {
		t.Fatal(err)
	}

	if err := mgr.SetUserPriority("creator", 0); err != nil {
		t.Fatal(err)
	}
	requestCtx := WithUser(context.Background(), User{ID: "request", Priority: 1})
	grabbed, _, err := mgr.AcquireDevice(requestCtx, "GR", channel, channel, false)
	if err != nil {
		t.Fatalf("acquire after lowering the reservation error = %v", err)
	}
	_ = grabbed.Stop(context.Background())
}

func TestRequestPriorityResolvesFromRegistry(t *testing.T) {
	mgr, channel := newSingleTunerManager()
	device := acquireAttached(t, mgr, channel, User{ID: "viewer", Priority: 1})
	defer func() { _ = device.Stop(context.Background()) }()

	request := User{ID: "request", Priority: 0}
	defer mgr.UserRegistry().Register(request)()
	if err := mgr.SetUserPriority("request", 2); err != nil {
		t.Fatal(err)
	}
	if err := mgr.CheckAvailable(WithUser(context.Background(), request), "GR"); err != nil {
		t.Fatalf("CheckAvailable error = %v, want nil", err)
	}
	grabbed, _, err := mgr.AcquireDevice(WithUser(context.Background(), request), "GR", channel, channel, false)
	if err != nil {
		t.Fatalf("acquire with the changed priority error = %v", err)
	}
	_ = grabbed.Stop(context.Background())
}

func TestChangedPriorityOutlivesReservingUser(t *testing.T) {
	mgr, channel := newSingleTunerManager()
	recorder := User{ID: "recorder", Priority: 2}
	defer mgr.UserRegistry().Register(recorder)()
	device := acquireAttached(t, mgr, channel, recorder)
	defer func() { _ = device.Stop(context.Background()) }()

	if err := mgr.SetUserPriority("recorder", 0); err != nil {
		t.Fatal(err)
	}
	// While the tuner stops after its last user, the reservation counts again;
	// it must carry the changed priority, not the one the stream opened with.
	device.(userTrackingDevice).RemoveUser("recorder")
	requestCtx := WithUser(context.Background(), User{ID: "request", Priority: 1})
	grabbed, _, err := mgr.AcquireDevice(requestCtx, "GR", channel, channel, false)
	if err != nil {
		t.Fatalf("acquire error = %v, want the lowered reservation to yield", err)
	}
	_ = grabbed.Stop(context.Background())
}
