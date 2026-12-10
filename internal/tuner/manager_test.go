package tuner

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/21S1298001/mahiron/internal/config"
)

func TestTunerManagerReservesIndividualTuners(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "first", Types: []string{"GR"}, Command: "first", Decoder: "decode-first"},
		{Name: "second", Types: []string{"GR"}, Command: "second", Decoder: "decode-second"},
	}})
	channel := &config.ChannelConfig{Type: "GR", Channel: "27"}
	first, firstDecoders, err := mgr.AcquireDevice(context.Background(), "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	second, secondDecoders, err := mgr.AcquireDevice(context.Background(), "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	if firstDecoders.Decoder != "decode-first" || secondDecoders.Decoder != "decode-second" {
		t.Fatalf("decoders = %q, %q", firstDecoders.Decoder, secondDecoders.Decoder)
	}
	if _, _, err := mgr.AcquireDevice(context.Background(), "GR", channel, channel, false); !errors.Is(err, ErrTunerUnavailable) {
		t.Fatalf("third acquire error = %v", err)
	}
	if err := first.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	reused, decoders, err := mgr.AcquireDevice(context.Background(), "GR", channel, channel, false)
	if err != nil || decoders.Decoder != "decode-first" {
		t.Fatalf("reused decoder = %q, err = %v", decoders.Decoder, err)
	}
	_ = reused.Stop(context.Background())
	_ = second.Stop(context.Background())
}

func TestTunerManagerWaitCanBeCancelled(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "only", Types: []string{"GR"}, Command: "only"},
	}})
	channel := &config.ChannelConfig{Type: "GR", Channel: "27"}
	device, _, err := mgr.AcquireDevice(context.Background(), "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, _, err := mgr.AcquireDevice(ctx, "GR", channel, channel, true); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting acquire error = %v", err)
	}
	_ = device.Stop(context.Background())
}

func TestStaleDeviceCompletionDoesNotFaultNewReservation(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "only", Types: []string{"GR"}, Command: "true"},
	}})
	channel := &config.ChannelConfig{Type: "GR", Channel: "27"}
	first, _, err := mgr.AcquireDevice(context.Background(), "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	second, _, err := mgr.AcquireDevice(context.Background(), "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}

	mgr.markFault(mgr.tuners[0], first.(*managedDevice))
	status, _ := mgr.Status(0)
	if status.IsFault || !status.IsAvailable {
		t.Fatalf("stale completion changed new reservation status: %+v", status)
	}
	_ = second.Stop(context.Background())
}

func TestFaultClearsOnReleaseAndTunerCanBeReacquired(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "only", Types: []string{"GR"}, Command: "true"},
	}})
	channel := &config.ChannelConfig{Type: "GR", Channel: "27"}
	device, _, err := mgr.AcquireDevice(context.Background(), "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	managed := device.(*managedDevice)
	mgr.markFault(mgr.tuners[0], managed)
	status, _ := mgr.Status(0)
	if !status.IsFault || status.IsAvailable {
		t.Fatalf("current device fault was not reported: %+v", status)
	}
	if err := device.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	status, _ = mgr.Status(0)
	if status.IsFault || !status.IsFree {
		t.Fatalf("fault was not cleared on release: %+v", status)
	}
	reused, _, err := mgr.AcquireDevice(context.Background(), "GR", channel, channel, false)
	if err != nil {
		t.Fatalf("reacquire after fault: %v", err)
	}
	_ = reused.Stop(context.Background())
}

func TestTunerManagerSelectsTunersRoundRobin(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "first", Types: []string{"GR"}, Command: "first", Decoder: "decode-first"},
		{Name: "second", Types: []string{"GR"}, Command: "second", Decoder: "decode-second"},
	}})
	channel := &config.ChannelConfig{Type: "GR", Channel: "27"}
	want := []string{"decode-first", "decode-second", "decode-first", "decode-second"}
	for i, expected := range want {
		device, decoders, err := mgr.AcquireDevice(context.Background(), "GR", channel, channel, false)
		if err != nil {
			t.Fatalf("acquire %d: %v", i, err)
		}
		if decoders.Decoder != expected {
			t.Fatalf("acquire %d decoder = %q, want %q", i, decoders.Decoder, expected)
		}
		if err := device.Stop(context.Background()); err != nil {
			t.Fatalf("stop %d: %v", i, err)
		}
	}
}

func TestTunerManagerHighPriorityGrabsLowPriorityTuner(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "only", Types: []string{"GR"}, Command: "true", Decoder: "decode-only"},
	}})
	channel := &config.ChannelConfig{Type: "GR", Channel: "27"}
	lowCtx := WithUser(context.Background(), User{ID: "low", Priority: 1})
	low, _, err := mgr.AcquireDevice(lowCtx, "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	low.(interface{ AddUser(User) }).AddUser(User{ID: "low", Priority: 1})

	highCtx := WithUser(context.Background(), User{ID: "high", Priority: 2})
	high, decoders, err := mgr.AcquireDevice(highCtx, "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	if decoders.Decoder != "decode-only" {
		t.Fatalf("decoder = %q, want decode-only", decoders.Decoder)
	}
	if low == high {
		t.Fatal("grabbed acquire should return a new managed device")
	}
	_ = high.Stop(context.Background())
}

func TestTunerManagerEqualPriorityCannotGrab(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "only", Types: []string{"GR"}, Command: "true"},
	}})
	channel := &config.ChannelConfig{Type: "GR", Channel: "27"}
	firstCtx := WithUser(context.Background(), User{ID: "first", Priority: 1})
	first, _, err := mgr.AcquireDevice(firstCtx, "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	first.(interface{ AddUser(User) }).AddUser(User{ID: "first", Priority: 1})

	secondCtx := WithUser(context.Background(), User{ID: "second", Priority: 1})
	if _, _, err := mgr.AcquireDevice(secondCtx, "GR", channel, channel, false); !errors.Is(err, ErrTunerUnavailable) {
		t.Fatalf("equal priority acquire error = %v, want ErrTunerUnavailable", err)
	}
	_ = first.Stop(context.Background())
}

func TestTunerManagerLowerPriorityCannotGrab(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "only", Types: []string{"GR"}, Command: "true"},
	}})
	channel := &config.ChannelConfig{Type: "GR", Channel: "27"}
	highCtx := WithUser(context.Background(), User{ID: "high", Priority: 2})
	high, _, err := mgr.AcquireDevice(highCtx, "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	high.(interface{ AddUser(User) }).AddUser(User{ID: "high", Priority: 2})

	lowCtx := WithUser(context.Background(), User{ID: "low", Priority: 1})
	if _, _, err := mgr.AcquireDevice(lowCtx, "GR", channel, channel, false); !errors.Is(err, ErrTunerUnavailable) {
		t.Fatalf("lower priority acquire error = %v, want ErrTunerUnavailable", err)
	}
	_ = high.Stop(context.Background())
}

func TestTunerManagerDefaultPriorityGrabsNegativeReservation(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "only", Types: []string{"GR"}, Command: "true"},
	}})
	channel := &config.ChannelConfig{Type: "GR", Channel: "27"}
	epgCtx := WithUser(context.Background(), User{ID: "epg", Priority: -1})
	epg, _, err := mgr.AcquireDevice(epgCtx, "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}

	viewer, _, err := mgr.AcquireDevice(context.Background(), "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	if epg == viewer {
		t.Fatal("default-priority grab should return a new managed device")
	}
	_ = viewer.Stop(context.Background())
}

func TestTunerManagerDefaultPriorityGrabsTunerHeldByNegativePriorityUser(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "only", Types: []string{"GR"}, Command: "true"},
	}})
	channel := &config.ChannelConfig{Type: "GR", Channel: "27"}
	epgCtx := WithUser(context.Background(), User{ID: "epg", Priority: -1})
	epg, _, err := mgr.AcquireDevice(epgCtx, "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	epg.(interface{ AddUser(User) }).AddUser(User{ID: "epg", Priority: -1})

	viewer, _, err := mgr.AcquireDevice(context.Background(), "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	if epg == viewer {
		t.Fatal("default-priority request should grab a tuner held only by priority -1 users")
	}
	_ = viewer.Stop(context.Background())
}

func TestTunerManagerHighestActiveUserPriorityProtectsTuner(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "only", Types: []string{"GR"}, Command: "true"},
	}})
	channel := &config.ChannelConfig{Type: "GR", Channel: "27"}
	device, _, err := mgr.AcquireDevice(context.Background(), "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	tracked := device.(interface{ AddUser(User) })
	tracked.AddUser(User{ID: "low", Priority: -1})
	tracked.AddUser(User{ID: "high", Priority: 10})

	requestCtx := WithUser(context.Background(), User{ID: "request", Priority: 5})
	if _, _, err := mgr.AcquireDevice(requestCtx, "GR", channel, channel, false); !errors.Is(err, ErrTunerUnavailable) {
		t.Fatalf("protected acquire error = %v, want ErrTunerUnavailable", err)
	}
	_ = device.Stop(context.Background())
}

func TestTunerManagerGrabsLowestPriorityCandidate(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "first", Types: []string{"GR"}, Command: "true", Decoder: "decode-first"},
		{Name: "second", Types: []string{"GR"}, Command: "true", Decoder: "decode-second"},
	}})
	channel := &config.ChannelConfig{Type: "GR", Channel: "27"}
	first, _, err := mgr.AcquireDevice(WithUser(context.Background(), User{ID: "first", Priority: 4}), "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	first.(interface{ AddUser(User) }).AddUser(User{ID: "first", Priority: 4})
	second, _, err := mgr.AcquireDevice(WithUser(context.Background(), User{ID: "second", Priority: 1}), "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	second.(interface{ AddUser(User) }).AddUser(User{ID: "second", Priority: 1})

	grabber, decoders, err := mgr.AcquireDevice(WithUser(context.Background(), User{ID: "grabber", Priority: 5}), "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	if decoders.Decoder != "decode-second" {
		t.Fatalf("grabbed decoder = %q, want decode-second", decoders.Decoder)
	}
	_ = grabber.Stop(context.Background())
	_ = first.Stop(context.Background())
}

func TestTunerManagerReservesDVBCommandTuner(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "dvb", Types: []string{"SKY"}, Command: "true", DvbDevicePath: "/dev/null", Decoder: "decode-dvb"},
	}})
	channel := &config.ChannelConfig{Type: "SKY", Channel: "JCSAT3A"}
	device, decoders, err := mgr.AcquireDevice(context.Background(), "SKY", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	if decoders.Decoder != "decode-dvb" {
		t.Fatalf("decoder = %q, want decode-dvb", decoders.Decoder)
	}
	if err := device.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestTunerManagerCheckAvailableDoesNotReserve(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "first", Types: []string{"GR"}, Command: "sleep 10"},
	}})
	if err := mgr.CheckAvailable(context.Background(), "GR"); err != nil {
		t.Fatal(err)
	}
	status, ok := mgr.Status(0)
	if !ok {
		t.Fatal("tuner status not found")
	}
	if !status.IsFree || status.IsUsing || status.PID != 0 {
		t.Fatalf("availability check reserved tuner: %+v", status)
	}
}

func TestTunerManagerKillProcess(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "first", Types: []string{"GR"}, Command: "sleep 10"},
	}})
	channel := &config.ChannelConfig{Type: "GR", Channel: "27"}
	device, _, err := mgr.AcquireDevice(context.Background(), "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	tracked := device.(interface{ AddUser(User) })
	tracked.AddUser(User{ID: "viewer"})
	if err := device.Start(context.Background(), io.Discard); err != nil {
		t.Fatal(err)
	}

	if err := mgr.KillProcess(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	status, _ := mgr.Status(0)
	if !status.IsFree || status.PID != 0 || len(status.Users) != 0 {
		t.Fatalf("unexpected status after kill: %+v", status)
	}
}

func TestTunerManagerKillProcessIdleAndMissing(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "first", Types: []string{"GR"}, Command: "sleep 1"},
	}})
	if err := mgr.KillProcess(context.Background(), 0); err != nil {
		t.Fatalf("idle kill error = %v", err)
	}
	if err := mgr.KillProcess(context.Background(), 1); !errors.Is(err, ErrTunerNotFound) {
		t.Fatalf("missing kill error = %v", err)
	}
}

func TestTunerManagerReturnsB61DecoderCommand(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "pt4k", Types: []string{"BS4K", "BS"}, Command: "true", Decoder: "b25", B61Decoder: "b61"},
		{Name: "plain", Types: []string{"BS4K"}, Command: "true"},
	}})
	channel := &config.ChannelConfig{Type: "BS4K", Channel: "101"}
	device, decoders, err := mgr.AcquireDevice(context.Background(), "BS4K", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = device.Stop(context.Background()) }()
	if decoders.Decoder != "b25" || decoders.B61Decoder != "b61" {
		t.Fatalf("decoders = %+v, want {b25 b61}", decoders)
	}
	if got := mgr.B61DecoderCommandByType("BS4K"); got != "b61" {
		t.Fatalf("B61DecoderCommandByType = %q, want b61", got)
	}
	if got := mgr.B61DecoderCommandByType("GR"); got != "" {
		t.Fatalf("B61DecoderCommandByType(GR) = %q, want empty", got)
	}
}

func TestTunerManagerReservationPriorityProtectsTunerBeforeUsersAttach(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "only", Types: []string{"GR"}, Command: "true"},
	}})
	channel := &config.ChannelConfig{Type: "GR", Channel: "27"}
	device, _, err := mgr.AcquireDevice(WithUser(context.Background(), User{ID: "creator", Priority: 2}), "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}

	requestCtx := WithUser(context.Background(), User{ID: "request", Priority: 1})
	if _, _, err := mgr.AcquireDevice(requestCtx, "GR", channel, channel, false); !errors.Is(err, ErrTunerUnavailable) {
		t.Fatalf("acquire error = %v, want ErrTunerUnavailable", err)
	}
	_ = device.Stop(context.Background())
}

func TestTunerManagerPriorityDropsWhenHighPriorityUserLeaves(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "only", Types: []string{"GR"}, Command: "true"},
	}})
	channel := &config.ChannelConfig{Type: "GR", Channel: "27"}
	device, _, err := mgr.AcquireDevice(WithUser(context.Background(), User{ID: "creator", Priority: 2}), "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	tracked := device.(interface {
		AddUser(User)
		RemoveUser(string)
	})
	tracked.AddUser(User{ID: "creator", Priority: 2})
	tracked.AddUser(User{ID: "viewer", Priority: 0})

	requestCtx := WithUser(context.Background(), User{ID: "request", Priority: 1})
	if _, _, err := mgr.AcquireDevice(requestCtx, "GR", channel, channel, false); !errors.Is(err, ErrTunerUnavailable) {
		t.Fatalf("acquire while creator attached error = %v, want ErrTunerUnavailable", err)
	}

	tracked.RemoveUser("creator")
	grabbed, _, err := mgr.AcquireDevice(requestCtx, "GR", channel, channel, false)
	if err != nil {
		t.Fatalf("acquire after creator left error = %v", err)
	}
	_ = grabbed.Stop(context.Background())
}

func TestTunerManagerWaitingAcquireWakesWhenUserLeaves(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "only", Types: []string{"GR"}, Command: "true"},
	}})
	channel := &config.ChannelConfig{Type: "GR", Channel: "27"}
	device, _, err := mgr.AcquireDevice(WithUser(context.Background(), User{ID: "creator", Priority: 2}), "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	tracked := device.(interface {
		AddUser(User)
		RemoveUser(string)
	})
	tracked.AddUser(User{ID: "creator", Priority: 2})
	tracked.AddUser(User{ID: "viewer", Priority: 0})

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
		t.Fatalf("waiting acquire returned before the creator left: %v", got.err)
	case <-time.After(50 * time.Millisecond):
	}
	tracked.RemoveUser("creator")
	got := <-done
	if got.err != nil {
		t.Fatalf("waiting acquire error = %v", got.err)
	}
	_ = got.device.Stop(context.Background())
}

func TestTunerManagerReservationPriorityHoldsUntilReservingUserAttaches(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "only", Types: []string{"GR"}, Command: "true"},
	}})
	channel := &config.ChannelConfig{Type: "GR", Channel: "27"}
	device, _, err := mgr.AcquireDevice(WithUser(context.Background(), User{ID: "creator", Priority: 2}), "GR", channel, channel, false)
	if err != nil {
		t.Fatal(err)
	}
	tracked := device.(interface {
		AddUser(User)
		RemoveUser(string)
	})
	// A request sharing the session being created attaches before its creator.
	tracked.AddUser(User{ID: "epg", Priority: -1})

	requestCtx := WithUser(context.Background(), User{ID: "request", Priority: 0})
	if _, _, err := mgr.AcquireDevice(requestCtx, "GR", channel, channel, false); !errors.Is(err, ErrTunerUnavailable) {
		t.Fatalf("acquire before creator attached error = %v, want ErrTunerUnavailable", err)
	}

	tracked.AddUser(User{ID: "creator", Priority: 2})
	tracked.RemoveUser("creator")
	grabbed, _, err := mgr.AcquireDevice(requestCtx, "GR", channel, channel, false)
	if err != nil {
		t.Fatalf("acquire after creator left error = %v", err)
	}
	_ = grabbed.Stop(context.Background())
}

func TestTunerManagerAnonymousReservationYieldsToAttachedUsers(t *testing.T) {
	mgr := NewManager(&ManagerConfig{TunersConfig: config.TunersConfig{
		{Name: "only", Types: []string{"GR"}, Command: "true"},
	}})
	channel := &config.ChannelConfig{Type: "GR", Channel: "27"}
	device, err := mgr.NewDeviceByType("GR", channel)
	if err != nil {
		t.Fatal(err)
	}
	device.(interface{ AddUser(User) }).AddUser(User{ID: "epg", Priority: -1})

	grabbed, _, err := mgr.AcquireDevice(context.Background(), "GR", channel, channel, false)
	if err != nil {
		t.Fatalf("default-priority acquire error = %v", err)
	}
	_ = grabbed.Stop(context.Background())
}
