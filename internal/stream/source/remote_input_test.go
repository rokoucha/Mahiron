package source

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/21S1298001/mahiron/internal/config"
	"github.com/21S1298001/mahiron/internal/tuner"
)

// priorityRemoteClient serves one blocking upstream stream that reports
// upstream user "up-1", and records the priority changes sent upstream.
type priorityRemoteClient struct {
	mu          sync.Mutex
	opened      []int
	sent        []int
	unsupported bool
	failures    int
}

func (*priorityRemoteClient) CheckAvailableForRoute(context.Context, string, string) error {
	return nil
}

func (c *priorityRemoteClient) ChannelStream(ctx context.Context, _, _ string, _ bool, _ io.Writer) error {
	user, _ := tuner.UserFromContext(ctx)
	c.mu.Lock()
	c.opened = append(c.opened, user.Priority)
	c.mu.Unlock()
	ReportUpstreamUser(ctx, UpstreamUser{ID: "up-1", Server: "Mahiron/test"})
	<-ctx.Done()
	return nil
}

func (c *priorityRemoteClient) SetUpstreamUserPriority(_ context.Context, user UpstreamUser, priority int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.unsupported {
		c.sent = append(c.sent, priority)
		return ErrUpstreamPriorityUnsupported
	}
	if c.failures > 0 {
		c.failures--
		return errors.New("temporary upstream failure")
	}
	if user.ID != "up-1" {
		panic("unexpected upstream user " + user.ID)
	}
	c.sent = append(c.sent, priority)
	return nil
}

func (c *priorityRemoteClient) snapshot() (opened, sent []int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]int(nil), c.opened...), append([]int(nil), c.sent...)
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// attach keeps user attached to input until the returned detach is called,
// optionally opening the upstream like the subscriber that starts the ingest.
func attach(input *remoteInput, user tuner.User, subscribe bool) (detach func()) {
	ctx, cancel := context.WithCancel(tuner.WithUser(context.Background(), user))
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = input.WithUser(ctx, func(ctx context.Context) error {
			if subscribe {
				return input.Subscribe(ctx, StreamRaw, io.Discard)
			}
			<-ctx.Done()
			return nil
		})
	}()
	return func() {
		cancel()
		<-done
	}
}

func TestRemoteInputUpstreamFollowsSessionPriority(t *testing.T) {
	manager := tuner.NewManager(&tuner.ManagerConfig{})
	registry := manager.UserRegistry()
	recorder := tuner.User{ID: "recorder", Priority: -1}
	viewer := tuner.User{ID: "viewer", Priority: 0}
	defer registry.Register(recorder)()
	defer registry.Register(viewer)()
	client := &priorityRemoteClient{}
	input := newRemoteInput(client, config.ChannelConfig{Type: "GR", Channel: "27"}, "living", registry)

	detachRecorder := attach(input, recorder, true)
	defer detachRecorder()
	waitFor(t, "upstream open", func() bool { opened, _ := client.snapshot(); return len(opened) == 1 })

	detachViewer := attach(input, viewer, false)
	waitFor(t, "joining viewer raises upstream", func() bool { _, sent := client.snapshot(); return len(sent) == 1 })
	if err := manager.SetUserPriority("viewer", 3); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "changed priority reaches upstream", func() bool { _, sent := client.snapshot(); return len(sent) == 2 })
	detachViewer()
	waitFor(t, "leaving viewer lowers upstream", func() bool { _, sent := client.snapshot(); return len(sent) == 3 })

	opened, sent := client.snapshot()
	if opened[0] != -1 {
		t.Fatalf("upstream opened with priority %d, want -1", opened[0])
	}
	if want := []int{0, 3, -1}; !equalInts(sent, want) {
		t.Fatalf("upstream priorities = %v, want %v", sent, want)
	}
	if users := input.Users(); len(users) != 1 || users[0].ID != "recorder" {
		t.Fatalf("users = %+v, want recorder only", users)
	}
}

func TestRemoteInputOpensUpstreamWithSessionPriority(t *testing.T) {
	manager := tuner.NewManager(&tuner.ManagerConfig{})
	registry := manager.UserRegistry()
	viewer := tuner.User{ID: "viewer", Priority: 2}
	recorder := tuner.User{ID: "recorder", Priority: -1}
	defer registry.Register(viewer)()
	defer registry.Register(recorder)()
	client := &priorityRemoteClient{}
	input := newRemoteInput(client, config.ChannelConfig{Type: "GR", Channel: "27"}, "living", registry)

	detachViewer := attach(input, viewer, false)
	defer detachViewer()
	waitFor(t, "viewer attached", func() bool { return len(input.Users()) == 1 })
	// The recorder's context starts the shared ingest, but the upstream must
	// carry the viewer's higher priority.
	detachRecorder := attach(input, recorder, true)
	defer detachRecorder()
	waitFor(t, "upstream open", func() bool { opened, _ := client.snapshot(); return len(opened) == 1 })
	if opened, _ := client.snapshot(); opened[0] != 2 {
		t.Fatalf("upstream opened with priority %d, want 2", opened[0])
	}
}

func TestRemoteInputStopsWhenUpstreamCannotChangePriority(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		manager := tuner.NewManager(&tuner.ManagerConfig{})
		registry := manager.UserRegistry()
		recorder := tuner.User{ID: "recorder", Priority: -1}
		defer registry.Register(recorder)()
		client := &priorityRemoteClient{unsupported: true}
		input := newRemoteInput(client, config.ChannelConfig{Type: "GR", Channel: "27"}, "living", registry)

		detachRecorder := attach(input, recorder, true)
		defer detachRecorder()
		synctest.Wait()
		if err := manager.SetUserPriority("recorder", 1); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if err := manager.SetUserPriority("recorder", 2); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if _, sent := client.snapshot(); !equalInts(sent, []int{1}) {
			t.Fatalf("upstream attempts = %v, want only the first", sent)
		}
		if users := input.Users(); len(users) != 1 || users[0].Priority != 2 {
			t.Fatalf("users = %+v, want the local priority 2", users)
		}
	})
}

func TestRemoteInputRetriesTemporaryUpstreamFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		manager := tuner.NewManager(&tuner.ManagerConfig{})
		registry := manager.UserRegistry()
		recorder := tuner.User{ID: "recorder", Priority: -1}
		defer registry.Register(recorder)()
		client := &priorityRemoteClient{failures: 2}
		input := newRemoteInput(client, config.ChannelConfig{Type: "GR", Channel: "27"}, "living", registry)

		detachRecorder := attach(input, recorder, true)
		defer detachRecorder()
		synctest.Wait()
		if err := manager.SetUserPriority("recorder", 1); err != nil {
			t.Fatal(err)
		}
		// Nothing else changes; the input must retry on its own.
		time.Sleep(upstreamPriorityRetryMin * 4)
		synctest.Wait()
		if _, sent := client.snapshot(); !equalInts(sent, []int{1}) {
			t.Fatalf("upstream priorities = %v, want 1 after retries", sent)
		}
	})
}

func equalInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
