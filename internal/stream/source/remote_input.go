package source

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/21S1298001/mahiron/internal/config"
	"github.com/21S1298001/mahiron/internal/tuner"
)

const (
	upstreamPriorityTimeout  = 5 * time.Second
	upstreamPriorityRetryMin = time.Second
	upstreamPriorityRetryMax = time.Minute
)

// RemoteInput is a channel input served by a remote server.
type RemoteInput interface {
	ChannelInput
	RemoteName() string
	// RouteChannel is the channel as the remote names it.
	RouteChannel() config.ChannelConfig
	// UpstreamUserIDs are the tuner users the remote assigned to the open
	// upstream streams.
	UpstreamUserIDs() []string
	Users() []tuner.User
}

// remoteInput serves a channel from a remote server. Its upstream connections
// are shared by every local user of the session, so each one carries the
// highest priority among those users, not the priority of whoever opened it.
type remoteInput struct {
	active    int
	onIdle    func()
	channel   config.ChannelConfig
	client    RemoteClient
	mu        sync.Mutex
	remote    string
	registry  *tuner.UserRegistry
	users     map[string]trackedUser
	upstreams map[*upstreamConn]struct{}
}

type trackedUser struct {
	user tuner.User
	refs int
}

// upstreamConn is one open upstream stream. Only its own goroutine sends
// priority updates, so they reach the upstream in order.
type upstreamConn struct {
	userID string // guarded by remoteInput.mu; empty until the remote reports it
	wake   chan struct{}
}

func newRemoteInput(client RemoteClient, channel config.ChannelConfig, remoteName string, registry *tuner.UserRegistry) *remoteInput {
	return &remoteInput{
		client: client, channel: channel, remote: remoteName, registry: registry,
		users: map[string]trackedUser{}, upstreams: map[*upstreamConn]struct{}{},
	}
}

func (i *remoteInput) Subscribe(ctx context.Context, variant StreamVariant, dst io.Writer) error {
	// The shared ingest keeps the context of the subscriber that started it;
	// open the upstream with the session's priority instead.
	if user, ok := tuner.UserFromContext(ctx); ok {
		user.Priority = i.priority(user.Priority)
		ctx = tuner.WithUser(ctx, user)
	}
	conn := &upstreamConn{wake: make(chan struct{}, 1)}
	i.mu.Lock()
	i.upstreams[conn] = struct{}{}
	i.mu.Unlock()
	defer func() {
		i.mu.Lock()
		delete(i.upstreams, conn)
		i.mu.Unlock()
	}()

	connCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var once sync.Once
	ctx = WithUpstreamUserReporter(connCtx, func(user UpstreamUser) {
		once.Do(func() {
			i.mu.Lock()
			conn.userID = user.ID
			i.mu.Unlock()
			initial := 0
			if user, ok := tuner.UserFromContext(connCtx); ok {
				initial = user.Priority
			}
			go i.followPriority(connCtx, conn, user, initial)
		})
	})
	return i.client.ChannelStream(ctx, i.channel.Type, i.channel.Channel, variant == StreamDecoded, dst)
}

func (*remoteInput) SupportsDecodedInput() bool { return true }

// OnIdle sets the function run each time the last use of the input ends.
func (i *remoteInput) OnIdle(onIdle func()) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.onIdle = onIdle
}

// Use marks the input as used until the returned release is called. WithUser
// does so itself; operations that only call the remote's API use it directly.
func (i *remoteInput) Use() func() {
	i.mu.Lock()
	i.active++
	i.mu.Unlock()
	return sync.OnceFunc(func() {
		i.mu.Lock()
		i.active--
		idle, onIdle := i.active == 0, i.onIdle
		i.mu.Unlock()
		if idle && onIdle != nil {
			onIdle()
		}
	})
}

func (i *remoteInput) WithUser(ctx context.Context, run func(context.Context) error) error {
	defer i.Use()()
	user, ok := tuner.UserFromContext(ctx)
	if !ok || user.ID == "" {
		return run(ctx)
	}
	i.mu.Lock()
	tracked := i.users[user.ID]
	tracked.user, tracked.refs = user, tracked.refs+1
	i.users[user.ID] = tracked
	i.wakeUpstreamsLocked()
	i.mu.Unlock()
	defer func() {
		i.mu.Lock()
		tracked := i.users[user.ID]
		if tracked.refs <= 1 {
			delete(i.users, user.ID)
		} else {
			tracked.refs--
			i.users[user.ID] = tracked
		}
		i.wakeUpstreamsLocked()
		i.mu.Unlock()
	}()
	return run(ctx)
}

// followPriority keeps one upstream connection's tuner user at the session's
// priority until the connection ends or the upstream cannot follow.
func (i *remoteInput) followPriority(ctx context.Context, conn *upstreamConn, user UpstreamUser, sent int) {
	setter, ok := i.client.(UpstreamPrioritySetter)
	if !ok {
		return
	}
	stopWatch := i.registry.Watch(conn.signal)
	defer stopWatch()
	retry := time.NewTimer(0)
	retry.Stop()
	defer retry.Stop()
	backoff := upstreamPriorityRetryMin
	conn.signal()
	for {
		select {
		case <-ctx.Done():
			return
		case <-conn.wake:
		case <-retry.C:
		}
		want := i.priority(sent)
		if want == sent {
			continue
		}
		setCtx, cancel := context.WithTimeout(ctx, upstreamPriorityTimeout)
		err := setter.SetUpstreamUserPriority(setCtx, user, want)
		cancel()
		switch {
		case err == nil:
			slog.Debug("remote tuner user priority changed", "remote", i.remote, "upstreamUserId", user.ID, "priority", want)
			sent = want
			backoff = upstreamPriorityRetryMin
			retry.Stop()
		case errors.Is(err, ErrUpstreamPriorityUnsupported):
			slog.Debug("remote cannot change tuner user priority", "remote", i.remote, "server", user.Server, "upstreamUserId", user.ID)
			return
		case ctx.Err() != nil:
			return
		default:
			slog.Warn("failed to change remote tuner user priority", "remote", i.remote, "upstreamUserId", user.ID, "priority", want, "retryIn", backoff, "err", err)
			// Retry on our own: nothing else may change before the stream ends.
			retry.Reset(backoff)
			backoff = min(backoff*2, upstreamPriorityRetryMax)
		}
	}
}

func (c *upstreamConn) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (i *remoteInput) wakeUpstreamsLocked() {
	for conn := range i.upstreams {
		conn.signal()
	}
}

// priority is the highest current priority among the session's users, or
// fallback while none is attached.
func (i *remoteInput) priority(fallback int) int {
	i.mu.Lock()
	defer i.mu.Unlock()
	priority, found := fallback, false
	for _, tracked := range i.users {
		value := i.registry.Resolve(tracked.user).Priority
		if !found || value > priority {
			priority, found = value, true
		}
	}
	return priority
}

func (i *remoteInput) RemoteName() string { return i.remote }

func (i *remoteInput) RouteChannel() config.ChannelConfig { return i.channel }

func (i *remoteInput) UpstreamUserIDs() []string {
	i.mu.Lock()
	defer i.mu.Unlock()
	var ids []string
	for conn := range i.upstreams {
		if conn.userID != "" {
			ids = append(ids, conn.userID)
		}
	}
	return ids
}

func (i *remoteInput) Users() []tuner.User {
	i.mu.Lock()
	defer i.mu.Unlock()
	users := make([]tuner.User, 0, len(i.users))
	for _, tracked := range i.users {
		users = append(users, i.registry.Resolve(tracked.user))
	}
	sort.Slice(users, func(a, b int) bool { return users[a].ID < users[b].ID })
	return users
}
