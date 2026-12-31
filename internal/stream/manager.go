package stream

import (
	"cmp"
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/21S1298001/mahiron/internal/bml"
	"github.com/21S1298001/mahiron/internal/config"
	"github.com/21S1298001/mahiron/internal/job/run"
	"github.com/21S1298001/mahiron/internal/model"
	"github.com/21S1298001/mahiron/internal/observability"
	"github.com/21S1298001/mahiron/internal/stream/channel"
	"github.com/21S1298001/mahiron/internal/stream/remote"
	"github.com/21S1298001/mahiron/internal/stream/schedule"
	"github.com/21S1298001/mahiron/internal/stream/source"
	"github.com/21S1298001/mahiron/internal/tuner"
	"github.com/google/uuid"
)

type Manager struct {
	eitUpdater            channel.EventUpdater
	logoUpdater           channel.LogoUpdater
	programUpdater        func(remote string) ProgramUpdater
	remoteEventSyncCancel context.CancelFunc
	remoteEventSyncOnce   sync.Once
	remoteEventSyncWG     sync.WaitGroup
	remotes               map[string]*remote.Client
	remoteTunerTypes      map[string]map[string]struct{}
	remoteTunersMu        sync.RWMutex
	remoteTuners          map[string]map[int]tuner.Status
	registry              *sessionRegistry
	sources               *source.Pool
	dataBroadcastStore    bml.ModuleStore
	dataBroadcastDisabled bool
	snapshotStore         bml.SnapshotStore
}

// RemoteTunerStatus identifies a tuner that belongs to a configured remote
// Mahiron server.
type RemoteTunerStatus struct {
	Remote string
	Status tuner.Status
}

type ManagerConfig struct {
	DataBroadcastDisabled bool
	Channels              config.ChannelsConfig
	DescramblerFactory    source.DescramblerFactory
	EITUpdater            channel.EventUpdater
	Remotes               config.RemotesConfig
	LogoUpdater           channel.LogoUpdater
	// ProgramUpdater returns the writer for the program events of a remote.
	// Nil ignores remote program events.
	ProgramUpdater func(remote string) ProgramUpdater
	TunerManager   source.TunerManager
	// ModuleStore shares retained modules across sessions. Nil disables shared caching.
	ModuleStore bml.ModuleStore
	// SnapshotStore persists raw PMT/DII sections for provisional /state
	// responses. A nil store disables the feature entirely, independent of
	// whether ModuleStore supports the SnapshotStore interface.
	SnapshotStore bml.SnapshotStore
}

type Session interface {
	ScheduleSource() schedule.Source
	ChannelStream(context.Context, bool, io.Writer) error
	ProgramStream(context.Context, model.Event, bool, io.Writer) error
	ServiceStream(context.Context, uint16, bool, io.Writer) error
	ScanServices(context.Context) ([]model.Service, error)
	ObserveLogos(context.Context, func(model.Logo) error) error
	Stop(context.Context) error
	// Transport is the format of the session's streams: config.TransportTS
	// or config.TransportTLV.
	Transport() string
}

// BMLSource is the BML (TS data-broadcast) slice of a channel session. TLV
// sessions don't implement it; BML API handlers return 404 for TLV services
// before allocating a tuner.
type BMLSource interface {
	ObserveDataBroadcast(context.Context, uint16, bool, func(bml.Event) error) error
	DataBroadcastSnapshot(uint16) bml.Snapshot
	DataBroadcastModule(uint16, byte, uint16) (bml.Module, bool)
	DataBroadcastModuleVersion(uint16, byte, uint32, uint16, byte) (bml.Module, bool)
}

var (
	_ BMLSource = (*channel.Session)(nil)
	_ BMLSource = (*remote.Session)(nil)
)

func NewManager(cfg ManagerConfig) *Manager {
	descramblerFactory := cfg.DescramblerFactory
	if descramblerFactory == nil {
		descramblerFactory = source.NewCommandDescrambler
	}
	remotes := make(map[string]*remote.Client, len(cfg.Remotes))
	for _, remoteConfig := range cfg.Remotes {
		remotes[remoteConfig.Name] = newRemoteClient(remoteConfig)
	}
	remoteTunerTypes := make(map[string]map[string]struct{}, len(remotes))
	for _, channel := range cfg.Channels {
		if config.IsChannelDisabled(channel) {
			continue
		}
		for _, route := range channel.RoutesOrDefault() {
			if route.Remote == "" || route.IsDisabled != nil && *route.IsDisabled {
				continue
			}
			if remoteTunerTypes[route.Remote] == nil {
				remoteTunerTypes[route.Remote] = map[string]struct{}{}
			}
			remoteTunerTypes[route.Remote][route.Type] = struct{}{}
		}
	}
	return &Manager{
		eitUpdater:            cfg.EITUpdater,
		logoUpdater:           cfg.LogoUpdater,
		programUpdater:        cfg.ProgramUpdater,
		remotes:               remotes,
		remoteTunerTypes:      remoteTunerTypes,
		remoteTuners:          make(map[string]map[int]tuner.Status, len(remotes)),
		registry:              newSessionRegistry(),
		sources:               source.NewPool(cfg.Channels, cfg.TunerManager, descramblerFactory, remoteClients(remotes)),
		dataBroadcastStore:    cfg.ModuleStore,
		dataBroadcastDisabled: cfg.DataBroadcastDisabled,
		snapshotStore:         cfg.SnapshotStore,
	}
}

func remoteClients(clients map[string]*remote.Client) map[string]source.RemoteClient {
	result := make(map[string]source.RemoteClient, len(clients))
	for name, client := range clients {
		result[name] = client
	}
	return result
}

func (m *Manager) StartRemoteProgramEventSync(ctx context.Context) {
	if len(m.remotes) == 0 {
		return
	}
	m.remoteEventSyncOnce.Do(func() {
		syncCtx, cancel := context.WithCancel(ctx)
		m.remoteEventSyncCancel = cancel
		for name, client := range m.remotes {
			var updater ProgramUpdater
			if m.programUpdater != nil {
				updater = m.programUpdater(name)
			}
			m.remoteEventSyncWG.Add(1)
			go func() {
				defer m.remoteEventSyncWG.Done()
				m.runRemoteEventSync(syncCtx, name, client, updater)
			}()
		}
	})
}

const remoteTunerRefreshInterval = 5 * time.Minute

func (m *Manager) runRemoteEventSync(ctx context.Context, name string, client *remote.Client, updater ProgramUpdater) {
	refresh := func() {
		statuses, err := client.TunerStatuses(ctx)
		if err != nil {
			slog.Warn("failed to refresh remote tuner status", "remote", name, "err", err)
			return
		}
		m.replaceRemoteTuners(name, statuses)
	}
	refresh()
	var refreshWG sync.WaitGroup
	refreshWG.Add(1)
	go func() {
		defer refreshWG.Done()
		ticker := time.NewTicker(remoteTunerRefreshInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				refresh()
			case <-ctx.Done():
				return
			}
		}
	}()
	defer refreshWG.Wait()
	backoff := time.Second
	for ctx.Err() == nil {
		err := client.StreamEvents(ctx, func() {
			backoff = time.Second
			refresh()
		}, updater, func(typ string, status tuner.Status) {
			m.applyRemoteTunerEvent(name, typ, status)
		})
		if ctx.Err() != nil {
			return
		}
		slog.Debug("remote event sync stopped", "remote", name, "err", err, "retryIn", backoff)
		if !waitRemoteSync(ctx, backoff) {
			return
		}
		backoff = min(backoff*2, time.Minute)
	}
}

func waitRemoteSync(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func (m *Manager) replaceRemoteTuners(name string, statuses []tuner.Status) {
	items := make(map[int]tuner.Status, len(statuses))
	for _, status := range statuses {
		items[status.Index] = status
	}
	m.remoteTunersMu.Lock()
	m.remoteTuners[name] = items
	m.remoteTunersMu.Unlock()
}

func (m *Manager) applyRemoteTunerEvent(name, typ string, status tuner.Status) {
	m.remoteTunersMu.Lock()
	defer m.remoteTunersMu.Unlock()
	if m.remoteTuners[name] == nil {
		m.remoteTuners[name] = map[int]tuner.Status{}
	}
	if typ == "remove" {
		delete(m.remoteTuners[name], status.Index)
		return
	}
	m.remoteTuners[name][status.Index] = status
}

// GetOrCreate returns a session delivering transport. When transport is empty
// it tries the channel's formats in the order of its routes, so the session's
// Transport tells which one was available.
func (m *Manager) GetOrCreate(ctx context.Context, channelType, channel, transport string) (Session, error) {
	transports := m.sources.Transports(channelType, channel)
	if transport != "" {
		if !slices.Contains(transports, transport) {
			return nil, ErrChannelNotFound
		}
		transports = []string{transport}
	}
	return m.getOrCreate(ctx, channelType, channel, transports, false)
}

// getOrCreateSignaling returns a session for gathering services, EPG or
// logos. These stay on one format, so a busy tuner never mixes in the
// signaling of the other.
func (m *Manager) getOrCreateSignaling(ctx context.Context, channelType, channel string, wait bool) (Session, error) {
	return m.getOrCreate(ctx, channelType, channel, []string{m.sources.SignalingTransport(channelType, channel)}, wait)
}

// CheckAvailable checks route availability without creating a session or
// reserving a tuner. An empty transport accepts any format.
func (m *Manager) CheckAvailable(ctx context.Context, channelType, channel, transport string) error {
	return m.sources.CheckAvailable(ctx, channelType, channel, transport)
}

func (m *Manager) scanRemoteServices(ctx context.Context, channelType, channel string) ([]model.Service, bool, error) {
	return m.sources.ScanRemoteServices(ctx, channelType, channel)
}

func ensureUserContext(ctx context.Context, channelType, channel string) context.Context {
	if _, ok := tuner.UserFromContext(ctx); ok {
		return ctx
	}
	agent := "Mahiron Internal"
	if info, ok := run.JobInfoFromContext(ctx); ok && info.Name != "" {
		agent = info.Name
	}
	return tuner.WithUser(ctx, tuner.User{
		ID:       uuid.NewString(),
		Priority: -1,
		Agent:    agent,
		StreamSetting: tuner.StreamSetting{
			Channel: &config.ChannelConfig{Type: channelType, Channel: channel},
		},
	})
}

func (m *Manager) getOrCreate(ctx context.Context, channelType, channel string, transports []string, wait bool) (session Session, err error) {
	ctx = ensureUserContext(ctx, channelType, channel)
	ctx, span := observability.StartSpan(ctx, observability.SpanStreamGetOrCreate,
		observability.AttrChannelType.String(channelType),
		observability.AttrChannelID.String(channel),
		observability.AttrWait.Bool(wait),
	)
	recordStart := true
	defer func() {
		if recordStart {
			observability.RecordStreamSessionStart(ctx, channelType, "", "", streamSessionStartResult(err))
		}
		observability.EndSpan(span, err)
	}()

	for {
		session, reused, err := m.acquireFirst(ctx, channelType, channel, transports)
		// Waiting happens here, outside the shared create, so a caller that
		// does not wait never joins one that does.
		if err != nil && wait && errors.Is(err, ErrTunerUnavailable) {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(sessionRetryInterval):
				continue
			}
		}
		recordStart = err != nil
		if err == nil && reused {
			slog.Debug("reusing stream session", "type", channelType, "channel", channel, "transport", session.Transport())
		}
		return session, err
	}
}

// acquireFirst acquires the session of the first format that is available.
func (m *Manager) acquireFirst(ctx context.Context, channelType, channel string, transports []string) (session Session, reused bool, err error) {
	var errs []error
	for _, transport := range transports {
		session, reused, err := m.acquireSession(ctx, sessionKey{typ: channelType, channel: channel, transport: transport})
		if err == nil {
			return session, reused, nil
		}
		// Only this caller's own end stops the fallback: an availability
		// check that timed out reports a context error too.
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		if errors.Is(err, ErrStreamManagerShutdown) {
			return nil, false, err
		}
		errs = append(errs, err)
	}
	return nil, false, source.FallbackError(errs)
}

// sessionRetryInterval paces a waiting acquisition while every tuner is busy.
const sessionRetryInterval = 100 * time.Millisecond

// acquireSession returns the live session of key or creates one, without
// waiting for a busy tuner. Concurrent calls share one create.
func (m *Manager) acquireSession(ctx context.Context, key sessionKey) (session Session, reused bool, err error) {
	const maxAttempts = 3
	user, _ := tuner.UserFromContext(ctx)
	for attempt := 0; attempt < maxAttempts; attempt++ {
		res := m.registry.acquire(key)
		switch {
		case res.hasEntry:
			if !sessionAlive(res.entry.session) {
				m.registry.removeIfSame(key, res.entry.session)
				continue
			}
			return res.entry.session, true, nil
		case res.shuttingDown:
			return nil, false, ErrStreamManagerShutdown
		case res.pending != nil:
			select {
			case <-res.pending.done:
				if res.pending.retryable(user.Priority) && ctx.Err() == nil {
					attempt--
					continue
				}
				if res.pending.err != nil {
					return nil, false, res.pending.err
				}
				return res.pending.session, true, nil
			case <-ctx.Done():
				return nil, false, ctx.Err()
			}
		default:
			create := res.create

			slog.Debug("creating stream session", "type", key.typ, "channel", key.channel, "transport", key.transport)
			session, routeType, source, err := m.createSession(ctx, key)
			if err != nil {
				slog.Debug("failed to acquire stream source", "type", key.typ, "channel", key.channel, "err", err)
			}

			create.abandoned, create.priority = err != nil && ctx.Err() != nil, user.Priority
			m.registry.completeCreate(key, create, session, routeType, source, err)

			if err != nil {
				if errors.Is(err, errBroadcastStopped) && attempt < maxAttempts-1 {
					continue
				}
				return nil, false, err
			}
			observability.RecordStreamSessionStart(ctx, key.typ, routeType, source, "success")
			slog.Info("stream session created", "type", key.typ, "channel", key.channel, "transport", key.transport, "routeType", routeType, "source", source)
			return session, false, nil
		}
	}
	return nil, false, ErrSessionAcquireFailed
}

// aliveChecker is implemented by session types that can outlive their
// underlying resources and go dead before being evicted from the session
// registry (see channel.ChannelSession.Alive). Sessions without a lifecycle race
// are treated as always alive.
type aliveChecker interface {
	Alive() bool
}

func sessionAlive(session Session) bool {
	if checker, ok := session.(aliveChecker); ok {
		return checker.Alive()
	}
	return true
}

// HasSession reports whether the channel's signaling can be read from a
// session that is already open.
func (m *Manager) HasSession(channelType, channel string) bool {
	return m.registry.has(sessionKey{typ: channelType, channel: channel, transport: m.sources.SignalingTransport(channelType, channel)})
}

// GetExisting returns the open TS session of a channel, the only kind that
// carries BML.
func (m *Manager) GetExisting(channelType, channel string) (Session, bool) {
	session, ok := m.registry.get(sessionKey{typ: channelType, channel: channel, transport: config.TransportTS})
	if !ok || !sessionAlive(session) {
		return nil, false
	}
	return session, true
}

func (m *Manager) ActiveSessionCount() int {
	return m.registry.count()
}

// RemoteTunerStatuses returns the latest event-maintained remote tuner cache.
func (m *Manager) RemoteTunerStatuses(_ context.Context) []RemoteTunerStatus {
	m.remoteTunersMu.RLock()
	var collected []RemoteTunerStatus
	for name, items := range m.remoteTuners {
		statuses := make([]tuner.Status, 0, len(items))
		for _, status := range items {
			statuses = append(statuses, status)
		}
		for _, status := range m.configuredRemoteTuners(name, statuses) {
			status.Users = m.remoteSessionUsers(name, status)
			collected = append(collected, RemoteTunerStatus{Remote: name, Status: status})
		}
	}
	m.remoteTunersMu.RUnlock()
	slices.SortFunc(collected, func(a, b RemoteTunerStatus) int {
		if a.Remote != b.Remote {
			return strings.Compare(a.Remote, b.Remote)
		}
		return cmp.Compare(a.Status.Index, b.Status.Index)
	})
	return collected
}

func (m *Manager) remoteSessionUsers(remoteName string, status tuner.Status) []tuner.User {
	var users []tuner.User
	for _, session := range m.registry.activeSessions() {
		remoteSession, ok := session.(interface {
			RemoteName() string
			MatchesTuner(tuner.Status) bool
			Users() []tuner.User
		})
		if !ok || remoteSession.RemoteName() != remoteName || !remoteSession.MatchesTuner(status) {
			continue
		}
		users = append(users, remoteSession.Users()...)
	}
	return users
}

func (m *Manager) configuredRemoteTuners(remoteName string, statuses []tuner.Status) []tuner.Status {
	types := m.remoteTunerTypes[remoteName]
	result := make([]tuner.Status, 0, len(statuses))
	for _, status := range statuses {
		if slices.ContainsFunc(status.Types, func(typ string) bool {
			_, ok := types[typ]
			return ok
		}) {
			result = append(result, status)
		}
	}
	return result
}

func (m *Manager) Shutdown(ctx context.Context) error {
	var result error
	if m.remoteEventSyncCancel != nil {
		m.remoteEventSyncCancel()
	}

	creates := m.registry.beginShutdown()

	eventSyncDone := make(chan struct{})
	go func() {
		m.remoteEventSyncWG.Wait()
		close(eventSyncDone)
	}()
	select {
	case <-eventSyncDone:
	case <-ctx.Done():
		result = errors.Join(result, ctx.Err())
	}

	if err := waitSessionCreates(ctx, creates); err != nil {
		result = errors.Join(result, err)
	}

	for _, session := range m.registry.activeSessions() {
		if err := session.Stop(ctx); err != nil {
			result = errors.Join(result, err)
		}
	}
	if err := m.sources.Shutdown(ctx); err != nil {
		result = errors.Join(result, err)
	}
	m.registry.clear()
	return result
}

func streamSessionStartResult(err error) string {
	switch {
	case err == nil:
		return "success"
	case errors.Is(err, ErrChannelNotFound):
		return "not_found"
	case errors.Is(err, ErrTunerNotFound):
		return "tuner_not_found"
	case errors.Is(err, ErrUnsupportedTuner):
		return "unsupported"
	case errors.Is(err, ErrTunerUnavailable):
		return "unavailable"
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return "canceled"
	default:
		return "failure"
	}
}

var (
	ErrChannelNotFound            = remote.ErrChannelNotFound
	ErrEITObservationUnsupported  = remote.ErrEITObservationUnsupported
	ErrLogoObservationUnsupported = remote.ErrLogoObservationUnsupported
	ErrStreamManagerShutdown      = errors.New("stream manager is shut down")
	ErrSessionAcquireFailed       = errors.New("failed to acquire a stable stream session")
	ErrTunerNotFound              = tuner.ErrTunerNotFound
	ErrUnsupportedTuner           = tuner.ErrUnsupportedTuner
	ErrTunerUnavailable           = tuner.ErrTunerUnavailable
	errBroadcastStopped           = source.ErrBroadcastStopped
)

// newRemoteClient is a test seam allowing manager tests to stub the upstream
// HTTP client of every remote.
var newRemoteClient = func(cfg config.RemoteConfig) *remote.Client {
	return remote.NewClient(cfg)
}

type ProgramUpdater = remote.ProgramUpdater
