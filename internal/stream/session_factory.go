package stream

import (
	"context"
	"log/slog"

	channelstream "github.com/21S1298001/mahiron/internal/stream/channel"
	"github.com/21S1298001/mahiron/internal/stream/remote"
	"github.com/21S1298001/mahiron/internal/stream/source"
	"github.com/21S1298001/mahiron/internal/stream/tlv"
)

// All session types must satisfy the public Session interface.
var (
	_ Session = (*channelstream.ChannelSession)(nil)
	_ Session = (*remote.Session)(nil)
	_ Session = (*tlv.Session)(nil)
)

// createSession acquires an input and builds the channel session. TLV
// channels use the TLV session; a remote TS handle only adds API-backed
// operations around the shared channel implementation.
func (m *Manager) createSession(ctx context.Context, key sessionKey) (Session, string, string, error) {
	channelType, channel := key.typ, key.channel
	handle, err := m.sources.Acquire(ctx, channelType, channel)
	if err != nil {
		return nil, "", "", err
	}
	metadata := handle.Metadata()
	if m.sources.IsTLVChannel(channelType, channel) {
		var session *tlv.Session
		session = tlv.NewSession(tlv.Config{
			Channel:      channel,
			Type:         channelType,
			Handle:       handle,
			EventUpdater: m.eitUpdater,
			LogoUpdater:  m.logoUpdater,
			OnStop:       func() { m.removeEnded(key, session, handle) },
		})
		m.evictWhenIdle(key, session, handle)
		return session, handle.RouteType(), handle.SourceLabel(), nil
	}
	if metadata.Remote != "" {
		client := m.remotes[metadata.Remote]
		session := remote.NewSession(remote.SessionConfig{
			Client:                client,
			Handle:                handle,
			ModuleStore:           m.dataBroadcastStore,
			DataBroadcastDisabled: m.dataBroadcastDisabled,
		})
		m.evictWhenIdle(key, session, handle)
		return session, handle.RouteType(), handle.SourceLabel(), nil
	}

	var session *channelstream.ChannelSession
	session = channelstream.NewChannelSession(channelstream.Config{
		Channel:               channel,
		Handle:                handle,
		EITUpdater:            m.eitUpdater,
		LogoUpdater:           m.logoUpdater,
		OnStop:                func() { m.registry.removeIfSame(key, session) },
		Type:                  channelType,
		ModuleStore:           m.dataBroadcastStore,
		SnapshotStore:         m.snapshotStore,
		DataBroadcastDisabled: m.dataBroadcastDisabled,
	})
	return session, handle.RouteType(), handle.SourceLabel(), nil
}

// idleNotifier is an input that keeps no source of its own, so the session
// ends with its last use instead of with the source.
type idleNotifier interface {
	OnIdle(func())
}

// evictWhenIdle ends a remote session once nothing uses it. The next request
// then checks the routes again rather than staying on the remote chosen first.
func (m *Manager) evictWhenIdle(key sessionKey, session Session, handle source.InputHandle) {
	input, ok := handle.Input().(idleNotifier)
	if !ok {
		return
	}
	input.OnIdle(func() {
		m.registry.removeIfSame(key, session)
		if err := session.Stop(context.Background()); err != nil {
			slog.Warn("failed to stop idle stream session", "type", key.typ, "channel", key.channel, "err", err)
		}
	})
}

// removeEnded unregisters a session whose source stopped. A remote session
// outlives its raw stream while a decoded one is in use; see evictWhenIdle.
func (m *Manager) removeEnded(key sessionKey, session Session, handle source.InputHandle) {
	if _, ok := handle.Input().(idleNotifier); !ok {
		m.registry.removeIfSame(key, session)
	}
}
