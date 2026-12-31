package source

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sync"

	"github.com/21S1298001/mahiron/internal/config"
	"github.com/21S1298001/mahiron/internal/job/run"
	"github.com/21S1298001/mahiron/internal/model"
	"github.com/21S1298001/mahiron/internal/observability"
	"github.com/21S1298001/mahiron/internal/tuner"
	"github.com/google/uuid"
)

type LiveSource interface {
	Start(context.Context, io.Writer) error
	Stop(context.Context) error
	Done() <-chan struct{}
	Err() error
	WithUser(context.Context, func(context.Context) error) error
}

type StreamVariant uint8

const (
	StreamRaw StreamVariant = iota
	StreamDecoded
)

// ChannelInput is the narrow transport interface consumed by a channel
// session. User accounting belongs to the input so the acquisition user is
// retained for each subscription's full lifetime.
type ChannelInput interface {
	Subscribe(context.Context, StreamVariant, io.Writer) error
	WithUser(context.Context, func(context.Context) error) error
}

type InputMetadata struct {
	PublicChannel config.ChannelConfig
	Remote        string
	RouteChannel  config.ChannelConfig
}

type RemoteClient interface {
	CheckAvailableForRoute(context.Context, string, string) error
	ChannelStream(context.Context, string, string, bool, io.Writer) error
}

// ScanRemoteServices reads a remote channel's already-scanned services without
// acquiring a tuner. handled is false when the selected route is local.
func (p *Pool) ScanRemoteServices(ctx context.Context, channelType, channel string) (services []model.Service, handled bool, err error) {
	channelConfig := p.findChannel(channelType, channel)
	if channelConfig == nil {
		return nil, true, ErrChannelNotFound
	}
	var lastErr error
	for _, route := range transportRoutes(channelConfig, channelConfig.SignalingTransport()) {
		if route.Remote == "" {
			return nil, false, nil
		}
		client := p.remotes[route.Remote]
		if client == nil {
			lastErr = tuner.ErrTunerNotFound
			continue
		}
		scanner, ok := client.(interface {
			ScanServices(context.Context, string, string) ([]model.Service, error)
		})
		if !ok {
			return nil, false, nil
		}
		services, err := scanner.ScanServices(ctx, route.Type, route.Channel)
		if err == nil {
			return services, true, nil
		}
		lastErr = err
	}
	if lastErr != nil {
		return nil, true, lastErr
	}
	return nil, true, ErrChannelNotFound
}

type InputHandle interface {
	Input() ChannelInput
	Descrambler() Descrambler
	Metadata() InputMetadata
	RouteType() string
	SourceLabel() string
	Release(context.Context) error
}

type inputHandle struct {
	input       ChannelInput
	descrambler Descrambler
	metadata    InputMetadata
	routeType   string
	sourceLabel string
}

func (h *inputHandle) Input() ChannelInput           { return h.input }
func (h *inputHandle) Descrambler() Descrambler      { return h.descrambler }
func (h *inputHandle) Metadata() InputMetadata       { return h.metadata }
func (h *inputHandle) RouteType() string             { return h.routeType }
func (h *inputHandle) SourceLabel() string           { return h.sourceLabel }
func (h *inputHandle) Release(context.Context) error { return nil }

type Pool struct {
	channels           config.ChannelsConfig
	descramblerFactory DescramblerFactory
	mu                 sync.Mutex
	remotes            map[string]RemoteClient
	routeSourceCreates map[routeSourceKey]chan struct{}
	routeSources       map[routeSourceKey]*sharedRouteSource
	tunerManager       TunerManager
}

func NewPool(channels config.ChannelsConfig, tunerManager TunerManager, descramblerFactory DescramblerFactory, remotes map[string]RemoteClient) *Pool {
	return &Pool{
		channels:           channels,
		descramblerFactory: descramblerFactory,
		remotes:            remotes,
		routeSourceCreates: map[routeSourceKey]chan struct{}{},
		routeSources:       map[routeSourceKey]*sharedRouteSource{},
		tunerManager:       tunerManager,
	}
}

// Acquire selects a route that delivers transport and opens its input.
func (p *Pool) Acquire(ctx context.Context, channelType, channel, transport string) (handle InputHandle, err error) {
	ctx, span := observability.StartSpan(ctx, observability.SpanStreamSourceAcquire,
		observability.AttrChannelType.String(channelType),
		observability.AttrChannelID.String(channel),
	)
	defer func() { observability.EndSpan(span, err) }()

	ctx = p.withCurrentPriority(ctx)
	channelConfig := p.findChannel(channelType, channel)
	if channelConfig == nil {
		return nil, ErrChannelNotFound
	}

	selected, err := p.selectRoute(ctx, channelConfig, transport)
	if err != nil {
		return nil, err
	}
	if selected.route.Remote != "" {
		return p.remoteLease(channelType, channel, selected)
	}
	return p.localLease(channelType, channel, selected), nil
}

// CheckAvailable verifies that at least one route delivering transport, or
// any route when it is empty, can currently be acquired without reserving a tuner or creating a stream source.
func (p *Pool) CheckAvailable(ctx context.Context, channelType, channel, transport string) error {
	ctx = p.withCurrentPriority(ctx)
	channelConfig := p.findChannel(channelType, channel)
	if channelConfig == nil {
		return ErrChannelNotFound
	}
	var errs []error
	for _, route := range transportRoutes(channelConfig, transport) {
		if route.Remote != "" {
			client := p.remotes[route.Remote]
			if client == nil {
				errs = append(errs, tuner.ErrTunerNotFound)
				continue
			}
			if err := client.CheckAvailableForRoute(ctx, route.Type, route.Channel); err == nil {
				return nil
			} else {
				errs = append(errs, err)
			}
			continue
		}
		key := newRouteSourceKey(route, channelConfig.RouteTransport(route))
		p.mu.Lock()
		source := p.routeSources[key]
		p.mu.Unlock()
		if source != nil {
			return nil
		}
		if checker, ok := p.tunerManager.(TunerAvailabilityChecker); ok {
			if err := checker.CheckAvailable(ctx, route.Type); err == nil {
				return nil
			} else {
				errs = append(errs, err)
			}
			continue
		}
		// Custom managers predating the optional checker cannot be inspected
		// without allocating a device, so preserve their historical behavior.
		return nil
	}
	return FallbackError(errs)
}

// Shutdown stops physical inputs owned by the pool. Releasing an individual
// session handle intentionally does not do this because routes may be shared.
func (p *Pool) Shutdown(ctx context.Context) error {
	p.mu.Lock()
	broadcasts := make([]*Broadcast, 0, len(p.routeSources))
	for _, shared := range p.routeSources {
		broadcasts = append(broadcasts, shared.broadcast)
	}
	p.mu.Unlock()
	var result error
	for _, broadcast := range broadcasts {
		result = errors.Join(result, broadcast.Stop(ctx))
	}
	return result
}

func (p *Pool) remoteLease(channelType, channel string, selected routeSelection) (InputHandle, error) {
	client := p.remotes[selected.route.Remote]
	if client == nil {
		return nil, tuner.ErrTunerNotFound
	}
	slog.Debug("selected remote stream route", "type", channelType, "channel", channel, "routeType", selected.route.Type, "remote", selected.route.Remote)
	return newRemoteInputHandle(client, config.ChannelConfig{Type: channelType, Channel: channel}, selected.channel, selected.route.Remote, selected.route.Type, p.userRegistry()), nil
}

// Transports returns the formats the channel can be received in, in the
// order they are tried, and none for an unknown channel.
func (p *Pool) Transports(channelType, channel string) []string {
	if channelConfig := p.findChannel(channelType, channel); channelConfig != nil {
		return channelConfig.Transports()
	}
	return nil
}

// SignalingTransport returns the format the channel's services, EPG and
// logos are gathered from, and "" for an unknown channel.
func (p *Pool) SignalingTransport(channelType, channel string) string {
	if channelConfig := p.findChannel(channelType, channel); channelConfig != nil {
		return channelConfig.SignalingTransport()
	}
	return ""
}

// transportRoutes returns the enabled routes that deliver transport, or all
// of them when it is empty.
func transportRoutes(channel *config.ChannelConfig, transport string) []config.ChannelRouteConfig {
	routes := channel.EnabledRoutes()
	if transport == "" {
		return routes
	}
	return slices.DeleteFunc(routes, func(route config.ChannelRouteConfig) bool {
		return channel.RouteTransport(route) != transport
	})
}

// StoredEPG is conservative for mixed local/remote routes: a local fallback
// must still collect each stream's schedule.
func (p *Pool) StoredEPG(channelType, channel string) bool {
	ch := p.findChannel(channelType, channel)
	return ch != nil && ch.StoredEPGRemote() != ""
}

func (p *Pool) localLease(channelType, channel string, selected routeSelection) InputHandle {
	decoderCommand := p.descramblerCommand(selected)

	var descrambler Descrambler
	if decoderCommand != "" && p.descramblerFactory != nil {
		descrambler = p.descramblerFactory(decoderCommand)
	}

	slog.Debug("selected local stream route", "type", channelType, "channel", channel, "routeType", selected.route.Type, "decoder", decoderCommand != "", "transport", selected.channel.Transport)
	broadcast := selected.broadcast
	if broadcast == nil {
		broadcast = NewBroadcast(&tunerLiveSource{
			channel: &config.ChannelConfig{Type: channelType, Channel: channel},
			device:  selected.device,
		}, nil)
	}
	return &inputHandle{
		input:       broadcastInput{broadcast},
		descrambler: descrambler,
		metadata: InputMetadata{
			PublicChannel: config.ChannelConfig{Type: channelType, Channel: channel},
			RouteChannel:  selected.channel,
		},
		routeType:   selected.route.Type,
		sourceLabel: "local",
	}
}

type broadcastInput struct{ *Broadcast }

func (i broadcastInput) Subscribe(ctx context.Context, _ StreamVariant, dst io.Writer) error {
	return i.SubscribeRaw(ctx, dst)
}

// Stopped and Err expose the shared broadcast lifecycle so sessions can
// detect a dead input and let the manager evict them.
func (i broadcastInput) Stopped() bool { return i.Broadcast.Stopped() }

func (i broadcastInput) Err() error { return i.Broadcast.Err() }

type remoteInputHandle struct {
	inputHandle
}

func NewRemoteInputHandle(client RemoteClient, channel, routeChannel config.ChannelConfig, remoteName, routeType string) InputHandle {
	return newRemoteInputHandle(client, channel, routeChannel, remoteName, routeType, nil)
}

func newRemoteInputHandle(client RemoteClient, channel, routeChannel config.ChannelConfig, remoteName, routeType string, registry *tuner.UserRegistry) InputHandle {
	return &remoteInputHandle{inputHandle: inputHandle{
		input: newRemoteInput(client, routeChannel, remoteName, registry),
		metadata: InputMetadata{
			PublicChannel: channel,
			Remote:        remoteName,
			RouteChannel:  routeChannel,
		},
		routeType: routeType, sourceLabel: "remote",
	}}
}

// userRegistry returns the tuner manager's registry of client users, so
// remote inputs follow priorities changed through the API.
func (p *Pool) userRegistry() *tuner.UserRegistry {
	if provider, ok := p.tunerManager.(interface{ UserRegistry() *tuner.UserRegistry }); ok {
		return provider.UserRegistry()
	}
	return nil
}

// withCurrentPriority replaces the context user's priority with the one in
// the registry, so remote route checks compare the priority changed through
// the API rather than the one the request was opened with.
func (p *Pool) withCurrentPriority(ctx context.Context) context.Context {
	user, ok := tuner.UserFromContext(ctx)
	if !ok {
		return ctx
	}
	return tuner.WithUser(ctx, p.userRegistry().Resolve(user))
}

func (p *Pool) findChannel(channelType, channel string) *config.ChannelConfig {
	for i := range p.channels {
		if p.channels[i].Type == channelType && p.channels[i].Channel == channel &&
			!config.IsChannelDisabled(p.channels[i]) {
			return &p.channels[i]
		}
	}
	return nil
}

func (p *Pool) selectRoute(ctx context.Context, channel *config.ChannelConfig, transport string) (selected routeSelection, err error) {
	routes := transportRoutes(channel, transport)
	ctx, span := observability.StartSpan(ctx, observability.SpanStreamSourceSelectRoute,
		observability.AttrChannelType.String(channel.Type),
		observability.AttrChannelID.String(channel.Channel),
		observability.AttrRouteCount.Int(len(routes)),
	)
	defer func() { observability.EndSpan(span, err) }()

	var errs []error
	for _, route := range routes {
		selected, err := p.tryRoute(ctx, channel, route)
		if err == nil {
			return selected, nil
		}
		slog.Debug("stream route unavailable", "type", channel.Type, "channel", channel.Channel, "routeType", route.Type, "remote", route.Remote, "err", err)
		if ctx.Err() != nil {
			return routeSelection{}, ctx.Err()
		}
		errs = append(errs, err)
	}
	return routeSelection{}, FallbackError(errs)
}

// FallbackError picks the error to report once every alternative failed, in
// the order they were tried. A busy tuner wins since retrying can help;
// otherwise the first error that says more than "not found".
func FallbackError(errs []error) error {
	for _, err := range errs {
		if errors.Is(err, tuner.ErrTunerUnavailable) {
			return err
		}
	}
	for _, err := range errs {
		if !errors.Is(err, ErrChannelNotFound) {
			return err
		}
	}
	return ErrChannelNotFound
}

type routeSelection struct {
	route     config.ChannelRouteConfig
	channel   config.ChannelConfig
	device    TunerDevice
	decoders  tuner.DecoderCommands
	broadcast *Broadcast
}

// descramblerCommand selects the external descramble command for the route.
// TLV routes use the ACAS (STD-B61) command, TS routes the B-CAS command.
func (p *Pool) descramblerCommand(selected routeSelection) string {
	if selected.channel.Transport == config.TransportTLV {
		if selected.decoders.AgentB61Decoder {
			return ""
		}
		if selected.decoders.B61Decoder != "" {
			return selected.decoders.B61Decoder
		}
		if provider, ok := p.tunerManager.(B61DecoderCommandProvider); ok {
			return provider.B61DecoderCommandByType(selected.route.Type)
		}
		return ""
	}
	if selected.decoders.AgentDecoder {
		return ""
	}
	if selected.decoders.Decoder != "" {
		return selected.decoders.Decoder
	}
	if provider, ok := p.tunerManager.(DecoderCommandProvider); ok {
		return provider.DecoderCommandByType(selected.route.Type)
	}
	return ""
}

func (p *Pool) tryRoute(ctx context.Context, channel *config.ChannelConfig, route config.ChannelRouteConfig) (selected routeSelection, err error) {
	routeChannel := channel.RouteChannelConfig(route)
	routeCtx, routeSpan := observability.StartSpan(ctx, observability.SpanStreamSourceTryRoute,
		observability.AttrChannelType.String(channel.Type),
		observability.AttrChannelID.String(channel.Channel),
		observability.AttrRouteType.String(route.Type),
		observability.AttrRouteChannel.String(route.Channel),
		observability.AttrRouteRemote.String(route.Remote),
	)
	defer func() { observability.EndSpan(routeSpan, err) }()

	slog.Debug("trying stream route", "type", channel.Type, "channel", channel.Channel, "routeType", route.Type, "remote", route.Remote)
	if route.Remote != "" {
		selected, err = p.tryRemoteRoute(routeCtx, route, routeChannel)
	} else {
		selected, err = p.tryLocalRoute(routeCtx, channel, route, routeChannel)
	}
	if err != nil {
		return routeSelection{}, err
	}
	slog.Debug("stream route acquired", "type", channel.Type, "channel", channel.Channel, "routeType", route.Type, "remote", route.Remote)
	return selected, nil
}

func (p *Pool) tryRemoteRoute(ctx context.Context, route config.ChannelRouteConfig, routeChannel config.ChannelConfig) (routeSelection, error) {
	client := p.remotes[route.Remote]
	if client == nil {
		return routeSelection{}, tuner.ErrTunerNotFound
	}
	if err := client.CheckAvailableForRoute(ctx, route.Type, route.Channel); err != nil {
		return routeSelection{}, err
	}
	return routeSelection{route: route, channel: routeChannel}, nil
}

func (p *Pool) tryLocalRoute(ctx context.Context, channel *config.ChannelConfig, route config.ChannelRouteConfig, routeChannel config.ChannelConfig) (routeSelection, error) {
	key := newRouteSourceKey(route, routeChannel.Transport)
	source, finishCreate, err := p.beginRouteSourceCreate(ctx, key)
	if err != nil {
		return routeSelection{}, err
	}
	if source != nil {
		slog.Debug("reusing local stream route", "type", channel.Type, "channel", channel.Channel, "routeType", route.Type)
		return routeSelection{route: route, channel: routeChannel, decoders: source.decoders, broadcast: source.broadcast}, nil
	}
	defer finishCreate()

	var device TunerDevice
	var decoders tuner.DecoderCommands
	if allocator, ok := p.tunerManager.(TunerAllocator); ok {
		// The stream manager owns waiting after every route was tried. Waiting
		// here would prevent an available fallback from ever being attempted.
		device, decoders, err = allocator.AcquireDevice(ctx, route.Type, channel, &routeChannel, false)
	} else {
		device, err = p.tunerManager.NewDeviceByType(route.Type, &routeChannel)
	}
	if err != nil {
		return routeSelection{}, err
	}

	broadcast := p.commitRouteSource(key, &tunerLiveSource{
		channel: &config.ChannelConfig{Type: channel.Type, Channel: channel.Channel},
		device:  device,
	}, decoders)
	return routeSelection{route: route, channel: routeChannel, device: device, decoders: decoders, broadcast: broadcast}, nil
}

type tunerUserDevice interface {
	AddUser(tuner.User)
	RemoveUser(string)
}

type tunerUserStreamInfoDevice interface {
	UpdateUserStreamInfo(string, string, tuner.StreamInfo)
}

type tunerLiveSource struct {
	channel *config.ChannelConfig
	device  TunerDevice
}

func (s *tunerLiveSource) StreamMetricLabels() (string, string) {
	if s.channel == nil {
		return "", ""
	}
	return s.channel.Type, s.channel.Channel
}

func (s *tunerLiveSource) Start(ctx context.Context, dst io.Writer) error {
	return s.device.Start(ctx, dst)
}

func (s *tunerLiveSource) Stop(ctx context.Context) error {
	return s.device.Stop(ctx)
}

func (s *tunerLiveSource) Done() <-chan struct{} {
	return s.device.Done()
}

func (s *tunerLiveSource) Err() error {
	return s.device.Err()
}

func (s *tunerLiveSource) WithUser(ctx context.Context, runFn func(context.Context) error) error {
	device, ok := s.device.(tunerUserDevice)
	if !ok {
		return runFn(ctx)
	}
	user, ok := tuner.UserFromContext(ctx)
	if !ok {
		agent := "Mahiron Internal"
		if info, ok := run.JobInfoFromContext(ctx); ok && info.Name != "" {
			agent = info.Name
		}
		user = tuner.User{
			ID:            uuid.NewString(),
			Priority:      -1,
			Agent:         agent,
			StreamSetting: tuner.StreamSetting{Channel: s.channel},
		}
	}
	device.AddUser(user)
	defer device.RemoveUser(user.ID)
	if infoDevice, ok := s.device.(tunerUserStreamInfoDevice); ok {
		ctx = tuner.WithStreamInfoReporter(ctx, infoDevice.UpdateUserStreamInfo)
	}
	return runFn(ctx)
}

// ListStoredPrograms reads API-backed EPG without allocating a stream or tuner.
func (p *Pool) ListStoredPrograms(ctx context.Context, channelType, channel string, networkID, serviceID uint16) ([]model.Event, error) {
	config := p.findChannel(channelType, channel)
	if config == nil {
		return nil, ErrChannelNotFound
	}
	var result error
	for _, route := range config.EnabledRoutes() {
		client, ok := p.remotes[route.Remote].(interface {
			ListServicePrograms(context.Context, uint16, uint16) ([]model.Event, error)
		})
		if !ok {
			continue
		}
		events, err := client.ListServicePrograms(ctx, networkID, serviceID)
		if err == nil {
			return events, nil
		}
		result = errors.Join(result, err)
	}
	if result == nil {
		result = ErrChannelNotFound
	}
	return nil, result
}
