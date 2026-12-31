package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strconv"

	"github.com/21S1298001/mahiron/internal/config"
	"github.com/21S1298001/mahiron/internal/mirakurun"
	"github.com/21S1298001/mahiron/internal/service"
	apigen "github.com/21S1298001/mahiron/internal/web/api/gen"
)

func (h *Handler) GetChannels(ctx context.Context, params apigen.GetChannelsParams) (apigen.GetChannelsRes, error) {
	channels := h.serviceManager.GetChannels()
	items, err := apiChannels(ctx, h, channels, params.Type, params.Channel, params.Name)
	if err != nil {
		return nil, err
	}
	res := apigen.GetChannelsOKApplicationJSON(items)
	return &res, nil
}

func (h *Handler) GetChannelsByType(ctx context.Context, params apigen.GetChannelsByTypeParams) (apigen.GetChannelsByTypeRes, error) {
	channels := h.serviceManager.GetChannels()
	items, err := apiChannels(ctx, h, channels, apigen.NewOptString(params.Type), params.Channel, params.Name)
	if err != nil {
		return nil, err
	}
	res := apigen.GetChannelsByTypeOKApplicationJSON(items)
	return &res, nil
}

func (h *Handler) GetChannel(ctx context.Context, params apigen.GetChannelParams) (apigen.GetChannelRes, error) {
	channel := h.serviceManager.GetChannel(params.Type, params.Channel)
	if channel == nil {
		return notFound("channel not found"), nil
	}
	result, err := apiChannelWithServices(ctx, h, *channel)
	if err != nil {
		return nil, err
	}
	answerAs(result, config.ChannelAlias{Type: params.Type, Channel: params.Channel})
	return result, nil
}

func (h *Handler) GetServices(ctx context.Context, params apigen.GetServicesParams) (apigen.GetServicesRes, error) {
	services, err := h.serviceManager.GetServices(ctx)
	if err != nil {
		return nil, err
	}
	channels := h.serviceManager.GetChannels()
	res := make(apigen.GetServicesOKApplicationJSON, 0, len(services))
	for _, svc := range services {
		if !matchesService(svc, params) {
			continue
		}
		pair, ok := requestedChannel(channels, svc.ChannelType, svc.ChannelId, params.ChannelType, params.ChannelChannel)
		if !ok {
			continue
		}
		item := apiService(h, svc, true)
		answerServiceAs(item, pair)
		res = append(res, *item)
	}
	return &res, nil
}

func (h *Handler) GetService(ctx context.Context, params apigen.GetServiceParams) (apigen.GetServiceRes, error) {
	service, err := h.serviceManager.GetServiceById(ctx, strconv.FormatInt(params.ID, 10))
	if err != nil {
		return nil, err
	}
	if service == nil {
		return notFound("service not found"), nil
	}
	return apiService(h, service, true), nil
}

func (h *Handler) GetServicesByChannel(ctx context.Context, params apigen.GetServicesByChannelParams) (apigen.GetServicesByChannelRes, error) {
	channel := h.serviceManager.GetChannel(params.Type, params.Channel)
	if channel == nil {
		return notFound("channel not found"), nil
	}
	services, err := h.serviceManager.GetServicesByChannel(ctx, channel.Type, channel.Channel)
	if err != nil {
		return nil, err
	}
	res := apigen.GetServicesByChannelOKApplicationJSON(apiServicesAs(h, services, config.ChannelAlias{Type: params.Type, Channel: params.Channel}))
	return &res, nil
}

func (h *Handler) GetServiceByChannel(ctx context.Context, params apigen.GetServiceByChannelParams) (apigen.GetServiceByChannelRes, error) {
	channel := h.serviceManager.GetChannel(params.Type, params.Channel)
	if channel == nil {
		return notFound("channel not found"), nil
	}
	svc, err := h.serviceManager.GetServiceByChannelAndId(ctx, channel.Type, channel.Channel, strconv.FormatInt(params.ID, 10))
	if err != nil {
		return nil, err
	}
	if svc == nil {
		return notFound("service not found"), nil
	}
	item := apiService(h, svc, true)
	answerServiceAs(item, config.ChannelAlias{Type: params.Type, Channel: params.Channel})
	return item, nil
}

func (h *Handler) GetLogoImage(ctx context.Context, params apigen.GetLogoImageParams) (apigen.GetLogoImageRes, error) {
	svc, err := h.serviceManager.GetServiceByItemID(ctx, params.ID)
	if err != nil {
		return nil, err
	}
	if svc == nil {
		return &apigen.GetLogoImageNotFound{}, nil
	}
	data, err := h.serviceManager.GetLogoByServiceItemID(ctx, params.ID)
	if err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return &apigen.GetLogoImageServiceUnavailable{}, nil
	}
	etag := logoETag(data)
	if value, ok := params.IfNoneMatch.Get(); ok && etagMatches(value, etag) {
		return &apigen.GetLogoImageNotModified{}, nil
	}
	return &apigen.GetLogoImageOKHeaders{
		ETag:         apigen.NewOptString(etag),
		CacheControl: apigen.NewOptString("public, max-age=86400"),
		Response:     apigen.GetLogoImageOK{Data: bytes.NewReader(data)},
	}, nil
}

// logoETag derives a strong ETag from logo bytes. logo_version changes
// whenever the logo data changes, so the hash naturally changes with it.
func logoETag(data []byte) string {
	sum := sha256.Sum256(data)
	return `"` + hex.EncodeToString(sum[:16]) + `"`
}

func apiChannels(ctx context.Context, h *Handler, channels config.ChannelsConfig, wantType, wantID, wantName apigen.OptString) ([]apigen.Channel, error) {
	grouped, err := h.serviceManager.GetServicesGroupedByChannel(ctx)
	if err != nil {
		return nil, err
	}
	result := make([]apigen.Channel, 0, len(channels))
	for _, channel := range channels {
		pair, ok := requestedChannel(channels, channel.Type, channel.Channel, wantType, wantID)
		if !ok || channel.Name != wantName.Or(channel.Name) {
			continue
		}
		item := apiChannelWithoutServices(h, channel)
		answerAs(item, pair)
		key := service.ChannelKey{Type: channel.Type, ID: channel.Channel}
		item.Services = apiServices(h, grouped[key], false)
		result = append(result, *item)
	}
	return result, nil
}

// requestedChannel matches a channel against the type and ID a request asks
// for and returns the pair to answer with. Clients drop answers that do not
// repeat the pair they asked for, so an alias is answered with the alias.
func requestedChannel(channels config.ChannelsConfig, channelType, channelID string, wantType, wantID apigen.OptString) (config.ChannelAlias, bool) {
	matches := func(pair config.ChannelAlias) bool {
		return pair.Type == wantType.Or(pair.Type) && pair.Channel == wantID.Or(pair.Channel)
	}
	if pair := (config.ChannelAlias{Type: channelType, Channel: channelID}); matches(pair) {
		return pair, true
	}
	for _, alias := range channels.AliasesOf(channelType, channelID) {
		if matches(alias) {
			return alias, true
		}
	}
	return config.ChannelAlias{}, false
}

// answerAs replaces the type and channel of an API channel with the pair the
// request asked for.
func answerAs(channel *apigen.Channel, pair config.ChannelAlias) {
	channel.Type, channel.Channel = pair.Type, pair.Channel
}

func apiServicesAs(h *Handler, services []*service.Service, pair config.ChannelAlias) []apigen.Service {
	result := apiServices(h, services, true)
	for i := range result {
		answerServiceAs(&result[i], pair)
	}
	return result
}

func answerServiceAs(svc *apigen.Service, pair config.ChannelAlias) {
	if channel, ok := svc.Channel.Get(); ok {
		answerAs(&channel, pair)
		svc.Channel.SetTo(channel)
	}
}

func matchesService(service *service.Service, params apigen.GetServicesParams) bool {
	if value, ok := params.ServiceId.Get(); ok && int(service.Key.ServiceID) != value {
		return false
	}
	if value, ok := params.NetworkId.Get(); ok && int(service.Key.NetworkID) != value {
		return false
	}
	if value, ok := params.Name.Get(); ok && service.Name != value {
		return false
	}
	if value, ok := params.Type.Get(); ok && int(service.Type) != value {
		return false
	}
	return true
}

func apiChannelWithServices(ctx context.Context, h *Handler, channel config.ChannelConfig) (*apigen.Channel, error) {
	result := apiChannelWithoutServices(h, channel)
	services, err := h.serviceManager.GetServicesByChannel(ctx, channel.Type, channel.Channel)
	if err != nil {
		return nil, err
	}
	result.Services = apiServices(h, services, false)
	return result, nil
}

func apiChannelWithoutServices(_ *Handler, channel config.ChannelConfig) *apigen.Channel {
	result := apiChannel(channel)
	return &result
}

// apiChannel converts a channel to its Mirakurun-compatible API shape.
func apiChannel(channel config.ChannelConfig) apigen.Channel {
	result := apigen.Channel{
		Type:    channel.Type,
		Channel: channel.Channel,
		Name:    apigen.NewOptString(channel.Name),
		Routes:  apiChannelRoutes(channel.RoutesOrDefault()),
	}
	if channel.TsmfRelTs != nil {
		result.TsmfRelTs = apigen.NewOptInt(int(*channel.TsmfRelTs))
	}
	return result
}

func apiChannelRoutes(routes []config.ChannelRouteConfig) []apigen.ChannelRoute {
	result := make([]apigen.ChannelRoute, len(routes))
	for i, route := range routes {
		result[i] = apigen.ChannelRoute{
			ID:      route.Id,
			Type:    route.Type,
			Channel: route.Channel,
		}
		if route.Remote != "" {
			result[i].Remote = apigen.NewOptString(route.Remote)
		}
		if route.Priority != nil {
			result[i].Priority = apigen.NewOptInt(*route.Priority)
		}
		if route.IsDisabled != nil {
			result[i].IsDisabled = apigen.NewOptBool(*route.IsDisabled)
		}
	}
	return result
}

// resolveServiceChannel returns the channel a service belongs to, or nil when
// the channel is no longer configured.
func resolveServiceChannel(h *Handler, svc *service.Service) *config.ChannelConfig {
	return h.serviceManager.GetChannel(svc.ChannelType, svc.ChannelId)
}

func apiServices(h *Handler, services []*service.Service, includeChannel bool) []apigen.Service {
	result := make([]apigen.Service, len(services))
	for i, svc := range services {
		result[i] = *apiService(h, svc, includeChannel)
	}
	return result
}

func apiService(h *Handler, svc *service.Service, includeChannel bool) *apigen.Service {
	var channel *config.ChannelConfig
	if includeChannel {
		channel = resolveServiceChannel(h, svc)
	}
	result := mirakurun.ServiceToAPI(&svc.Service, apiServiceState(svc, channel))
	return &result
}

// apiServiceState collects the Mahiron-managed state the API shows beside a
// service. The channel is attached when it is known.
func apiServiceState(svc *service.Service, channel *config.ChannelConfig) mirakurun.ServiceState {
	state := mirakurun.ServiceState{
		HasLogoData:         svc.HasLogoData,
		EPGLastAttemptAt:    svc.EPG.LastAttemptAt,
		EPGLastSuccessAt:    svc.EPG.LastSuccessAt,
		EPGLastError:        svc.EPG.LastError,
		EPGBasicUpdatedAt:   svc.EPG.BasicUpdatedAt,
		EPGExtendedProbeAt:  svc.EPG.ExtendedProbeAt,
		EPGExtendedObserved: svc.EPG.ExtendedObserved,
		EPGPartialAt:        svc.EPG.PartialAt,
	}
	if channel != nil {
		apiChannel := apiChannel(*channel)
		state.Channel = &apiChannel
	}
	return state
}

// ServiceEventPublisher publishes service changes as /api/events payloads,
// filling the Mahiron-managed state the payload shows.
type ServiceEventPublisher struct {
	events *mirakurun.EventPublisher
}

func NewServiceEventPublisher(events *mirakurun.EventPublisher) *ServiceEventPublisher {
	return &ServiceEventPublisher{events: events}
}

func (p *ServiceEventPublisher) PublishServiceEvent(typ string, svc *service.Service, channel *config.ChannelConfig) {
	if svc == nil {
		return
	}
	p.events.PublishServiceEvent(typ, &svc.Service, apiServiceState(svc, channel))
}

func notFound(reason string) *apigen.ErrorStatusCode {
	return &apigen.ErrorStatusCode{
		StatusCode: http.StatusNotFound,
		Response: apigen.Error{
			Code:   apigen.NewOptInt(http.StatusNotFound),
			Reason: apigen.NewOptString(reason),
		},
	}
}
