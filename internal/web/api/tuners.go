package api

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/21S1298001/mahiron/internal/config"
	"github.com/21S1298001/mahiron/internal/stream"
	"github.com/21S1298001/mahiron/internal/tuner"
	apigen "github.com/21S1298001/mahiron/internal/web/api/gen"
	"github.com/go-faster/jx"
)

func (h *Handler) GetTuners(ctx context.Context, params apigen.GetTunersParams) (apigen.GetTunersRes, error) {
	statuses := h.tunerManager.Statuses()
	result := make(apigen.GetTunersOKApplicationJSON, 0, len(statuses))
	for i := range statuses {
		result = append(result, *apiTuner(statuses[i]))
	}
	includeRemote, _ := params.IncludeRemote.Get()
	if includeRemote {
		if provider, ok := h.streamManager.(interface {
			RemoteTunerStatuses(context.Context) []stream.RemoteTunerStatus
		}); ok {
			var channels config.ChannelsConfig
			if h.serviceManager != nil {
				channels = h.serviceManager.GetChannels()
			}
			for i, remote := range provider.RemoteTunerStatuses(ctx) {
				result = append(result, *apiRemoteTuner(remote, i, channels))
			}
		}
	}
	return &result, nil
}

func apiRemoteTuner(remote stream.RemoteTunerStatus, position int, channels config.ChannelsConfig) *apigen.TunerDevice {
	result := apiTuner(remote.Status)
	result.Types = make([]string, 0)
	var currentType, currentChannel string
	ambiguous := false
	for _, channel := range channels {
		if config.IsChannelDisabled(channel) {
			continue
		}
		for _, route := range channel.RoutesOrDefault() {
			if route.Remote != remote.Remote || route.IsDisabled != nil && *route.IsDisabled {
				continue
			}
			if slices.Contains(remote.Status.Types, route.Type) && !slices.Contains(result.Types, channel.Type) {
				result.Types = append(result.Types, channel.Type)
			}
			if route.Type == remote.Status.CurrentChannelType && route.Channel == remote.Status.CurrentChannel {
				if currentType != "" && (currentType != channel.Type || currentChannel != channel.Channel) {
					ambiguous = true
				}
				currentType, currentChannel = channel.Type, channel.Channel
			}
		}
	}
	// Keep upstream selection details when the logical channel is ambiguous.
	// TunedChannel always describes the upstream's actual reception route.
	if currentType != "" && !ambiguous {
		result.CurrentChannelType = apigen.NewOptString(currentType)
		result.CurrentChannel = apigen.NewOptString(currentChannel)
	}
	// Remote indexes only have meaning on their own server. Keep list keys
	// distinct from local tuners without making remote tuner process endpoints
	// accidentally address a local device.
	result.Index = -position - 1
	result.Name = remote.Remote
	if remote.Status.Name != "" {
		result.Name += " / " + remote.Status.Name
	}
	result.IsRemote = true
	return result
}

func (h *Handler) GetTuner(_ context.Context, params apigen.GetTunerParams) (apigen.GetTunerRes, error) {
	status, ok := h.tunerManager.Status(params.Index)
	if !ok {
		return notFound("tuner not found"), nil
	}
	return apiTuner(status), nil
}

func (h *Handler) GetTunerProcess(_ context.Context, params apigen.GetTunerProcessParams) (apigen.GetTunerProcessRes, error) {
	status, ok := h.tunerManager.Status(params.Index)
	if !ok {
		return notFound("tuner not found"), nil
	}
	return &apigen.TunerProcess{Pid: status.PID}, nil
}

func apiTuner(status tuner.Status) *apigen.TunerDevice {
	result := &apigen.TunerDevice{
		Index: status.Index, Name: status.Name, Types: status.Types,
		Command: status.Command, Pid: status.PID, Users: make([]apigen.TunerUser, len(status.Users)),
		IsAvailable: status.IsAvailable,
		IsRemote:    false,
		IsFree:      status.IsFree, IsUsing: status.IsUsing, IsFault: status.IsFault,
	}
	if status.CurrentChannelType != "" {
		result.CurrentChannelType = apigen.NewOptString(status.CurrentChannelType)
		result.CurrentChannel = apigen.NewOptString(status.CurrentChannel)
	}
	if status.TunedChannelType != "" {
		result.TunedChannelType = apigen.NewOptString(status.TunedChannelType)
		result.TunedChannel = apigen.NewOptString(status.TunedChannel)
	}
	for i := range status.Users {
		result.Users[i] = apiTunerUser(status.Users[i])
	}
	return result
}

func apiTunerUser(user tuner.User) apigen.TunerUser {
	result := apigen.TunerUser{
		ID: user.ID, Priority: user.Priority,
		DisableDecoder: apigen.NewOptBool(user.DisableDecoder),
	}
	if user.Agent != "" {
		result.Agent = apigen.NewOptString(user.Agent)
	}
	if user.URL != "" {
		result.URL = apigen.NewOptString(user.URL)
	}
	if user.StreamSetting.Channel != nil {
		setting := apigen.TunerUserStreamSetting{Channel: apiConfiguredChannel(user.StreamSetting.Channel)}
		if user.StreamSetting.NetworkID != nil {
			setting.NetworkId = apigen.NewOptInt(int(*user.StreamSetting.NetworkID))
		}
		if user.StreamSetting.ServiceID != nil {
			setting.ServiceId = apigen.NewOptInt(int(*user.StreamSetting.ServiceID))
		}
		if user.StreamSetting.EventID != nil {
			setting.EventId = apigen.NewOptInt(int(*user.StreamSetting.EventID))
		}
		if user.StreamSetting.NoProvide != nil {
			setting.NoProvide = apigen.NewOptBool(*user.StreamSetting.NoProvide)
		}
		if user.StreamSetting.ParseNIT != nil {
			setting.ParseNIT = apigen.NewOptBool(*user.StreamSetting.ParseNIT)
		}
		if user.StreamSetting.ParseSDT != nil {
			setting.ParseSDT = apigen.NewOptBool(*user.StreamSetting.ParseSDT)
		}
		if user.StreamSetting.ParseEIT != nil {
			setting.ParseEIT = apigen.NewOptBool(*user.StreamSetting.ParseEIT)
		}
		result.StreamSetting = apigen.NewOptTunerUserStreamSetting(setting)
	}
	if len(user.StreamInfo) > 0 {
		info := make(apigen.TunerUserStreamInfo, len(user.StreamInfo))
		for key, item := range user.StreamInfo {
			info[key] = apigen.TunerUserStreamInfoItem{Packet: item.Packet, Drop: item.Drop}
		}
		result.StreamInfo = apigen.NewOptTunerUserStreamInfo(info)
	}
	return result
}

func apiConfiguredChannel(channel *config.ChannelConfig) apigen.ConfigChannelsItem {
	result := apigen.ConfigChannelsItem{
		Name:    channel.Name,
		Type:    channel.Type,
		Channel: channel.Channel,
		Routes:  apiConfiguredChannelRoutes(channel.RoutesOrDefault()),
	}
	if channel.ServiceId != nil {
		result.ServiceId = apigen.NewOptServiceId(apigen.ServiceId(*channel.ServiceId))
	}
	if channel.TsmfRelTs != nil {
		result.TsmfRelTs = apigen.NewOptInt(int(*channel.TsmfRelTs))
	}
	if channel.CommandVars != nil {
		result.CommandVars = apigen.NewOptConfigChannelsItemCommandVars(apiConfigChannelCommandVars(channel.CommandVars))
	}
	if channel.IsDisabled != nil {
		result.IsDisabled = apigen.NewOptBool(*channel.IsDisabled)
	}
	return result
}

func apiConfiguredChannelRoutes(routes []config.ChannelRouteConfig) []apigen.ConfigChannelRoute {
	result := make([]apigen.ConfigChannelRoute, len(routes))
	for i, route := range routes {
		result[i] = apigen.ConfigChannelRoute{
			Type:    route.Type,
			Channel: route.Channel,
		}
		if route.Id != "" {
			result[i].ID = apigen.NewOptString(route.Id)
		}
		if route.Remote != "" {
			result[i].Remote = apigen.NewOptString(route.Remote)
		}
		if route.ServiceId != nil {
			result[i].ServiceId = apigen.NewOptServiceId(apigen.ServiceId(*route.ServiceId))
		}
		if route.TsmfRelTs != nil {
			result[i].TsmfRelTs = apigen.NewOptInt(int(*route.TsmfRelTs))
		}
		if route.CommandVars != nil {
			result[i].CommandVars = apigen.NewOptConfigChannelRouteCommandVars(apiConfigRouteCommandVars(route.CommandVars))
		}
		if route.IsDisabled != nil {
			result[i].IsDisabled = apigen.NewOptBool(*route.IsDisabled)
		}
		if route.Priority != nil {
			result[i].Priority = apigen.NewOptInt(*route.Priority)
		}
	}
	return result
}

func apiConfigChannelCommandVars(values map[string]any) apigen.ConfigChannelsItemCommandVars {
	result := make(apigen.ConfigChannelsItemCommandVars, len(values))
	for key, value := range values {
		result[key] = apiRawJSON(value)
	}
	return result
}

func apiConfigRouteCommandVars(values map[string]any) apigen.ConfigChannelRouteCommandVars {
	result := make(apigen.ConfigChannelRouteCommandVars, len(values))
	for key, value := range values {
		result[key] = apiRawJSON(value)
	}
	return result
}

func apiRawJSON(value any) jx.Raw {
	data, err := json.Marshal(value)
	if err != nil {
		return jx.Raw("null")
	}
	return jx.Raw(data)
}

func (h *Handler) KillTunerProcess(ctx context.Context, params apigen.KillTunerProcessParams) (apigen.KillTunerProcessRes, error) {
	if err := h.tunerManager.KillProcess(ctx, params.Index); err != nil {
		if errors.Is(err, tuner.ErrTunerNotFound) {
			return notFound("tuner not found"), nil
		}
		return nil, err
	}
	return &apigen.KillTunerProcessNoContent{}, nil
}

func (h *Handler) SetTunerUserPriority(_ context.Context, req *apigen.TunerUserPriority, params apigen.SetTunerUserPriorityParams) (apigen.SetTunerUserPriorityRes, error) {
	setter, ok := h.tunerManager.(interface{ SetUserPriority(string, int) error })
	if !ok {
		return notFound("tuner user not found"), nil
	}
	if err := setter.SetUserPriority(params.UserId, req.Priority); err != nil {
		if errors.Is(err, tuner.ErrUserNotFound) {
			return notFound("tuner user not found"), nil
		}
		return nil, err
	}
	return &apigen.SetTunerUserPriorityNoContent{}, nil
}
