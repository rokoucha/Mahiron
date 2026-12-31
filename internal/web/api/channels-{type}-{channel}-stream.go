package api

import (
	"context"
	"errors"
	"io"
	"log/slog"

	"github.com/21S1298001/mahiron/internal/stream"
	apigen "github.com/21S1298001/mahiron/internal/web/api/gen"
)

func (h *Handler) GetChannelStream(ctx context.Context, params apigen.GetChannelStreamParams) (apigen.GetChannelStreamRes, error) {
	decode := shouldDecode(params.Decode)
	channel := h.serviceManager.GetChannel(params.Type, params.Channel)
	if channel == nil {
		return &apigen.GetChannelStreamNotFound{}, nil
	}
	ctx, userID := tunerUserContext(ctx, params.XMirakurunPriority, decode, channel, nil, nil)
	release := h.registerTunerUser(ctx)
	session, err := h.streamManager.GetOrCreate(ctx, channel.Type, channel.Channel, string(params.Transport.Value))
	if err != nil {
		release()
		if errors.Is(err, stream.ErrChannelNotFound) {
			return &apigen.GetChannelStreamNotFound{}, nil
		}
		if errors.Is(err, stream.ErrTunerNotFound) || errors.Is(err, stream.ErrUnsupportedTuner) || errors.Is(err, stream.ErrTunerUnavailable) {
			return &apigen.GetChannelStreamServiceUnavailable{}, nil
		}
		return nil, err
	}

	setStreamTransport(ctx, session.Transport())
	fo, fi := io.Pipe()
	go func() {
		defer release()
		defer func() { _ = fi.Close() }()
		slog.Info("stream request started", "type", channel.Type, "channel", channel.Channel, "kind", "channel", "decode", decode, "userId", userID)
		if err := session.ChannelStream(ctx, decode, fi); err != nil && !errors.Is(err, io.ErrClosedPipe) {
			slog.Error("failed to stream channel", "type", channel.Type, "channel", channel.Channel, "err", err)
		}
		slog.Debug("stream request finished", "type", channel.Type, "channel", channel.Channel, "kind", "channel", "decode", decode, "userId", userID)
	}()

	return &apigen.GetChannelStreamOKHeaders{
		XMirakurunTunerUserID: apigen.NewOptString(userID),
		Response: apigen.GetChannelStreamOK{
			Data: fo,
		},
	}, nil
}

func (h *Handler) GetServiceStreamByChannel(ctx context.Context, params apigen.GetServiceStreamByChannelParams) (apigen.GetServiceStreamByChannelRes, error) {
	decode := shouldDecode(params.Decode)
	serviceID := uint16(params.ID)
	channel := h.serviceManager.GetChannel(params.Type, params.Channel)
	if channel == nil {
		return &apigen.GetServiceStreamByChannelNotFound{}, nil
	}
	ctx, userID := tunerUserContext(ctx, params.XMirakurunPriority, decode, channel, nil, &serviceID)
	release := h.registerTunerUser(ctx)
	session, err := h.streamManager.GetOrCreate(ctx, channel.Type, channel.Channel, string(params.Transport.Value))
	if err != nil {
		release()
		if errors.Is(err, stream.ErrChannelNotFound) {
			return &apigen.GetServiceStreamByChannelNotFound{}, nil
		}
		if errors.Is(err, stream.ErrTunerNotFound) || errors.Is(err, stream.ErrUnsupportedTuner) || errors.Is(err, stream.ErrTunerUnavailable) {
			return &apigen.GetServiceStreamByChannelServiceUnavailable{}, nil
		}
		return nil, err
	}

	setStreamTransport(ctx, session.Transport())
	fo, fi := io.Pipe()
	go func() {
		defer release()
		defer func() { _ = fi.Close() }()
		slog.Info("stream request started", "type", channel.Type, "channel", channel.Channel, "kind", "service", "serviceId", serviceID, "decode", decode, "userId", userID)
		if err := session.ServiceStream(ctx, serviceID, decode, fi); err != nil && !errors.Is(err, io.ErrClosedPipe) {
			slog.Error("failed to stream service by channel", "type", channel.Type, "channel", channel.Channel, "service", params.ID, "err", err)
		}
		slog.Debug("stream request finished", "type", channel.Type, "channel", channel.Channel, "kind", "service", "serviceId", serviceID, "decode", decode, "userId", userID)
	}()

	return &apigen.GetServiceStreamByChannelOKHeaders{
		XMirakurunTunerUserID: apigen.NewOptString(userID),
		Response: apigen.GetServiceStreamByChannelOK{
			Data: fo,
		},
	}, nil
}

func (h *Handler) ChannelsTypeChannelStreamHead(ctx context.Context, params apigen.ChannelsTypeChannelStreamHeadParams) (apigen.ChannelsTypeChannelStreamHeadRes, error) {
	channel := h.serviceManager.GetChannel(params.Type, params.Channel)
	if !hasTransport(channel, params.Transport) {
		return &apigen.ChannelsTypeChannelStreamHeadNotFound{}, nil
	}
	decode := shouldDecode(params.Decode)
	ctx, userID := tunerUserContext(ctx, params.XMirakurunPriority, decode, channel, nil, nil)
	checker, ok := h.streamManager.(interface {
		CheckAvailable(context.Context, string, string, string) error
	})
	if ok {
		if err := checker.CheckAvailable(ctx, channel.Type, channel.Channel, string(params.Transport.Value)); err != nil {
			if errors.Is(err, stream.ErrChannelNotFound) {
				return &apigen.ChannelsTypeChannelStreamHeadNotFound{}, nil
			}
			if errors.Is(err, stream.ErrTunerNotFound) || errors.Is(err, stream.ErrUnsupportedTuner) || errors.Is(err, stream.ErrTunerUnavailable) {
				return &apigen.ChannelsTypeChannelStreamHeadServiceUnavailable{}, nil
			}
			return nil, err
		}
	}
	return &apigen.ChannelsTypeChannelStreamHeadOK{
		XMirakurunTunerUserID: apigen.NewOptString(userID),
	}, nil
}

func (h *Handler) ChannelsTypeChannelServicesIDStreamHead(ctx context.Context, params apigen.ChannelsTypeChannelServicesIDStreamHeadParams) (apigen.ChannelsTypeChannelServicesIDStreamHeadRes, error) {
	channel := h.serviceManager.GetChannel(params.Type, params.Channel)
	if !hasTransport(channel, params.Transport) {
		return &apigen.ChannelsTypeChannelServicesIDStreamHeadNotFound{}, nil
	}
	decode := shouldDecode(params.Decode)
	serviceID := uint16(params.ID)
	_, userID := tunerUserContext(ctx, params.XMirakurunPriority, decode, channel, nil, &serviceID)
	return &apigen.ChannelsTypeChannelServicesIDStreamHeadOK{
		XMirakurunTunerUserID: apigen.NewOptString(userID),
	}, nil
}
