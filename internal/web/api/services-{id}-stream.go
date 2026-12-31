package api

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strconv"

	"github.com/21S1298001/mahiron/internal/stream"
	apigen "github.com/21S1298001/mahiron/internal/web/api/gen"
)

func (h *Handler) GetServiceStream(ctx context.Context, params apigen.GetServiceStreamParams) (apigen.GetServiceStreamRes, error) {
	service, err := h.serviceManager.GetServiceById(ctx, strconv.FormatInt(params.ID, 10))
	if err != nil {
		return nil, err
	}
	if service == nil {
		return &apigen.GetServiceStreamNotFound{}, nil
	}
	decode := shouldDecode(params.Decode)
	serviceID := service.Key.ServiceID
	networkID := service.Key.NetworkID
	ctx, userID := tunerUserContext(ctx, params.XMirakurunPriority, decode, h.serviceManager.GetChannel(service.ChannelType, service.ChannelId), &networkID, &serviceID)
	release := h.registerTunerUser(ctx)

	session, err := h.streamManager.GetOrCreate(ctx, service.ChannelType, service.ChannelId, string(params.Transport.Value))
	if err != nil {
		release()
		if errors.Is(err, stream.ErrChannelNotFound) {
			return &apigen.GetServiceStreamNotFound{}, nil
		}
		if errors.Is(err, stream.ErrTunerNotFound) || errors.Is(err, stream.ErrUnsupportedTuner) || errors.Is(err, stream.ErrTunerUnavailable) {
			return &apigen.GetServiceStreamServiceUnavailable{}, nil
		}
		return nil, err
	}

	setStreamTransport(ctx, session.Transport())
	fo, fi := io.Pipe()
	go func() {
		defer release()
		defer func() { _ = fi.Close() }()
		slog.Info("stream request started", "type", service.ChannelType, "channel", service.ChannelId, "kind", "service", "networkId", networkID, "serviceId", serviceID, "decode", decode, "userId", userID)
		if err := session.ServiceStream(ctx, service.Key.ServiceID, decode, fi); err != nil && !errors.Is(err, io.ErrClosedPipe) {
			slog.Error("failed to stream service", "service", service.Id, "err", err)
		}
		slog.Debug("stream request finished", "type", service.ChannelType, "channel", service.ChannelId, "kind", "service", "networkId", networkID, "serviceId", serviceID, "decode", decode, "userId", userID)
	}()

	return &apigen.GetServiceStreamOKHeaders{
		XMirakurunTunerUserID: apigen.NewOptString(userID),
		Response: apigen.GetServiceStreamOK{
			Data: fo,
		},
	}, nil
}

func (h *Handler) ServicesIDStreamHead(ctx context.Context, params apigen.ServicesIDStreamHeadParams) (apigen.ServicesIDStreamHeadRes, error) {
	service, err := h.serviceManager.GetServiceById(ctx, strconv.FormatInt(params.ID, 10))
	if err != nil {
		return nil, err
	}
	if service == nil {
		return &apigen.ServicesIDStreamHeadNotFound{}, nil
	}
	decode := shouldDecode(params.Decode)
	serviceID := service.Key.ServiceID
	networkID := service.Key.NetworkID
	channel := h.serviceManager.GetChannel(service.ChannelType, service.ChannelId)
	if channel != nil && !hasTransport(channel, params.Transport) {
		return &apigen.ServicesIDStreamHeadNotFound{}, nil
	}
	_, userID := tunerUserContext(ctx, params.XMirakurunPriority, decode, channel, &networkID, &serviceID)

	return &apigen.ServicesIDStreamHeadOK{
		XMirakurunTunerUserID: apigen.NewOptString(userID),
	}, nil
}
