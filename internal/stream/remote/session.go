package remote

import (
	"context"

	"github.com/21S1298001/mahiron/internal/bml"
	"github.com/21S1298001/mahiron/internal/config"
	"github.com/21S1298001/mahiron/internal/isdb"
	"github.com/21S1298001/mahiron/internal/mirakurun"
	"github.com/21S1298001/mahiron/internal/model"
	"github.com/21S1298001/mahiron/internal/stream/channel"
	"github.com/21S1298001/mahiron/internal/stream/schedule"
	"github.com/21S1298001/mahiron/internal/stream/source"
)

type SessionConfig struct {
	DataBroadcastDisabled bool
	Client                *Client
	Handle                source.InputHandle
	// ModuleStore shares retained modules across sessions. Nil disables shared caching.
	ModuleStore bml.ModuleStore
}

// Session adds remote API-backed operations to the shared TS ChannelSession.
type Session struct {
	*channel.ChannelSession
	client       *Client
	input        source.ChannelInput
	routeChannel config.ChannelConfig
}

func NewSession(config SessionConfig) *Session {
	metadata := config.Handle.Metadata()
	return &Session{
		ChannelSession: channel.NewChannelSession(channel.Config{
			Channel:               metadata.PublicChannel.Channel,
			Handle:                config.Handle,
			Type:                  metadata.PublicChannel.Type,
			ModuleStore:           config.ModuleStore,
			DataBroadcastDisabled: config.DataBroadcastDisabled,
		}),
		client:       config.Client,
		input:        config.Handle.Input(),
		routeChannel: metadata.RouteChannel,
	}
}

// Input returns the input the session reads.
func (s *Session) Input() source.ChannelInput { return s.input }

// use keeps the session registered during an operation that only calls the
// remote's API, and lets it go afterwards like a stream does.
func (s *Session) use() func() {
	if input, ok := s.input.(interface{ Use() func() }); ok {
		return input.Use()
	}
	return func() {}
}

func (s *Session) ScanServices(ctx context.Context) ([]model.Service, error) {
	defer s.use()()
	return s.client.ScanServices(ctx, s.routeChannel.Type, s.routeChannel.Channel)
}

func (s *Session) ListServicePrograms(ctx context.Context, networkID, serviceID uint16) ([]model.Event, error) {
	defer s.use()()
	return s.client.ListServicePrograms(ctx, networkID, serviceID)
}

// CollectSchedule is not supported: EPG gathering copies the remote's stored
// programs through ListServicePrograms instead.
func (s *Session) CollectSchedule(context.Context, func(model.ScheduleUpdate) error, func(model.PresentFollowing) error) error {
	return ErrEITObservationUnsupported
}

// ObserveLogos reports the logos of the remote's services, completed with
// the common fixed palette like the logos a local session decodes.
func (s *Session) ObserveLogos(ctx context.Context, observe func(model.Logo) error) error {
	defer s.use()()
	services, err := s.client.ListChannelServices(ctx, s.routeChannel.Type, s.routeChannel.Channel)
	if err != nil {
		return err
	}
	for i := range services {
		// The scan conversion holds the only logo heuristic: a logo counts
		// only when the remote reports both an ID and actual logo data.
		scan := mirakurun.ScanServiceModelFromAPI(&services[i])
		if scan.Logo == nil {
			continue
		}
		data, err := s.client.GetLogoImage(ctx, scan.Key.MirakurunID())
		if err != nil {
			return err
		}
		data, err = isdb.NormalizeARIBLogoPNG(data)
		if err != nil {
			return err
		}
		logo := model.Logo{
			NetworkID: scan.Key.NetworkID, LogoID: scan.Logo.LogoID, LogoType: 5, Data: data,
			Unversioned: true, Services: []model.ServiceKey{scan.Key},
		}
		if err := observe(logo); err != nil {
			return err
		}
	}
	return nil
}

func (s *Session) ScheduleSource() schedule.Source {
	return schedule.StoredSource(s.ListServicePrograms)
}
