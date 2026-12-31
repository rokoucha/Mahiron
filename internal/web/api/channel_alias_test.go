package api

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/21S1298001/mahiron/internal/config"
	"github.com/21S1298001/mahiron/internal/db"
	"github.com/21S1298001/mahiron/internal/model"
	"github.com/21S1298001/mahiron/internal/service"
	"github.com/21S1298001/mahiron/internal/stream"
	"github.com/21S1298001/mahiron/internal/stream/remote"
	apigen "github.com/21S1298001/mahiron/internal/web/api/gen"
)

// canonicalStreamManager records the channels the API asks for.
type canonicalStreamManager struct {
	StreamManager
	requested []string
}

type aliasTestSession struct{ stream.Session }

func (aliasTestSession) Transport() string { return config.TransportTS }

func (aliasTestSession) ChannelStream(_ context.Context, _ bool, dst io.Writer) error {
	_, err := dst.Write([]byte("ts"))
	return err
}

func (m *canonicalStreamManager) GetOrCreate(_ context.Context, channelType, channel, _ string) (stream.Session, error) {
	m.requested = append(m.requested, "stream "+channelType+"/"+channel)
	return aliasTestSession{}, nil
}

func (m *canonicalStreamManager) CheckAvailable(_ context.Context, channelType, channel, _ string) error {
	m.requested = append(m.requested, "check "+channelType+"/"+channel)
	return nil
}

func aliasTestHandler(t *testing.T) (*Handler, *canonicalStreamManager) {
	t.Helper()
	database, err := db.OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	store := service.NewSQLiteStore(database)
	for i, channel := range []string{"38", "43"} {
		id := uint16(101 + i)
		if err := store.ReplaceChannelServices(t.Context(), "CATV", channel, []*service.Service{{
			Id:      "000010010" + string(rune('1'+i)),
			Service: model.Service{Key: model.ServiceKey{NetworkID: 1, StreamID: 1, ServiceID: id}, Name: "service " + channel, Type: 1},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	streams := &canonicalStreamManager{}
	return NewHandler(HandlerConfig{
		StreamManager: streams,
		ServiceManager: service.NewManager(store, config.ChannelsConfig{
			// Split by serviceId: the alias of any entry covers the channel.
			{Name: "38a", Type: "CATV", Channel: "38", ServiceId: new(uint32(101))},
			{Name: "38b", Type: "CATV", Channel: "38", ServiceId: new(uint32(109)), Aliases: []config.ChannelAlias{{Type: "EXT1", Channel: "38"}}},
			{Name: "43", Type: "CATV", Channel: "43", Aliases: []config.ChannelAlias{{Type: "EXT1", Channel: "A"}, {Type: "OLD", Channel: "B"}}},
		}),
	}), streams
}

func TestRemoteClientUsesChannelByAlias(t *testing.T) {
	handler, streams := aliasTestHandler(t)
	server, err := apigen.NewServer(handler, handler)
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(http.StripPrefix("/api", server))
	defer httpServer.Close()
	client := remote.NewClient(config.RemoteConfig{Name: "upstream", URL: httpServer.URL + "/api"})

	for channel, name := range map[string]string{"38": "service 38", "A": "service 43"} {
		services, err := client.ListChannelServices(t.Context(), "EXT1", channel)
		if err != nil {
			t.Fatal(err)
		}
		if len(services) != 1 || services[0].Name != name {
			t.Fatalf("EXT1/%s services = %#v, want %s", channel, services, name)
		}
	}
	if err := client.CheckAvailableForRoute(t.Context(), "EXT1", "A"); err != nil {
		t.Fatal(err)
	}
	if err := client.ChannelStream(t.Context(), "EXT1", "A", true, io.Discard); err != nil {
		t.Fatal(err)
	}
	if want := []string{"check CATV/43", "stream CATV/43"}; !slices.Equal(streams.requested, want) {
		t.Fatalf("requested = %v, want %v", streams.requested, want)
	}
}

func TestChannelAliasFilters(t *testing.T) {
	handler, _ := aliasTestHandler(t)
	some := apigen.NewOptString
	for _, tc := range []struct {
		name     string
		typ, ch  apigen.OptString
		services []string
	}{
		{"unfiltered lists only real names", apigen.OptString{}, apigen.OptString{}, []string{"CATV/38", "CATV/43"}},
		{"real type", some("CATV"), apigen.OptString{}, []string{"CATV/38", "CATV/43"}},
		{"alias type", some("EXT1"), apigen.OptString{}, []string{"EXT1/38", "EXT1/A"}},
		{"alias pair", some("OLD"), some("B"), []string{"OLD/B"}},
		{"type and channel of different aliases", some("EXT1"), some("B"), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, err := handler.GetServices(t.Context(), apigen.GetServicesParams{ChannelType: tc.typ, ChannelChannel: tc.ch})
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, svc := range *res.(*apigen.GetServicesOKApplicationJSON) {
				got = append(got, svc.Channel.Value.Type+"/"+svc.Channel.Value.Channel)
			}
			slices.Sort(got)
			if !slices.Equal(got, tc.services) {
				t.Fatalf("service channels = %v, want %v", got, tc.services)
			}
			channelsRes, err := handler.GetChannels(t.Context(), apigen.GetChannelsParams{Type: tc.typ, Channel: tc.ch})
			if err != nil {
				t.Fatal(err)
			}
			got = nil
			for _, channel := range *channelsRes.(*apigen.GetChannelsOKApplicationJSON) {
				if len(channel.Services) != 1 {
					t.Fatalf("channel %s/%s services = %d, want 1", channel.Type, channel.Channel, len(channel.Services))
				}
				got = append(got, channel.Type+"/"+channel.Channel)
			}
			slices.Sort(got)
			if got = slices.Compact(got); !slices.Equal(got, tc.services) {
				t.Fatalf("channels = %v, want %v", got, tc.services)
			}
		})
	}
}

func TestChannelPathsAcceptAlias(t *testing.T) {
	handler, _ := aliasTestHandler(t)
	channel, err := handler.GetChannel(t.Context(), apigen.GetChannelParams{Type: "EXT1", Channel: "A"})
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := channel.(*apigen.Channel); !ok || got.Type != "EXT1" || got.Channel != "A" || len(got.Services) != 1 {
		t.Fatalf("channel = %#v", channel)
	}
	services, err := handler.GetServicesByChannel(t.Context(), apigen.GetServicesByChannelParams{Type: "EXT1", Channel: "A"})
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := services.(*apigen.GetServicesByChannelOKApplicationJSON); !ok || len(*got) != 1 || (*got)[0].Channel.Value.Type != "EXT1" {
		t.Fatalf("services = %#v", services)
	}
	svc, err := handler.GetServiceByChannel(t.Context(), apigen.GetServiceByChannelParams{Type: "EXT1", Channel: "A", ID: 100102})
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := svc.(*apigen.Service); !ok || got.Channel.Value.Channel != "A" {
		t.Fatalf("service = %#v", svc)
	}
}
