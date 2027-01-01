package service

import (
	"slices"
	"testing"

	"github.com/21S1298001/mahiron/internal/model"
)

func TestOrderServicesUsesMirakurunChannelTypeOrder(t *testing.T) {
	var services []*Service
	for _, channelType := range []string{"GR_B", "SKY", "CATV", "CS", "BS4K", "BS", "GR_A", "GR"} {
		services = append(services, testOrderService(channelType, channelType, 0, 4, 1, 101))
	}
	assertServiceOrder(t, services, "GR", "BS", "CS", "SKY", "BS4K", "CATV", "GR_A", "GR_B")
}

func TestOrderServicesSortsTerrestrialByTypeKeyAndStation(t *testing.T) {
	assertServiceOrder(t, []*Service{
		testOrderService("no-key", "GR", 0, 0x7FE2, 0x7FE2, 0x0410),
		testOrderService("one-seg", "GR", 1, 0x7FE0, 0x7FE0, 0x0580),
		testOrderService("data", "GR", 1, 0x7FE0, 0x7FE0, 0x0480),
		testOrderService("key-3-region-27", "GR", 3, 0x7E47, 0x7E47, 0x6C38),
		testOrderService("key-3-region-24-sub", "GR", 3, 0x7E77, 0x7E77, 0x6039),
		testOrderService("key-3-region-24", "GR", 3, 0x7E77, 0x7E77, 0x6038),
		testOrderService("key-1", "GR", 1, 0x7FE0, 0x7FE0, 0x0400),
	}, "key-1", "key-3-region-24", "key-3-region-24-sub", "key-3-region-27", "no-key", "data", "one-seg")
}

func TestOrderServicesSortsSatelliteByServiceID(t *testing.T) {
	for _, networkID := range []uint16{0x0004, 0x0007, 0x000B} {
		assertServiceOrder(t, []*Service{
			testOrderService("211", "BS", 0, networkID, 1, 211),
			testOrderService("141", "BS", 4, networkID, 1, 141),
			testOrderService("101", "BS", 0, networkID, 2, 101),
			testOrderService("181", "BS", 8, networkID, 1, 181),
		}, "101", "141", "181", "211")
	}
}

func TestOrderServicesPutsCableServicesAfterTerrestrial(t *testing.T) {
	assertServiceOrder(t, []*Service{
		testOrderService("cable-401", "CATV", 0, 0xFFFA, 1, 401),
		testOrderService("cable-115", "CATV", 0, 0xFFFE, 1, 115),
		testOrderService("terrestrial", "CATV", 11, 0x7E7F, 0x7E7F, 0x6078),
	}, "terrestrial", "cable-115", "cable-401")
}

func TestOrderServicesIsDeterministicForTheSameServiceID(t *testing.T) {
	assertServiceOrder(t, []*Service{
		testOrderService("network-7", "CS", 0, 7, 1, 101),
		testOrderService("network-6-stream-2-b", "CS", 0, 6, 2, 101),
		testOrderService("network-6-stream-2-a", "CS", 0, 6, 2, 101),
		testOrderService("network-6-stream-1", "CS", 0, 6, 1, 101),
	}, "network-6-stream-1", "network-6-stream-2-a", "network-6-stream-2-b", "network-7")
}

// testOrderService builds a service; a remoteKey of 0 means no key.
func testOrderService(name, channelType string, remoteKey uint8, networkID, streamID, serviceID uint16) *Service {
	svc := &Service{
		Id: name,
		Service: model.Service{
			Key:  model.ServiceKey{NetworkID: networkID, StreamID: streamID, ServiceID: serviceID},
			Name: name,
		},
		ChannelType: channelType,
	}
	if remoteKey != 0 {
		svc.RemoteControlKey = &remoteKey
	}
	return svc
}

func assertServiceOrder(t *testing.T, services []*Service, want ...string) {
	t.Helper()
	var got []string
	for _, service := range orderServices(services) {
		got = append(got, service.Name)
	}
	if !slices.Equal(got, want) {
		t.Errorf("ordered services = %v, want %v", got, want)
	}
}
