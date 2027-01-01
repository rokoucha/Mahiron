package service

import (
	"cmp"
	"math"
	"slices"

	"github.com/21S1298001/mahiron/internal/isdb"
)

// channelTypeOrder is Mirakurun's channel type order. Other types follow in
// alphabetical order.
var channelTypeOrder = []string{"GR", "BS", "CS", "SKY"}

// orderServices returns the services in the order a television lists them.
func orderServices(services []*Service) []*Service {
	ordered := slices.Clone(services)
	slices.SortStableFunc(ordered, compareServices)
	return ordered
}

func compareServices(a, b *Service) int {
	return cmp.Or(
		cmp.Compare(channelTypeRank(a.ChannelType), channelTypeRank(b.ChannelType)),
		cmp.Compare(a.ChannelType, b.ChannelType),
		compareChannelNumbers(a, b),
		cmp.Compare(a.Key.NetworkID, b.Key.NetworkID),
		cmp.Compare(a.Key.StreamID, b.Key.StreamID),
		cmp.Compare(a.Id, b.Id),
	)
}

func channelTypeRank(channelType string) int {
	if i := slices.Index(channelTypeOrder, channelType); i >= 0 {
		return i
	}
	return len(channelTypeOrder)
}

// compareChannelNumbers follows the three-digit numbers ARIB assigns to
// services. Terrestrial numbers (TR-B14) are made of the service type, the
// remote control key and the service number. Stations sharing a key are kept
// together by service ID instead of interleaving their service numbers.
// Everywhere else (TR-B15, TR-B39) the service ID is the number, and a remote
// control key is only a shortcut that does not affect the order.
func compareChannelNumbers(a, b *Service) int {
	aTerrestrial := isdb.IsTerrestrialNetworkID(a.Key.NetworkID)
	bTerrestrial := isdb.IsTerrestrialNetworkID(b.Key.NetworkID)
	if aTerrestrial != bTerrestrial {
		if aTerrestrial {
			return -1
		}
		return 1
	}
	if aTerrestrial {
		if c := cmp.Or(
			cmp.Compare(terrestrialServiceType(a), terrestrialServiceType(b)),
			cmp.Compare(remoteControlKeyRank(a), remoteControlKeyRank(b)),
		); c != 0 {
			return c
		}
	}
	return cmp.Compare(a.Key.ServiceID, b.Key.ServiceID)
}

// terrestrialServiceType extracts the service type from a terrestrial service
// ID: 0 is television, 1 and 2 are data and 3 is partial reception.
func terrestrialServiceType(service *Service) uint16 {
	return service.Key.ServiceID >> 7 & 3
}

// remoteControlKeyRank places services without a remote control key last.
func remoteControlKeyRank(service *Service) int {
	if service.RemoteControlKey == nil {
		return math.MaxInt
	}
	return int(*service.RemoteControlKey)
}
