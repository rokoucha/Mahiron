package ts

import (
	"bytes"
	"testing"
)

// sealSection gives fuzzed bytes a matching length and CRC, so the input gets
// past the checks a hostile broadcaster would satisfy too.
func sealSection(data []byte) Section {
	if len(data) < 3 || len(data) > 4091 {
		return nil
	}
	s := append(bytes.Clone(data), 0, 0, 0, 0)
	length := len(s) - 3
	s[1] = s[1]&0xf0 | byte(length>>8)
	s[2] = byte(length)
	crc := crc32MPEG2(s[:len(s)-4])
	s[len(s)-4], s[len(s)-3], s[len(s)-2], s[len(s)-1] = byte(crc>>24), byte(crc>>16), byte(crc>>8), byte(crc)
	return s
}

func FuzzParseSection(f *testing.F) {
	for _, id := range []byte{TableIDPAT, TableIDCAT, TableIDPMT, TableIDNIT0, TableIDSDT0, TableIDEITPF0, TableIDTOT, TableIDSDTT, TableIDCDT, TableIDBIT, TableIDDSMCCDII, TableIDDSMCCDDB, TableIDDSMCCStream} {
		f.Add(append([]byte{id, 0xb0}, make([]byte, 40)...))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		s := sealSection(data)
		if s == nil {
			return
		}
		var descriptors []Descriptor
		if v, err := ParsePMT(s); err == nil {
			for _, e := range v.Elements {
				descriptors = append(descriptors, e.Descriptors...)
			}
		}
		if v, err := ParseNIT(s); err == nil {
			for _, e := range v.TransportStreams {
				descriptors = append(descriptors, e.Descriptors...)
			}
		}
		if v, err := ParseSDT(s); err == nil {
			for _, e := range v.Services {
				descriptors = append(descriptors, e.Descriptors...)
			}
		}
		if v, err := ParseEIT(s); err == nil {
			for _, e := range v.Events {
				descriptors = append(descriptors, e.Descriptors...)
			}
		}
		if v, err := ParseBIT(s); err == nil {
			for _, e := range v.Broadcasters {
				descriptors = append(descriptors, e.Descriptors...)
			}
		}
		if v, err := ParseDSMCCStream(s); err == nil {
			descriptors = append(descriptors, v.Descriptors...)
		}
		if v, err := ParseCDT(s); err == nil {
			_, _ = ParseCDTLogoImage(v)
		}
		_, _ = ParseTOT(s)
		_, _ = ParseSDTTCommonDataAnnouncements(s)
		for _, d := range append(descriptors, ParseDescriptors(data)...) {
			_, _ = ParseServiceDescriptor(d)
			_, _ = ParseServiceListDescriptor(d)
			_, _ = ParseTSInformationDescriptor(d)
			_, _ = ParseTerrestrialDeliverySystemDescriptor(d)
			_, _ = ParseExtendedBroadcasterDescriptor(d)
			_, _ = ParseBroadcasterNameDescriptor(d)
			_, _ = ParseLogoTransmissionDescriptor(d)
			_, _ = ParseDSMCCGeneralEvent(d)
			_, _ = ParseDSMCCNPTReference(d)
			_ = ParseParentalRatings(d)
			if v, err := ParseDataComponentDescriptor(d); err == nil {
				_, _ = ParseAdditionalAribBXMLInfo(v.AdditionalDataComponentInfo)
			}
		}
		_, _ = ParseLogoDataModule(data)
		_, _ = DecodeARIBString(data)

		demuxer := NewDemuxer()
		var counter byte
		for _, pid := range []uint16{PIDPAT, PIDCAT, PIDEIT} {
			for _, p := range packetizeSection(pid, s, &counter) {
				_, _ = demuxer.Feed(p)
			}
		}
	})
}

func FuzzPackets(f *testing.F) {
	f.Add(bytes.Repeat(append([]byte{SyncByte, 0x40, 0, 0x10}, make([]byte, PacketSize-4)...), 6))
	f.Fuzz(func(t *testing.T, data []byte) {
		reader := NewPacketReader(bytes.NewReader(data))
		demuxer := NewDemuxer()
		var frame TSMFFrame
		for {
			p, err := reader.Next()
			if err != nil {
				return
			}
			_, _ = demuxer.Feed(p)
			demuxer.ServicePacket(1, p)
			frame.Feed(p)
		}
	})
}
