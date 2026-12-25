package mmt

import (
	"bytes"
	"testing"
)

func FuzzParseSection(f *testing.F) {
	for _, id := range []byte{TableIDTLVNITActual, TableIDMHEITPF, TableIDMHEITSStart, TableIDMHBIT, TableIDMHSDTActual, TableIDMHTOT, TableIDMHCDT} {
		f.Add(append([]byte{id, 0xb0}, make([]byte, 40)...))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 3 || len(data) > 4091 {
			return
		}
		// A hostile broadcaster sends matching lengths and CRCs too.
		s := Section(append(bytes.Clone(data), 0, 0, 0, 0))
		length := len(s) - 3
		s[1], s[2] = s[1]&0xf0|byte(length>>8), byte(length)
		crc := crc32MPEG2(s[:len(s)-4])
		s[len(s)-4], s[len(s)-3], s[len(s)-2], s[len(s)-1] = byte(crc>>24), byte(crc>>16), byte(crc>>8), byte(crc)

		var descriptors []Descriptor
		if v, err := ParseMHEIT(s); err == nil {
			for _, e := range v.Events {
				descriptors = append(descriptors, e.Descriptors...)
			}
		}
		if v, err := ParseMHSDT(s); err == nil {
			for _, e := range v.Services {
				descriptors = append(descriptors, e.Descriptors...)
			}
		}
		if v, err := ParseMHBIT(s); err == nil {
			for _, e := range v.Broadcasters {
				descriptors = append(descriptors, e.Descriptors...)
			}
		}
		if v, err := ParseMHCDT(s); err == nil {
			_, _ = JoinLogoData([][]byte{v.DataModule, v.DataModule})
		}
		if v, err := ParseTLVNIT(s); err == nil {
			for _, d := range v.NetworkDescriptors {
				_, _ = ParseRemoteControlKeyDescriptor(d)
				_, _ = ParseServiceListDescriptor(d)
			}
		}
		_, _ = ParseMHTOT(s)
		if v, err := parseDescriptors(data); err == nil {
			descriptors = append(descriptors, v...)
		}
		for _, d := range descriptors {
			_, _ = ParseMHServiceDescriptor(d)
			_, _ = ParseMHShortEventDescriptor(d)
			if v, err := ParseMHExtendedEventDescriptor(d); err == nil {
				JoinExtendedEvent([]*MHExtendedEventDescriptor{v, v})
			}
			_, _ = ParseMHContentDescriptor(d)
			_, _ = ParseVideoComponentDescriptor(d)
			if v, err := ParseMHAudioComponentDescriptor(d); err == nil {
				v.SamplingRateHz()
			}
			_, _ = ParseMHEventGroupDescriptor(d)
			_, _ = ParseMHSeriesDescriptor(d)
			_, _ = ParseMHStreamIdentifierDescriptor(d)
			_, _ = ParseMHParentalRatingDescriptor(d)
			_, _ = ParseMHLogoTransmissionDescriptor(d)
			_, _ = ParseIPDataFlowDescriptor(d)
		}
	})
}

func FuzzPackets(f *testing.F) {
	f.Add([]byte{TLVSyncByte, TLVPacketTypeCompressedIP, 0, 3, 0, 0, CompressedHeaderNone})
	f.Add([]byte{0, 0, 0, 0, 0, 0, 8, 0, TableIDPLT, 0, 0, 2, 0, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		var flows FlowTracker
		var assembler MessageAssembler
		reader := NewTLVReader(bytes.NewReader(data))
		for {
			p, err := reader.Next()
			if err != nil {
				break
			}
			u, err := ParseUDPPacket(p)
			if err != nil {
				continue
			}
			flow, _ := flows.Flow(u)
			if m, err := ParseMMTPPacket(u.Payload); err == nil {
				_, _ = assembler.Feed(flow, m)
			}
		}
		if m, err := ParseMMTPPacket(data); err == nil {
			_, _ = assembler.Feed(IPDataFlow{}, m)
		}
		if pa, err := ParsePAMessage(Message(data)); err == nil {
			for _, table := range pa.Tables {
				_, _ = ParsePLT(table)
				_, _ = ParseMPT(table)
			}
		}
		_, _ = Message(data).Section()
	})
}
