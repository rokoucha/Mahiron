package schedule

import (
	"testing"
	"time"

	"github.com/21S1298001/mahiron/internal/isdb"
	"github.com/21S1298001/mahiron/internal/model"
)

func TestCollectorBoundsRetainedSections(t *testing.T) {
	collector := NewCollector(isdb.ScheduleTS)
	// Audio components decode from 11 bytes each, so one section holds
	// hundreds.
	events := []model.Event{{Audios: make([]model.AudioComponent, 300)}}
	cost := retainedCost(events)
	decoded := 0
	observe := func(service uint16, section, version uint8) {
		_ = collector.Observe(Section{
			TableID: 0x50,
			Header:  isdb.SectionHeader{SectionNumber: section, LastSectionNumber: 255, SegmentLastSection: section | 7, Version: version, CurrentNext: true, LastTableID: 0x50},
			Service: model.ServiceKey{ServiceID: service},
			DecodeEvents: func() []model.Event {
				decoded++
				return events
			},
		}, time.Unix(0, 0), nil, nil)
	}
	// Replacing a section does not add to what is kept.
	for version := range uint8(32) {
		observe(0, 0, version)
	}
	if decoded != 32 || collector.retained != cost {
		t.Fatalf("decoded %d versions, retained %d, want %d", decoded, collector.retained, cost)
	}
	for service := range uint16(maxServices) {
		for section := range uint8(255) {
			observe(service, section, 31)
		}
	}
	if collector.retained < maxRetainedCost || collector.retained >= maxRetainedCost+cost {
		t.Fatalf("retained %d, want about %d", collector.retained, maxRetainedCost)
	}
}
