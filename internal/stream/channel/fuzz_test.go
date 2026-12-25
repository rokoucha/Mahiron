package channel

import (
	"testing"

	"github.com/21S1298001/mahiron/ts"
)

func FuzzEventsFromEIT(f *testing.F) {
	for _, tag := range []byte{ts.DescriptorTagShortEvent, ts.DescriptorTagExtendedEvent, ts.DescriptorTagComponent, ts.DescriptorTagContent, ts.DescriptorTagAudioComponent, ts.DescriptorTagSeries, ts.DescriptorTagEventGroup, ts.DescriptorTagParentalRating} {
		f.Add(append([]byte{tag, 16}, make([]byte, 16)...))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		EventsFromEIT(&ts.EIT{Events: []ts.EITEvent{{Descriptors: ts.ParseDescriptors(data)}}})
	})
}
