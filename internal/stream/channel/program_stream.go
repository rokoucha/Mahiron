package channel

import (
	"context"
	"io"

	"github.com/21S1298001/mahiron/internal/model"
)

func (s *Session) programStream(ctx context.Context, event model.Event, decode bool, dst io.Writer) error {
	d, err := s.streamDemuxer(decode)
	if err != nil {
		return err
	}
	// Without a descrambler the decoded stream comes straight from the input,
	// so the raw demuxer may not be running to report EIT p/f.
	receiver := s.rawDemuxer
	if s.descrambler == nil {
		receiver = d
	}
	return s.input.WithUser(ctx, func(ctx context.Context) error { return receiver.SubscribeProgram(ctx, d, event, dst) })
}
