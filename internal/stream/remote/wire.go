package remote

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"time"

	"github.com/21S1298001/mahiron/internal/mirakurun"
	"github.com/21S1298001/mahiron/internal/model"
	"github.com/21S1298001/mahiron/internal/tuner"
	apigen "github.com/21S1298001/mahiron/internal/web/api/gen"
)

type remoteTuner struct {
	Users []struct {
		ID            string `json:"id"`
		Priority      int    `json:"priority"`
		StreamSetting struct {
			Channel struct {
				Type    string `json:"type"`
				Channel string `json:"channel"`
			} `json:"channel"`
		} `json:"streamSetting"`
	} `json:"users"`
	Index              int      `json:"index"`
	Name               string   `json:"name"`
	Types              []string `json:"types"`
	Command            string   `json:"command"`
	PID                int      `json:"pid"`
	IsAvailable        bool     `json:"isAvailable"`
	IsFree             bool     `json:"isFree"`
	IsUsing            bool     `json:"isUsing"`
	IsFault            bool     `json:"isFault"`
	CurrentChannelType string   `json:"currentChannelType"`
	CurrentChannel     string   `json:"currentChannel"`
	TunedChannelType   string   `json:"tunedChannelType"`
	TunedChannel       string   `json:"tunedChannel"`
}

func (t remoteTuner) Status() tuner.Status {
	status := tuner.Status{
		Index: t.Index, Name: t.Name, Types: t.Types, Command: t.Command, PID: t.PID,
		IsAvailable: t.IsAvailable, IsFree: t.IsFree, IsUsing: t.IsUsing, IsFault: t.IsFault,
		CurrentChannelType: t.CurrentChannelType, CurrentChannel: t.CurrentChannel,
		TunedChannelType: t.TunedChannelType, TunedChannel: t.TunedChannel,
	}
	for _, user := range t.Users {
		status.Users = append(status.Users, tuner.User{ID: user.ID, Priority: user.Priority})
		// Mirakurun reports the received channel only on the tuner's users.
		if channel := user.StreamSetting.Channel; status.CurrentChannel == "" && channel.Channel != "" {
			status.CurrentChannelType, status.CurrentChannel = channel.Type, channel.Channel
		}
	}
	return status
}

func (t remoteTuner) matchesRoute(channelType, channel string) bool {
	if channel == "" {
		return false
	}
	return t.TunedChannelType == channelType && t.TunedChannel == channel ||
		t.CurrentChannelType == channelType && t.CurrentChannel == channel
}

// reportsChannel is false for servers such as mirakc, whose tuner list omits
// the channel a busy tuner receives.
func (t remoteTuner) reportsChannel() bool {
	return t.TunedChannel != "" || t.CurrentChannel != ""
}

type remoteEvent struct {
	Resource string          `json:"resource"`
	Type     string          `json:"type"`
	Data     json.RawMessage `json:"data"`
}

func readRemoteEvents(ctx context.Context, src io.Reader, updater ProgramUpdater, updateTuner func(string, tuner.Status)) error {
	return readRemoteEventsBatched(ctx, src, updater, updateTuner, 3*time.Second, 1000)
}

type scannedRemoteEvent struct {
	line []byte
	err  error
}

// readRemoteEventsBatched keeps the event stream moving while amortizing the
// durable SQLite commit used by program.Manager. A remote can emit tens of
// thousands of program updates per hour; committing each event separately is
// especially expensive when the database lives on network storage.
func readRemoteEventsBatched(ctx context.Context, src io.Reader, updater ProgramUpdater, updateTuner func(string, tuner.Status), flushInterval time.Duration, maxBatchSize int) error {
	if flushInterval <= 0 {
		flushInterval = 250 * time.Millisecond
	}
	if maxBatchSize <= 0 {
		maxBatchSize = 256
	}

	scanCtx, cancelScan := context.WithCancel(ctx)
	defer cancelScan()
	scanned := make(chan scannedRemoteEvent, maxBatchSize)
	go scanRemoteEvents(scanCtx, src, scanned)

	ticker := time.NewTicker(flushInterval)
	defer ticker.Stop()
	pending := make(map[int64]model.Event, maxBatchSize)
	order := make([]int64, 0, maxBatchSize)
	flush := func() error {
		if len(pending) == 0 || updater == nil {
			return nil
		}
		events := make([]model.Event, 0, len(pending))
		for _, id := range order {
			if item, ok := pending[id]; ok {
				events = append(events, item)
			}
		}
		if err := updater.UpsertEvents(ctx, events); err != nil {
			return err
		}
		clear(pending)
		order = order[:0]
		return nil
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := flush(); err != nil {
				return err
			}
		case item, ok := <-scanned:
			if !ok {
				return flush()
			}
			if item.err != nil {
				if errors.Is(item.err, context.Canceled) {
					return nil
				}
				return errors.Join(item.err, flush())
			}
			var event remoteEvent
			if json.Unmarshal(item.line, &event) != nil {
				continue
			}
			switch event.Resource {
			case "program":
				if updater != nil && event.Type == "remove" {
					// Flush earlier writes before deletion; later creates may reuse the ID.
					if err := flush(); err != nil {
						return err
					}
					if err := removeRemoteProgram(ctx, updater, event.Data); err != nil {
						return err
					}
					continue
				}
				if updater == nil || event.Type != "update" && event.Type != "create" {
					continue
				}
				program, err := decodeRemoteProgram(event.Data)
				if err != nil {
					continue
				}
				id := model.ProgramID(program.Key, program.EventID)
				if _, exists := pending[id]; !exists {
					order = append(order, id)
				}
				pending[id] = program
				if len(pending) >= maxBatchSize {
					if err := flush(); err != nil {
						return err
					}
				}
			case "tuner":
				if updateTuner == nil {
					continue
				}
				var item remoteTuner
				if json.Unmarshal(event.Data, &item) == nil {
					updateTuner(event.Type, item.Status())
				}
			}
		}
	}
}

func scanRemoteEvents(ctx context.Context, src io.Reader, dst chan<- scannedRemoteEvent) {
	defer close(dst)
	scanner := bufio.NewScanner(src)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := bytes.TrimSuffix(bytes.TrimSpace(scanner.Bytes()), []byte(","))
		if len(line) == 0 || bytes.Equal(line, []byte("[")) || bytes.Equal(line, []byte("]")) {
			continue
		}
		item := scannedRemoteEvent{line: bytes.Clone(line)}
		select {
		case dst <- item:
		case <-ctx.Done():
			return
		}
	}
	if err := scanner.Err(); err != nil && !errors.Is(err, context.Canceled) {
		select {
		case dst <- scannedRemoteEvent{err: err}:
		case <-ctx.Done():
		}
	}
}

// remoteProgram accepts null optional metadata fields emitted by some
// Mirakurun-compatible servers, while retaining the generated API validation.
type remoteProgram struct {
	apigen.Program
}

func (p *remoteProgram) UnmarshalJSON(data []byte) error {
	var api apigen.Program
	originalErr := json.Unmarshal(data, &api)
	if originalErr == nil {
		p.Program = api
		return nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return originalErr
	}
	var items []map[string]json.RawMessage
	if raw, ok := fields["relatedItems"]; ok {
		if err := json.Unmarshal(raw, &items); err != nil {
			return originalErr
		}
	}
	changed := false
	for _, item := range items {
		for _, name := range []string{"type", "networkId", "transportStreamId", "serviceId", "eventId"} {
			if bytes.Equal(bytes.TrimSpace(item[name]), []byte("null")) {
				delete(item, name)
				changed = true
			}
		}
	}
	if changed {
		related, err := json.Marshal(items)
		if err != nil {
			return err
		}
		fields["relatedItems"] = related
	}
	var video map[string]json.RawMessage
	if raw, ok := fields["video"]; ok && json.Unmarshal(raw, &video) == nil {
		if bytes.Equal(bytes.TrimSpace(video["resolution"]), []byte("null")) {
			delete(video, "resolution")
			normalizedVideo, err := json.Marshal(video)
			if err != nil {
				return err
			}
			fields["video"] = normalizedVideo
			changed = true
		}
	}
	if !changed {
		return originalErr
	}
	normalized, err := json.Marshal(fields)
	if err != nil {
		return err
	}
	api = apigen.Program{}
	if err := json.Unmarshal(normalized, &api); err != nil {
		return err
	}
	p.Program = api
	return nil
}

func decodeRemoteProgram(data json.RawMessage) (model.Event, error) {
	var api remoteProgram
	if err := json.Unmarshal(data, &api); err != nil {
		return model.Event{}, err
	}
	return mirakurun.EventFromAPI(&api.Program), nil
}

func removeRemoteProgram(ctx context.Context, updater ProgramUpdater, data json.RawMessage) error {
	var item struct {
		ID int64 `json:"id"`
	}
	if json.Unmarshal(data, &item) != nil || item.ID <= 0 {
		return nil
	}
	remover, ok := updater.(ProgramRemover)
	if !ok {
		return errors.New("remote program updater does not support removals")
	}
	return remover.RemovePrograms(ctx, []int64{item.ID})
}
