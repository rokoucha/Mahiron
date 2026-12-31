package api

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/21S1298001/mahiron/internal/bml"
	"github.com/21S1298001/mahiron/internal/config"
	"github.com/21S1298001/mahiron/internal/db"
	"github.com/21S1298001/mahiron/internal/model"
	"github.com/21S1298001/mahiron/internal/program"
	"github.com/21S1298001/mahiron/internal/service"
	"github.com/21S1298001/mahiron/internal/stream"
	apigen "github.com/21S1298001/mahiron/internal/web/api/gen"
	"github.com/go-faster/jx"
)

func testProgramHandler(t *testing.T) *Handler {
	t.Helper()
	ctx := context.Background()
	database, err := db.OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	store := program.NewSQLiteStore(database)
	pm := program.NewManager(store)
	start10, start9, duration := int64(2000), int64(1000), 30000
	key := model.ServiceKey{NetworkID: 1, ServiceID: 101}
	if err := store.UpsertAll(ctx, []*program.Program{
		program.FromEvent(model.Event{Key: key, EventID: 10, StartAt: &start10, DurationMS: &duration, Name: "second"}),
		program.FromEvent(model.Event{Key: key, EventID: 9, StartAt: &start9, DurationMS: &duration, Name: "first"}),
	}); err != nil {
		t.Fatal(err)
	}

	serviceStore := service.NewSQLiteStore(database)
	if err := serviceStore.ReplaceChannelServices(ctx, "GR", "27", []*service.Service{
		{Id: "0000100101", Service: model.Service{Key: model.ServiceKey{ServiceID: 101, NetworkID: 1}, Name: "NHK Service"}, ChannelType: "GR", ChannelId: "27"},
	}); err != nil {
		t.Fatal(err)
	}
	return NewHandler(HandlerConfig{
		ProgramManager: pm,
		ServiceManager: service.NewManager(serviceStore, config.ChannelsConfig{
			{Name: "NHK", Type: "GR", Channel: "27"},
		}),
	})
}

func TestGetProgramsFiltersAndSorts(t *testing.T) {
	handler := testProgramHandler(t)

	res, err := handler.GetPrograms(context.Background(), apigen.GetProgramsParams{
		ServiceId: apigen.NewOptInt(101),
	})
	if err != nil {
		t.Fatal(err)
	}
	programs, ok := res.(*apigen.GetProgramsOKApplicationJSON)
	if !ok {
		t.Fatalf("response type = %T, want *GetProgramsOKApplicationJSON", res)
	}
	if got, want := len(*programs), 2; got != want {
		t.Fatalf("programs length = %d, want %d", got, want)
	}
	if got, want := (*programs)[0].Name.Value, "first"; got != want {
		t.Fatalf("first program name = %q, want %q", got, want)
	}
}

func TestGetProgramsFiltersByOverlappingTimeWindow(t *testing.T) {
	handler := testProgramHandler(t)

	res, err := handler.GetPrograms(context.Background(), apigen.GetProgramsParams{
		StartAt: apigen.NewOptInt64(32000),
		EndAt:   apigen.NewOptInt64(32000),
	})
	if err != nil {
		t.Fatal(err)
	}
	programs, ok := res.(*apigen.GetProgramsOKApplicationJSON)
	if !ok {
		t.Fatalf("response type = %T, want *GetProgramsOKApplicationJSON", res)
	}
	if got, want := len(*programs), 1; got != want {
		t.Fatalf("programs length = %d, want %d", got, want)
	}
	if got, want := (*programs)[0].Name.Value, "second"; got != want {
		t.Fatalf("program name = %q, want %q", got, want)
	}
}

func TestGetProgramReturnsProgramAndNotFound(t *testing.T) {
	handler := testProgramHandler(t)

	res, err := handler.GetProgram(context.Background(), apigen.GetProgramParams{ID: program.ProgramID(1, 101, 9)})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := res.(*apigen.Program); !ok {
		t.Fatalf("response type = %T, want *Program", res)
	}

	res, err = handler.GetProgram(context.Background(), apigen.GetProgramParams{ID: 999})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := res.(*apigen.ErrorStatusCode); !ok {
		t.Fatalf("response type = %T, want *ErrorStatusCode", res)
	}
}

func TestGetServicePrograms(t *testing.T) {
	handler := testProgramHandler(t)

	res, err := handler.GetServicePrograms(context.Background(), apigen.GetServiceProgramsParams{ID: 100101})
	if err != nil {
		t.Fatal(err)
	}
	programs, ok := res.(*apigen.GetServiceProgramsOKApplicationJSON)
	if !ok {
		t.Fatalf("response type = %T, want *GetServiceProgramsOKApplicationJSON", res)
	}
	if got, want := len(*programs), 2; got != want {
		t.Fatalf("programs length = %d, want %d", got, want)
	}
}

func TestGetProgramStreamReturnsStreamAndTunerUserID(t *testing.T) {
	handler := testProgramHandler(t)
	handler.streamManager = fakeProgramStreamManager{session: fakeProgramStreamSession{data: "program-ts"}}

	res, err := handler.GetProgramStream(context.Background(), apigen.GetProgramStreamParams{
		ID: program.ProgramID(1, 101, 9),
	})
	if err != nil {
		t.Fatal(err)
	}
	ok, isOK := res.(*apigen.GetProgramStreamOKHeaders)
	if !isOK {
		t.Fatalf("response type = %T, want *GetProgramStreamOKHeaders", res)
	}
	userID, set := ok.XMirakurunTunerUserID.Get()
	if !set || userID == "" {
		t.Fatal("X-Mirakurun-Tuner-User-ID should be set")
	}
	body, err := io.ReadAll(ok.Response.Data)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != "program-ts" {
		t.Fatalf("stream body = %q, want program-ts", body)
	}
}

func TestGetProgramStreamMissingProgramAndService(t *testing.T) {
	handler := testProgramHandler(t)
	handler.streamManager = fakeProgramStreamManager{session: fakeProgramStreamSession{}}

	res, err := handler.GetProgramStream(context.Background(), apigen.GetProgramStreamParams{ID: 999})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := res.(*apigen.GetProgramStreamNotFound); !ok {
		t.Fatalf("response type = %T, want *GetProgramStreamNotFound", res)
	}

	ctx := context.Background()
	database, err := db.OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	pm := program.NewManager(program.NewSQLiteStore(database))
	if err := pm.ReplaceServicePrograms(ctx, 1, 101, 0, []*program.Program{
		{ID: program.ProgramID(1, 101, 9), Event: model.Event{Key: model.ServiceKey{NetworkID: 1, ServiceID: 101}, EventID: 9, StartAt: testPtr[int64](1000), DurationMS: testPtr[int](1000), FreeCA: true}},
	}); err != nil {
		t.Fatal(err)
	}
	missingServiceHandler := NewHandler(HandlerConfig{
		ProgramManager: pm,
		ServiceManager: service.NewManager(service.NewSQLiteStore(database), config.ChannelsConfig{}),
		StreamManager:  fakeProgramStreamManager{session: fakeProgramStreamSession{}},
	})
	res, err = missingServiceHandler.GetProgramStream(context.Background(), apigen.GetProgramStreamParams{ID: program.ProgramID(1, 101, 9)})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := res.(*apigen.GetProgramStreamNotFound); !ok {
		t.Fatalf("response type = %T, want *GetProgramStreamNotFound", res)
	}
}

func TestGetProgramStreamTunerUnavailable(t *testing.T) {
	handler := testProgramHandler(t)
	handler.streamManager = fakeProgramStreamManager{err: stream.ErrTunerUnavailable}

	res, err := handler.GetProgramStream(context.Background(), apigen.GetProgramStreamParams{ID: program.ProgramID(1, 101, 9)})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := res.(*apigen.GetProgramStreamServiceUnavailable); !ok {
		t.Fatalf("response type = %T, want *GetProgramStreamServiceUnavailable", res)
	}
}

func TestProgramsIDStreamHeadOnlyRequiresProgram(t *testing.T) {
	ctx := context.Background()
	database, err := db.OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	pm := program.NewManager(program.NewSQLiteStore(database))
	id := program.ProgramID(1, 101, 9)
	if err := pm.ReplaceServicePrograms(ctx, 1, 101, 0, []*program.Program{
		{ID: id, Event: model.Event{Key: model.ServiceKey{NetworkID: 1, ServiceID: 101}, EventID: 9, StartAt: testPtr[int64](1000), DurationMS: testPtr[int](1000), FreeCA: true}},
	}); err != nil {
		t.Fatal(err)
	}
	handler := NewHandler(HandlerConfig{
		ProgramManager: pm,
		ServiceManager: service.NewManager(service.NewSQLiteStore(database), config.ChannelsConfig{}),
	})
	res, err := handler.ProgramsIDStreamHead(context.Background(), apigen.ProgramsIDStreamHeadParams{ID: id})
	if err != nil {
		t.Fatal(err)
	}
	ok, isOK := res.(*apigen.ProgramsIDStreamHeadOK)
	if !isOK {
		t.Fatalf("response type = %T, want *ProgramsIDStreamHeadOK", res)
	}
	userID, set := ok.XMirakurunTunerUserID.Get()
	if !set || userID == "" {
		t.Fatal("X-Mirakurun-Tuner-User-ID should be set")
	}
}

func TestApiProgramExposesExtendedRelatedAndSeries(t *testing.T) {
	ctx := context.Background()
	database, err := db.OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	pm := program.NewManager(program.NewSQLiteStore(database))
	id := program.ProgramID(1, 101, 7)
	nid := uint16(1)
	tsid := uint16(10)
	if err := pm.ReplaceServicePrograms(ctx, 1, 101, 0, []*program.Program{
		{ID: id, Event: model.Event{
			Key: model.ServiceKey{NetworkID: 1, ServiceID: 101}, EventID: 7,
			StartAt: testPtr[int64](1000), DurationMS: testPtr[int](1000), FreeCA: true,
			Extended: []model.ExtendedBlock{{Items: []model.ExtendedItem{{Name: "出演者", Text: "Foo"}}}},
			Related:  []model.RelatedEvent{{GroupType: model.EventGroupShared, NetworkID: nid, StreamID: tsid, ServiceID: 101, EventID: 9}},
			Series:   &model.Series{ID: 5, Pattern: testPtr(1), Episode: 1, LastEpisode: 12, Name: "series"},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	handler := NewHandler(HandlerConfig{ProgramManager: pm})
	res, err := handler.GetProgram(context.Background(), apigen.GetProgramParams{ID: id})
	if err != nil {
		t.Fatal(err)
	}
	p, ok := res.(*apigen.Program)
	if !ok {
		t.Fatalf("response type = %T, want *Program", res)
	}
	if len(p.Extended) == 0 {
		t.Fatal("Extended not set")
	}
	if !strings.Contains(string(p.Extended), `"出演者":"Foo"`) {
		t.Errorf("Extended = %s, want 出演者 Foo", p.Extended)
	}
	if len(p.RelatedItems) != 1 {
		t.Fatalf("RelatedItems = %d, want 1", len(p.RelatedItems))
	}
	if p.RelatedItems[0].Type.Value != apigen.RelatedItemTypeShared {
		t.Errorf("RelatedItem.Type = %v, want shared", p.RelatedItems[0].Type.Value)
	}
	if p.RelatedItems[0].TransportStreamId.Value != 10 {
		t.Errorf("RelatedItem.TransportStreamId = %d, want 10", p.RelatedItems[0].TransportStreamId.Value)
	}
	if !p.Series.IsSet() {
		t.Fatal("Series not set")
	}
	if p.Series.Value.ID.Value != 5 {
		t.Errorf("Series.ID = %d, want 5", p.Series.Value.ID.Value)
	}
}

func TestApiProgramVideoTypeAndResolution(t *testing.T) {
	tests := []struct {
		name           string
		video          *rawVideo
		wantType       apigen.ProgramVideoType
		wantTypeSet    bool
		wantResolution apigen.ProgramVideoResolution
		wantResSet     bool
	}{
		{
			name:           "mpeg2 1080i",
			video:          &rawVideo{StreamContent: 0x1, ComponentType: 0xB3},
			wantType:       apigen.ProgramVideoTypeMpeg2,
			wantTypeSet:    true,
			wantResolution: apigen.ProgramVideoResolution1080i,
			wantResSet:     true,
		},
		{
			name:           "h264 720p",
			video:          &rawVideo{StreamContent: 0x5, ComponentType: 0xC3},
			wantType:       apigen.ProgramVideoTypeH264,
			wantTypeSet:    true,
			wantResolution: apigen.ProgramVideoResolution720p,
			wantResSet:     true,
		},
		{
			name:           "h265 4320p",
			video:          &rawVideo{StreamContent: 0x9, ComponentType: 0x83},
			wantType:       apigen.ProgramVideoTypeH265,
			wantTypeSet:    true,
			wantResolution: apigen.ProgramVideoResolution4320p,
			wantResSet:     true,
		},
		{
			name:        "unknown values become 0",
			video:       &rawVideo{StreamContent: 0xF, ComponentType: 0xF1},
			wantTypeSet: false,
			wantResSet:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := contractAPIProgram(rawVideoProgram(tt.video))
			want := wantRawVideo(tt.video)
			video, ok := p.Video.Get()
			if !ok {
				t.Fatal("Video not set")
			}
			if got, ok := video.StreamContent.Get(); !ok || got != want.StreamContent {
				t.Fatalf("StreamContent = %d, %v; want %d, true", got, ok, want.StreamContent)
			}
			if got, ok := video.ComponentType.Get(); !ok || got != want.ComponentType {
				t.Fatalf("ComponentType = %d, %v; want %d, true", got, ok, want.ComponentType)
			}
			gotType, gotTypeSet := video.Type.Get()
			if gotTypeSet != tt.wantTypeSet || gotType != tt.wantType {
				t.Errorf("Type = %q, %v; want %q, %v", gotType, gotTypeSet, tt.wantType, tt.wantTypeSet)
			}
			gotRes, gotResSet := video.Resolution.Get()
			if gotResSet != tt.wantResSet || gotRes != tt.wantResolution {
				t.Errorf("Resolution = %q, %v; want %q, %v", gotRes, gotResSet, tt.wantResolution, tt.wantResSet)
			}
		})
	}
}

type fakeProgramStreamManager struct {
	err     error
	session fakeProgramStreamSession
}

func (m fakeProgramStreamManager) GetOrCreate(context.Context, string, string, string) (stream.Session, error) {
	if m.err != nil {
		return nil, m.err
	}
	return m.session, nil
}

func (m fakeProgramStreamManager) GetExisting(string, string) (stream.Session, bool) {
	return m.session, m.err == nil
}

func (m fakeProgramStreamManager) ActiveSessionCount() int {
	return 0
}

type fakeProgramStreamSession struct {
	stream.Session
	transport string
	data      string
	err       error
}

func (s fakeProgramStreamSession) Transport() string { return cmp.Or(s.transport, config.TransportTS) }

func (s fakeProgramStreamSession) ChannelStream(context.Context, bool, io.Writer) error {
	return errors.New("unexpected ChannelStream call")
}

func (s fakeProgramStreamSession) ServiceStream(context.Context, uint16, bool, io.Writer) error {
	return errors.New("unexpected ServiceStream call")
}

func (s fakeProgramStreamSession) ProgramStream(_ context.Context, _ model.Event, _ bool, dst io.Writer) error {
	if s.err != nil {
		return s.err
	}
	_, err := io.WriteString(dst, s.data)
	return err
}

func (s fakeProgramStreamSession) ObserveDataBroadcast(context.Context, uint16, bool, func(bml.Event) error) error {
	return errors.New("unexpected ObserveDataBroadcast call")
}

func (s fakeProgramStreamSession) DataBroadcastModule(uint16, byte, uint16) (bml.Module, bool) {
	return bml.Module{}, false
}

func TestApiProgramRelatedItemsEmptyWhenNone(t *testing.T) {
	handler := testProgramHandler(t)
	res, err := handler.GetProgram(context.Background(), apigen.GetProgramParams{ID: program.ProgramID(1, 101, 9)})
	if err != nil {
		t.Fatal(err)
	}
	p := res.(*apigen.Program)
	if p.RelatedItems == nil {
		t.Fatal("RelatedItems should be a non-nil empty slice")
	}
	if len(p.RelatedItems) != 0 {
		t.Errorf("RelatedItems = %d, want 0", len(p.RelatedItems))
	}
	if len(p.Extended) != 0 {
		t.Errorf("Extended = %s, want unset", p.Extended)
	}
	if p.Series.IsSet() {
		t.Errorf("Series = %#v, want unset", p.Series)
	}
}

func TestApiProgramGenres(t *testing.T) {
	t.Run("omitted when empty", func(t *testing.T) {
		p := contractAPIProgram(&program.Program{})
		if p.Genres != nil {
			t.Errorf("Genres = %#v, want nil", p.Genres)
		}
		encoded, err := p.MarshalJSON()
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(encoded, []byte(`"genres"`)) {
			t.Errorf("encoded program = %s, want no genres key", encoded)
		}
	})

	t.Run("kept when present", func(t *testing.T) {
		p := contractAPIProgram(&program.Program{Event: model.Event{Genres: []model.Genre{{Lv1: 0, Lv2: 1, Un1: 15, Un2: 15}}, FreeCA: true}})
		if len(p.Genres) != 1 {
			t.Fatalf("Genres length = %d, want 1", len(p.Genres))
		}
		if got, ok := p.Genres[0].Lv1.Get(); !ok || got != 0 {
			t.Errorf("Genres[0].Lv1 = %d, %v; want 0, true", got, ok)
		}
		if got, ok := p.Genres[0].Lv2.Get(); !ok || got != 1 {
			t.Errorf("Genres[0].Lv2 = %d, %v; want 1, true", got, ok)
		}
	})
}

// TestWriteProgramsJSONMatchesGeneratedEncoding pins the streaming handler to
// the bytes the generated server would have produced for the same operation.
func TestWriteProgramsJSONMatchesGeneratedEncoding(t *testing.T) {
	handler := testProgramHandler(t)

	for name, query := range map[string]string{
		"all":       "",
		"service":   "networkId=1&serviceId=101",
		"event":     "eventId=9",
		"timeRange": "startAt=1000&endAt=2000",
		"noMatch":   "serviceId=999",
	} {
		t.Run(name, func(t *testing.T) {
			res, err := handler.GetPrograms(context.Background(), decodeTestProgramsParams(t, query))
			if err != nil {
				t.Fatal(err)
			}
			encoder := &jx.Encoder{}
			res.(*apigen.GetProgramsOKApplicationJSON).Encode(encoder)

			req := httptest.NewRequest(http.MethodGet, "/api/programs?"+query, nil)
			rec := httptest.NewRecorder()
			handler.WriteProgramsJSON(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200", rec.Code)
			}
			if got, want := rec.Body.String(), string(encoder.Bytes()); got != want {
				t.Fatalf("streamed body =\n%s\nwant\n%s", got, want)
			}
			if got := rec.Header().Get("Content-Type"); got != "application/json; charset=utf-8" {
				t.Fatalf("Content-Type = %q", got)
			}
		})
	}
}

func decodeTestProgramsParams(t *testing.T, query string) apigen.GetProgramsParams {
	t.Helper()
	values, err := url.ParseQuery(query)
	if err != nil {
		t.Fatal(err)
	}
	var params apigen.GetProgramsParams
	for name, target := range map[string]*apigen.OptInt{
		"networkId": &params.NetworkId,
		"serviceId": &params.ServiceId,
		"eventId":   &params.EventId,
	} {
		if raw := values.Get(name); raw != "" {
			value, err := strconv.Atoi(raw)
			if err != nil {
				t.Fatal(err)
			}
			target.SetTo(value)
		}
	}
	for name, target := range map[string]*apigen.OptInt64{
		"startAt": &params.StartAt,
		"endAt":   &params.EndAt,
	} {
		if raw := values.Get(name); raw != "" {
			value, err := strconv.ParseInt(raw, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			target.SetTo(value)
		}
	}
	return params
}

func TestWriteProgramsJSONRejectsInvalidParams(t *testing.T) {
	handler := testProgramHandler(t)

	req := httptest.NewRequest(http.MethodGet, "/api/programs?serviceId=abc", nil)
	rec := httptest.NewRecorder()
	handler.WriteProgramsJSON(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "serviceId") {
		t.Fatalf("body = %s", rec.Body.String())
	}
}
