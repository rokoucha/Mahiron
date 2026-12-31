package web

import (
	"context"
	"github.com/21S1298001/mahiron/internal/web/api"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/21S1298001/mahiron/internal/config"
	"github.com/21S1298001/mahiron/internal/db"
	"github.com/21S1298001/mahiron/internal/event"
	"github.com/21S1298001/mahiron/internal/job"
	"github.com/21S1298001/mahiron/internal/mirakurun"
	"github.com/21S1298001/mahiron/internal/model"
	"github.com/21S1298001/mahiron/internal/observability"
	"github.com/21S1298001/mahiron/internal/program"
	"github.com/21S1298001/mahiron/internal/service"
	"github.com/21S1298001/mahiron/internal/stream"
	"github.com/21S1298001/mahiron/internal/tuner"
	"github.com/21S1298001/mahiron/internal/version"
	apigen "github.com/21S1298001/mahiron/internal/web/api/gen"
	"github.com/ogen-go/ogen/otelogen"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestHTTPContractRoundTripsThroughGeneratedClientAndSQLite(t *testing.T) {
	database, err := db.OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })

	disabled := false
	channels := config.ChannelsConfig{{Name: "NHK", Type: "GR", Channel: "27", IsDisabled: &disabled}}
	hub := event.New()
	services := service.NewManager(service.NewSQLiteStore(database), channels, api.NewServiceEventPublisher(mirakurun.NewEventPublisher(hub)))
	programs := program.NewManager(program.NewSQLiteStore(database), mirakurun.NewEventPublisher(hub))
	tuners := tuner.NewManager(&tuner.ManagerConfig{})
	jobs, err := job.NewManager(job.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = jobs.Shutdown(context.Background()) })

	handler, err := NewWeb(WebConfig{
		ServiceManager: services,
		ProgramManager: programs,
		StreamManager:  testStreamManager{},
		TunerManager:   tuners,
		JobManager:     jobs,
		LogStore:       observability.NewLogStore(16),
		EventHub:       hub,
		EpgStaleAfter:  7_200_000,
	})
	if err != nil {
		t.Fatal(err)
	}
	client, err := apigen.NewClient("http://mahiron.test/api", apigen.WithClient(handlerClient{handler: handler}))
	if err != nil {
		t.Fatal(err)
	}

	version, err := client.CheckVersion(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := version.(*apigen.Version); !ok {
		t.Fatalf("CheckVersion response = %T, want *apigen.Version", version)
	}
	gotChannels, err := client.GetChannels(t.Context(), apigen.GetChannelsParams{})
	if err != nil {
		t.Fatal(err)
	}
	list, ok := gotChannels.(*apigen.GetChannelsOKApplicationJSON)
	if !ok || len(*list) != 1 || (*list)[0].Channel != "27" {
		t.Fatalf("GetChannels response = %#v", gotChannels)
	}
	status, err := client.GetStatus(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := status.(*apigen.Status); !ok {
		t.Fatalf("GetStatus response = %T, want *apigen.Status", status)
	}

	// /api/programs is served outside the generated server so the whole EPG
	// is never held in memory at once, which only works if the bytes it
	// streams still satisfy the contract the generated client decodes.
	startAt, duration := int64(1000), 30000
	if err := programs.UpsertEvents(t.Context(), []model.Event{{
		Key: model.ServiceKey{NetworkID: 1, ServiceID: 101}, EventID: 9,
		StartAt: &startAt, DurationMS: &duration, Name: "first", FreeCA: true,
	}}); err != nil {
		t.Fatal(err)
	}
	gotPrograms, err := client.GetPrograms(t.Context(), apigen.GetProgramsParams{
		ServiceId: apigen.NewOptInt(101),
	})
	if err != nil {
		t.Fatal(err)
	}
	programList, ok := gotPrograms.(*apigen.GetProgramsOKApplicationJSON)
	if !ok || len(*programList) != 1 || (*programList)[0].Name.Value != "first" {
		t.Fatalf("GetPrograms response = %#v", gotPrograms)
	}
}

type handlerClient struct{ handler http.Handler }

func (c handlerClient) Do(request *http.Request) (*http.Response, error) {
	recorder := httptest.NewRecorder()
	c.handler.ServeHTTP(recorder, request)
	return recorder.Result(), nil
}

func TestNewWebServesWebUIRoutesAndAPI(t *testing.T) {
	handler, err := NewWeb(WebConfig{
		ServiceManager: testServiceManager{},
		StreamManager:  testStreamManager{},
	})
	if err != nil {
		t.Fatalf("NewWeb() = %v", err)
	}

	index := httptest.NewRecorder()
	indexRequest := httptest.NewRequest(http.MethodGet, "/", nil)
	indexRequest.Header.Set("Accept", "text/html")
	handler.ServeHTTP(index, indexRequest)
	if index.Code != http.StatusOK {
		t.Fatalf("GET / = %d, want 200", index.Code)
	}
	if contentType := index.Header().Get("Content-Type"); !strings.Contains(contentType, "text/html") {
		t.Fatalf("GET / Content-Type = %q, want text/html", contentType)
	}
	if cache := index.Header().Get("Cache-Control"); cache != "no-cache" {
		t.Fatalf("GET / Cache-Control = %q, want no-cache", cache)
	}

	for _, route := range []string{"/epg", "/jobs", "/logs", "/integrations"} {
		page := httptest.NewRecorder()
		handler.ServeHTTP(page, httptest.NewRequest(http.MethodGet, route, nil))
		if page.Code != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200", route, page.Code)
		}
		if page.Body.String() != index.Body.String() {
			t.Fatalf("GET %s did not serve the SPA index", route)
		}
	}

	events := httptest.NewRecorder()
	eventsRequest := httptest.NewRequest(http.MethodGet, "/events", nil)
	eventsRequest.Header.Set("Accept", "text/event-stream")
	handler.ServeHTTP(events, eventsRequest)
	if events.Code != http.StatusNotFound {
		t.Fatalf("GET /events with Accept: text/event-stream = %d, want 404", events.Code)
	}

	unknownAPI := httptest.NewRecorder()
	unknownAPIRequest := httptest.NewRequest(http.MethodGet, "/unknown", nil)
	unknownAPIRequest.Header.Set("Accept", "text/html")
	handler.ServeHTTP(unknownAPI, unknownAPIRequest)
	if unknownAPI.Code != http.StatusNotFound {
		t.Fatalf("GET /unknown with Accept: text/html = %d, want 404", unknownAPI.Code)
	}

	match := regexp.MustCompile(`"/assets/([^"]+\.js)"`).FindStringSubmatch(index.Body.String())
	if len(match) == 2 {
		asset := httptest.NewRecorder()
		handler.ServeHTTP(asset, httptest.NewRequest(http.MethodGet, "/assets/"+match[1], nil))
		if asset.Code != http.StatusOK {
			t.Fatalf("GET /assets/%s = %d, want 200", match[1], asset.Code)
		}
		if cache := asset.Header().Get("Cache-Control"); !strings.Contains(cache, "immutable") {
			t.Fatalf("asset Cache-Control = %q, want immutable", cache)
		}
	}

	apiStatus := httptest.NewRecorder()
	handler.ServeHTTP(apiStatus, httptest.NewRequest(http.MethodGet, "/api/status", nil))
	if apiStatus.Code != http.StatusOK {
		t.Fatalf("GET /api/status = %d, want 200", apiStatus.Code)
	}
	if contentType := apiStatus.Header().Get("Content-Type"); !strings.Contains(contentType, "application/json") {
		t.Fatalf("GET /api/status Content-Type = %q, want application/json", contentType)
	}
}

func TestNewWebSetsServerHeader(t *testing.T) {
	handler, err := NewWeb(WebConfig{
		ServiceManager: testServiceManager{},
		StreamManager:  testStreamManager{},
	})
	if err != nil {
		t.Fatalf("NewWeb() = %v", err)
	}

	for _, path := range []string{"/", "/api/status"} {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodGet, path, nil)
		request.Header.Set("Accept", "text/html")
		handler.ServeHTTP(recorder, request)
		if got := recorder.Header().Get("Server"); got != "Mahiron/"+version.Current {
			t.Fatalf("GET %s Server = %q, want %q", path, got, "Mahiron/"+version.Current)
		}
	}
}

func TestNewWebFiltersHTTPSpans(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() { otel.SetTracerProvider(previous); _ = provider.Shutdown(context.Background()) })
	database, err := db.OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	handler, err := NewWeb(WebConfig{
		ServiceManager: testServiceManager{},
		ProgramManager: program.NewManager(program.NewSQLiteStore(database), mirakurun.NewEventPublisher(event.New())),
		StreamManager:  tracedTestStreamManager{},
		EventHub:       event.New(),
		TracerProvider: provider,
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{http.MethodGet, "/api/version", 200},
		{http.MethodGet, "/api/channels/GR/27/stream", 404},
		{http.MethodHead, "/api/channels/GR/27/stream", 200},
		{http.MethodGet, "/api/channels/GR/27/services/1/stream", 404},
		{http.MethodHead, "/api/channels/GR/27/services/1/stream", 200},
		{http.MethodGet, "/api/services/1/stream", 404},
		{http.MethodHead, "/api/services/1/stream", 404},
		{http.MethodGet, "/api/programs/10000000001/stream", 404},
		{http.MethodHead, "/api/programs/10000000001/stream", 404},
		{http.MethodGet, "/api/events/stream", 200},
		{http.MethodGet, "/api/log/stream", 503},
		{http.MethodGet, "/api/services/1/data-broadcast/events", 404},
		{http.MethodGet, "/", 200},
		{http.MethodGet, "/epg", 200},
		{http.MethodGet, "/assets/missing.js", 404},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			// End the event stream without waiting for an event.
			if tc.path == "/api/events/stream" {
				cancel()
			}
			defer cancel()
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest(tc.method, tc.path, nil).WithContext(ctx))
			if response.Code != tc.status {
				t.Fatalf("status = %d, want %d", response.Code, tc.status)
			}
			if spans := recorder.Ended(); len(spans) != 0 {
				t.Fatalf("unexpected spans: %v", spans)
			}
		})
	}
	// The UI's ordinary API requests must still produce traces.
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/status", nil))
	spans := recorder.Ended()
	if len(spans) != 1 || spans[0].Name() != "GetStatus" {
		t.Fatalf("ended spans = %v, want GetStatus", spans)
	}
}

type tracedTestStreamManager struct{ testStreamManager }

func (tracedTestStreamManager) GetOrCreate(ctx context.Context, _, _, _ string) (stream.Session, error) {
	_, span := observability.StartSpan(ctx, observability.SpanStreamGetOrCreate)
	defer span.End()
	return nil, stream.ErrChannelNotFound
}

func TestNewWebUsesConfiguredMeterProvider(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	handler, err := NewWeb(WebConfig{
		ServiceManager: testServiceManager{},
		StreamManager:  testStreamManager{},
		MeterProvider:  provider,
	})
	if err != nil {
		t.Fatalf("NewWeb() = %v", err)
	}

	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/version", nil))

	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	if got := int64MetricSum(data, otelogen.ServerRequestCount); got != 1 {
		t.Fatalf("%s = %d, want 1", otelogen.ServerRequestCount, got)
	}
	if !hasMetric(data, otelogen.ServerDuration) {
		t.Fatalf("collected metrics missing %s: %#v", otelogen.ServerDuration, data.ScopeMetrics)
	}
}

type testStreamManager struct{}

func (testStreamManager) GetOrCreate(context.Context, string, string, string) (stream.Session, error) {
	return nil, stream.ErrChannelNotFound
}

func (testStreamManager) GetExisting(string, string) (stream.Session, bool) {
	return nil, false
}

func (testStreamManager) ActiveSessionCount() int { return 0 }

type testServiceManager struct{}

func (testServiceManager) EPGSummary(context.Context, int64, int64) (int, int, *int64, error) {
	return 0, 0, nil, nil
}

func (testServiceManager) GetChannel(channelType, channel string) *config.ChannelConfig {
	return &config.ChannelConfig{Type: channelType, Channel: channel}
}

func (testServiceManager) GetChannels() config.ChannelsConfig { return nil }

func (testServiceManager) GetServiceByChannelAndId(context.Context, string, string, string) (*service.Service, error) {
	return nil, nil
}

func (testServiceManager) GetServiceById(context.Context, string) (*service.Service, error) {
	return nil, nil
}

func (testServiceManager) GetServiceByItemID(context.Context, int64) (*service.Service, error) {
	return nil, nil
}

func (testServiceManager) GetLogoByServiceItemID(context.Context, int64) ([]byte, error) {
	return nil, nil
}

func (testServiceManager) GetServices(context.Context) ([]*service.Service, error) {
	return nil, nil
}

func (testServiceManager) GetServicesByChannel(context.Context, string, string) ([]*service.Service, error) {
	return nil, nil
}

func (testServiceManager) GetServicesGroupedByChannel(context.Context) (map[service.ChannelKey][]*service.Service, error) {
	return nil, nil
}

func int64MetricSum(data metricdata.ResourceMetrics, name string) int64 {
	for _, scope := range data.ScopeMetrics {
		for _, item := range scope.Metrics {
			if item.Name != name {
				continue
			}
			sum, ok := item.Data.(metricdata.Sum[int64])
			if !ok {
				return 0
			}
			var total int64
			for _, point := range sum.DataPoints {
				total += point.Value
			}
			return total
		}
	}
	return 0
}

func hasMetric(data metricdata.ResourceMetrics, name string) bool {
	for _, scope := range data.ScopeMetrics {
		for _, item := range scope.Metrics {
			if item.Name == name {
				return true
			}
		}
	}
	return false
}

func TestNewWebServesPprofOnlyWhenEnabled(t *testing.T) {
	// The goroutine profile is the one this exists for, and debug=2 keeps the
	// assertion on a plain text dump rather than a compressed protobuf. That
	// dump is the panic-style listing, so it opens on a goroutine header.
	const path = "/debug/pprof/goroutine?debug=2"

	for _, tc := range []struct {
		name  string
		pprof bool
	}{
		{name: "disabled by default", pprof: false},
		{name: "enabled", pprof: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler, err := NewWeb(WebConfig{
				ServiceManager: testServiceManager{},
				StreamManager:  testStreamManager{},
				Pprof:          tc.pprof,
			})
			if err != nil {
				t.Fatalf("NewWeb() = %v", err)
			}

			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))

			// Status alone cannot tell the two apart: with pprof unregistered
			// the path falls through to the single page app handler, which
			// answers 200 for any route it does not recognize. Only the body
			// distinguishes a profile from the dashboard.
			body := recorder.Body.String()
			served := strings.HasPrefix(body, "goroutine ")
			if served != tc.pprof {
				t.Fatalf("GET %s served a goroutine dump = %v, want %v (body %.60q)", path, served, tc.pprof, body)
			}
		})
	}
}

// The disabled case must not pass merely because nothing routes it: the UI
// handler owns "/" and would answer /debug/pprof/ itself if pprof were left
// unregistered without that path being reserved.
func TestNewWebWithoutPprofStillServesTheUIRoot(t *testing.T) {
	handler, err := NewWeb(WebConfig{
		ServiceManager: testServiceManager{},
		StreamManager:  testStreamManager{},
	})
	if err != nil {
		t.Fatalf("NewWeb() = %v", err)
	}

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("GET / = %d, want %d", recorder.Code, http.StatusOK)
	}
}
