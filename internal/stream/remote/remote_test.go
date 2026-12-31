package remote

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/21S1298001/mahiron/internal/bml"
	"github.com/21S1298001/mahiron/internal/config"
	"github.com/21S1298001/mahiron/internal/model"
	"github.com/21S1298001/mahiron/internal/program"
	"github.com/21S1298001/mahiron/internal/stream/internal/streamtest"
	"github.com/21S1298001/mahiron/internal/stream/source"
	"github.com/21S1298001/mahiron/internal/tuner"
)

func TestRemoteClientCheckAvailableForRouteAndBasicAuth(t *testing.T) {
	var auth string
	var hasDeadline bool
	client := NewClient(config.RemoteConfig{
		URL:       "http://remote.local/api",
		BasicAuth: &config.BasicAuthConfig{Username: "user", Password: "pass"},
	})
	client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		auth = r.Header.Get("Authorization")
		_, hasDeadline = r.Context().Deadline()
		if r.Method != http.MethodHead || r.URL.Path != "/api/channels/GR/27/stream" {
			t.Fatalf("request = %s %s, want HEAD /api/channels/GR/27/stream", r.Method, r.URL.Path)
		}
		return streamtest.StringResponse(http.StatusOK, ``), nil
	})}
	if err := client.CheckAvailableForRoute(context.Background(), "GR", "27"); err != nil {
		t.Fatal(err)
	}
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("user:pass"))
	if auth != wantAuth {
		t.Fatalf("Authorization = %q, want %q", auth, wantAuth)
	}
	if !hasDeadline {
		t.Fatal("remote availability request context has no deadline")
	}
}

func TestRemoteClientAvailabilityTimeout(t *testing.T) {
	tests := []struct {
		name             string
		configTimeout    int
		wantAvailableMin time.Duration
		wantStatusMin    time.Duration
	}{
		{name: "default", configTimeout: 0, wantAvailableMin: defaultRemoteAvailabilityTimeout, wantStatusMin: defaultRemoteStatusTimeout},
		{name: "configured", configTimeout: 10000, wantAvailableMin: 10 * time.Second, wantStatusMin: 10 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var remaining time.Duration
			client := NewClient(config.RemoteConfig{URL: "http://remote.local/api", AvailabilityTimeout: tt.configTimeout})
			client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
				deadline, ok := r.Context().Deadline()
				if !ok {
					t.Fatal("request context has no deadline")
				}
				remaining = time.Until(deadline)
				if r.Method == http.MethodHead {
					return streamtest.StringResponse(http.StatusServiceUnavailable, ``), nil
				}
				return streamtest.StringResponse(http.StatusOK, `[]`), nil
			})}

			if err := client.CheckAvailableForRoute(context.Background(), "GR", "27"); !errors.Is(err, tuner.ErrTunerUnavailable) {
				t.Fatalf("CheckAvailableForRoute() error = %v, want %v", err, tuner.ErrTunerUnavailable)
			}
			if remaining > tt.wantAvailableMin || remaining < tt.wantAvailableMin-time.Second {
				t.Fatalf("availability timeout = %v, want about %v", remaining, tt.wantAvailableMin)
			}

			if _, err := client.TunerStatuses(context.Background()); err != nil {
				t.Fatal(err)
			}
			if remaining > tt.wantStatusMin || remaining < tt.wantStatusMin-time.Second {
				t.Fatalf("status timeout = %v, want about %v", remaining, tt.wantStatusMin)
			}
		})
	}
}

func TestRemoteClientCheckAvailableForRoute(t *testing.T) {
	tests := []struct {
		name        string
		channelType string
		channel     string
		body        string
		wantErr     error
	}{
		{
			name:        "free tuner",
			channelType: "GR",
			channel:     "27",
			body:        `[{"types":["GR"],"isAvailable":true,"isFree":true,"isFault":false}]`,
		},
		{
			name:        "busy same tuned route",
			channelType: "GR",
			channel:     "27",
			body: `[{
				"types":["GR"],
				"isAvailable":true,
				"isFree":false,
				"isFault":false,
				"tunedChannelType":"GR",
				"tunedChannel":"27"
			}]`,
		},
		{
			name:        "busy same current route",
			channelType: "CATV",
			channel:     "C27",
			body: `[{
				"types":["CATV"],
				"isAvailable":true,
				"isFree":false,
				"isFault":false,
				"currentChannelType":"CATV",
				"currentChannel":"C27"
			}]`,
		},
		{
			name:        "busy different route",
			channelType: "GR",
			channel:     "27",
			body: `[{
				"types":["GR"],
				"isAvailable":true,
				"isFree":false,
				"isFault":false,
				"tunedChannelType":"GR",
				"tunedChannel":"28"
			}]`,
			wantErr: tuner.ErrTunerUnavailable,
		},
		{
			name:        "busy unknown route",
			channelType: "GR",
			channel:     "27",
			body: `[{
				"types":["GR"],
				"isAvailable":true,
				"isFree":false,
				"isFault":false
			}]`,
			wantErr: tuner.ErrTunerUnavailable,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := NewClient(config.RemoteConfig{URL: "http://remote.local"})
			client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.Method != http.MethodHead {
					t.Fatalf("method = %s, want HEAD", r.Method)
				}
				status := http.StatusOK
				if tt.wantErr != nil {
					status = http.StatusServiceUnavailable
				}
				return streamtest.StringResponse(status, ``), nil
			})}
			if err := client.CheckAvailableForRoute(context.Background(), tt.channelType, tt.channel); err != tt.wantErr {
				t.Fatalf("CheckAvailableForRoute error = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestRemoteClientTunerStatuses(t *testing.T) {
	client := NewClient(config.RemoteConfig{URL: "http://remote.local/api"})
	client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/api/tuners" {
			t.Fatalf("path = %q, want /api/tuners", r.URL.Path)
		}
		if got := r.URL.Query().Get("includeRemote"); got != "0" {
			t.Fatalf("includeRemote = %q, want 0", got)
		}
		return streamtest.StringResponse(http.StatusOK, `[{"index":2,"name":"remote","types":["GR"],"isAvailable":true,"isFree":false,"isUsing":true,"isFault":false,"currentChannelType":"GR","currentChannel":"27"}]`), nil
	})}

	statuses, err := client.TunerStatuses(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(statuses) != 1 {
		t.Fatalf("statuses = %#v", statuses)
	}
	status := statuses[0]
	if status.Index != 2 || status.Name != "remote" || !status.IsUsing || status.CurrentChannel != "27" {
		t.Fatalf("status = %+v", status)
	}
}

func TestRemoteSessionStreamsChannelServiceAndProgram(t *testing.T) {
	paths := []string{}
	queries := []string{}
	packet := streamtest.TestPacket(0x0100, 1)
	client := NewClient(config.RemoteConfig{URL: "http://remote.local/api"})
	client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		paths = append(paths, r.URL.Path)
		queries = append(queries, r.URL.RawQuery)
		switch r.URL.Path {
		case "/api/channels/GR/27/stream":
			return streamtest.StringResponse(http.StatusOK, string(packet)), nil
		default:
			return streamtest.StringResponse(http.StatusNotFound, ""), nil
		}
	})}

	channel := config.ChannelConfig{Type: "GR", Channel: "27"}
	session := newTestSession(client, channel, channel, "")

	var channelOut bytes.Buffer
	if err := session.ChannelStream(context.Background(), false, &channelOut); err != nil {
		t.Fatal(err)
	}
	var serviceOut bytes.Buffer
	if err := session.ServiceStream(context.Background(), 1024, true, &serviceOut); err != nil {
		t.Fatal(err)
	}
	var programOut bytes.Buffer
	if err := session.ProgramStream(context.Background(), model.Event{Key: model.ServiceKey{ServiceID: 101}, EventID: 9}, true, &programOut); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(channelOut.Bytes(), packet) || serviceOut.Len() != 0 || programOut.Len() != 0 {
		t.Fatalf("stream lengths = %d/%d/%d", channelOut.Len(), serviceOut.Len(), programOut.Len())
	}
	if len(paths) < 3 || len(paths) != len(queries) {
		t.Fatalf("requests = %#v?%#v", paths, queries)
	}
	for i := range paths {
		if paths[i] != "/api/channels/GR/27/stream" {
			t.Fatalf("request[%d] = %s?%s, want channel stream", i, paths[i], queries[i])
		}
	}
}

func TestRemoteSessionSharesSameDecodeUpstreamWhileActive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		upstream := newBlockingStreamTransport()
		session := newTestRemoteSession(upstream)
		t.Cleanup(func() { _ = session.Stop(context.Background()) })

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 2)
		go func() { done <- session.ChannelStream(ctx, false, io.Discard) }()
		if !streamtest.Eventually(time.Second, func() bool { return upstream.requestCount() == 1 }) {
			t.Fatal("raw upstream did not start")
		}
		go func() { done <- session.ServiceStream(ctx, 101, false, io.Discard) }()
		synctest.Wait()
		if got := upstream.requestCount(); got != 1 {
			t.Fatalf("upstream requests = %d, want 1", got)
		}

		cancel()
		upstream.close()
		for range 2 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		nextCtx, nextCancel := context.WithCancel(context.Background())
		nextDone := make(chan error, 1)
		go func() { nextDone <- session.ChannelStream(nextCtx, false, io.Discard) }()
		if !streamtest.Eventually(time.Second, func() bool { return upstream.requestCount() == 2 }) {
			t.Fatalf("upstream requests after re-subscribe = %d, want 2", upstream.requestCount())
		}
		nextCancel()
		upstream.close()
		if err := <-nextDone; err != nil {
			t.Fatal(err)
		}
	})
}

func TestRemoteSessionSeparatesRawAndDecodedUpstreams(t *testing.T) {
	upstream := newBlockingStreamTransport()
	session := newTestRemoteSession(upstream)
	t.Cleanup(func() { _ = session.Stop(context.Background()) })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 2)
	go func() { done <- session.ChannelStream(ctx, false, io.Discard) }()
	go func() { done <- session.ServiceStream(ctx, 101, true, io.Discard) }()
	if !streamtest.Eventually(time.Second, func() bool { return upstream.requestCount() == 2 }) {
		t.Fatalf("upstream requests = %d, want 2", upstream.requestCount())
	}
	queries := upstream.queries()
	if len(queries) != 2 || queries[0] == queries[1] || !containsString(queries, "") || !containsString(queries, "decode=1") {
		t.Fatalf("upstream queries = %#v, want raw and decode=1", queries)
	}

	cancel()
	upstream.close()
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}

type blockingStreamTransport struct {
	mu          sync.Mutex
	queriesSeen []string
	writers     []*io.PipeWriter
}

func newBlockingStreamTransport() *blockingStreamTransport { return &blockingStreamTransport{} }

func (t *blockingStreamTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	reader, writer := io.Pipe()
	t.mu.Lock()
	t.queriesSeen = append(t.queriesSeen, r.URL.RawQuery)
	t.writers = append(t.writers, writer)
	t.mu.Unlock()
	return &http.Response{StatusCode: http.StatusOK, Status: "200 OK", Body: reader, Header: make(http.Header), Request: r}, nil
}

func (t *blockingStreamTransport) requestCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.queriesSeen)
}

func (t *blockingStreamTransport) queries() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]string(nil), t.queriesSeen...)
}

func (t *blockingStreamTransport) close() {
	t.mu.Lock()
	writers := append([]*io.PipeWriter(nil), t.writers...)
	t.mu.Unlock()
	for _, writer := range writers {
		_ = writer.Close()
	}
}

func newTestRemoteSession(transport http.RoundTripper) *Session {
	client := NewClient(config.RemoteConfig{URL: "http://remote.local/api"}, WithHTTPClient(&http.Client{Transport: transport}))
	channel := config.ChannelConfig{Type: "GR", Channel: "27"}
	return newTestSession(client, channel, channel, "")
}

func newTestSession(client *Client, channel, routeChannel config.ChannelConfig, remote string) *Session {
	handle := source.NewRemoteInputHandle(client, channel, routeChannel, remote, routeChannel.Type)
	return NewSession(SessionConfig{Client: client, Handle: handle})
}

func containsString(values []string, value string) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}

func TestRemoteSessionTracksDataBroadcastObserver(t *testing.T) {
	client := NewClient(config.RemoteConfig{URL: "http://remote.local"})
	channel := config.ChannelConfig{Type: "GR", Channel: "27"}
	session := newTestSession(client, channel, channel, "living")
	user := tuner.User{ID: "data-broadcast", Agent: "data broadcast client"}
	err := session.ObserveDataBroadcast(tuner.WithUser(context.Background(), user), 101, false, func(event bml.Event) error {
		if event.Type != "snapshot" {
			t.Fatalf("event type = %q, want snapshot", event.Type)
		}
		if got := session.Input().(source.RemoteInput).Users(); len(got) != 1 || got[0].ID != user.ID {
			t.Fatalf("users during observation = %+v", got)
		}
		return io.EOF
	})
	if err != io.EOF {
		t.Fatalf("ObserveDataBroadcast error = %v, want EOF", err)
	}
	if got := session.Input().(source.RemoteInput).Users(); len(got) != 0 {
		t.Fatalf("users after observation = %+v", got)
	}
}

func TestRemoteSessionRestartsDataBroadcastStreamAfterUpstreamEnds(t *testing.T) {
	packet := streamtest.TestPacket(0x0100, 1)
	var requests atomic.Int32
	session := newTestRemoteSession(streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/api/channels/GR/27/stream" {
			return streamtest.StringResponse(http.StatusNotFound, ""), nil
		}
		requests.Add(1)
		return streamtest.StringResponse(http.StatusOK, string(packet)), nil
	}))

	for range 2 {
		if err := session.ObserveDataBroadcast(t.Context(), 101, false, func(bml.Event) error {
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if got := requests.Load(); got != 2 {
		t.Fatalf("remote stream requests = %d, want 2", got)
	}
}

func TestRemoteProgramStreamMapsStatusErrors(t *testing.T) {
	client := NewClient(config.RemoteConfig{URL: "http://remote.local/api"})
	client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		return streamtest.StringResponse(http.StatusNotFound, ""), nil
	})}
	if err := client.ProgramStream(context.Background(), 1, false, io.Discard); err != ErrChannelNotFound {
		t.Fatalf("ProgramStream 404 error = %v, want ErrChannelNotFound", err)
	}

	client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		return streamtest.StringResponse(http.StatusServiceUnavailable, ""), nil
	})}
	if err := client.ProgramStream(context.Background(), 1, false, io.Discard); err != tuner.ErrTunerUnavailable {
		t.Fatalf("ProgramStream 503 error = %v, want tuner.ErrTunerUnavailable", err)
	}

	for _, status := range []int{http.StatusConflict, http.StatusLocked} {
		client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			return streamtest.StringResponse(status, ""), nil
		})}
		if err := client.ProgramStream(context.Background(), 1, false, io.Discard); err != tuner.ErrTunerUnavailable {
			t.Fatalf("ProgramStream %d error = %v, want tuner.ErrTunerUnavailable", status, err)
		}
	}
}

func TestRemoteStreamForwardsPriorityHeader(t *testing.T) {
	var priority string
	client := NewClient(config.RemoteConfig{URL: "http://remote.local/api"})
	client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		priority = r.Header.Get("X-Mirakurun-Priority")
		return streamtest.StringResponse(http.StatusOK, "ts"), nil
	})}

	ctx := tuner.WithUser(context.Background(), tuner.User{ID: "viewer", Priority: 7})
	if err := client.ChannelStream(ctx, "GR", "27", false, io.Discard); err != nil {
		t.Fatal(err)
	}
	if priority != "7" {
		t.Fatalf("X-Mirakurun-Priority = %q, want 7", priority)
	}
}

func TestRemoteSessionScanServicesUsesRemoteAPI(t *testing.T) {
	var auth string
	var path string
	client := NewClient(config.RemoteConfig{
		URL:       "http://remote.local/api",
		BasicAuth: &config.BasicAuthConfig{Username: "user", Password: "pass"},
	})
	client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		auth = r.Header.Get("Authorization")
		path = r.URL.Path
		if r.URL.Path != "/api/services" {
			t.Fatalf("path = %s, want /api/services", r.URL.Path)
		}
		if got := r.URL.Query(); got.Get("channel.type") != "GR" || got.Get("channel.channel") != "27" {
			t.Fatalf("query = %q, want channel.type=GR and channel.channel=27", r.URL.RawQuery)
		}
		return streamtest.StringResponse(http.StatusOK, `[{
			"id": 327361024,
			"serviceId": 1024,
			"networkId": 32736,
			"transportStreamId": 32736,
			"name": "remote service",
			"type": 1,
			"logoId": 12,
			"hasLogoData": true,
			"remoteControlKeyId": 5
		}]`), nil
	})}
	channel := config.ChannelConfig{Type: "GR", Channel: "27"}
	session := newTestSession(client, channel, channel, "")

	got, err := session.ScanServices(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if path != "/api/services" {
		t.Fatalf("path = %s", path)
	}
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("user:pass"))
	if auth != wantAuth {
		t.Fatalf("Authorization = %q, want %q", auth, wantAuth)
	}
	if len(got) != 1 || got[0].Key != (model.ServiceKey{NetworkID: 32736, StreamID: 32736, ServiceID: 1024}) || got[0].Name != "remote service" || got[0].RemoteControlKey == nil || *got[0].RemoteControlKey != 5 {
		t.Fatalf("services = %#v", got)
	}
	if got[0].Logo == nil || got[0].Logo.LogoID != 12 || got[0].Logo.Version != nil || got[0].Logo.DownloadDataID != nil {
		t.Fatalf("logo metadata = %#v", got[0])
	}
}

func TestRemoteClientScanServicesDropsOtherChannelsFromUnfilteredResponse(t *testing.T) {
	client := NewClient(config.RemoteConfig{URL: "http://remote.local/api"})
	client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		return streamtest.StringResponse(http.StatusOK, `[
			{"id": 3216337912, "serviceId": 37912, "networkId": 32163, "name": "other", "type": 1, "channel": {"type": "GR", "channel": "18"}},
			{"id": 1100101, "serviceId": 101, "networkId": 11, "name": "wanted", "type": 1, "channel": {"type": "BS4K", "channel": "45328"}}
		]`), nil
	})}
	got, err := client.ScanServices(context.Background(), "BS4K", "45328")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Name != "wanted" {
		t.Fatalf("services = %#v, want only the requested channel's", got)
	}
}

func TestRemoteClientScanServicesReturnsStatusError(t *testing.T) {
	client := NewClient(config.RemoteConfig{URL: "http://remote.local/api"})
	client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		return streamtest.StringResponse(http.StatusServiceUnavailable, ""), nil
	})}
	if _, err := client.ScanServices(context.Background(), "GR", "27"); err == nil {
		t.Fatal("ScanServices error = nil, want status error")
	}
}

func TestRemoteSessionObserveLogosUsesRemoteAPI(t *testing.T) {
	logoPNG := testLogoPNG(t)
	var paths []string
	client := NewClient(config.RemoteConfig{URL: "http://remote.local/api"})
	client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		paths = append(paths, r.URL.Path)
		switch r.URL.Path {
		case "/api/services":
			if got := r.URL.Query(); got.Get("channel.type") != "GR" || got.Get("channel.channel") != "27" {
				t.Fatalf("query = %q, want channel.type=GR and channel.channel=27", r.URL.RawQuery)
			}
			return streamtest.StringResponse(http.StatusOK, `[{
				"id": 400101,
				"serviceId": 101,
				"networkId": 4,
				"transportStreamId": 4,
				"name": "remote service",
				"type": 1,
				"logoId": 12,
				"hasLogoData": true
			}, {
				"id": 400102,
				"serviceId": 102,
				"networkId": 4,
				"transportStreamId": 4,
				"name": "remote service without logo data",
				"type": 1,
				"logoId": 13,
				"hasLogoData": false
			}]`), nil
		case "/api/services/400101/logo":
			return streamtest.StringResponse(http.StatusOK, string(logoPNG)), nil
		default:
			return streamtest.StringResponse(http.StatusNotFound, ""), nil
		}
	})}
	channel := config.ChannelConfig{Type: "GR", Channel: "27"}
	session := newTestSession(client, channel, channel, "")

	var observed int
	err := session.ObserveLogos(context.Background(), func(image model.Logo) error {
		observed++
		if image.NetworkID != 4 || image.LogoID != 12 || !image.Unversioned || len(image.Services) != 1 || image.Services[0] != (model.ServiceKey{NetworkID: 4, StreamID: 4, ServiceID: 101}) || !bytes.Equal(image.Data, logoPNG) {
			t.Fatalf("image = %#v", image)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if observed != 1 {
		t.Fatalf("observed logos = %d, want 1", observed)
	}
	if len(paths) != 2 || paths[0] != "/api/services" || paths[1] != "/api/services/400101/logo" {
		t.Fatalf("paths = %#v", paths)
	}
}

// testLogoPNG encodes a 1x1 paletted PNG, which already carries its PLTE
// and passes the ARIB palette completion unchanged.
func testLogoPNG(t *testing.T) []byte {
	t.Helper()
	img := image.NewPaletted(image.Rect(0, 0, 1, 1), color.Palette{color.Black})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestRemoteClientListServicePrograms(t *testing.T) {
	var path string
	var query string
	client := NewClient(config.RemoteConfig{URL: "http://remote.local/api"})
	client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		path = r.URL.Path
		query = r.URL.RawQuery
		if r.URL.Path != "/api/programs" {
			t.Fatalf("path = %s, want /api/programs", r.URL.Path)
		}
		return streamtest.StringResponse(http.StatusOK, `[{
			"id": 101001,
			"eventId": 1,
			"serviceId": 101,
			"networkId": 4,
			"startAt": 1000,
			"duration": 1800000,
			"isFree": true,
			"name": "news",
			"description": "desc",
			"genres": [{"lv1": 0, "lv2": 1, "un1": 15, "un2": 15}],
			"video": {"streamContent": 1, "componentType": 179},
			"audios": [{"componentType": 2, "componentTag": 16, "isMain": true, "samplingRate": 48000, "langs": ["jpn"]}],
			"extended": {"key": "value"},
			"relatedItems": [{"type": "shared", "networkId": 4, "serviceId": 102, "eventId": 2}],
			"series": {"id": 7, "repeat": 1, "pattern": 2, "expiresAt": 3000, "episode": 3, "lastEpisode": 12, "name": "series"}
		}]`), nil
	})}

	programs, err := client.ListServicePrograms(context.Background(), 4, 101)
	if err != nil {
		t.Fatal(err)
	}
	if path != "/api/programs" || query != "networkId=4&serviceId=101" {
		t.Fatalf("request = %s?%s", path, query)
	}
	if len(programs) != 1 {
		t.Fatalf("len(programs) = %d", len(programs))
	}
	p := programs[0]
	if p.EventID != 1 || p.Key.ServiceID != 101 || p.Key.NetworkID != 4 || p.Name != "news" || p.FreeCA {
		t.Fatalf("program = %#v", p)
	}
	if len(p.Genres) != 1 || p.Genres[0].Lv1 != 0 || p.Genres[0].Lv2 != 1 || p.Genres[0].Un1 != 15 {
		t.Fatalf("genres = %#v", p.Genres)
	}
	if len(p.Videos) != 1 || p.Videos[0].Codec != model.VideoCodecMPEG2 || p.Videos[0].Resolution != model.VideoResolution1080i {
		t.Fatalf("video = %#v", p.Videos)
	}
	if len(p.Audios) != 1 || p.Audios[0].SamplingHz != 48000 || len(p.Audios[0].Languages) != 1 || p.Audios[0].Languages[0] != "jpn" {
		t.Fatalf("audios = %#v", p.Audios)
	}
	if len(p.Extended) != 1 || p.Extended[0].Items[0] != (model.ExtendedItem{Name: "key", Text: "value"}) {
		t.Fatalf("extended = %#v", p.Extended)
	}
	if len(p.Related) != 1 || p.Related[0].GroupType != model.EventGroupShared || p.Related[0].NetworkID != 4 {
		t.Fatalf("related = %#v", p.Related)
	}
	if p.Series == nil || p.Series.ID != 7 || p.Series.Pattern == nil || *p.Series.Pattern != 2 || p.Series.ExpiresAt == nil || *p.Series.ExpiresAt != 3000 {
		t.Fatalf("series = %#v", p.Series)
	}
}

func TestRemoteClientStreamEventsUsesOneUnfilteredRemoteAPI(t *testing.T) {
	var auth string
	var path string
	var query string
	var connected bool
	client := NewClient(config.RemoteConfig{
		URL:       "http://remote.local/api",
		BasicAuth: &config.BasicAuthConfig{Username: "user", Password: "pass"},
	})
	client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		auth = r.Header.Get("Authorization")
		path = r.URL.Path
		query = r.URL.RawQuery
		return streamtest.StringResponse(http.StatusOK, "[\n"), nil
	})}

	if err := client.StreamEvents(context.Background(), func() { connected = true }, &recordingProgramUpdater{}, func(string, tuner.Status) {}); err != nil {
		t.Fatal(err)
	}
	if path != "/api/events/stream" || query != "" {
		t.Fatalf("request = %s?%s", path, query)
	}
	if !connected {
		t.Fatal("connected callback was not called")
	}
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("user:pass"))
	if auth != wantAuth {
		t.Fatalf("Authorization = %q, want %q", auth, wantAuth)
	}
}

func TestReadRemoteEventsDispatchesProgramsAndTuners(t *testing.T) {
	updater := &recordingProgramUpdater{}
	var eventType string
	var status tuner.Status
	err := readRemoteEvents(context.Background(), strings.NewReader(`[
{"resource":"program","type":"update","data":{"id":401010001,"eventId":1,"serviceId":101,"networkId":4,"startAt":1000,"duration":1800000,"isFree":true}},
{"resource":"tuner","type":"update","data":{"index":2,"name":"remote","types":["GR"],"isAvailable":true}}
`), updater, func(typ string, item tuner.Status) {
		eventType, status = typ, item
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(updater.programs) != 1 || updater.programs[0].ID != program.ProgramID(4, 101, 1) {
		t.Fatalf("programs = %#v", updater.programs)
	}
	if eventType != "update" || status.Index != 2 || status.Name != "remote" {
		t.Fatalf("tuner event = %q %+v", eventType, status)
	}
}

func TestReadRemoteEventsBatchesProgramsAndKeepsLatestUpdate(t *testing.T) {
	src := strings.NewReader(`[
{"resource":"program","type":"update","data":{"id":401010001,"eventId":1,"serviceId":101,"networkId":4,"startAt":1000,"duration":1800000,"isFree":true,"name":"old"}},
{"resource":"program","type":"update","data":{"id":401010001,"eventId":1,"serviceId":101,"networkId":4,"startAt":1000,"duration":1800000,"isFree":true,"name":"new"}},
{"resource":"program","type":"create","data":{"id":401010002,"eventId":2,"serviceId":101,"networkId":4,"startAt":2000,"duration":1800000,"isFree":false,"name":"next"}},
{"resource":"program","type":"create","data":{"id":401010003,"eventId":3,"serviceId":101,"networkId":4,"startAt":3000,"duration":1800000,"isFree":false,"name":"later"}}
]`)
	updater := &batchRecordingProgramUpdater{}

	if err := readRemoteEventsBatched(context.Background(), src, updater, nil, time.Hour, 2); err != nil {
		t.Fatal(err)
	}
	if got, want := len(updater.calls), 2; got != want {
		t.Fatalf("upsert calls = %d, want %d", got, want)
	}
	if got, want := len(updater.calls[0]), 2; got != want {
		t.Fatalf("first batch size = %d, want %d", got, want)
	}
	if updater.calls[0][0].ID != program.ProgramID(4, 101, 1) || updater.calls[0][0].Name != "new" {
		t.Fatalf("deduplicated program = %#v, want latest update", updater.calls[0][0])
	}
	if got, want := len(updater.calls[1]), 1; got != want || updater.calls[1][0].ID != program.ProgramID(4, 101, 3) {
		t.Fatalf("EOF batch = %#v, want final program", updater.calls[1])
	}
}

func TestReadRemoteEventsReturnsBatchUpdateError(t *testing.T) {
	want := errors.New("database unavailable")
	updater := &batchRecordingProgramUpdater{err: want}
	src := strings.NewReader(`{"resource":"program","type":"update","data":{"id":1,"eventId":1,"serviceId":1,"networkId":1,"startAt":1000,"duration":1000,"isFree":true}}`)

	err := readRemoteEventsBatched(context.Background(), src, updater, nil, time.Hour, 256)
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
}

func TestReadRemoteEventsFlushesProgramsOnInterval(t *testing.T) {
	reader, writer := io.Pipe()
	updater := &notifyingProgramUpdater{calls: make(chan []*program.Program, 1)}
	done := make(chan error, 1)
	go func() {
		done <- readRemoteEventsBatched(context.Background(), reader, updater, nil, 10*time.Millisecond, 256)
	}()

	if _, err := io.WriteString(writer, "{\"resource\":\"program\",\"type\":\"update\",\"data\":{\"id\":1,\"eventId\":1,\"serviceId\":1,\"networkId\":1,\"startAt\":1000,\"duration\":1000,\"isFree\":true}}\n"); err != nil {
		t.Fatal(err)
	}
	select {
	case programs := <-updater.calls:
		if len(programs) != 1 || programs[0].ID != program.ProgramID(1, 1, 1) {
			t.Fatalf("interval batch = %#v", programs)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for interval flush")
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestReadRemoteEventsProgramUpsertsProgramUpdates(t *testing.T) {
	src := strings.NewReader(`[
{"resource":"program","type":"update","data":{"id":401010001,"eventId":1,"serviceId":101,"networkId":4,"startAt":1000,"duration":1800000,"isFree":true,"name":"updated"}}
,
{"resource":"program","type":"create","data":{"id":401010002,"eventId":2,"serviceId":101,"networkId":4,"startAt":2000,"duration":1800000,"isFree":false,"name":"next"}},
`)
	updater := &recordingProgramUpdater{}

	if err := readRemoteEvents(context.Background(), src, updater, nil); err != nil {
		t.Fatal(err)
	}
	if got, want := len(updater.programs), 2; got != want {
		t.Fatalf("upserted programs = %d, want %d", got, want)
	}
	if updater.programs[0].ID != program.ProgramID(4, 101, 1) || updater.programs[0].Name != "updated" || updater.programs[1].EventID != 2 {
		t.Fatalf("programs = %#v", updater.programs)
	}
}

func TestReadRemoteEventsProgramHandlesRemovalAndIgnoresMalformedEvents(t *testing.T) {
	src := strings.NewReader(`[
not-json
{"resource":"service","type":"update","data":{"id":1}}
{"resource":"program","type":"remove","data":{"id":401010001,"eventId":1,"serviceId":101,"networkId":4}}
{"resource":"program","type":"update","data":{"id":401010002,"eventId":2,"serviceId":101,"networkId":4,"startAt":1000,"duration":1800000,"isFree":true,"name":"kept"}}
{"resource":"program","type":"update","data":}
`)
	updater := &recordingProgramUpdater{}

	if err := readRemoteEvents(context.Background(), src, updater, nil); err != nil {
		t.Fatal(err)
	}
	if len(updater.removed) != 1 || updater.removed[0] != 401010001 {
		t.Fatalf("removals=%v", updater.removed)
	}
	if got, want := len(updater.programs), 1; got != want {
		t.Fatalf("upserted programs = %d, want %d", got, want)
	}
	if updater.programs[0].ID != program.ProgramID(4, 101, 2) || updater.programs[0].Name != "kept" {
		t.Fatalf("program = %#v", updater.programs[0])
	}
}

func TestReadRemoteEventsProgramStopsCleanlyOnCanceledContextAndEOF(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	updater := &recordingProgramUpdater{}

	err := readRemoteEvents(ctx, strings.NewReader(`{"resource":"program","type":"update","data":{"id":1}}`), updater, nil)
	if err != nil {
		t.Fatalf("canceled read error = %v, want nil", err)
	}
	if len(updater.programs) != 0 {
		t.Fatalf("upserted after cancellation = %#v", updater.programs)
	}

	if err := readRemoteEvents(context.Background(), strings.NewReader("[\n"), updater, nil); err != nil {
		t.Fatalf("EOF read error = %v, want nil", err)
	}
}

type recordingProgramUpdater struct {
	removed  []int64
	programs []*program.Program
}

func (u *recordingProgramUpdater) UpsertEvents(_ context.Context, events []model.Event) error {
	u.programs = append(u.programs, programsOf(events)...)
	return nil
}

type batchRecordingProgramUpdater struct {
	calls [][]*program.Program
	err   error
}

type notifyingProgramUpdater struct {
	calls chan []*program.Program
}

func (u *notifyingProgramUpdater) UpsertEvents(_ context.Context, events []model.Event) error {
	u.calls <- programsOf(events)
	return nil
}

func (u *batchRecordingProgramUpdater) UpsertEvents(_ context.Context, events []model.Event) error {
	batch := programsOf(events)
	u.calls = append(u.calls, batch)
	return u.err
}

// programsOf gives the recorded events their program IDs, which come from
// the service key and event ID.
func programsOf(events []model.Event) []*program.Program {
	programs := make([]*program.Program, len(events))
	for i := range events {
		programs[i] = program.FromEvent(events[i])
	}
	return programs
}

func TestMirakcAvailabilityChecksTunersAfterPositiveHead(t *testing.T) {
	for _, free := range []bool{false, true} {
		t.Run(fmt.Sprint(free), func(t *testing.T) {
			client := NewClient(config.RemoteConfig{URL: "http://remote.local/api"})
			client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodHead {
					if r.Header.Get("X-Mirakurun-Priority") != "-1" {
						t.Fatal("availability probe lost EPG priority")
					}
					resp := streamtest.StringResponse(http.StatusOK, "")
					resp.Header.Set("Server", "mirakc/4.0.0-dev.0")
					return resp, nil
				}
				if r.URL.Path != "/api/tuners" {
					t.Fatalf("unexpected request: %s", r.URL)
				}
				return streamtest.StringResponse(http.StatusOK, fmt.Sprintf(`[{"types":["BS4K"],"isAvailable":true,"isFree":%t,"currentChannelType":"BS4K","currentChannel":"45280"}]`, free)), nil
			})}
			ctx := tuner.WithUser(t.Context(), tuner.User{Priority: -1})
			err := client.CheckAvailableForRoute(ctx, "BS4K", "45328")
			if free && err != nil || !free && !errors.Is(err, tuner.ErrTunerUnavailable) {
				t.Fatalf("free=%v err=%v", free, err)
			}
		})
	}
}

func TestMirakcChannelStreamDistinguishesBusyTunerFromMissingChannel(t *testing.T) {
	for _, known := range []bool{false, true} {
		t.Run(fmt.Sprint(known), func(t *testing.T) {
			client := NewClient(config.RemoteConfig{URL: "http://remote.local/api"})
			client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/api/tuners" {
					return streamtest.StringResponse(http.StatusOK, `[{"types":["BS4K"],"isAvailable":true,"isFree":false}]`), nil
				}
				status := http.StatusNotFound
				if r.Method == http.MethodHead && known {
					status = http.StatusOK
				}
				resp := streamtest.StringResponse(status, "")
				resp.Header.Set("Server", "mirakc/4.0.0-dev.0")
				return resp, nil
			})}
			err := client.ChannelStream(t.Context(), "BS4K", "45328", false, io.Discard)
			want := ErrChannelNotFound
			if known {
				want = tuner.ErrTunerUnavailable
			}
			if !errors.Is(err, want) {
				t.Fatalf("error=%v, want %v", err, want)
			}
		})
	}
}

func TestMirakcAvailabilityPreservesHigherPriorityPreemption(t *testing.T) {
	client := NewClient(config.RemoteConfig{URL: "http://remote.local/api"})
	client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/api/tuners" {
			return streamtest.StringResponse(http.StatusOK, `[{"types":["BS4K"],"isAvailable":true,"isFree":false,"users":[{"priority":-1}]}]`), nil
		}
		status := http.StatusOK
		if r.Method == http.MethodGet {
			if r.Header.Get("X-Mirakurun-Priority") != "-1" {
				t.Fatal("probed the stream although the tuner can be preempted")
			}
			status = http.StatusNotFound
		}
		resp := streamtest.StringResponse(status, "")
		resp.Header.Set("Server", "mirakc/4.0.0-dev.0")
		return resp, nil
	})}
	for _, priority := range []int{-1, 0} {
		ctx := tuner.WithUser(t.Context(), tuner.User{Priority: priority})
		err := client.CheckAvailableForRoute(ctx, "BS4K", "45328")
		if priority == 0 && err != nil || priority == -1 && !errors.Is(err, tuner.ErrTunerUnavailable) {
			t.Fatalf("priority=%d err=%v", priority, err)
		}
	}
}

// A server without HEAD support has not confirmed the channel, so a busy tuner
// with an unknown channel stays unavailable without opening a stream.
func TestRemoteAvailabilityDoesNotProbeOtherServers(t *testing.T) {
	client := NewClient(config.RemoteConfig{URL: "http://remote.local/api"})
	client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		switch {
		case r.Method == http.MethodHead:
			return streamtest.StringResponse(http.StatusMethodNotAllowed, ""), nil
		case r.URL.Path == "/api/tuners":
			return streamtest.StringResponse(http.StatusOK, `[{"types":["GR"],"isAvailable":true}]`), nil
		}
		t.Fatalf("unexpected request: %s %s", r.Method, r.URL)
		return nil, nil
	})}
	if err := client.CheckAvailableForRoute(t.Context(), "GR", "27"); !errors.Is(err, tuner.ErrTunerUnavailable) {
		t.Fatalf("error = %v, want %v", err, tuner.ErrTunerUnavailable)
	}
}

type closeRecorder struct {
	io.Reader
	closed bool
}

func (c *closeRecorder) Close() error {
	c.closed = true
	return nil
}

// mirakc omits the channel of a busy tuner, so a stream request decides
// whether the tuner is shared with the requested channel.
func TestMirakcAvailabilityProbesBusyTunerWithUnknownChannel(t *testing.T) {
	for _, tt := range []struct {
		name      string
		tuner     string
		status    int
		wantProbe bool
		probeErr  error
		wantErr   error
	}{
		{name: "probe timeout", tuner: `{"types":["BS4K"],"isAvailable":true}`, probeErr: context.DeadlineExceeded, wantProbe: true, wantErr: tuner.ErrTunerUnavailable},
		{name: "same channel", tuner: `{"types":["BS4K"],"isAvailable":true}`, status: http.StatusOK, wantProbe: true},
		{name: "other channel", tuner: `{"types":["BS4K"],"isAvailable":true}`, status: http.StatusNotFound, wantProbe: true, wantErr: tuner.ErrTunerUnavailable},
		{name: "reported other channel", tuner: `{"types":["BS4K"],"isAvailable":true,"currentChannelType":"BS4K","currentChannel":"45328"}`, wantErr: tuner.ErrTunerUnavailable},
		{name: "faulty tuner", tuner: `{"types":["BS4K"],"isAvailable":true,"isFault":true}`, wantErr: tuner.ErrTunerUnavailable},
		{name: "other type", tuner: `{"types":["GR"],"isAvailable":true}`, wantErr: tuner.ErrTunerUnavailable},
	} {
		t.Run(tt.name, func(t *testing.T) {
			body := &closeRecorder{Reader: strings.NewReader("tlv")}
			probed := false
			client := NewClient(config.RemoteConfig{URL: "http://remote.local/api"})
			client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/api/tuners" {
					return streamtest.StringResponse(http.StatusOK, "["+tt.tuner+"]"), nil
				}
				resp := streamtest.StringResponse(http.StatusOK, "")
				if r.Method == http.MethodGet {
					probed = true
					if r.URL.Path != "/api/channels/BS4K/45280/stream" || r.Header.Get("X-Mirakurun-Priority") != "0" {
						t.Fatalf("probe = %s priority %q", r.URL.Path, r.Header.Get("X-Mirakurun-Priority"))
					}
					if tt.probeErr != nil {
						return nil, tt.probeErr
					}
					resp.StatusCode, resp.Body = tt.status, body
				}
				resp.Header.Set("Server", "mirakc/4.0.0-dev.0")
				return resp, nil
			})}
			err := client.CheckAvailableForRoute(tuner.WithUser(t.Context(), tuner.User{}), "BS4K", "45280")
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("error = %v, want %v", err, tt.wantErr)
			}
			if probed != tt.wantProbe || body.closed != (tt.wantProbe && tt.probeErr == nil) {
				t.Fatalf("probed = %v, closed = %v, want %v", probed, body.closed, tt.wantProbe)
			}
		})
	}
}

func (u *recordingProgramUpdater) RemovePrograms(_ context.Context, ids []int64) error {
	u.removed = append(u.removed, ids...)
	return nil
}

func TestRemoteStreamReportsUpstreamUser(t *testing.T) {
	client := NewClient(config.RemoteConfig{URL: "http://remote.local/api"})
	client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		resp := streamtest.StringResponse(http.StatusOK, "ts")
		resp.Header.Set(xMirakurunTunerUserID, "up-1")
		resp.Header.Set("Server", "Mahiron/5.0.0")
		return resp, nil
	})}

	var got source.UpstreamUser
	ctx := source.WithUpstreamUserReporter(context.Background(), func(user source.UpstreamUser) { got = user })
	if err := client.ChannelStream(ctx, "GR", "27", false, io.Discard); err != nil {
		t.Fatal(err)
	}
	if got != (source.UpstreamUser{ID: "up-1", Server: "Mahiron/5.0.0"}) {
		t.Fatalf("reported upstream user = %+v", got)
	}
}

func TestRemoteClientSetUpstreamUserPriority(t *testing.T) {
	var method, path, contentType, body string
	status := http.StatusNoContent
	client := NewClient(config.RemoteConfig{URL: "http://remote.local/api"})
	client.httpClient = &http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		method, path, contentType = r.Method, r.URL.Path, r.Header.Get("Content-Type")
		data, _ := io.ReadAll(r.Body)
		body = string(data)
		return streamtest.StringResponse(status, ""), nil
	})}
	mahiron := source.UpstreamUser{ID: "up-1", Server: "Mahiron/5.0.0"}

	if err := client.SetUpstreamUserPriority(context.Background(), mahiron, 2); err != nil {
		t.Fatal(err)
	}
	if method != http.MethodPut || path != "/api/tuners/users/up-1/priority" || contentType != "application/json" || body != `{"priority":2}` {
		t.Fatalf("request = %s %s (%s) %s", method, path, contentType, body)
	}

	for _, status = range []int{http.StatusNotFound, http.StatusMethodNotAllowed} {
		if err := client.SetUpstreamUserPriority(context.Background(), mahiron, 2); !errors.Is(err, source.ErrUpstreamPriorityUnsupported) {
			t.Fatalf("status %d error = %v, want ErrUpstreamPriorityUnsupported", status, err)
		}
	}
	status = http.StatusInternalServerError
	if err := client.SetUpstreamUserPriority(context.Background(), mahiron, 2); err == nil || errors.Is(err, source.ErrUpstreamPriorityUnsupported) {
		t.Fatalf("status 500 error = %v, want a retryable error", err)
	}

	method = ""
	for _, server := range []string{"Mirakurun/3.9.0", "mirakc/4.0.0", ""} {
		err := client.SetUpstreamUserPriority(context.Background(), source.UpstreamUser{ID: "up-1", Server: server}, 2)
		if !errors.Is(err, source.ErrUpstreamPriorityUnsupported) || method != "" {
			t.Fatalf("server %q error = %v, request %q", server, err, method)
		}
	}
}

func TestRemoteRetriesNegativePriorityRejectedByMirakurun(t *testing.T) {
	for _, tc := range []struct {
		name     string
		priority int
		minimum  int
		want     []string
	}{
		{"Mirakurun", -1, 0, []string{"-1", "0"}},
		{"Mahiron", -1, -1, []string{"-1"}},
		{"other bad request", 2, 3, []string{"2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sent []string
			client := NewClient(config.RemoteConfig{URL: "http://remote.local/api"}, WithHTTPClient(&http.Client{Transport: streamtest.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
				priority := r.Header.Get("X-Mirakurun-Priority")
				sent = append(sent, priority)
				if value, err := strconv.Atoi(priority); err != nil || value < tc.minimum {
					return streamtest.StringResponse(http.StatusBadRequest, ""), nil
				}
				return streamtest.StringResponse(http.StatusOK, "body"), nil
			})}))
			ctx := tuner.WithUser(t.Context(), tuner.User{ID: "job", Priority: tc.priority})
			checkErr := client.CheckAvailableForRoute(ctx, "GR", "27")
			if !slices.Equal(sent, tc.want) {
				t.Fatalf("check priorities = %v, want %v", sent, tc.want)
			}
			sent = nil
			var out bytes.Buffer
			streamErr := client.ChannelStream(ctx, "GR", "27", true, &out)
			if !slices.Equal(sent, tc.want) {
				t.Fatalf("stream priorities = %v, want %v", sent, tc.want)
			}
			if ok := tc.priority < 0; ok != (checkErr == nil && streamErr == nil && out.String() == "body") {
				t.Fatalf("check=%v stream=%v body=%q", checkErr, streamErr, out.String())
			}
		})
	}
}
