package api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/21S1298001/mahiron/internal/config"
	"github.com/21S1298001/mahiron/internal/program"
	"github.com/21S1298001/mahiron/internal/stream"
	apigen "github.com/21S1298001/mahiron/internal/web/api/gen"
)

func TestTLVStreamContentTypeFollowsTheHandler(t *testing.T) {
	for _, tc := range []struct {
		name, path, transport, contentType, want string
	}{
		{"tlv", "/channels/BS4K/101/stream", config.TransportTLV, "video/mp2t", "application/octet-stream"},
		{"ts of the same channel", "/channels/BS4K/101/stream", config.TransportTS, "video/mp2t", "video/mp2t"},
		{"no stream", "/services/1/stream", "", "application/json", "application/json"},
		{"not a stream path", "/channels/BS4K/101", config.TransportTLV, "video/mp2t", "video/mp2t"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := TLVStreamContentType(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.transport != "" {
					setStreamTransport(r.Context(), tc.transport)
				}
				w.Header().Set("Content-Type", tc.contentType)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("body"))
			}))
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.path, nil))
			if got := rec.Header().Get("Content-Type"); got != tc.want || rec.Body.String() != "body" {
				t.Fatalf("Content-Type = %q, body = %q, want %q", got, rec.Body.String(), tc.want)
			}
		})
	}
}

// transportStreamManager opens the requested format, or TLV for none.
type transportStreamManager struct{ fakeProgramStreamManager }

func (transportStreamManager) GetOrCreate(_ context.Context, _, _, transport string) (stream.Session, error) {
	if transport == "" {
		transport = config.TransportTLV
	}
	return fakeProgramStreamSession{data: transport, transport: transport}, nil
}

func TestStreamTransportQuery(t *testing.T) {
	programs := testProgramHandler(t)
	programs.streamManager = transportStreamManager{}
	channels, _ := testStreamHeadHandler(t)
	programStream := fmt.Sprintf("/programs/%d/stream", program.ProgramID(1, 101, 9))
	for _, tc := range []struct {
		handler           *Handler
		method, path      string
		status            int
		contentType, body string
	}{
		{programs, http.MethodGet, programStream, http.StatusOK, "application/octet-stream", "tlv"},
		{programs, http.MethodGet, programStream + "?transport=tlv", http.StatusOK, "application/octet-stream", "tlv"},
		{programs, http.MethodGet, programStream + "?transport=ts", http.StatusOK, "video/mp2t", "ts"},
		{programs, http.MethodGet, programStream + "?transport=mmt", http.StatusBadRequest, "", ""},
		{channels, http.MethodGet, "/channels/GR/27/stream?transport=tlv", http.StatusNotFound, "", ""},
		{channels, http.MethodGet, "/services/100001/stream?transport=tlv", http.StatusNotFound, "", ""},
		{channels, http.MethodHead, "/channels/GR/27/stream?transport=ts", http.StatusOK, "", ""},
		{channels, http.MethodHead, "/channels/GR/27/stream?transport=tlv", http.StatusNotFound, "", ""},
		{channels, http.MethodHead, "/channels/GR/27/services/1/stream?transport=tlv", http.StatusNotFound, "", ""},
		{channels, http.MethodHead, "/services/100001/stream?transport=tlv", http.StatusNotFound, "", ""},
		{channels, http.MethodHead, fmt.Sprintf("/programs/%d/stream?transport=tlv", program.ProgramID(1, 1, 10)), http.StatusNotFound, "", ""},
	} {
		t.Run(tc.method+tc.path, func(t *testing.T) {
			server, err := apigen.NewServer(tc.handler, tc.handler)
			if err != nil {
				t.Fatal(err)
			}
			rec := httptest.NewRecorder()
			TLVStreamContentType(server).ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tc.status, rec.Body)
			}
			if tc.contentType != "" && (rec.Header().Get("Content-Type") != tc.contentType || rec.Body.String() != tc.body) {
				t.Fatalf("Content-Type = %q, body = %q", rec.Header().Get("Content-Type"), rec.Body)
			}
		})
	}
}
