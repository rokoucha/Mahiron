package api

import (
	"context"
	"net/http"
	"strings"

	"github.com/21S1298001/mahiron/internal/config"
)

type streamTransportKey struct{}

// setStreamTransport records the format of the stream a handler returns, for
// TLVStreamContentType.
func setStreamTransport(ctx context.Context, transport string) {
	if holder, ok := ctx.Value(streamTransportKey{}).(*string); ok {
		*holder = transport
	}
}

// TLVStreamContentType rewrites the generated server's video/mp2t to
// application/octet-stream when the handler returned a TLV (ISDB-S3) stream,
// which is not MPEG-2 TS. The handler decides, since a channel with both
// formats is only resolved to one when its session is acquired. Other
// responses (JSON errors, HEAD) pass through untouched.
func TLVStreamContentType(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || !strings.HasSuffix(r.URL.Path, "/stream") {
			next.ServeHTTP(w, r)
			return
		}
		transport := new(string)
		ctx := context.WithValue(r.Context(), streamTransportKey{}, transport)
		next.ServeHTTP(&tlvContentTypeWriter{ResponseWriter: w, transport: transport}, r.WithContext(ctx))
	})
}

type tlvContentTypeWriter struct {
	http.ResponseWriter
	transport   *string
	wroteHeader bool
}

func (w *tlvContentTypeWriter) WriteHeader(code int) {
	w.rewrite()
	w.ResponseWriter.WriteHeader(code)
}

func (w *tlvContentTypeWriter) Write(p []byte) (int, error) {
	w.rewrite()
	return w.ResponseWriter.Write(p)
}

// Flush forwards to the underlying writer so streaming responses keep the
// same flushing behavior with the wrapper in place.
func (w *tlvContentTypeWriter) Flush() {
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (w *tlvContentTypeWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *tlvContentTypeWriter) rewrite() {
	if w.wroteHeader {
		return
	}
	w.wroteHeader = true
	if *w.transport == config.TransportTLV && w.Header().Get("Content-Type") == "video/mp2t" {
		w.Header().Set("Content-Type", "application/octet-stream")
	}
}
