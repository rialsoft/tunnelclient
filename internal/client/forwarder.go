package client

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"github.com/rialsoft/tunnelclient/internal/config"
	"github.com/rialsoft/tunnelclient/internal/protocol"
)

// hopByHopHeaders must never be forwarded in either direction (RFC 7230).
var hopByHopHeaders = map[string]bool{
	"Connection":          true,
	"Keep-Alive":          true,
	"Proxy-Authenticate":  true,
	"Proxy-Authorization": true,
	"TE":                  true,
	"Trailer":             true,
	"Transfer-Encoding":   true,
	"Upgrade":             true,
}

// Forwarder turns a public request stream into a local net/http request and
// streams the response back over the multiplexer.
type Forwarder struct {
	mux    *Multiplexer
	log    *slog.Logger
	client *http.Client
}

// NewForwarder creates a forwarder. The client has no Timeout: SSE responses
// may pause for a long time between chunks. Compression is disabled so bytes
// reach the server as soon as the local service flushes them.
func NewForwarder(_ config.Config, mux *Multiplexer, log *slog.Logger) *Forwarder {
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &Forwarder{
		mux: mux,
		log: log,
		client: &http.Client{
			Timeout: 0,
			Transport: &http.Transport{
				DisableCompression: true,
			},
		},
	}
}

// Handle forwards one stream to the loopback target described by route.
func (f *Forwarder) Handle(ctx context.Context, s *Stream, route protocol.RouteSpec) error {
	path := s.Req.Path
	if route.StripPrefix {
		path = protocol.StripPath(path, route.Prefix)
	}
	// A stripped or malformed path must not be concatenated onto the target
	// host (e.g. "api/tags" would produce "...:11434api/tags").
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	targetURL := strings.TrimRight(route.Target, "/") + path
	if s.Req.RawQuery != "" {
		targetURL += "?" + s.Req.RawQuery
	}

	method := s.Req.Method
	if method == "" {
		method = http.MethodGet
	}
	var body io.ReadCloser = http.NoBody
	if s.Req.HasBody {
		pr, pw := io.Pipe()
		body = pr
		// A failed request never drains the pipe. Closing the read end on
		// every exit path unblocks a writer stuck in pw.Write.
		defer pr.Close()
		go func() {
			defer pw.Close()
			for chunk := range s.BodyCh {
				if len(chunk) == 0 {
					return
				}
				if _, err := pw.Write(chunk); err != nil {
					return
				}
			}
		}()
	}
	// The server may answer with stream_error instead of a binary EOF chunk.
	// Always release the stream and its body channel so the pipe goroutine and
	// the multiplexer entry cannot outlive this handler.
	defer func() {
		s.closeBody()
		f.mux.forget(s.ID, s)
	}()

	req, err := http.NewRequestWithContext(ctx, method, targetURL, body)
	if err != nil {
		return f.streamError(s.ID, err)
	}
	for k, values := range s.Req.Headers {
		if hopByHopHeaders[http.CanonicalHeaderKey(k)] || http.CanonicalHeaderKey(k) == "Host" {
			continue
		}
		for _, v := range values {
			req.Header.Add(k, v)
		}
	}
	// X-Forwarded-For from the public side is preserved; the server overwrites
	// it with the public IP. The session header is set by the server too.
	if v := s.Req.Headers.Get("X-Rayltunnel-Session"); v != "" && req.Header.Get("X-Rayltunnel-Session") == "" {
		req.Header.Set("X-Rayltunnel-Session", v)
	}

	resp, err := f.client.Do(req)
	if err != nil {
		return f.streamError(s.ID, err)
	}
	defer resp.Body.Close()

	headers := cleanResponseHeaders(resp.Header)
	start := protocol.Message{
		V: protocol.Version, Type: protocol.TypeResponseStart, ID: s.ID,
		Status: resp.StatusCode, Headers: headers,
	}
	if err := f.mux.WriteControl(start); err != nil {
		return err
	}

	buf := make([]byte, protocol.MaxChunkBytes)
	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			if err := f.mux.WriteChunk(s.ID, buf[:n]); err != nil {
				return err
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return f.streamError(s.ID, readErr)
		}
	}
	return f.mux.WriteChunk(s.ID, nil)
}

func cleanResponseHeaders(h http.Header) http.Header {
	out := make(http.Header, len(h))
	for k, values := range h {
		key := http.CanonicalHeaderKey(k)
		if hopByHopHeaders[key] || key == "Content-Length" {
			continue
		}
		out[key] = append([]string(nil), values...)
	}
	return out
}

// streamError reports a local failure without leaking credentials. The token
// is only ever sent in the WebSocket handshake and is not present here.
func (f *Forwarder) streamError(id uint64, err error) error {
	msg := fmt.Sprintf("local request failed: %v", err)
	if writeErr := f.mux.WriteControl(protocol.Message{
		V: protocol.Version, Type: protocol.TypeStreamError, ID: id, Message: msg,
	}); writeErr != nil {
		return writeErr
	}
	return err
}
