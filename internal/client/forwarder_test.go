package client

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rialsoft/tunnelclient/internal/config"
	"github.com/rialsoft/tunnelclient/internal/protocol"
)

type tunnelHarness struct {
	srvConn *websocket.Conn
	control chan protocol.Message
	chunks  chan []byte
	mux     *Multiplexer
	cancel  context.CancelFunc
	cleanup func()
}

func newTunnelHarness(t *testing.T, route protocol.RouteSpec) *tunnelHarness {
	t.Helper()
	control := make(chan protocol.Message, 16)
	chunks := make(chan []byte, 16)
	srvConnCh := make(chan *websocket.Conn, 1)
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		srvConnCh <- c
		defer c.Close()
		for {
			mt, b, err := c.ReadMessage()
			if err != nil {
				return
			}
			switch mt {
			case websocket.TextMessage:
				if m, err := protocol.DecodeControl(b); err == nil {
					control <- m
				}
			case websocket.BinaryMessage:
				chunks <- b
			}
		}
	}))

	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		srv.Close()
		t.Fatal(err)
	}
	srvConn := <-srvConnCh
	ctx, cancel := context.WithCancel(context.Background())
	mux := NewMultiplexer(ws)
	fwd := NewForwarder(config.Default(), mux, testLogger())
	go mux.Run(ctx, func(s *Stream) {
		// Handle reports failures to the server as stream_error frames; its
		// returned error is informational and intentionally ignored here.
		go func() { _ = fwd.Handle(ctx, s, route) }()
	})
	return &tunnelHarness{
		srvConn: srvConn, control: control, chunks: chunks, mux: mux, cancel: cancel,
		cleanup: func() { cancel(); mux.Close(); srvConn.Close(); srv.Close() },
	}
}

func (h *tunnelHarness) request(t *testing.T, m protocol.Message, body ...[]byte) {
	t.Helper()
	if err := protocol.WriteControl(h.srvConn, m); err != nil {
		t.Fatal(err)
	}
	for _, b := range body {
		if err := h.srvConn.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(m.ID, b)); err != nil {
			t.Fatal(err)
		}
	}
	if len(body) > 0 {
		if err := h.srvConn.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(m.ID, nil)); err != nil {
			t.Fatal(err)
		}
	}
}

func (h *tunnelHarness) nextControl(t *testing.T, timeout time.Duration) protocol.Message {
	t.Helper()
	select {
	case m := <-h.control:
		return m
	case <-time.After(timeout):
		t.Fatal("timeout menunggu frame kontrol")
		return protocol.Message{}
	}
}

func (h *tunnelHarness) nextChunk(t *testing.T, id uint64, timeout time.Duration) []byte {
	t.Helper()
	select {
	case b := <-h.chunks:
		gotID, payload, err := protocol.DecodeChunk(b)
		if err != nil || gotID != id {
			t.Fatalf("chunk = %d %q %v, want %d", gotID, payload, err, id)
		}
		return payload
	case <-time.After(timeout):
		t.Fatal("timeout menunggu chunk")
		return nil
	}
}

func TestForwardBasicRequest(t *testing.T) {
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/tags" {
			t.Errorf("path = %s", r.URL.Path)
		}
		if r.Header.Get("X-Rayltunnel-Session") != "s1" {
			t.Error("header sesi hilang")
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"models":[]}`)
	}))
	defer local.Close()

	h := newTunnelHarness(t, protocol.RouteSpec{Prefix: "/ollama", Target: local.URL, StripPrefix: true})
	defer h.cleanup()
	h.request(t, protocol.Message{V: 1, Type: protocol.TypeRequest, ID: 1, Method: http.MethodGet,
		Path: "/ollama/api/tags", Headers: http.Header{"X-Rayltunnel-Session": []string{"s1"}}})

	start := h.nextControl(t, time.Second)
	if start.Type != protocol.TypeResponseStart || start.ID != 1 || start.Status != http.StatusOK {
		t.Fatalf("response_start = %+v", start)
	}
	if start.Headers.Get("Content-Type") != "application/json" {
		t.Fatalf("headers = %v", start.Headers)
	}
	if body := h.nextChunk(t, 1, time.Second); string(body) != `{"models":[]}` {
		t.Fatalf("body = %q", body)
	}
	if eof := h.nextChunk(t, 1, time.Second); len(eof) != 0 {
		t.Fatalf("EOF = %q", eof)
	}
}

func TestSSEStreamsEachChunkImmediately(t *testing.T) {
	release := make(chan struct{})
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Error("server tidak mendukung flushing")
			return
		}
		fmt.Fprint(w, "data: first\n\n")
		flusher.Flush()
		<-release
		fmt.Fprint(w, "data: second\n\n")
		flusher.Flush()
	}))
	defer local.Close()
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()

	h := newTunnelHarness(t, protocol.RouteSpec{Prefix: "/ollama", Target: local.URL, StripPrefix: true})
	defer h.cleanup()
	h.request(t, protocol.Message{V: 1, Type: protocol.TypeRequest, ID: 2, Method: http.MethodGet, Path: "/ollama/stream"})

	if start := h.nextControl(t, time.Second); start.Status != http.StatusOK {
		t.Fatalf("response_start = %+v", start)
	}
	if first := h.nextChunk(t, 2, 500*time.Millisecond); string(first) != "data: first\n\n" {
		t.Fatalf("chunk pertama = %q", first)
	}
	close(release)
	if second := h.nextChunk(t, 2, time.Second); string(second) != "data: second\n\n" {
		t.Fatalf("chunk kedua = %q", second)
	}
	if eof := h.nextChunk(t, 2, time.Second); len(eof) != 0 {
		t.Fatalf("EOF = %q", eof)
	}
}

func TestStripPrefixBoundary(t *testing.T) {
	paths := make(chan string, 1)
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths <- r.URL.Path
		fmt.Fprint(w, "ok")
	}))
	defer local.Close()

	h := newTunnelHarness(t, protocol.RouteSpec{Prefix: "/ollama", Target: local.URL, StripPrefix: true})
	defer h.cleanup()
	h.request(t, protocol.Message{V: 1, Type: protocol.TypeRequest, ID: 3, Method: http.MethodGet, Path: "/ollamaX/tags"})

	if got := <-paths; got != "/ollamaX/tags" {
		t.Fatalf("path = %s, harus /ollamaX/tags", got)
	}
	_ = h.nextControl(t, time.Second)
	_ = h.nextChunk(t, 3, time.Second)
	_ = h.nextChunk(t, 3, time.Second)
}

func TestStripPrefixRespectsFlag(t *testing.T) {
	for _, tc := range []struct {
		name     string
		strip    bool
		wantPath string
		id       uint64
	}{
		{name: "strip disabled keeps prefix", strip: false, wantPath: "/ui/index.html", id: 10},
		{name: "strip enabled removes prefix", strip: true, wantPath: "/index.html", id: 11},
	} {
		t.Run(tc.name, func(t *testing.T) {
			paths := make(chan string, 1)
			local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				paths <- r.URL.Path
				fmt.Fprint(w, "ok")
			}))
			defer local.Close()

			h := newTunnelHarness(t, protocol.RouteSpec{
				Prefix: "/ui", Target: local.URL, StripPrefix: tc.strip,
			})
			defer h.cleanup()
			h.request(t, protocol.Message{V: 1, Type: protocol.TypeRequest, ID: tc.id,
				Method: http.MethodGet, Path: "/ui/index.html"})

			select {
			case got := <-paths:
				if got != tc.wantPath {
					t.Fatalf("path = %s, want %s", got, tc.wantPath)
				}
			case <-time.After(time.Second):
				t.Fatal("timeout menunggu request lokal")
			}
			_ = h.nextControl(t, time.Second)
			_ = h.nextChunk(t, tc.id, time.Second)
			_ = h.nextChunk(t, tc.id, time.Second)
		})
	}
}

func TestRootPrefixProducesValidURL(t *testing.T) {
	for _, tc := range []struct {
		name string
		path string
		id   uint64
	}{
		{name: "leading slash", path: "/api/tags", id: 6},
		{name: "missing leading slash", path: "api/tags", id: 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			paths := make(chan string, 1)
			local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				paths <- r.URL.Path
				fmt.Fprint(w, "ok")
			}))
			defer local.Close()

			h := newTunnelHarness(t, protocol.RouteSpec{Prefix: "/", Target: local.URL, StripPrefix: true})
			defer h.cleanup()
			h.request(t, protocol.Message{V: 1, Type: protocol.TypeRequest, ID: tc.id,
				Method: http.MethodGet, Path: tc.path})

			select {
			case got := <-paths:
				if got != "/api/tags" {
					t.Fatalf("path = %q, want /api/tags", got)
				}
			case <-time.After(time.Second):
				t.Fatal("request lokal tidak diterima: URL target tidak valid")
			}
			_ = h.nextControl(t, time.Second)
			_ = h.nextChunk(t, tc.id, time.Second)
			_ = h.nextChunk(t, tc.id, time.Second)
		})
	}
}

func TestForwardErrorBecomesStreamError(t *testing.T) {
	h := newTunnelHarness(t, protocol.RouteSpec{Prefix: "/x", Target: "http://127.0.0.1:1", StripPrefix: true})
	defer h.cleanup()
	h.request(t, protocol.Message{V: 1, Type: protocol.TypeRequest, ID: 4, Method: http.MethodGet, Path: "/x/thing"})

	m := h.nextControl(t, time.Second)
	if m.Type != protocol.TypeStreamError || m.ID != 4 || m.Message == "" {
		t.Fatalf("stream_error = %+v", m)
	}
	if strings.Contains(m.Message, "tok") {
		t.Fatalf("token bocor: %q", m.Message)
	}
}

func TestForwardRequestBodyAndQuery(t *testing.T) {
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if r.URL.Path != "/api/chat" || r.URL.RawQuery != "stream=true" || string(b) != "hello" {
			t.Errorf("request = %s?%s body=%q", r.URL.Path, r.URL.RawQuery, b)
		}
		fmt.Fprint(w, "pong")
	}))
	defer local.Close()

	h := newTunnelHarness(t, protocol.RouteSpec{Prefix: "/ollama", Target: local.URL, StripPrefix: true})
	defer h.cleanup()
	h.request(t, protocol.Message{V: 1, Type: protocol.TypeRequest, ID: 5, Method: http.MethodPost,
		Path: "/ollama/api/chat", RawQuery: "stream=true", HasBody: true}, []byte("hello"))

	_ = h.nextControl(t, time.Second)
	if body := h.nextChunk(t, 5, time.Second); string(body) != "pong" {
		t.Fatalf("body = %q", body)
	}
	_ = h.nextChunk(t, 5, time.Second)
}

func TestHandleCleansUpStreamOnLocalFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer server.Close()
	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()
	mux := NewMultiplexer(ws)
	defer mux.Close()

	dead := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	target := dead.URL
	dead.Close()

	s := &Stream{
		ID:     91,
		Req:    protocol.Message{V: protocol.Version, ID: 91, Type: protocol.TypeRequest, Method: http.MethodPost, Path: "/x", HasBody: true},
		BodyCh: make(chan []byte, 8),
	}
	mux.mu.Lock()
	mux.streams[s.ID] = s
	mux.mu.Unlock()

	fwd := NewForwarder(config.Default(), mux, testLogger())
	if err := fwd.Handle(context.Background(), s, protocol.RouteSpec{Prefix: "/x", Target: target}); err == nil {
		t.Fatal("expected a local request failure")
	}

	mux.mu.Lock()
	_, stillRegistered := mux.streams[s.ID]
	mux.mu.Unlock()
	if stillRegistered {
		t.Fatal("failed stream is still in the multiplexer map")
	}
	select {
	case _, open := <-s.BodyCh:
		if open {
			t.Fatal("failed stream body channel is still open")
		}
	case <-time.After(time.Second):
		t.Fatal("failed stream body channel was never closed")
	}
}
