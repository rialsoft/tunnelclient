package client

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rialsoft/tunnelclient/internal/protocol"
)

func dialMux(t *testing.T, handler http.HandlerFunc) (*websocket.Conn, func()) {
	t.Helper()
	srv := httptest.NewServer(handler)
	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		srv.Close()
		t.Fatal(err)
	}
	return ws, func() { ws.Close(); srv.Close() }
}

func TestInterleavedChunksGoToCorrectStream(t *testing.T) {
	up := websocket.Upgrader{}
	ws, cleanup := dialMux(t, func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for _, id := range []uint64{1, 2} {
			_ = protocol.WriteControl(c, protocol.Message{V: protocol.Version, Type: protocol.TypeRequest,
				ID: id, Method: "GET", Path: "/x", HasBody: true})
		}
		frames := []struct {
			id  uint64
			txt string
		}{
			{1, "a"}, {2, "x"}, {1, "b"}, {2, ""}, {1, ""},
		}
		for _, f := range frames {
			if err := c.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(f.id, []byte(f.txt))); err != nil {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	})
	defer cleanup()

	m := NewMultiplexer(ws)
	var mu sync.Mutex
	results := map[uint64]string{}
	var wg sync.WaitGroup
	wg.Add(2)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = m.Run(ctx, func(s *Stream) {
		defer wg.Done()
		var b strings.Builder
		for chunk := range s.BodyCh {
			if chunk == nil {
				break
			}
			b.Write(chunk)
		}
		mu.Lock()
		results[s.ID] = b.String()
		mu.Unlock()
	})
	// The test server closes the socket after sending all frames, so a read
	// error from Run is expected here.
	m.Close()
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	if results[1] != "ab" || results[2] != "x" {
		t.Fatalf("results = %v", results)
	}
}

func TestWriteControlUsesSingleWriter(t *testing.T) {
	const n = 50
	up := websocket.Upgrader{}
	done := make(chan error, 1)
	ws, cleanup := dialMux(t, func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			done <- err
			return
		}
		defer c.Close()
		controls, chunks := 0, 0
		c.SetReadDeadline(time.Now().Add(3 * time.Second))
		for controls+chunks < 2*n {
			mt, b, err := c.ReadMessage()
			if err != nil {
				done <- err
				return
			}
			switch mt {
			case websocket.TextMessage:
				msg, err := protocol.DecodeControl(b)
				if err != nil || msg.Type != protocol.TypeRequest {
					done <- err
					return
				}
				controls++
			case websocket.BinaryMessage:
				id, _, err := protocol.DecodeChunk(b)
				if err != nil || id != 7 {
					done <- err
					return
				}
				chunks++
			default:
				done <- err
				return
			}
		}
		done <- nil
	})
	defer cleanup()

	m := NewMultiplexer(ws)
	var wg sync.WaitGroup
	errs := make(chan error, 2*n)
	for i := 0; i < n; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			if err := m.WriteControl(protocol.Message{V: protocol.Version, Type: protocol.TypeRequest, ID: uint64(i + 1)}); err != nil {
				errs <- err
			}
		}()
		go func() {
			defer wg.Done()
			if err := m.WriteChunk(7, []byte("payload")); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("server: %v", err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("server timeout")
	}
}

func TestOversizedControlRejected(t *testing.T) {
	big := make([]byte, protocol.MaxControlFrameBytes+1)
	if _, err := protocol.DecodeControl(big); err == nil {
		t.Fatal("harus error untuk frame kontrol besar")
	}
}

func TestUnknownChunkIgnored(t *testing.T) {
	up := websocket.Upgrader{}
	ws, cleanup := dialMux(t, func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		_ = c.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(99, []byte("orphan")))
		_ = c.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(99, nil))
		time.Sleep(20 * time.Millisecond)
	})
	defer cleanup()

	m := NewMultiplexer(ws)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	called := false
	_ = m.Run(ctx, func(*Stream) { called = true })
	m.Close()
	if called {
		t.Fatal("chunk ID tak dikenal tidak boleh membuat stream")
	}
}

func TestStaleMuxCloseCannotDisconnectNewConnection(t *testing.T) {
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		m, err := protocol.ReadControl(c)
		if err != nil {
			return
		}
		_ = protocol.WriteControl(c, protocol.Message{V: protocol.Version, Type: protocol.TypeRegistered,
			SessionID: "s1", Routes: m.Routes, BaseURL: "https://x"})
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer srv.Close()

	cfg := testConfig(srv.URL)
	s := NewSession(cfg, testLogger())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	defer s.Close()

	if err := s.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	ws1 := s.WS()
	mux1 := NewMultiplexer(ws1)
	mux1.SetDisconnectHandler(s.Disconnect) // what RunConnect used to install

	// Reconnect: Session.Connect drops the first connection and opens a new one.
	if err := s.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	ws2 := s.WS()
	if ws2 == nil || ws2 == ws1 {
		t.Fatal("koneksi baru tidak dibuat")
	}

	// RunConnect retires the old mux on the new registration. Its reader may
	// still exit afterwards and signal a disconnect: that must not close the
	// new connection.
	mux1.Close()
	mux1.signalDisconnect()
	if got := s.WS(); got == nil || got != ws2 {
		t.Fatal("mux lama menutup koneksi baru")
	}
}
