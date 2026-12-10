package client

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rialsoft/tunnelclient/internal/config"
	"github.com/rialsoft/tunnelclient/internal/protocol"
)

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func testConfig(server string) config.Config {
	return config.Config{
		Server:       server,
		Token:        "tok",
		Routes:       []protocol.RouteSpec{{Prefix: "/ollama", Target: "http://127.0.0.1:11434"}},
		PingInterval: 20 * time.Millisecond,
		PongWait:     100 * time.Millisecond,
		ReconnectMin: 10 * time.Millisecond,
		ReconnectMax: 40 * time.Millisecond,
	}
}

func TestConnectRegisterAndHeartbeat(t *testing.T) {
	up := websocket.Upgrader{}
	authCh := make(chan string, 1)
	protoCh := make(chan string, 1)
	pings := make(chan struct{}, 8)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authCh <- r.Header.Get("Authorization")
		protoCh <- r.Header.Get("Sec-WebSocket-Protocol")
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		c.SetPingHandler(func(appData string) error {
			select {
			case pings <- struct{}{}:
			default:
			}
			return c.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(time.Second))
		})
		m, err := protocol.ReadControl(c)
		if err != nil {
			return
		}
		if m.Type != protocol.TypeRegister || len(m.Routes) != 1 {
			t.Errorf("register = %+v", m)
		}
		_ = protocol.WriteControl(c, protocol.Message{
			V: protocol.Version, Type: protocol.TypeRegistered, SessionID: "s1",
			Routes: m.Routes, BaseURL: "https://x",
		})
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer srv.Close()

	s := NewSession(testConfig(srv.URL), testLogger())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if got := <-authCh; got != "Bearer tok" {
		t.Fatalf("auth = %q", got)
	}
	if got := <-protoCh; got != protocol.Subprotocol {
		t.Fatalf("subprotocol = %q", got)
	}
	reg := <-s.Registered()
	if reg.SessionID != "s1" {
		t.Fatalf("registered = %+v", reg)
	}
	if s.WS() == nil {
		t.Fatal("WS() harus tidak nil")
	}
	select {
	case <-pings:
	case <-time.After(300 * time.Millisecond):
		t.Fatal("heartbeat ping tidak terkirim")
	}
}

func TestRegisterRejectsBadRouteFromServer(t *testing.T) {
	cases := map[string]func(*websocket.Conn, protocol.Message){
		"error frame": func(c *websocket.Conn, req protocol.Message) {
			_ = protocol.WriteControl(c, protocol.Message{V: protocol.Version, Type: protocol.TypeError, Code: "invalid_route", Message: "invalid route"})
		},
		"bad route in registered": func(c *websocket.Conn, req protocol.Message) {
			_ = protocol.WriteControl(c, protocol.Message{V: protocol.Version, Type: protocol.TypeRegistered, SessionID: "s1",
				Routes: []protocol.RouteSpec{{Prefix: "/x", Target: "http://192.168.1.1:80"}}})
		},
	}
	for name, reply := range cases {
		t.Run(name, func(t *testing.T) {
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
				reply(c, m)
				time.Sleep(20 * time.Millisecond)
			}))
			defer srv.Close()

			s := NewSession(testConfig(srv.URL), testLogger())
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			err := s.Connect(ctx)
			if err == nil {
				s.Close()
				t.Fatal("Connect harus error")
			}
			if strings.Contains(err.Error(), "tok") {
				t.Fatalf("token bocor di error: %v", err)
			}
			s.Close()
		})
	}
}

func TestReconnectBackoff(t *testing.T) {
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
		time.Sleep(2 * time.Millisecond)
	}))
	defer srv.Close()

	cfg := testConfig(srv.URL)
	cfg.PingInterval = 2 * time.Millisecond
	s := NewSession(cfg, testLogger())
	ctx, cancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-s.Registered():
			default:
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()

	err := s.Run(ctx)
	wg.Wait()
	if err != context.DeadlineExceeded && err != nil {
		t.Fatalf("Run error = %v", err)
	}
	s.Close()

	s.mu.Lock()
	got := append([]time.Duration(nil), s.backoffs...)
	s.mu.Unlock()
	if len(got) < 4 {
		t.Fatalf("backoff hanya %d kali: %v", len(got), got)
	}
	want := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 40 * time.Millisecond, 40 * time.Millisecond}
	for i := range want {
		lo := time.Duration(float64(want[i]) * 0.8)
		hi := time.Duration(float64(want[i]) * 1.2)
		if got[i] < lo || got[i] > hi {
			t.Fatalf("backoff[%d] = %v, want [ %v .. %v ] (all: %v)", i, got[i], lo, hi, got)
		}
	}
}

func TestReconnectBackoffResetsAfterHealthyConnection(t *testing.T) {
	up := websocket.Upgrader{}
	var connects atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := connects.Add(1)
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
		if n == 3 {
			// Third connection stays healthy well beyond 2*ReconnectMin (20ms).
			time.Sleep(50 * time.Millisecond)
		} else {
			time.Sleep(time.Millisecond)
		}
	}))
	defer srv.Close()

	cfg := testConfig(srv.URL)
	cfg.PingInterval = 2 * time.Millisecond
	s := NewSession(cfg, testLogger())
	ctx, cancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-s.Registered():
			default:
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()

	_ = s.Run(ctx)
	wg.Wait()
	s.Close()

	s.mu.Lock()
	got := append([]time.Duration(nil), s.backoffs...)
	s.mu.Unlock()
	if len(got) < 4 {
		t.Fatalf("backoff hanya %d kali: %v", len(got), got)
	}
	// Connections 1 and 2 die instantly: 10ms then 20ms. Connection 3 stays
	// up for 50ms, so the backoff after that drop must reset to ReconnectMin
	// instead of staying at ReconnectMax. Connection 4 dies fast again.
	want := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond,
		10 * time.Millisecond, 20 * time.Millisecond}
	for i := range want {
		lo := time.Duration(float64(want[i]) * 0.8)
		hi := time.Duration(float64(want[i]) * 1.2)
		if got[i] < lo || got[i] > hi {
			t.Fatalf("backoff[%d] = %v, want [ %v .. %v ] (all: %v)", i, got[i], lo, hi, got)
		}
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	s := NewSession(testConfig("ws://127.0.0.1:1"), testLogger())
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}
