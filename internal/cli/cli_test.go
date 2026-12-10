package cli

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rialsoft/tunnelclient/internal/client"
	"github.com/rialsoft/tunnelclient/internal/config"
	"github.com/rialsoft/tunnelclient/internal/protocol"
)

func TestStateFileHasNoToken(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	if err := WriteState(State{SessionID: "s1", Server: "wss://x",
		Routes: []protocol.RouteSpec{{Prefix: "/o", Target: "http://127.0.0.1:11434"}}}); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, ".rayltunnel", "session.json")
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "token") || strings.Contains(string(b), "tok") {
		t.Fatalf("token bocor ke state file: %s", b)
	}
	info, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("perm = %v", info.Mode().Perm())
	}
	got, err := ReadState()
	if err != nil {
		t.Fatal(err)
	}
	if got.SessionID != "s1" || got.Server != "wss://x" || len(got.Routes) != 1 {
		t.Fatalf("state = %+v", got)
	}
}

func TestStatusPrintsUptime(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/tunnels/s1/status" {
			t.Errorf("path = %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		// Deliberately no uptime field: it must be derived from RegisteredAt.
		fmt.Fprint(w, `{"id":"s1","online":true}`)
	}))
	defer srv.Close()

	registered := time.Now().Add(-2*time.Hour - 14*time.Minute)
	if err := WriteState(State{SessionID: "s1", Server: srv.URL, RegisteredAt: registered,
		Routes: []protocol.RouteSpec{{Prefix: "/o", Target: "http://127.0.0.1:11434"}}}); err != nil {
		t.Fatal(err)
	}
	old := Output
	var buf bytes.Buffer
	Output = &buf
	defer func() { Output = old }()

	if err := RunStatus(context.Background(), config.Config{Token: "tok"}); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, "uptime:") {
		t.Fatalf("uptime tidak tercetak: %q", out)
	}
	if !strings.Contains(out, "2h14m") {
		t.Fatalf("uptime tidak dihitung dari RegisteredAt: %q", out)
	}
}

func TestStateServerHasNoPath(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	if err := WriteState(State{SessionID: "s1", Server: "https://host/base?x=1#frag",
		RegisteredAt: time.Now(), Routes: []protocol.RouteSpec{{Prefix: "/o", Target: "http://127.0.0.1:11434"}}}); err != nil {
		t.Fatal(err)
	}
	got, err := ReadState()
	if err != nil {
		t.Fatal(err)
	}
	if got.Server != "https://host" {
		t.Fatalf("Server = %q, want %q", got.Server, "https://host")
	}

	// Older state files may still carry a base path; reads must normalise too.
	p := filepath.Join(dir, ".rayltunnel", "session.json")
	if err := os.WriteFile(p, []byte(`{"session_id":"s1","server":"wss://host/old/base","registered_at":"2026-01-01T00:00:00Z"}`), 0600); err != nil {
		t.Fatal(err)
	}
	got, err = ReadState()
	if err != nil {
		t.Fatal(err)
	}
	if got.Server != "wss://host" {
		t.Fatalf("Server after ReadState = %q, want %q", got.Server, "wss://host")
	}
}

func TestRunStatusPrintsSession(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok" {
			t.Error("token tidak terkirim")
		}
		if r.URL.Path != "/api/tunnels/s1/status" {
			t.Errorf("path = %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"s1","online":true,"uptime":"1h"}`)
	}))
	defer srv.Close()

	if err := WriteState(State{SessionID: "s1", Server: srv.URL, RegisteredAt: time.Now(),
		Routes: []protocol.RouteSpec{{Prefix: "/o", Target: "http://127.0.0.1:11434"}}}); err != nil {
		t.Fatal(err)
	}
	old := Output
	var buf bytes.Buffer
	Output = &buf
	defer func() { Output = old }()

	if err := RunStatus(context.Background(), config.Config{Token: "tok"}); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, "online") || !strings.Contains(out, "s1") {
		t.Fatalf("output = %q", out)
	}
}

func TestConnectWritesStateAfterRegistered(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HOME", dir)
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

	cfg := config.Config{
		Server: srv.URL, Token: "tok",
		Routes:       []protocol.RouteSpec{{Prefix: "/ollama", Target: "http://127.0.0.1:11434"}},
		PingInterval: 20 * time.Millisecond, PongWait: 200 * time.Millisecond,
		ReconnectMin: 10 * time.Millisecond, ReconnectMax: 40 * time.Millisecond,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := RunConnect(ctx, cfg); err != nil && err != context.DeadlineExceeded {
		t.Fatalf("RunConnect: %v", err)
	}
	got, err := ReadState()
	if err != nil {
		t.Fatal(err)
	}
	if got.SessionID != "s1" || len(got.Routes) != 1 {
		t.Fatalf("state = %+v", got)
	}
	b, _ := os.ReadFile(filepath.Join(dir, ".rayltunnel", "session.json"))
	if strings.Contains(string(b), "tok") {
		t.Fatalf("token bocor: %s", b)
	}
}

func TestDisconnectHandlerIsScopedToItsConnection(t *testing.T) {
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

	cfg := config.Config{
		Server: srv.URL, Token: "tok",
		Routes:       []protocol.RouteSpec{{Prefix: "/ollama", Target: "http://127.0.0.1:11434"}},
		PingInterval: 20 * time.Millisecond, PongWait: 200 * time.Millisecond,
		ReconnectMin: 10 * time.Millisecond, ReconnectMax: 40 * time.Millisecond,
	}
	s := client.NewSession(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	defer s.Close()

	if err := s.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	stale := disconnectHandler(s, s.WS())

	// A reconnect replaces the connection attached to the session.
	if err := s.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	ws2 := s.WS()
	if ws2 == nil {
		t.Fatal("koneksi baru tidak dibuat")
	}

	stale() // a stale mux read loop exits after the reconnect
	if got := s.WS(); got == nil || got != ws2 {
		t.Fatal("handler mux lama menutup koneksi baru")
	}

	current := disconnectHandler(s, ws2)
	current()
	if got := s.WS(); got != nil {
		t.Fatal("handler mux aktif gagal menutup koneksinya")
	}
}
