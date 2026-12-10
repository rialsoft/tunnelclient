package cli

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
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
	p := filepath.Join(dir, ".aitunnel", "session.json")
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
	b, _ := os.ReadFile(filepath.Join(dir, ".aitunnel", "session.json"))
	if strings.Contains(string(b), "tok") {
		t.Fatalf("token bocor: %s", b)
	}
}
