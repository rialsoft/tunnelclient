// Package cli wires the client session, multiplexer and forwarder into the
// connect and status commands, and persists a token-free session state file.
package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rialsoft/tunnelclient/internal/client"
	"github.com/rialsoft/tunnelclient/internal/config"
	"github.com/rialsoft/tunnelclient/internal/protocol"
)

const maxConcurrentStreams = 32

// Output is where RunStatus writes its human-readable summary. Tests replace
// it with a buffer; the CLI leaves it at stderr/stdout.
var Output io.Writer = os.Stdout

// State is the token-free session snapshot written to disk for status.
type State struct {
	SessionID    string               `json:"session_id"`
	Server       string               `json:"server"`
	RegisteredAt time.Time            `json:"registered_at"`
	Routes       []protocol.RouteSpec `json:"routes"`
}

// normalizeServerURL reduces a server URL to scheme + host. Like
// config.WSURL, it drops any path, query and fragment so a state file written
// with a base path cannot make status request <server>/base/api/....
func normalizeServerURL(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	// Treat a schemeless "host:port" as a plain ws:// URL, as config.WSURL does.
	if !strings.Contains(raw, "://") {
		raw = "ws://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return raw
	}
	u.User = nil
	u.Opaque, u.ForceQuery = "", false
	u.Path, u.RawPath, u.RawQuery, u.Fragment = "", "", "", ""
	return u.String()
}

func statePath() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".rayltunnel", "session.json"), nil
}

// ReadState loads ~/.rayltunnel/session.json.
func ReadState() (State, error) {
	var s State
	p, err := statePath()
	if err != nil {
		return s, err
	}
	b, err := os.ReadFile(p)
	if err != nil {
		return s, err
	}
	if err := json.Unmarshal(b, &s); err != nil {
		return s, err
	}
	s.Server = normalizeServerURL(s.Server)
	return s, nil
}

// WriteState stores the session snapshot with 0600 permissions. It never
// receives or stores the bearer token.
func WriteState(s State) error {
	s.Server = normalizeServerURL(s.Server)
	p, err := statePath()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(p), 0700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(p, b, 0600); err != nil {
		return err
	}
	return os.Chmod(p, 0600)
}

func parseLevel(s string) slog.Level {
	switch strings.ToLower(s) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// acquireStreamSlot waits for a free stream slot, or gives up as soon as ctx
// is done. Without the context case a cancelled connect could strand a
// callback goroutine whenever every slot was busy.
func acquireStreamSlot(ctx context.Context, sem chan struct{}) error {
	select {
	case sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func routeFor(routes []protocol.RouteSpec, path string) protocol.RouteSpec {
	var best protocol.RouteSpec
	for _, r := range routes {
		if r.Prefix == "" {
			continue
		}
		if path != r.Prefix && !strings.HasPrefix(path, r.Prefix+"/") {
			continue
		}
		if len(r.Prefix) > len(best.Prefix) {
			best = r
		}
	}
	return best
}

// disconnectHandler ties a mux's disconnect callback to the exact connection
// that mux reads. A retired mux cannot close the connection that replaced it.
func disconnectHandler(session *client.Session, ws *websocket.Conn) func() {
	return func() { session.DisconnectIfCurrent(ws) }
}

// retireMux stops a mux from signalling a disconnect before closing it: its
// read loop may still exit afterwards, when a newer connection is already live.
func retireMux(mux *client.Multiplexer) {
	if mux == nil {
		return
	}
	mux.SetDisconnectHandler(nil)
	mux.Close()
}

// RunConnect connects, registers, starts one multiplexer per connection and
// forwards matching streams to their local targets until ctx is cancelled.
func RunConnect(ctx context.Context, cfg config.Config) error {
	if err := cfg.ValidateConnection(); err != nil {
		return err
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: parseLevel(cfg.LogLevel)}))
	session := client.NewSession(cfg, log)
	defer session.Close()

	runErr := make(chan error, 1)
	go func() { runErr <- session.Run(ctx) }()

	var mux *client.Multiplexer
	sem := make(chan struct{}, maxConcurrentStreams)
	for {
		select {
		case reg := <-session.Registered():
			retireMux(mux)
			ws := session.WS()
			if ws == nil {
				continue
			}
			mux = client.NewMultiplexer(ws)
			mux.SetDisconnectHandler(disconnectHandler(session, ws))
			fwd := client.NewForwarder(cfg, mux, log)
			routes := reg.Routes
			go func(m *client.Multiplexer, f *client.Forwarder) {
				_ = m.Run(ctx, func(s *client.Stream) {
					route := routeFor(routes, s.Req.Path)
					if err := acquireStreamSlot(ctx, sem); err != nil {
						return
					}
					go func() {
						defer func() { <-sem }()
						_ = f.Handle(ctx, s, route)
					}()
				})
			}(mux, fwd)

			if err := WriteState(State{
				SessionID: reg.SessionID, Server: cfg.Server,
				RegisteredAt: time.Now(), Routes: reg.Routes,
			}); err != nil {
				log.Warn("could not write session state", "error", err)
			}
			log.Info("tunnel registered", "session_id", reg.SessionID, "routes", len(reg.Routes))
		case err := <-runErr:
			retireMux(mux)
			if err == context.Canceled || err == context.DeadlineExceeded {
				return ctx.Err()
			}
			return err
		case <-ctx.Done():
			retireMux(mux)
			return ctx.Err()
		}
	}
}

type statusResponse struct {
	ID     string               `json:"id"`
	Online bool                 `json:"online"`
	Routes []protocol.RouteSpec `json:"routes"`
	Uptime string               `json:"uptime"`
}

// RunStatus asks the server about the saved session and prints a summary.
func RunStatus(ctx context.Context, cfg config.Config) error {
	state, err := ReadState()
	if err != nil {
		return err
	}
	base := state.Server
	if strings.HasPrefix(base, "wss://") {
		base = "https://" + strings.TrimPrefix(base, "wss://")
	} else if strings.HasPrefix(base, "ws://") {
		base = "http://" + strings.TrimPrefix(base, "ws://")
	}
	base = strings.TrimRight(base, "/")
	endpoint := base + "/api/tunnels/" + url.PathEscape(state.SessionID) + "/status"

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+cfg.Token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("status request failed: %s", resp.Status)
	}
	var sr statusResponse
	if err := json.NewDecoder(resp.Body).Decode(&sr); err != nil {
		return err
	}

	uptime := ""
	if !state.RegisteredAt.IsZero() {
		d := time.Since(state.RegisteredAt).Round(time.Second)
		if d < 0 {
			d = 0
		}
		uptime = d.String()
	} else {
		uptime = sr.Uptime
	}

	fmt.Fprintf(Output, "session: %s\n", state.SessionID)
	fmt.Fprintf(Output, "online: %t\n", sr.Online)
	if uptime != "" {
		fmt.Fprintf(Output, "uptime: %s\n", uptime)
	}
	for _, r := range state.Routes {
		fmt.Fprintf(Output, "route: %s -> %s (strip_prefix=%t)\n", r.Prefix, r.Target, r.StripPrefix)
	}
	return nil
}
