// Package client implements the tunnelclient side of the RaylTunnel wire
// contract: a WebSocket session, a per-request stream multiplexer and a local
// HTTP forwarder.
package client

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rialsoft/tunnelclient/internal/config"
	"github.com/rialsoft/tunnelclient/internal/protocol"
)

const (
	writeWait = 10 * time.Second
	// A connection that stays up this many ReconnectMin intervals counts as
	// healthy and clears the accumulated reconnect failures.
	healthyConnectionFactor = 2
	// backoffs is only a short diagnostic history. Without a cap a flaky
	// network grows it forever, one entry per reconnect attempt.
	maxBackoffHistory = 16
)

// sessionConn is one WebSocket connection and the goroutines that own it.
type sessionConn struct {
	ws       *websocket.Conn
	lost     chan struct{}
	stop     chan struct{}
	lostOnce sync.Once
	stopOnce sync.Once
}

func (c *sessionConn) signalLost() { c.lostOnce.Do(func() { close(c.lost) }) }
func (c *sessionConn) stopPings()  { c.stopOnce.Do(func() { close(c.stop) }) }

// Session owns the authenticated WebSocket connection, its heartbeat, and
// automatic reconnection with exponential backoff.
type Session struct {
	cfg        config.Config
	log        *slog.Logger
	mu         sync.Mutex
	conn       *sessionConn
	registered chan protocol.Message
	closed     chan struct{}
	closeOnce  sync.Once
	backoffs   []time.Duration
}

// NewSession creates a session. Call Connect or Run to establish the WS.
func NewSession(cfg config.Config, log *slog.Logger) *Session {
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &Session{
		cfg:        cfg,
		log:        log,
		registered: make(chan protocol.Message, 1),
		closed:     make(chan struct{}),
	}
}

// Registered yields the registered frame for each successful handshake.
func (s *Session) Registered() <-chan protocol.Message { return s.registered }

// WS returns the current WebSocket connection, or nil before Connect.
func (s *Session) WS() *websocket.Conn {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn == nil {
		return nil
	}
	return s.conn.ws
}

func (s *Session) isClosed() bool {
	select {
	case <-s.closed:
		return true
	default:
		return false
	}
}

func (s *Session) publish(m protocol.Message) {
	// Keep only the newest registration: a slow consumer must not stall the
	// reconnect loop.
	select {
	case <-s.registered:
	default:
	}
	select {
	case s.registered <- m:
	default:
	}
}

// Connect dials, authenticates, registers the routes and waits for the
// registered frame. Errors never contain the token.
func (s *Session) Connect(ctx context.Context) error {
	if s.isClosed() {
		return errors.New("session closed")
	}
	s.closeCurrent()

	d := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
		Subprotocols:     []string{protocol.Subprotocol},
		TLSClientConfig:  &tls.Config{InsecureSkipVerify: s.cfg.InsecureSkipVerify}, //nolint:gosec // opt-in dev flag
	}
	header := http.Header{}
	header.Set("Authorization", "Bearer "+s.cfg.Token)
	ws, resp, err := d.DialContext(ctx, s.cfg.WSURL(), header)
	if err != nil {
		// The bearer token lives only in the handshake header. Never echo
		// raw handshake errors, which could include request details. Report
		// only a safe category plus the HTTP status when the server replied.
		if resp != nil {
			switch resp.StatusCode {
			case http.StatusUnauthorized, http.StatusForbidden:
				return errors.New("authentication failed: token rejected by server — check the token and the server's token_hashes")
			case http.StatusNotFound:
				return errors.New("wrong server URL: server returned 404 during handshake — check -server or config.server")
			default:
				return fmt.Errorf("server rejected handshake with HTTP %d", resp.StatusCode)
			}
		}
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			return errors.New("cannot reach server: timeout — check host, DNS and firewall")
		}
		return errors.New("cannot reach server — check host, DNS, firewall or TLS settings")
	}

	c := &sessionConn{ws: ws, lost: make(chan struct{}), stop: make(chan struct{})}
	s.mu.Lock()
	s.conn = c
	s.mu.Unlock()

	reg := protocol.Message{V: protocol.Version, Type: protocol.TypeRegister, Routes: s.cfg.Routes}
	if err := protocol.WriteControl(ws, reg); err != nil {
		c.signalLost()
		return errors.New("register failed")
	}
	_ = ws.SetReadDeadline(time.Now().Add(s.cfg.PongWait))
	m, err := protocol.ReadControl(ws)
	if err != nil {
		c.signalLost()
		return errors.New("registration failed")
	}
	_ = ws.SetReadDeadline(time.Now().Add(s.cfg.PongWait))
	if m.Type == protocol.TypeError {
		c.signalLost()
		detail := m.Message
		if m.Code != "" {
			detail = m.Code + ": " + detail
		}
		if detail == "" {
			detail = "server sent no details"
		}
		if len(detail) > 200 {
			detail = detail[:200]
		}
		return fmt.Errorf("registration rejected: %s", detail)
	}
	if m.Type != protocol.TypeRegistered || m.SessionID == "" {
		c.signalLost()
		return errors.New("invalid registration frame")
	}
	// The server confirms the routes it accepted; refuse anything that would
	// let a compromised server redirect traffic off loopback.
	confirmed := s.cfg
	confirmed.Routes = m.Routes
	if err := confirmed.Validate(); err != nil {
		c.signalLost()
		return fmt.Errorf("registration rejected: invalid route confirmed by server: %w", err)
	}

	ws.SetPongHandler(func(string) error {
		return ws.SetReadDeadline(time.Now().Add(s.cfg.PongWait))
	})
	s.publish(m)
	go s.heartbeat(c)
	s.log.Info("session registered", "session_id", m.SessionID, "routes", len(m.Routes))
	return nil
}

// heartbeat keeps NAT maps alive and notices a dead connection when a control
// frame write fails. websocket.Conn.WriteControl is safe alongside the
// multiplexer's normal data writes.
func (s *Session) heartbeat(c *sessionConn) {
	t := time.NewTicker(s.cfg.PingInterval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			if err := c.ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeWait)); err != nil {
				c.signalLost()
				return
			}
		case <-c.stop:
			return
		case <-s.closed:
			return
		}
	}
}

func (s *Session) waitLost(ctx context.Context) {
	s.mu.Lock()
	c := s.conn
	s.mu.Unlock()
	if c == nil {
		return
	}
	select {
	case <-c.lost:
	case <-ctx.Done():
	case <-s.closed:
	}
}

// closeCurrent stops the heartbeat and closes the current connection.
func (s *Session) closeCurrent() { s.disconnect(nil) }

// disconnect drops the current connection, but only when it still matches the
// expected WebSocket. A callback from a retired multiplexer cannot close a
// newer connection this way.
func (s *Session) disconnect(expected *websocket.Conn) {
	s.mu.Lock()
	c := s.conn
	if expected != nil && (c == nil || c.ws != expected) {
		s.mu.Unlock()
		return
	}
	s.conn = nil
	s.mu.Unlock()
	if c != nil {
		c.stopPings()
		// Unblock Run's waitLost even when the reader (multiplexer) noticed
		// the disconnect rather than the heartbeat.
		c.signalLost()
		_ = c.ws.Close()
	}
}

// Disconnect drops the current connection so Run immediately reconnects.
// The multiplexer calls this when its read loop ends.
func (s *Session) Disconnect() { s.disconnect(nil) }

// DisconnectIfCurrent drops the current connection only if it is still the
// connection the caller owned. It lets a stale mux disconnect safely.
func (s *Session) DisconnectIfCurrent(ws *websocket.Conn) { s.disconnect(ws) }

// backoffDelay doubles up to ReconnectMax with +-20% crypto-random jitter.
func (s *Session) backoffDelay(n int) time.Duration {
	d := s.cfg.ReconnectMin
	for i := 0; i < n && d < s.cfg.ReconnectMax; i++ {
		d *= 2
	}
	if d > s.cfg.ReconnectMax {
		d = s.cfg.ReconnectMax
	}
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		frac := float64(binary.BigEndian.Uint64(b[:])) / float64(^uint64(0))
		d = time.Duration(float64(d) * (0.8 + 0.4*frac))
	}
	if d < time.Millisecond {
		d = time.Millisecond
	}
	return d
}

// Run reconnects forever until ctx is cancelled or Close is called.
func (s *Session) Run(ctx context.Context) error {
	var failures int
	var lastErr error
	for {
		if s.isClosed() {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.Connect(ctx); err != nil {
			lastErr = err
			s.closeCurrent()
		} else {
			lastErr = nil
			connectedAt := time.Now()
			s.waitLost(ctx)
			s.closeCurrent()
			// A long-lived tunnel that eventually drops is not a failure
			// streak: reset the backoff so the next reconnect is prompt.
			// Connections that die instantly keep escalating to avoid a hot
			// reconnect loop against a broken server.
			if time.Since(connectedAt) >= healthyConnectionFactor*s.cfg.ReconnectMin {
				failures = 0
			}
		}
		if s.isClosed() {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		d := s.backoffDelay(failures)
		if lastErr != nil {
			s.log.Warn("connection attempt failed", "error", lastErr, "retry_in", d)
		}
		failures++
		s.mu.Lock()
		s.backoffs = append(s.backoffs, d)
		if len(s.backoffs) > maxBackoffHistory {
			s.backoffs = append(s.backoffs[:0], s.backoffs[len(s.backoffs)-maxBackoffHistory:]...)
		}
		s.mu.Unlock()
		timer := time.NewTimer(d)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-s.closed:
			timer.Stop()
			return nil
		}
	}
}

// Close terminates the session. It is safe to call more than once.
func (s *Session) Close() error {
	s.closeOnce.Do(func() {
		close(s.closed)
		s.closeCurrent()
	})
	return nil
}
