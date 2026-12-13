package client

import (
	"context"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rialsoft/tunnelclient/internal/protocol"
)

// Stream is one in-flight public request. A nil chunk on BodyCh (or a closed
// channel) marks the end of the request body.
type Stream struct {
	ID     uint64
	Req    protocol.Message
	BodyCh chan []byte

	mu     sync.Mutex
	closed bool
}

func (s *Stream) closeBody() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.closed = true
		close(s.BodyCh)
	}
}

// Multiplexer is the single reader of a WebSocket connection. It demultiplexes
// ID-prefixed binary frames into per-request streams and serializes all data
// writes through one mutex.
type Multiplexer struct {
	ws        *websocket.Conn
	writeMu   sync.Mutex
	mu        sync.Mutex
	streams   map[uint64]*Stream
	closed    chan struct{}
	closeOnce sync.Once

	disconnectMu sync.RWMutex
	onDisconnect func()
}

// NewMultiplexer attaches a multiplexer to ws.
func NewMultiplexer(ws *websocket.Conn) *Multiplexer {
	return &Multiplexer{
		ws:      ws,
		streams: make(map[uint64]*Stream),
		closed:  make(chan struct{}),
	}
}

// SetDisconnectHandler registers a callback for a lost connection. The session
// uses it to trigger an immediate reconnect.
func (m *Multiplexer) SetDisconnectHandler(f func()) {
	m.disconnectMu.Lock()
	m.onDisconnect = f
	m.disconnectMu.Unlock()
}

func (m *Multiplexer) signalDisconnect() {
	// A mux that was retired by Close is stale: its read-loop error may arrive
	// only after a newer connection is live. Such an error must never fire the
	// disconnect callback.
	select {
	case <-m.closed:
		return
	default:
	}
	m.disconnectMu.RLock()
	f := m.onDisconnect
	m.disconnectMu.RUnlock()
	if f != nil {
		f()
	}
}

// Run reads frames until the connection dies or ctx is cancelled. onRequest
// is called from a new goroutine for every request frame.
func (m *Multiplexer) Run(ctx context.Context, onRequest func(*Stream)) error {
	stopWatch := make(chan struct{})
	defer close(stopWatch)
	defer m.Close()
	go func() {
		select {
		case <-ctx.Done():
			m.Close()
		case <-m.closed:
		case <-stopWatch:
		}
	}()

	for {
		mt, b, err := m.ws.ReadMessage()
		if err != nil {
			m.signalDisconnect()
			return err
		}
		switch mt {
		case websocket.TextMessage:
			msg, err := protocol.DecodeControl(b)
			if err != nil {
				continue
			}
			if msg.Type != protocol.TypeRequest {
				continue
			}
			s := &Stream{ID: msg.ID, Req: msg, BodyCh: make(chan []byte, 8)}
			m.mu.Lock()
			m.streams[msg.ID] = s
			m.mu.Unlock()
			go onRequest(s)
		case websocket.BinaryMessage:
			id, payload, err := protocol.DecodeChunk(b)
			if err != nil {
				continue
			}
			m.mu.Lock()
			s := m.streams[id]
			if len(payload) == 0 {
				delete(m.streams, id)
			}
			m.mu.Unlock()
			if s == nil {
				continue
			}
			m.deliver(s, payload)
		}
	}
}

// deliver sends a chunk to the stream's body channel. A closed multiplexer
// never causes a send on a closed channel.
func (m *Multiplexer) deliver(s *Stream, chunk []byte) {
	// DecodeChunk yields an empty (non-nil) slice for a zero-length payload;
	// normalize it so consumers can compare against nil for EOF.
	if len(chunk) == 0 {
		chunk = nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	select {
	case s.BodyCh <- chunk:
	case <-m.closed:
	}
}

// forget drops a completed stream from the map. The pointer check stops a
// stale handler from deleting a replacement that reused the same ID.
func (m *Multiplexer) forget(id uint64, s *Stream) {
	m.mu.Lock()
	if m.streams[id] == s {
		delete(m.streams, id)
	}
	m.mu.Unlock()
}

// WriteControl serializes a JSON control frame.
func (m *Multiplexer) WriteControl(msg protocol.Message) error {
	m.writeMu.Lock()
	defer m.writeMu.Unlock()
	_ = m.ws.SetWriteDeadline(time.Now().Add(writeWait))
	return protocol.WriteControl(m.ws, msg)
}

// WriteChunk writes an ID-prefixed binary frame. An empty payload is EOF.
func (m *Multiplexer) WriteChunk(id uint64, payload []byte) error {
	m.writeMu.Lock()
	defer m.writeMu.Unlock()
	_ = m.ws.SetWriteDeadline(time.Now().Add(writeWait))
	return m.ws.WriteMessage(websocket.BinaryMessage, protocol.EncodeChunk(id, payload))
}

// Close ends the read loop, closes every stream body and the WebSocket.
func (m *Multiplexer) Close() {
	m.closeOnce.Do(func() {
		close(m.closed)
		m.SetDisconnectHandler(nil)
		m.mu.Lock()
		streams := m.streams
		m.streams = make(map[uint64]*Stream)
		m.mu.Unlock()
		for _, s := range streams {
			s.closeBody()
		}
		_ = m.ws.Close()
	})
}
