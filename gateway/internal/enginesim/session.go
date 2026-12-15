package enginesim

import (
	"net"
	"sync"
	"time"
)

// maxBacklog is how far a session may fall behind before it is dropped.
const maxBacklog = 16 << 20

type session struct {
	id        uint32
	nc        net.Conn
	flags     uint32
	helloDone bool // guarded by Engine.mu

	mu      sync.Mutex
	pending []byte
	dead    bool
	wake    chan struct{}
	done    chan struct{}
	once    sync.Once
}

func newSession(id uint32, nc net.Conn) *session {
	return &session{id: id, nc: nc, wake: make(chan struct{}, 1), done: make(chan struct{})}
}

// send appends one encoded frame to the outbound buffer. It never blocks the
// matching path; a session that cannot keep up is disconnected.
func (s *session) send(enc func([]byte) []byte) {
	s.mu.Lock()
	if s.dead {
		s.mu.Unlock()
		return
	}
	s.pending = enc(s.pending)
	over := len(s.pending) > maxBacklog
	if over {
		s.dead = true
	}
	s.mu.Unlock()
	if over {
		s.nc.Close()
		return
	}
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *session) flushLoop() {
	var out []byte
	for {
		select {
		case <-s.done:
			return
		case <-s.wake:
		}
		s.mu.Lock()
		out, s.pending = s.pending, out[:0]
		s.mu.Unlock()
		if len(out) == 0 {
			continue
		}
		_ = s.nc.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if _, err := s.nc.Write(out); err != nil {
			s.nc.Close()
			return
		}
	}
}

func (s *session) close() {
	s.once.Do(func() {
		s.mu.Lock()
		s.dead = true
		s.mu.Unlock()
		close(s.done)
		s.nc.Close()
	})
}
