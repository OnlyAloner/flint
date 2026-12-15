package bots

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/client"
	"github.com/OnlyAloner/flint/gateway/internal/hist"
	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

type evKind uint8

const (
	evConnect evKind = iota
	evDisconnect
	evAck
	evReject
	evFill
	evCancelled
	evModified
)

// event is an engine message reduced to what the bot logic needs. Events
// flow from the session's read goroutine to the bot goroutine by value.
type event struct {
	kind   evKind
	tag    uint64
	id     uint64
	price  int64
	qty    uint64 // fill qty, or Modified remaining qty
	leaves uint64
	reason uint32
}

const sentRing = 1 << 16 // in-flight send timestamps, indexed by tag

// base is the part shared by every bot: tag allocation, an inbox and
// round-trip measurement. Its engine session is shared with the other agents
// of the same worker (see mux); tags carry the agent's index in the top bits
// so events find their way back.
type base struct {
	name   string
	sess   *client.Session
	prefix uint64 // agent index << tagShift
	tag    uint64

	// Inbox: the session's read goroutine appends, the agent's worker drains
	// once per tick. No channel, so an event never wakes a goroutine.
	inMu  sync.Mutex
	inbox []event
	spare []event

	// sentAt[tag%sentRing] holds the send time (ns) of an outstanding
	// request; the reader claims it with Swap(0) on Ack/Modified/Reject.
	sentAt [sentRing]atomic.Int64

	mu  sync.Mutex
	lat *hist.Histogram

	sent, fills, rejects atomic.Uint64
	rejectsBy            [8]atomic.Uint64 // by wire.RejectReason (0 = other)
}

func newBase(name string) *base { return &base{name: name, lat: hist.New()} }

const tagShift = 40 // 2^40 tags per agent, 2^24 agents per connection

// mux is one engine session shared by the agents a worker drives. Everything
// they queue during a tick leaves in one write(2), and the engine answers on
// one socket: at ~1 M msg/s a connection per agent spent more CPU in the
// loopback TCP stack than the agents spent trading.
type mux struct {
	sess   *client.Session
	bases  []*base
	agents []agent
}

func newMux(name, addr string, log *slog.Logger) *mux {
	m := &mux{}
	m.sess = client.NewSession(client.Config{Addr: addr, Flags: wire.FlagCancelOnDisconnect,
		ManualFlush: true, ReadCoalesce: AgentTick / 2, Logger: log.With("bot", name)}, (*muxHandler)(m))
	return m
}

func (m *mux) add(b *base, a agent) {
	b.sess = m.sess
	b.prefix = uint64(len(m.bases)+1) << tagShift
	m.bases = append(m.bases, b)
	m.agents = append(m.agents, a)
}

func (m *mux) run(ctx context.Context) { _ = m.sess.Run(ctx) }

// route finds the agent a tag belongs to.
func (m *mux) route(tag uint64) *botHandler {
	i := int(tag>>tagShift) - 1
	if i < 0 || i >= len(m.bases) {
		return nil
	}
	return (*botHandler)(m.bases[i])
}

type muxHandler mux

func (h *muxHandler) OnConnect(c *client.Conn) {
	for _, b := range h.bases {
		(*botHandler)(b).OnConnect(c)
	}
}
func (h *muxHandler) OnDisconnect(err error) {
	for _, b := range h.bases {
		(*botHandler)(b).OnDisconnect(err)
	}
}
func (h *muxHandler) OnHelloAck(wire.HelloAck) {}
func (h *muxHandler) OnAck(m wire.Ack) {
	if b := (*mux)(h).route(m.ClientTag); b != nil {
		b.OnAck(m)
	}
}
func (h *muxHandler) OnReject(m wire.Reject) {
	if b := (*mux)(h).route(m.ClientTag); b != nil {
		b.OnReject(m)
	}
}
func (h *muxHandler) OnFill(m wire.Fill) {
	if b := (*mux)(h).route(m.ClientTag); b != nil {
		b.OnFill(m)
	}
}
func (h *muxHandler) OnCancelled(m wire.Cancelled) {
	if b := (*mux)(h).route(m.ClientTag); b != nil {
		b.OnCancelled(m)
	}
}
func (h *muxHandler) OnModified(m wire.Modified) {
	if b := (*mux)(h).route(m.ClientTag); b != nil {
		b.OnModified(m)
	}
}
func (h *muxHandler) OnTrade(wire.Trade)             {}
func (h *muxHandler) OnBookLevel(wire.BookLevel)     {}
func (h *muxHandler) OnSnapshotEnd(wire.SnapshotEnd) {}
func (h *muxHandler) OnStats(wire.Stats)             {}

func (b *base) push(ev event) {
	b.inMu.Lock()
	b.inbox = append(b.inbox, ev)
	b.inMu.Unlock()
}

// drain returns the events received since the last call. The slice is valid
// until the next drain (two buffers swap, so steady state allocates nothing).
func (b *base) drain() []event {
	b.inMu.Lock()
	evs := b.inbox
	b.inbox = b.spare[:0]
	b.inMu.Unlock()
	b.spare = evs
	return evs
}

func (b *base) nextTag() uint64 {
	b.tag++
	return b.prefix | b.tag
}

func (b *base) stamp(tag uint64) { b.sentAt[tag%sentRing].Store(time.Now().UnixNano()) }

func (b *base) observe(tag uint64) {
	if t := b.sentAt[tag%sentRing].Swap(0); t != 0 {
		d := uint64(max(time.Now().UnixNano()-t, 0))
		b.mu.Lock()
		b.lat.Record(d)
		b.mu.Unlock()
	}
}

func (b *base) newOrder(o wire.NewOrder) bool {
	b.stamp(o.ClientTag)
	if b.sess.NewOrder(o) != nil {
		return false
	}
	b.sent.Add(1)
	return true
}

func (b *base) modify(m wire.Modify) bool {
	b.stamp(m.ClientTag)
	if b.sess.Modify(m) != nil {
		return false
	}
	b.sent.Add(1)
	return true
}

func (b *base) cancel(c wire.Cancel) bool {
	if b.sess.Cancel(c) != nil {
		return false
	}
	b.sent.Add(1)
	return true
}

// drainLatency moves this bot's histogram into dst and resets it.
func (b *base) drainLatency(dst *hist.Histogram) {
	b.mu.Lock()
	dst.Merge(b.lat)
	b.lat.Reset()
	b.mu.Unlock()
}

// botHandler adapts engine callbacks to events; it runs on the read goroutine.
type botHandler base

func (h *botHandler) b() *base { return (*base)(h) }

func (h *botHandler) OnConnect(*client.Conn)   { h.b().push(event{kind: evConnect}) }
func (h *botHandler) OnDisconnect(error)       { h.b().push(event{kind: evDisconnect}) }
func (h *botHandler) OnHelloAck(wire.HelloAck) {}

func (h *botHandler) OnAck(m wire.Ack) {
	h.b().observe(m.ClientTag)
	h.b().push(event{kind: evAck, tag: m.ClientTag, id: m.OrderID})
}

func (h *botHandler) OnReject(m wire.Reject) {
	h.b().observe(m.ClientTag)
	h.rejects.Add(1)
	h.rejectsBy[min(uint32(m.Reason), 7)%8].Add(1)
	h.b().push(event{kind: evReject, tag: m.ClientTag, reason: uint32(m.Reason)})
}

func (h *botHandler) OnFill(m wire.Fill) {
	h.fills.Add(1)
	h.b().push(event{kind: evFill, tag: m.ClientTag, id: m.OrderID, price: m.Price, qty: m.Qty, leaves: m.Leaves})
}

func (h *botHandler) OnCancelled(m wire.Cancelled) {
	h.b().push(event{kind: evCancelled, tag: m.ClientTag, id: m.OrderID})
}

func (h *botHandler) OnModified(m wire.Modified) {
	h.b().observe(m.ClientTag)
	h.b().push(event{kind: evModified, tag: m.ClientTag, id: m.OrderID, price: m.Price, qty: m.Qty})
}

func (h *botHandler) OnTrade(wire.Trade)             {}
func (h *botHandler) OnBookLevel(wire.BookLevel)     {}
func (h *botHandler) OnSnapshotEnd(wire.SnapshotEnd) {}
func (h *botHandler) OnStats(wire.Stats)             {}

// credits is a token bucket that converts a message rate into a per-tick
// budget, so each bot sends at its share of --rate on average.
type credits struct {
	rate, burst, n float64
	last           time.Time
}

func (c *credits) refill(now time.Time) {
	if !c.last.IsZero() {
		c.n = min(c.burst, c.n+now.Sub(c.last).Seconds()*c.rate)
	}
	c.last = now
}

func (c *credits) take() bool {
	if c.n < 1 {
		return false
	}
	c.n--
	return true
}
