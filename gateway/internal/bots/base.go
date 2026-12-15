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

// base is the part shared by every bot: its own engine session with
// CANCEL_ON_DISCONNECT, tag allocation and round-trip measurement.
type base struct {
	name   string
	sess   *client.Session
	events chan event
	tag    uint64

	// sentAt[tag%sentRing] holds the send time (ns) of an outstanding
	// request; the reader claims it with Swap(0) on Ack/Modified/Reject.
	sentAt [sentRing]atomic.Int64

	mu  sync.Mutex
	lat *hist.Histogram

	sent, fills, rejects atomic.Uint64
	rejectsBy            [8]atomic.Uint64 // by wire.RejectReason (0 = other)
}

func newBase(name, addr string, log *slog.Logger) *base {
	b := &base{name: name, events: make(chan event, 4096), lat: hist.New()}
	b.sess = client.NewSession(client.Config{Addr: addr, Flags: wire.FlagCancelOnDisconnect,
		Logger: log.With("bot", name)}, (*botHandler)(b))
	return b
}

func (b *base) run(ctx context.Context) { _ = b.sess.Run(ctx) }

func (b *base) nextTag() uint64 {
	b.tag++
	return b.tag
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

func (h *botHandler) OnConnect(*client.Conn)   { h.events <- event{kind: evConnect} }
func (h *botHandler) OnDisconnect(error)       { h.events <- event{kind: evDisconnect} }
func (h *botHandler) OnHelloAck(wire.HelloAck) {}

func (h *botHandler) OnAck(m wire.Ack) {
	h.b().observe(m.ClientTag)
	h.events <- event{kind: evAck, tag: m.ClientTag, id: m.OrderID}
}

func (h *botHandler) OnReject(m wire.Reject) {
	h.b().observe(m.ClientTag)
	h.rejects.Add(1)
	h.rejectsBy[min(uint32(m.Reason), 7)%8].Add(1)
	h.events <- event{kind: evReject, tag: m.ClientTag, reason: uint32(m.Reason)}
}

func (h *botHandler) OnFill(m wire.Fill) {
	h.fills.Add(1)
	h.events <- event{kind: evFill, tag: m.ClientTag, id: m.OrderID, price: m.Price, qty: m.Qty, leaves: m.Leaves}
}

func (h *botHandler) OnCancelled(m wire.Cancelled) {
	h.events <- event{kind: evCancelled, tag: m.ClientTag, id: m.OrderID}
}

func (h *botHandler) OnModified(m wire.Modified) {
	h.b().observe(m.ClientTag)
	h.events <- event{kind: evModified, tag: m.ClientTag, id: m.OrderID, price: m.Price, qty: m.Qty}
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
