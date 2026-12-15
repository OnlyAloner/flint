package client_test

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/client"
	"github.com/OnlyAloner/flint/gateway/internal/enginesim"
	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

func startEngine(t *testing.T) (*enginesim.Engine, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	e := enginesim.New(enginesim.Config{Symbols: 3, MaxPrice: 262144})
	go e.Serve(ln)
	t.Cleanup(e.Close)
	return e, ln.Addr().String()
}

func TestDialHandshake(t *testing.T) {
	_, addr := startEngine(t)
	flags := wire.FlagMarketData | wire.FlagCancelOnDisconnect
	c, err := client.Dial(context.Background(), addr, flags)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ack := c.HelloAck()
	if ack.Flags != flags || ack.SymbolCount != 3 || ack.MaxPriceTicks != 262144 || ack.SessionID == 0 {
		t.Fatalf("HelloAck %+v", ack)
	}
}

func TestDialRefused(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	ln.Close()
	if _, err := client.Dial(context.Background(), addr, 0); err == nil {
		t.Fatal("expected error")
	}
}

// counter counts acks and fills; safe because callbacks are serialised.
type counter struct {
	client.NopHandler
	acks, fills atomic.Int64
	done        chan struct{}
	want        int64
}

func (c *counter) OnAck(wire.Ack) {
	if c.acks.Add(1) == c.want {
		close(c.done)
	}
}
func (c *counter) OnFill(wire.Fill) { c.fills.Add(1) }

func TestConcurrentSendersAreCoalesced(t *testing.T) {
	_, addr := startEngine(t)
	c, err := client.Dial(context.Background(), addr, wire.FlagCancelOnDisconnect)
	if err != nil {
		t.Fatal(err)
	}
	const writers, per = 8, 2000
	h := &counter{done: make(chan struct{}), want: writers * per}
	go c.Serve(h)
	defer c.Close()

	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			for i := range per {
				side := wire.Side(w % 2)
				price := int64(10_000 + i%50)
				if side == wire.Sell {
					price += 25
				}
				for c.NewOrder(wire.NewOrder{ClientTag: uint64(w*per + i), Price: price, Qty: 1,
					Symbol: 1 + uint32(w%3), Side: side}) == client.ErrBackpressure {
					time.Sleep(time.Millisecond)
				}
			}
		})
	}
	wg.Wait()
	select {
	case <-h.done:
	case <-time.After(10 * time.Second):
		t.Fatalf("got %d/%d acks", h.acks.Load(), h.want)
	}
	if h.fills.Load() == 0 {
		t.Fatal("expected crossing orders to trade")
	}
}

type lifecycle struct {
	client.NopHandler
	connects    chan uint32
	disconnects atomic.Int64
}

func (l *lifecycle) OnConnect(c *client.Conn) { l.connects <- c.HelloAck().SessionID }
func (l *lifecycle) OnDisconnect(error)       { l.disconnects.Add(1) }

func TestSessionReconnects(t *testing.T) {
	e, addr := startEngine(t)
	h := &lifecycle{connects: make(chan uint32, 8)}
	s := client.NewSession(client.Config{Addr: addr, Flags: wire.FlagStats,
		MinBackoff: 10 * time.Millisecond, MaxBackoff: 50 * time.Millisecond}, h)
	if err := s.NewOrder(wire.NewOrder{}); err != client.ErrNotConnected {
		t.Fatalf("send before connect: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error)
	go func() { done <- s.Run(ctx) }()

	first := waitConnect(t, h)
	e.DropSessions()
	second := waitConnect(t, h)
	if first == second {
		t.Fatalf("same session id %d after reconnect", first)
	}
	if s.Reconnects() != 1 {
		t.Fatalf("Reconnects() = %d", s.Reconnects())
	}
	waitFor(t, s.Connected)
	if err := s.NewOrder(wire.NewOrder{ClientTag: 1, Price: 1, Qty: 1, Symbol: 1}); err != nil {
		t.Fatalf("send after reconnect: %v", err)
	}

	cancel()
	if err := <-done; err != context.Canceled {
		t.Fatalf("Run returned %v", err)
	}
	if h.disconnects.Load() != 2 {
		t.Fatalf("disconnects = %d", h.disconnects.Load())
	}
}

func waitConnect(t *testing.T, h *lifecycle) uint32 {
	t.Helper()
	select {
	case id := <-h.connects:
		return id
	case <-time.After(3 * time.Second):
		t.Fatal("no connect")
		return 0
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for range 200 {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met")
}

func TestDispatchSkipsUnknownAndDoesNotAllocate(t *testing.T) {
	var h counter
	h.done = make(chan struct{})
	h.want = -1
	ack := (&wire.Ack{ClientTag: 1}).AppendTo(nil)
	unknown := []byte{16, 0, 0x7e, 1, 0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8}
	allocs := testing.AllocsPerRun(1000, func() {
		if err := client.Dispatch(ack, &h); err != nil {
			t.Fatal(err)
		}
		if err := client.Dispatch(unknown, &h); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("Dispatch allocates %v/op", allocs)
	}
}
