// Package conformance checks protocol semantics from the client's side of the
// wire. By default it runs against the Go reference model (enginesim); set
// FLINT_ENGINE_BIN to a flint-engine binary to run the same suite against the
// C++ engine:
//
//	FLINT_ENGINE_BIN=../engine/build/flint-engine go test ./internal/conformance
package conformance

import (
	"context"
	"net"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/client"
	"github.com/OnlyAloner/flint/gateway/internal/enginesim"
	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

// recorder turns callbacks into a channel of messages.
type recorder struct{ ch chan wire.Message }

func newRecorder() *recorder { return &recorder{ch: make(chan wire.Message, 4096)} }

func (r *recorder) OnHelloAck(m wire.HelloAck)       { r.ch <- &m }
func (r *recorder) OnAck(m wire.Ack)                 { r.ch <- &m }
func (r *recorder) OnReject(m wire.Reject)           { r.ch <- &m }
func (r *recorder) OnFill(m wire.Fill)               { r.ch <- &m }
func (r *recorder) OnCancelled(m wire.Cancelled)     { r.ch <- &m }
func (r *recorder) OnModified(m wire.Modified)       { r.ch <- &m }
func (r *recorder) OnTrade(m wire.Trade)             { r.ch <- &m }
func (r *recorder) OnBookLevel(m wire.BookLevel)     { r.ch <- &m }
func (r *recorder) OnSnapshotEnd(m wire.SnapshotEnd) { r.ch <- &m }
func (r *recorder) OnStats(m wire.Stats)             { r.ch <- &m }

// next returns the next message of type T, skipping others.
func next[T wire.Message](t *testing.T, r *recorder) T {
	t.Helper()
	timeout := time.After(3 * time.Second)
	for {
		select {
		case m := <-r.ch:
			if v, ok := m.(T); ok {
				return v
			}
		case <-timeout:
			var zero T
			t.Fatalf("timed out waiting for %T", zero)
			return zero
		}
	}
}

// engine is the system under test.
type engine struct {
	sim *enginesim.Engine // nil when testing an external binary
}

// restingOrders returns the simulator's resting order count, or -1 when the
// engine under test is external (the check is then skipped).
func (e engine) restingOrders() int {
	if e.sim == nil {
		return -1
	}
	return e.sim.RestingOrders()
}

func start(t *testing.T) (engine, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if bin := os.Getenv("FLINT_ENGINE_BIN"); bin != "" {
		port := ln.Addr().(*net.TCPAddr).Port
		ln.Close()
		cmd := exec.Command(bin, "--bind", "127.0.0.1", "--port", strconv.Itoa(port),
			"--symbols", "3", "--max-price", "262144")
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
		addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
		for range 200 {
			if c, err := net.Dial("tcp", addr); err == nil {
				c.Close()
				return engine{}, addr
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("engine did not start on %s", addr)
	}
	e := enginesim.New(enginesim.Config{Symbols: 3, MaxPrice: 262144, StatsInterval: 50 * time.Millisecond})
	go e.Serve(ln)
	t.Cleanup(e.Close)
	return engine{sim: e}, ln.Addr().String()
}

func connect(t *testing.T, addr string, flags uint32) (*client.Conn, *recorder) {
	t.Helper()
	c, err := client.Dial(context.Background(), addr, flags)
	if err != nil {
		t.Fatal(err)
	}
	r := newRecorder()
	go c.Serve(r)
	t.Cleanup(func() { c.Close() })
	return c, r
}

func TestCrossingOrdersTrade(t *testing.T) {
	_, addr := start(t)
	md, mdr := connect(t, addr, wire.FlagMarketData)
	_ = md
	next[*wire.SnapshotEnd](t, mdr)

	a, ar := connect(t, addr, 0)
	b, br := connect(t, addr, 0)
	must(t, a.NewOrder(wire.NewOrder{ClientTag: 1, Price: 12000, Qty: 10, Symbol: 1, Side: wire.Sell}))
	ack := next[*wire.Ack](t, ar)
	if ack.ClientTag != 1 || ack.Qty != 10 || ack.OrderID == 0 {
		t.Fatalf("ack %+v", ack)
	}
	if bl := next[*wire.BookLevel](t, mdr); bl.Side != wire.Sell || bl.TotalQty != 10 || bl.OrderCount != 1 {
		t.Fatalf("level %+v", bl)
	}

	must(t, b.NewOrder(wire.NewOrder{ClientTag: 7, Price: 12005, Qty: 4, Symbol: 1, Side: wire.Buy, TIF: wire.IOC}))
	next[*wire.Ack](t, br)
	tf := next[*wire.Fill](t, br)
	if tf.Price != 12000 || tf.Qty != 4 || tf.Leaves != 0 || tf.Liquidity != wire.Taker || tf.ClientTag != 7 {
		t.Fatalf("taker fill %+v", tf)
	}
	mf := next[*wire.Fill](t, ar)
	if mf.Leaves != 6 || mf.Liquidity != wire.Maker || mf.ClientTag != 1 {
		t.Fatalf("maker fill %+v", mf)
	}
	tr := next[*wire.Trade](t, mdr)
	if tr.AggressorSide != wire.Buy || tr.Qty != 4 || tr.MakerOrderID != ack.OrderID {
		t.Fatalf("trade %+v", tr)
	}
	if bl := next[*wire.BookLevel](t, mdr); bl.TotalQty != 6 {
		t.Fatalf("level after trade %+v", bl)
	}
}

func TestFOKAndMarket(t *testing.T) {
	_, addr := start(t)
	a, ar := connect(t, addr, 0)
	must(t, a.NewOrder(wire.NewOrder{ClientTag: 1, Price: 100, Qty: 5, Symbol: 2, Side: wire.Sell}))
	next[*wire.Ack](t, ar)

	b, br := connect(t, addr, 0)
	must(t, b.NewOrder(wire.NewOrder{ClientTag: 2, Price: 100, Qty: 6, Symbol: 2, Side: wire.Buy, TIF: wire.FOK}))
	next[*wire.Ack](t, br)
	if c := next[*wire.Cancelled](t, br); c.Reason != wire.CancelFOK || c.CancelledQty != 6 {
		t.Fatalf("FOK: %+v", c)
	}
	must(t, b.NewOrder(wire.NewOrder{ClientTag: 3, Qty: 8, Symbol: 2, Side: wire.Buy, OrdType: wire.Market}))
	next[*wire.Ack](t, br)
	if f := next[*wire.Fill](t, br); f.Qty != 5 || f.Leaves != 3 {
		t.Fatalf("market fill %+v", f)
	}
	if c := next[*wire.Cancelled](t, br); c.Reason != wire.CancelRemainder || c.CancelledQty != 3 {
		t.Fatalf("market remainder %+v", c)
	}
}

func TestModifyPriority(t *testing.T) {
	_, addr := start(t)
	a, ar := connect(t, addr, 0)
	must(t, a.NewOrder(wire.NewOrder{ClientTag: 1, Price: 500, Qty: 10, Symbol: 1, Side: wire.Buy}))
	id := next[*wire.Ack](t, ar).OrderID

	must(t, a.Modify(wire.Modify{ClientTag: 2, OrderID: id, NewPrice: 500, NewQty: 4, Symbol: 1}))
	if m := next[*wire.Modified](t, ar); !m.PriorityKept || m.Qty != 4 || m.ClientTag != 2 {
		t.Fatalf("shrink %+v", m)
	}
	must(t, a.Modify(wire.Modify{ClientTag: 3, OrderID: id, NewPrice: 501, NewQty: 4, Symbol: 1}))
	if m := next[*wire.Modified](t, ar); m.PriorityKept || m.Price != 501 {
		t.Fatalf("reprice %+v", m)
	}

	b, br := connect(t, addr, 0)
	must(t, b.Cancel(wire.Cancel{ClientTag: 9, OrderID: id, Symbol: 1}))
	if r := next[*wire.Reject](t, br); r.Reason != wire.RejectNotOwner || r.ClientTag != 9 {
		t.Fatalf("foreign cancel %+v", r)
	}
	must(t, b.Cancel(wire.Cancel{ClientTag: 10, OrderID: 999, Symbol: 1}))
	if r := next[*wire.Reject](t, br); r.Reason != wire.RejectUnknownOrder {
		t.Fatalf("unknown cancel %+v", r)
	}
}

func TestRejects(t *testing.T) {
	_, addr := start(t)
	a, ar := connect(t, addr, 0)
	tests := []struct {
		o    wire.NewOrder
		want wire.RejectReason
	}{
		{wire.NewOrder{Symbol: 4, Price: 1, Qty: 1}, wire.RejectUnknownSymbol},
		{wire.NewOrder{Symbol: 1, Price: 0, Qty: 1}, wire.RejectBadPrice},
		{wire.NewOrder{Symbol: 1, Price: 262144, Qty: 1}, wire.RejectBadPrice},
		{wire.NewOrder{Symbol: 1, Price: 10, Qty: 0}, wire.RejectBadQty},
		{wire.NewOrder{Symbol: 1, Price: 10, Qty: 1, TIF: 3}, wire.RejectBadField},
	}
	for i, tc := range tests {
		tc.o.ClientTag = uint64(i)
		must(t, a.NewOrder(tc.o))
		if r := next[*wire.Reject](t, ar); r.Reason != tc.want || r.ClientTag != uint64(i) {
			t.Errorf("%+v: got %+v, want %v", tc.o, r, tc.want)
		}
	}
}

func TestSnapshotAndCancelOnDisconnect(t *testing.T) {
	e, addr := start(t)
	a, ar := connect(t, addr, wire.FlagCancelOnDisconnect)
	for i := range 3 {
		must(t, a.NewOrder(wire.NewOrder{ClientTag: uint64(i), Price: int64(100 + i), Qty: 1, Symbol: 3, Side: wire.Buy}))
		next[*wire.Ack](t, ar)
	}
	_, mdr := connect(t, addr, wire.FlagMarketData|wire.FlagStats)
	for range 3 {
		if bl := next[*wire.BookLevel](t, mdr); bl.Symbol != 3 || bl.TotalQty != 1 {
			t.Fatalf("snapshot level %+v", bl)
		}
	}
	if se := next[*wire.SnapshotEnd](t, mdr); se.SymbolCount != 3 {
		t.Fatalf("snapshot end %+v", se)
	}
	if st := next[*wire.Stats](t, mdr); st.RestingOrders != 3 || st.Sessions != 2 {
		t.Fatalf("stats %+v", st)
	}

	a.Close()
	for range 3 {
		if bl := next[*wire.BookLevel](t, mdr); bl.TotalQty != 0 {
			t.Fatalf("level after disconnect %+v", bl)
		}
	}
	if n := e.restingOrders(); n > 0 {
		t.Fatalf("%d orders left after cancel-on-disconnect", n)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestModifyCrossingTradesAsAggressor(t *testing.T) {
	_, addr := start(t)
	a, ar := connect(t, addr, 0)
	must(t, a.NewOrder(wire.NewOrder{ClientTag: 1, Price: 4560, Qty: 3, Symbol: 2, Side: wire.Sell}))
	next[*wire.Ack](t, ar)

	b, br := connect(t, addr, 0)
	must(t, b.NewOrder(wire.NewOrder{ClientTag: 50, Price: 4550, Qty: 10, Symbol: 2, Side: wire.Buy}))
	id := next[*wire.Ack](t, br).OrderID
	must(t, b.Modify(wire.Modify{ClientTag: 51, OrderID: id, NewPrice: 4560, NewQty: 10, Symbol: 2}))
	f := next[*wire.Fill](t, br)
	if f.ClientTag != 50 || f.OrderID != id || f.Liquidity != wire.Taker || f.Qty != 3 || f.Leaves != 7 {
		t.Fatalf("fill after crossing modify %+v (fills carry the order's tag)", f)
	}
	m := next[*wire.Modified](t, br)
	if m.ClientTag != 51 || m.OrderID != id || m.Qty != 7 || m.Price != 4560 || m.PriorityKept {
		t.Fatalf("modified %+v", m)
	}
}

func TestEventsOfOneInputShareInSeq(t *testing.T) {
	_, addr := start(t)
	a, ar := connect(t, addr, 0)
	must(t, a.NewOrder(wire.NewOrder{ClientTag: 1, Price: 100, Qty: 1, Symbol: 1, Side: wire.Sell}))
	first := next[*wire.Ack](t, ar)
	must(t, a.NewOrder(wire.NewOrder{ClientTag: 2, Price: 100, Qty: 2, Symbol: 1, Side: wire.Buy, TIF: wire.IOC}))
	ack := next[*wire.Ack](t, ar)
	if ack.InSeq <= first.InSeq {
		t.Fatalf("in_seq not increasing: %d then %d", first.InSeq, ack.InSeq)
	}
	f1 := next[*wire.Fill](t, ar)
	f2 := next[*wire.Fill](t, ar)
	c := next[*wire.Cancelled](t, ar)
	for _, s := range []uint64{f1.InSeq, f2.InSeq, c.InSeq} {
		if s != ack.InSeq {
			t.Fatalf("events of one input carry different in_seq: ack %d, got %d", ack.InSeq, s)
		}
	}
	if ack.TsNs == 0 || time.Since(time.Unix(0, int64(ack.TsNs))).Abs() > time.Minute {
		t.Fatalf("ts_ns is not wall clock: %d", ack.TsNs)
	}
}

func TestUnknownTypeIsSkipped(t *testing.T) {
	_, addr := start(t)
	nc, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	frame := []byte{24, 0, 0x7d, 1, 0, 0, 0, 0}
	frame = append(frame, make([]byte, 16)...)
	frame = (&wire.NewOrder{ClientTag: 9, Price: 10, Qty: 1, Symbol: 1}).AppendTo(frame)
	if _, err := nc.Write(frame); err != nil {
		t.Fatal(err)
	}
	nc.SetReadDeadline(time.Now().Add(2 * time.Second))
	f, err := wire.NewReader(nc, 0).Next()
	if err != nil || wire.TypeOf(f) != wire.TypeAck {
		t.Fatalf("after unknown frame: % x, %v", f, err)
	}
}

func TestMalformedFrameClosesConnection(t *testing.T) {
	for name, frame := range map[string][]byte{
		"length < 8":          {4, 0, 0x10, 1, 0, 0, 0, 0},
		"length > 512":        {0x01, 0x02, 0x10, 1, 0, 0, 0, 0},
		"wrong size for type": append([]byte{32, 0, 0x10, 1, 0, 0, 0, 0}, make([]byte, 24)...),
	} {
		t.Run(name, func(t *testing.T) {
			_, addr := start(t)
			nc, err := net.Dial("tcp", addr)
			if err != nil {
				t.Fatal(err)
			}
			defer nc.Close()
			nc.Write(frame)
			nc.SetReadDeadline(time.Now().Add(2 * time.Second))
			var buf [64]byte
			if n, err := nc.Read(buf[:]); err == nil {
				t.Fatalf("connection still open, read % x", buf[:n])
			} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
				t.Fatal("engine did not close the connection")
			}
		})
	}
}
