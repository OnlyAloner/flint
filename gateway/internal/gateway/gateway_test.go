package gateway

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/coder/websocket"

	"github.com/OnlyAloner/flint/gateway/internal/client"
	"github.com/OnlyAloner/flint/gateway/internal/enginesim"
	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

type env struct {
	t      *testing.T
	eng    *enginesim.Engine
	engine string
	gw     *Gateway
	srv    *httptest.Server
}

func newEnv(t *testing.T, mod func(*Config)) *env {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	eng := enginesim.New(enginesim.Config{Symbols: 3, MaxPrice: 262144, StatsInterval: 50 * time.Millisecond})
	go eng.Serve(ln)
	t.Cleanup(eng.Close)

	cfg := Config{EngineAddr: ln.Addr().String(), FlushInterval: 20 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if mod != nil {
		mod(&cfg)
	}
	gw := New(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { gw.Run(ctx); close(done) }()
	srv := httptest.NewServer(gw.Handler(fstest.MapFS{"index.html": {Data: []byte("<h1>flint</h1>")}}))
	t.Cleanup(func() { srv.Close(); cancel(); <-done })

	e := &env{t: t, eng: eng, engine: ln.Addr().String(), gw: gw, srv: srv}
	e.waitHealthy()
	return e
}

func (e *env) waitHealthy() {
	e.t.Helper()
	for range 200 {
		resp, err := http.Get(e.srv.URL + "/healthz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	e.t.Fatal("gateway never became healthy")
}

// trader is a raw engine session used to put liquidity in the book.
func (e *env) trader() *client.Conn {
	c, err := client.Dial(context.Background(), e.engine, 0)
	if err != nil {
		e.t.Fatal(err)
	}
	go c.Serve(client.NopHandler{})
	e.t.Cleanup(func() { c.Close() })
	return c
}

type wsConn struct {
	t *testing.T
	c *websocket.Conn
}

func (e *env) dial() *wsConn {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(e.srv.URL, "http")+"/ws", nil)
	if err != nil {
		e.t.Fatal(err)
	}
	c.SetReadLimit(4 << 20)
	e.t.Cleanup(func() { c.CloseNow() })
	return &wsConn{t: e.t, c: c}
}

// next reads messages until pred accepts one (decoded as a generic map).
func (w *wsConn) next(pred func(map[string]any) bool) map[string]any {
	w.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for {
		_, b, err := w.c.Read(ctx)
		if err != nil {
			w.t.Fatalf("ws read: %v", err)
		}
		var m map[string]any
		if err := json.Unmarshal(b, &m); err != nil {
			w.t.Fatalf("bad json %s: %v", b, err)
		}
		if pred(m) {
			return m
		}
	}
}

func isType(t string) func(map[string]any) bool {
	return func(m map[string]any) bool { return m["t"] == t }
}

func isOrderEv(ev string) func(map[string]any) bool {
	return func(m map[string]any) bool { return m["t"] == "order" && m["ev"] == ev }
}

func (e *env) post(path, visitor, body string) (int, map[string]any) {
	e.t.Helper()
	req, _ := http.NewRequest("POST", e.srv.URL+path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if visitor != "" {
		req.Header.Set("X-Flint-Visitor", visitor)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	var m map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&m)
	return resp.StatusCode, m
}

func TestSnapshotThenDeltas(t *testing.T) {
	e := newEnv(t, nil)
	tr := e.trader()
	must(t, tr.NewOrder(wire.NewOrder{ClientTag: 1, Price: 11990, Qty: 30, Symbol: 1, Side: wire.Buy}))
	must(t, tr.NewOrder(wire.NewOrder{ClientTag: 2, Price: 12010, Qty: 20, Symbol: 1, Side: wire.Sell}))
	time.Sleep(100 * time.Millisecond) // let a flush publish them into the view

	ws := e.dial()
	snap := ws.next(isType("snapshot"))
	if syms := snap["symbols"].([]any); len(syms) != 3 || syms[0].(map[string]any)["name"] != "ACME" {
		t.Fatalf("symbols %v", snap["symbols"])
	}
	book := snap["books"].(map[string]any)["1"].(map[string]any)
	if got := book["bids"].([]any)[0].([]any); got[0].(float64) != 11990 || got[1].(float64) != 30 {
		t.Fatalf("bids %v", book["bids"])
	}
	if snap["you"].(map[string]any)["id"].(string) == "" || snap["engine"].(map[string]any)["connected"] != true {
		t.Fatalf("snapshot header %v %v", snap["you"], snap["engine"])
	}

	// A trade must show up as a trade, a level change and a candle.
	must(t, tr.NewOrder(wire.NewOrder{ClientTag: 3, Price: 12010, Qty: 5, Symbol: 1, Side: wire.Buy, TIF: wire.IOC}))
	d := ws.next(func(m map[string]any) bool { return m["t"] == "delta" && m["trades"] != nil })
	trade := d["trades"].([]any)[0].(map[string]any)
	if trade["p"].(float64) != 12010 || trade["q"].(float64) != 5 || trade["side"] != "B" {
		t.Fatalf("trade %v", trade)
	}
	asks := d["books"].(map[string]any)["1"].(map[string]any)["asks"].([]any)
	if lv := asks[0].([]any); lv[0].(float64) != 12010 || lv[1].(float64) != 15 {
		t.Fatalf("ask delta %v", asks)
	}
	if c := d["candles"].(map[string]any)["1"].([]any); len(c) == 0 {
		t.Fatal("no candle in delta")
	}
	ws.next(func(m map[string]any) bool { return m["t"] == "delta" && m["stats"] != nil })
}

func TestVisitorOrderLifecycle(t *testing.T) {
	e := newEnv(t, nil)
	ws := e.dial()
	vid := ws.next(isType("snapshot"))["you"].(map[string]any)["id"].(string)

	code, body := e.post("/api/order", vid, `{"sym":1,"side":"B","type":"limit","price":11950,"qty":7}`)
	if code != http.StatusAccepted || body["ok"] != true {
		t.Fatalf("place: %d %v", code, body)
	}
	ws.next(isOrderEv("new"))
	ack := ws.next(isOrderEv("ack"))["order"].(map[string]any)
	if ack["status"] != "open" || ack["id"] == "" || ack["ref"] != body["ref"] {
		t.Fatalf("ack %v", ack)
	}

	// Someone sells into it: the visitor sees a maker fill.
	tr := e.trader()
	must(t, tr.NewOrder(wire.NewOrder{ClientTag: 1, Price: 11950, Qty: 3, Symbol: 1, Side: wire.Sell, TIF: wire.IOC}))
	fill := ws.next(isOrderEv("fill"))
	if f := fill["fill"].(map[string]any); f["qty"].(float64) != 3 || f["liq"] != "maker" {
		t.Fatalf("fill %v", f)
	}
	if o := fill["order"].(map[string]any); o["leaves"].(float64) != 4 {
		t.Fatalf("order after fill %v", o)
	}

	code, body = e.post("/api/cancel", vid, `{"id":"`+ack["id"].(string)+`"}`)
	if code != http.StatusAccepted {
		t.Fatalf("cancel: %d %v", code, body)
	}
	if c := ws.next(isOrderEv("cancelled")); c["order"].(map[string]any)["status"] != "cancelled" {
		t.Fatalf("cancelled %v", c)
	}
	if code, _ := e.post("/api/cancel", vid, `{"id":"`+ack["id"].(string)+`"}`); code != http.StatusNotFound {
		t.Fatalf("second cancel: %d", code)
	}
}

func TestMarketOrderAgainstEmptyBookIsCancelled(t *testing.T) {
	e := newEnv(t, nil)
	ws := e.dial()
	vid := ws.next(isType("snapshot"))["you"].(map[string]any)["id"].(string)
	if code, b := e.post("/api/order", vid, `{"sym":2,"side":"S","type":"market","qty":5}`); code != 202 {
		t.Fatalf("%d %v", code, b)
	}
	c := ws.next(isOrderEv("cancelled"))
	if c["reason"] != "ioc remainder" {
		t.Fatalf("%v", c)
	}
}

func TestValidation(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.MaxOpenOrders = 2; c.APIRate = 1000; c.APIBurst = 1000 })
	ws := e.dial()
	vid := ws.next(isType("snapshot"))["you"].(map[string]any)["id"].(string)

	tests := []struct {
		name, visitor, body string
		code                int
	}{
		{"no visitor", "", `{"sym":1,"side":"B","type":"limit","price":12000,"qty":1}`, 403},
		{"unknown visitor", "deadbeef", `{"sym":1,"side":"B","type":"limit","price":12000,"qty":1}`, 403},
		{"bad side", vid, `{"sym":1,"side":"X","type":"limit","price":12000,"qty":1}`, 400},
		{"bad type", vid, `{"sym":1,"side":"B","type":"stop","price":12000,"qty":1}`, 400},
		{"zero qty", vid, `{"sym":1,"side":"B","type":"limit","price":12000,"qty":0}`, 400},
		{"huge qty", vid, `{"sym":1,"side":"B","type":"limit","price":12000,"qty":10001}`, 400},
		{"negative qty", vid, `{"sym":1,"side":"B","type":"limit","price":12000,"qty":-1}`, 400},
		{"fractional qty", vid, `{"sym":1,"side":"B","type":"limit","price":12000,"qty":1.5}`, 400},
		{"unknown symbol", vid, `{"sym":9,"side":"B","type":"limit","price":12000,"qty":1}`, 400},
		{"outside band", vid, `{"sym":1,"side":"B","type":"limit","price":15000,"qty":1}`, 400},
		{"zero price", vid, `{"sym":1,"side":"B","type":"limit","price":0,"qty":1}`, 400},
		{"unknown field", vid, `{"sym":1,"side":"B","type":"limit","price":12000,"qty":1,"x":1}`, 400},
		{"trailing data", vid, `{"sym":1,"side":"B","type":"limit","price":12000,"qty":1}{}`, 400},
		{"not json", vid, `sym=1`, 400},
		{"huge body", vid, `{"sym":1,"side":"` + strings.Repeat("B", 2000) + `"}`, 400},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			code, body := e.post("/api/order", tc.visitor, tc.body)
			if code != tc.code || body["ok"] != false || body["error"] == "" {
				t.Fatalf("got %d %v, want %d", code, body, tc.code)
			}
		})
	}

	ok := `{"sym":1,"side":"B","type":"limit","price":11900,"qty":1}`
	for range 2 {
		if code, _ := e.post("/api/order", vid, ok); code != 202 {
			t.Fatalf("order: %d", code)
		}
	}
	if code, _ := e.post("/api/order", vid, ok); code != http.StatusConflict {
		t.Fatalf("max open orders not enforced: %d", code)
	}
	if code, _ := e.post("/api/cancel", vid, `{"id":"abc"}`); code != 400 {
		t.Fatalf("bad cancel id: %d", code)
	}
}

func TestRateLimit(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.APIRate = 1; c.APIBurst = 3 })
	limited := 0
	for range 10 {
		if code, _ := e.post("/api/order", "x", `{}`); code == http.StatusTooManyRequests {
			limited++
		}
	}
	if limited != 7 {
		t.Fatalf("limited %d of 10, want 7", limited)
	}
}

func TestWSCapPerIP(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.MaxWSPerIP = 2 })
	e.dial()
	e.dial()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, resp, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(e.srv.URL, "http")+"/ws", nil)
	if err == nil || resp == nil || resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("third connection: err=%v resp=%v", err, resp)
	}
}

func TestClosingSocketCancelsOrders(t *testing.T) {
	e := newEnv(t, nil)
	ws := e.dial()
	vid := ws.next(isType("snapshot"))["you"].(map[string]any)["id"].(string)
	for _, px := range []string{"11900", "11901", "11902"} {
		if code, _ := e.post("/api/order", vid, `{"sym":1,"side":"B","type":"limit","price":`+px+`,"qty":1}`); code != 202 {
			t.Fatal(code)
		}
	}
	for range 3 {
		ws.next(isOrderEv("ack"))
	}
	if n := e.eng.RestingOrders(); n != 3 {
		t.Fatalf("resting %d", n)
	}
	ws.c.Close(websocket.StatusNormalClosure, "")
	waitFor(t, func() bool { return e.eng.RestingOrders() == 0 })
	if code, _ := e.post("/api/order", vid, `{"sym":1,"side":"B","type":"limit","price":11900,"qty":1}`); code != 403 {
		t.Fatalf("order after close: %d", code)
	}
}

func TestEngineReconnectResnapshots(t *testing.T) {
	e := newEnv(t, nil)
	ws := e.dial()
	ws.next(isType("snapshot"))
	e.eng.DropSessions()
	if m := ws.next(isType("engine")); m["connected"] != false {
		t.Fatalf("%v", m)
	}
	if code, _ := e.post("/api/order", "x", `{}`); code == 200 {
		t.Fatal("unexpected")
	}
	snap := ws.next(isType("snapshot"))
	if snap["engine"].(map[string]any)["connected"] != true {
		t.Fatalf("resnapshot %v", snap["engine"])
	}
}

func TestMetricsHealthAndStatic(t *testing.T) {
	e := newEnv(t, nil)
	e.dial()
	time.Sleep(100 * time.Millisecond)
	resp, err := http.Get(e.srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	for _, want := range []string{"flint_ws_clients 1", "flint_engine_connected 1",
		`flint_engine_messages_total{type="Stats"}`, `flint_engine_match_latency_ns{quantile="0.99"}`} {
		if !strings.Contains(string(b), want) {
			t.Errorf("metrics missing %q", want)
		}
	}
	resp, err = http.Get(e.srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	b, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(b), "flint") || resp.Header.Get("Content-Security-Policy") == "" {
		t.Fatalf("static: %q %v", b, resp.Header)
	}

	e.eng.Close()
	waitFor(t, func() bool {
		resp, err := http.Get(e.srv.URL + "/healthz")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusServiceUnavailable
	})
}

func TestClientIP(t *testing.T) {
	g := New(Config{RealIPHeader: "CF-Connecting-IP"})
	tests := []struct{ remote, header, want string }{
		{"127.0.0.1:5000", "203.0.113.9", "203.0.113.9"},
		{"10.0.0.2:5000", "203.0.113.9, 10.0.0.1", "203.0.113.9"},
		{"198.51.100.7:5000", "203.0.113.9", "198.51.100.7"}, // untrusted peer: header ignored
		{"127.0.0.1:5000", "garbage", "127.0.0.1"},
	}
	for _, tc := range tests {
		r := httptest.NewRequest("GET", "/", nil)
		r.RemoteAddr = tc.remote
		r.Header.Set("CF-Connecting-IP", tc.header)
		if got := g.clientIP(r); got != tc.want {
			t.Errorf("%s + %q = %s, want %s", tc.remote, tc.header, got, tc.want)
		}
	}
}

func TestAppendRing(t *testing.T) {
	var s []int
	for i := range 100 {
		s = appendRing(s, i, 10)
		if len(s) >= 20 {
			t.Fatalf("ring grew to %d", len(s))
		}
	}
	got := tail(s, 10)
	if len(got) != 10 || got[0] != 90 || got[9] != 99 {
		t.Fatalf("tail %v", got)
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for range 300 {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not met in time")
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// A visitor's market order sweeping thousands of resting orders used to
// produce one WebSocket message per fill, overflow the client's queue and
// get the visitor disconnected as a slow consumer. Fills are now coalesced.
func TestHugeSweepIsOneFillEventAndKeepsTheSocket(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.MaxQty = 1_000_000 })
	tr := e.trader()
	const makers = 5000
	for i := range makers {
		must(t, tr.NewOrder(wire.NewOrder{ClientTag: uint64(i + 1), Price: 11900 + int64(i%50), Qty: 2, Symbol: 1, Side: wire.Buy}))
	}
	ws := e.dial()
	snap := ws.next(isType("snapshot"))
	vid := snap["you"].(map[string]any)["id"].(string)
	time.Sleep(200 * time.Millisecond) // let the resting orders land

	if code, b := e.post("/api/order", vid, `{"sym":1,"side":"S","type":"market","qty":1000000}`); code != 202 {
		t.Fatalf("%d %v", code, b)
	}
	// Fills arrive in a few aggregated events (a periodic flush may split a
	// long sweep), then the IOC remainder is cancelled.
	var events, qty, n float64
	var last map[string]any
	for {
		m := ws.next(func(m map[string]any) bool { return m["t"] == "order" && (m["ev"] == "fill" || m["ev"] == "cancelled") })
		if m["ev"] == "cancelled" {
			last = m
			break
		}
		f := m["fill"].(map[string]any)
		events++
		qty += f["qty"].(float64)
		if v, ok := f["n"].(float64); ok {
			n += v
		} else {
			n++
		}
		if f["liq"] != "taker" {
			t.Fatalf("fill %v", f)
		}
	}
	if qty != 2*makers || n != makers || events > 50 {
		t.Fatalf("got %v fill events covering %v fills, qty %v", events, n, qty)
	}
	if last["reason"] != "ioc remainder" {
		t.Fatalf("%v", last)
	}
	ws.next(isType("delta")) // still connected and streaming
	if n := e.gw.metrics.wsSlowDropped.Load(); n != 0 {
		t.Fatalf("client dropped as slow consumer %d times", n)
	}
}
