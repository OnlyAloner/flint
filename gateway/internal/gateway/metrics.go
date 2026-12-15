package gateway

import (
	"fmt"
	"io"
	"net/http"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

// metrics are exported in the Prometheus text format by handleMetrics.
type metrics struct {
	engineMsgs      [256]atomic.Uint64 // by msg_type
	engineConnected atomic.Int64
	reconnects      atomic.Uint64
	wsClients       atomic.Int64
	wsConnections   atomic.Uint64
	wsSlowDropped   atomic.Uint64
	deltas          atomic.Uint64
	rateLimited     atomic.Uint64
	shed            atomic.Uint64 // refused by a global gate

	// Latest engine Stats.
	statP50, statP99, statP999, statMax atomic.Uint32
	statMsgsSec, statResting            atomic.Uint64
	statTrades, statSessions            atomic.Uint64

	apiMu sync.Mutex
	api   map[apiKey]uint64
}

type apiKey struct {
	endpoint string
	code     int
}

func newMetrics() *metrics { return &metrics{api: make(map[apiKey]uint64)} }

func (m *metrics) count(t wire.MsgType) { m.engineMsgs[t].Add(1) }

func (m *metrics) setStats(s *wire.Stats) {
	m.statP50.Store(s.P50Ns)
	m.statP99.Store(s.P99Ns)
	m.statP999.Store(s.P999Ns)
	m.statMax.Store(s.MaxNs)
	m.statMsgsSec.Store(s.MsgsLastSec)
	m.statResting.Store(s.RestingOrders)
	m.statTrades.Store(s.TradesTotal)
	m.statSessions.Store(uint64(s.Sessions))
}

func (m *metrics) apiResult(endpoint string, code int) {
	m.apiMu.Lock()
	m.api[apiKey{endpoint, code}]++
	m.apiMu.Unlock()
}

func (g *Gateway) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	g.mu.Lock()
	rtt := []uint64{g.rtt.Quantile(0.5), g.rtt.Quantile(0.99), g.rtt.Quantile(0.999)}
	rttCount, rttSum := g.rtt.Count(), g.rtt.Mean()*float64(g.rtt.Count())
	g.mu.Unlock()
	m := g.metrics
	m.reconnects.Store(g.sess.Reconnects())
	writeMetrics(w, m, rtt, rttCount, rttSum)
}

func writeMetrics(w io.Writer, m *metrics, rtt []uint64, rttCount uint64, rttSum float64) {
	p := func(name, typ, help string) { fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, typ) }

	p("flint_ws_clients", "gauge", "Connected WebSocket clients.")
	fmt.Fprintf(w, "flint_ws_clients %d\n", m.wsClients.Load())
	p("flint_ws_connections_total", "counter", "WebSocket connections accepted.")
	fmt.Fprintf(w, "flint_ws_connections_total %d\n", m.wsConnections.Load())
	p("flint_ws_slow_dropped_total", "counter", "WebSocket clients dropped for falling behind.")
	fmt.Fprintf(w, "flint_ws_slow_dropped_total %d\n", m.wsSlowDropped.Load())
	p("flint_ws_deltas_total", "counter", "Delta batches broadcast.")
	fmt.Fprintf(w, "flint_ws_deltas_total %d\n", m.deltas.Load())

	p("flint_engine_connected", "gauge", "1 if the engine session is up.")
	fmt.Fprintf(w, "flint_engine_connected %d\n", m.engineConnected.Load())
	p("flint_engine_reconnects_total", "counter", "Engine session re-establishments.")
	fmt.Fprintf(w, "flint_engine_reconnects_total %d\n", m.reconnects.Load())
	p("flint_engine_messages_total", "counter", "Messages received from the engine by type.")
	for t := range m.engineMsgs {
		if n := m.engineMsgs[t].Load(); n > 0 {
			fmt.Fprintf(w, "flint_engine_messages_total{type=%q} %d\n", wire.MsgType(t).String(), n)
		}
	}

	p("flint_engine_match_latency_ns", "gauge", "Engine matching-thread time per input over the last second.")
	for _, q := range []struct {
		q string
		v uint32
	}{{"0.5", m.statP50.Load()}, {"0.99", m.statP99.Load()}, {"0.999", m.statP999.Load()}, {"1", m.statMax.Load()}} {
		fmt.Fprintf(w, "flint_engine_match_latency_ns{quantile=%q} %d\n", q.q, q.v)
	}
	p("flint_engine_msgs_per_second", "gauge", "Engine inputs processed in the last second.")
	fmt.Fprintf(w, "flint_engine_msgs_per_second %d\n", m.statMsgsSec.Load())
	p("flint_engine_resting_orders", "gauge", "Orders resting in all books.")
	fmt.Fprintf(w, "flint_engine_resting_orders %d\n", m.statResting.Load())
	p("flint_engine_trades", "gauge", "Trades executed since engine start.")
	fmt.Fprintf(w, "flint_engine_trades %d\n", m.statTrades.Load())
	p("flint_engine_sessions", "gauge", "Engine sessions connected.")
	fmt.Fprintf(w, "flint_engine_sessions %d\n", m.statSessions.Load())

	p("flint_gateway_order_rtt_ns", "summary", "Visitor order round trip through the gateway: send to Ack/Reject.")
	for i, q := range []string{"0.5", "0.99", "0.999"} {
		fmt.Fprintf(w, "flint_gateway_order_rtt_ns{quantile=%q} %d\n", q, rtt[i])
	}
	fmt.Fprintf(w, "flint_gateway_order_rtt_ns_sum %.0f\nflint_gateway_order_rtt_ns_count %d\n", rttSum, rttCount)

	p("flint_api_requests_total", "counter", "Visitor API requests by endpoint and status.")
	m.apiMu.Lock()
	keys := make([]apiKey, 0, len(m.api))
	for k := range m.api {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].endpoint != keys[j].endpoint {
			return keys[i].endpoint < keys[j].endpoint
		}
		return keys[i].code < keys[j].code
	})
	for _, k := range keys {
		fmt.Fprintf(w, "flint_api_requests_total{endpoint=%q,code=\"%d\"} %d\n", k.endpoint, k.code, m.api[k])
	}
	m.apiMu.Unlock()
	p("flint_api_rate_limited_total", "counter", "Visitor API requests refused by the per-IP rate limit.")
	fmt.Fprintf(w, "flint_api_rate_limited_total %d\n", m.rateLimited.Load())
	p("flint_shed_total", "counter", "Requests and WebSocket sessions refused by a global load-shedding gate.")
	fmt.Fprintf(w, "flint_shed_total %d\n", m.shed.Load())

	p("go_goroutines", "gauge", "Number of goroutines.")
	fmt.Fprintf(w, "go_goroutines %d\n", runtime.NumGoroutine())
}
