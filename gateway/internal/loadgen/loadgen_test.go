package loadgen

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/enginesim"
)

func TestRunAgainstSimulator(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	eng := enginesim.New(enginesim.Config{Symbols: 3, MaxPrice: 262144, StatsInterval: 200 * time.Millisecond})
	go eng.Serve(ln)
	defer eng.Close()

	for _, rate := range []float64{0, 2000} {
		res, err := Run(context.Background(), Config{
			Addr: ln.Addr().String(), Conns: 2, Duration: 700 * time.Millisecond, Rate: rate,
			Window: 64, CancelRatio: 0.5, Symbols: []Symbol{{1, 12000}, {2, 4550}}, Seed: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if res.Sent == 0 || res.Responses != res.Sent {
			t.Fatalf("rate %v: sent %d, responses %d", rate, res.Sent, res.Responses)
		}
		if res.Acks == 0 || res.Cancels == 0 || res.Fills == 0 {
			t.Fatalf("rate %v: mix not exercised: %+v", rate, res)
		}
		if res.RTT.Count() != res.Responses {
			t.Fatalf("rate %v: %d latency samples for %d responses", rate, res.RTT.Count(), res.Responses)
		}
		if rate > 0 && (res.Sent < 1000 || res.Sent > 1600) {
			t.Fatalf("rate %v: sent %d in 0.7s", rate, res.Sent)
		}
		if len(res.Engine) == 0 {
			t.Fatal("no engine stats")
		}
	}
	if n := eng.RestingOrders(); n != 0 {
		// Every loadgen session uses CANCEL_ON_DISCONNECT.
		time.Sleep(100 * time.Millisecond)
		if n = eng.RestingOrders(); n != 0 {
			t.Fatalf("%d orders left resting", n)
		}
	}
}
