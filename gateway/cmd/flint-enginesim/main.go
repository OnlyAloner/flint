// Command flint-enginesim runs the Go reference model of the matching engine
// (internal/enginesim) on a TCP port. It is a development aid for working on
// the gateway and UI without building the C++ engine; flags mirror
// flint-engine's.
package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/OnlyAloner/flint/gateway/internal/enginesim"
)

func main() {
	bind := flag.String("bind", "127.0.0.1", "listen address")
	port := flag.Int("port", 9130, "listen port")
	symbols := flag.Int("symbols", 3, "number of symbols")
	maxPrice := flag.Int64("max-price", 262144, "exclusive upper bound for prices, in ticks")
	flag.Parse()

	ln, err := net.Listen("tcp", net.JoinHostPort(*bind, strconv.Itoa(*port)))
	if err != nil {
		slog.Error("listen", "err", err)
		os.Exit(1)
	}
	e := enginesim.New(enginesim.Config{Symbols: *symbols, MaxPrice: *maxPrice})
	slog.Info("flint-enginesim listening", "addr", ln.Addr().String(), "symbols", *symbols)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		e.Close()
	}()
	if err := e.Serve(ln); err != nil {
		slog.Error("serve", "err", err)
		os.Exit(1)
	}
}
