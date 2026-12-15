// Command flint-gateway connects to the matching engine, keeps market state
// and serves the web UI, the WebSocket feed, the visitor trading API,
// /metrics and /healthz.
//
//	flint-gateway --engine 127.0.0.1:9130 --http 127.0.0.1:8830
//	flint-gateway -healthcheck   # GET /healthz on --http, exit 0 if healthy
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/cli"
	"github.com/OnlyAloner/flint/gateway/internal/gateway"
	"github.com/OnlyAloner/flint/gateway/web"
)

func main() {
	var (
		engine      = flag.String("engine", cli.Env("FLINT_ENGINE_ADDR", "127.0.0.1:9130"), "engine address (env FLINT_ENGINE_ADDR)")
		httpAddr    = flag.String("http", cli.Env("FLINT_HTTP_ADDR", "127.0.0.1:8830"), "HTTP listen address (env FLINT_HTTP_ADDR)")
		webDir      = flag.String("web-dir", "", "serve the UI from this directory instead of the embedded copy (development)")
		realIP      = flag.String("real-ip-header", cli.Env("FLINT_REAL_IP_HEADER", ""), "trusted client-IP header set by a local reverse proxy, e.g. CF-Connecting-IP (env FLINT_REAL_IP_HEADER)")
		origins     = flag.String("allow-origins", "", "comma-separated extra WebSocket origin host patterns")
		maxWS       = flag.Int("max-ws", 500, "max concurrent WebSocket clients")
		maxQty      = flag.Uint64("max-qty", 10_000, "max visitor order quantity (lots)")
		maxOpen     = flag.Int("max-open", 10, "max pending+resting orders per visitor")
		apiRate     = flag.Float64("api-rate", 5, "visitor API requests per second per IP")
		apiGlobal   = flag.Float64("api-global-rate", 300, "visitor API requests per second, all clients together")
		wsAccept    = flag.Float64("ws-accept-rate", 20, "new WebSocket sessions per second, all clients together")
		volRate     = flag.Float64("volume-rate", 2_000_000, "visitor order volume in lots per second, all visitors together")
		logLevel    = flag.String("log-level", "info", "debug | info | warn | error")
		healthcheck = flag.Bool("healthcheck", false, "probe http://<--http>/healthz and exit 0 if healthy, 1 otherwise")
	)
	flag.Parse()

	if *healthcheck {
		os.Exit(probe(*httpAddr))
	}

	log := cli.Logger(*logLevel)
	slog.SetDefault(log)

	var webFS fs.FS = web.FS
	if *webDir != "" {
		webFS = os.DirFS(*webDir)
	}
	cfg := gateway.Config{
		EngineAddr:    *engine,
		MaxWSClients:  *maxWS,
		MaxQty:        *maxQty,
		MaxOpenOrders: *maxOpen,
		APIRate:       *apiRate,
		APIGlobalRate: *apiGlobal,
		WSAcceptRate:  *wsAccept,
		VolumeRate:    *volRate,
		APIBurst:      int(2 * *apiRate),
		RealIPHeader:  *realIP,
		Logger:        log,
	}
	if *origins != "" {
		cfg.OriginPatterns = strings.Split(*origins, ",")
	}
	g := gateway.New(cfg)

	ln, err := net.Listen("tcp", *httpAddr)
	if err != nil {
		log.Error("listen", "addr", *httpAddr, "err", err)
		os.Exit(1)
	}
	srv := gateway.NewServer(*httpAddr, g.Handler(webFS), log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	gwDone := make(chan struct{})
	go func() {
		_ = g.Run(ctx)
		close(gwDone)
	}()
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx) // hijacked WebSockets are closed by g.Run's shutdown
	}()

	log.Info("flint-gateway serving", "http", ln.Addr().String(), "engine", *engine)
	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("http", "err", err)
		os.Exit(1)
	}
	<-gwDone
}

// probe is the container HEALTHCHECK: no shell or curl needed in the image.
func probe(addr string) int {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "healthcheck:", err)
		return 1
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	c := http.Client{Timeout: 3 * time.Second}
	resp, err := c.Get("http://" + net.JoinHostPort(host, port) + "/healthz")
	if err != nil {
		fmt.Fprintln(os.Stderr, "healthcheck:", err)
		return 1
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintln(os.Stderr, "healthcheck: status", resp.Status)
		return 1
	}
	return 0
}
