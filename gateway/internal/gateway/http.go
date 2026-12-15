package gateway

import (
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"strings"
	"time"
)

const maxBodyBytes = 1 << 10

// Handler returns the HTTP routes: static UI from webFS, /ws, /api/*,
// /metrics and /healthz, wrapped in panic recovery and security headers.
func (g *Gateway) Handler(webFS fs.FS) http.Handler {
	mux := http.NewServeMux()
	static := http.FileServerFS(webFS)
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache") // revalidate: the UI ships with the binary
		static.ServeHTTP(w, r)
	})
	mux.HandleFunc("GET /ws", g.ServeWS)
	mux.HandleFunc("POST /api/order", g.limited(g.handleOrder))
	mux.HandleFunc("POST /api/cancel", g.limited(g.handleCancel))
	mux.HandleFunc("GET /metrics", g.handleMetrics)
	mux.HandleFunc("GET /healthz", g.handleHealthz)
	return g.recoverer(securityHeaders(mux))
}

// NewServer wraps h in an http.Server with conservative limits.
func NewServer(addr string, h http.Handler, log *slog.Logger) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelDebug),
	}
}

func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Content-Security-Policy",
			"default-src 'self'; connect-src 'self' ws: wss:; img-src 'self' data:; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'")
		next.ServeHTTP(w, r)
	})
}

// recoverer turns a panic into a bare 500; the stack goes to the log only.
func (g *Gateway) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				if v == http.ErrAbortHandler {
					panic(v)
				}
				g.log.Error("handler panic", "path", r.URL.Path, "panic", v, "stack", string(debug.Stack()))
				writeError(w, http.StatusInternalServerError, "internal error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// limited applies the global and the per-IP token buckets.
func (g *Gateway) limited(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		now := time.Now()
		if !g.apiGate.allow("*", now) {
			g.metrics.shed.Add(1)
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusServiceUnavailable, "busy: too many requests overall, try again")
			return
		}
		if !g.limiter.allow(g.clientIP(r), now) {
			g.metrics.rateLimited.Add(1)
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusTooManyRequests, "slow down: too many requests")
			return
		}
		h(w, r)
	}
}

func (g *Gateway) handleOrder(w http.ResponseWriter, r *http.Request) {
	var req orderRequest
	vid, err := decodeAPI(w, r, &req)
	if err == nil {
		var ref string
		if ref, err = g.PlaceOrder(vid, req); err == nil {
			g.metrics.apiResult("order", http.StatusAccepted)
			writeJSON(w, http.StatusAccepted, map[string]any{"ok": true, "ref": ref})
			return
		}
	}
	g.apiFail(w, "order", err)
}

func (g *Gateway) handleCancel(w http.ResponseWriter, r *http.Request) {
	var req cancelRequest
	vid, err := decodeAPI(w, r, &req)
	if err == nil {
		if err = g.CancelOrder(vid, req); err == nil {
			g.metrics.apiResult("cancel", http.StatusAccepted)
			writeJSON(w, http.StatusAccepted, map[string]any{"ok": true})
			return
		}
	}
	g.apiFail(w, "cancel", err)
}

func (g *Gateway) apiFail(w http.ResponseWriter, endpoint string, err error) {
	var ae *apiError
	if !errors.As(err, &ae) {
		ae = &apiError{code: http.StatusBadRequest, msg: "bad request"}
	}
	g.metrics.apiResult(endpoint, ae.code)
	writeError(w, ae.code, ae.msg)
}

// decodeAPI reads a small JSON body strictly: one object, known fields only.
func decodeAPI(w http.ResponseWriter, r *http.Request, dst any) (string, error) {
	vid := r.Header.Get("X-Flint-Visitor")
	if vid == "" || len(vid) > 64 {
		return "", &apiError{code: http.StatusForbidden, msg: errNoVisitor.Error()}
	}
	if ct := r.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		return "", errf(http.StatusUnsupportedMediaType, "Content-Type must be application/json")
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return "", errf(http.StatusBadRequest, "malformed JSON body")
	}
	if _, err := dec.Token(); err != io.EOF {
		return "", errf(http.StatusBadRequest, "malformed JSON body")
	}
	return vid, nil
}

func (g *Gateway) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	g.mu.Lock()
	up := g.connected && g.ready
	g.mu.Unlock()
	code := http.StatusOK
	if !up {
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, map[string]any{"ok": up, "engine": up})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]any{"ok": false, "error": msg})
}

// clientIP is the remote IP, or the RealIPHeader value when the request came
// through a local/private reverse proxy.
func (g *Gateway) clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	if g.cfg.RealIPHeader == "" {
		return host
	}
	if ip := net.ParseIP(host); ip == nil || !(ip.IsLoopback() || ip.IsPrivate()) {
		return host
	}
	v := r.Header.Get(g.cfg.RealIPHeader)
	if i := strings.IndexByte(v, ','); i >= 0 { // X-Forwarded-For: client, proxy1, ...
		v = v[:i]
	}
	if ip := net.ParseIP(strings.TrimSpace(v)); ip != nil {
		return ip.String()
	}
	return host
}
