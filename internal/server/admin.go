package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"
)

// The admin listener (docs/DESIGN.md 10.1): metrics, health, readiness and the web
// console, over plain HTTP on its own address (--admin). It has no authentication:
// it can produce to any topic, so it must only be reachable by operators.

// inspectReq asks the loop to run fn on its own goroutine, where the core may be
// read. fn only reads; nothing it does feeds back into the node.
type inspectReq struct {
	fn   func()
	done chan struct{}
}

// errBusy means the loop did not get to an inspection in time.
var errBusy = errors.New("the broker's loop did not answer in time")

// inspect runs fn on the loop and waits for it, or gives up after timeout.
func (s *Server) inspect(ctx context.Context, timeout time.Duration, fn func()) error {
	req := inspectReq{fn: fn, done: make(chan struct{})}
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case s.events <- req:
	case <-s.quit:
		return errors.New("the broker is shutting down")
	case <-t.C:
		return errBusy
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-req.done:
		return nil
	case <-s.quit:
		return errors.New("the broker is shutting down")
	case <-t.C:
		return errBusy
	case <-ctx.Done():
		return ctx.Err()
	}
}

// snapshot reads the core's state on the loop.
func (s *Server) snapshot(ctx context.Context) (snapshot, error) {
	var sn snapshot
	err := s.inspect(ctx, 3*time.Second, func() { sn = takeSnapshot(s) })
	return sn, err
}

func (s *Server) startAdmin() error {
	ln, err := net.Listen("tcp", s.cfg.AdminListen)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", s.serveMetrics)
	mux.HandleFunc("GET /healthz", s.serveHealth)
	mux.HandleFunc("GET /readyz", s.serveReady)
	s.consoleRoutes(mux)
	s.adminLn = ln
	s.admin = &http.Server{Handler: s.logRequests(mux), ReadHeaderTimeout: 10 * time.Second,
		ErrorLog: slog.NewLogLogger(s.log.Handler(), slog.LevelWarn)}
	go func() {
		if err := s.admin.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.log.Error("admin listener stopped", "error", err.Error())
		}
	}()
	return nil
}

// AdminAddr returns the address of the admin listener, or nil if there is none.
func (s *Server) AdminAddr() net.Addr {
	if s.adminLn == nil {
		return nil
	}
	return s.adminLn.Addr()
}

func (s *Server) logRequests(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		began := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: 200}
		h.ServeHTTP(rec, r)
		s.log.Debug("admin request", "method", r.Method, "path", r.URL.Path, "status", rec.status,
			"ms", time.Since(began).Milliseconds(), "remote", r.RemoteAddr)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (s *Server) serveMetrics(w http.ResponseWriter, r *http.Request) {
	sn, err := s.snapshot(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	if err := s.writeMetrics(w, sn); err != nil {
		s.log.Debug("writing metrics", "error", err.Error())
	}
}

// serveHealth answers 200 while the loop that owns the core is answering: the
// process is alive and not wedged. It says nothing about the cluster.
func (s *Server) serveHealth(w http.ResponseWriter, r *http.Request) {
	if err := s.inspect(r.Context(), 2*time.Second, func() {}); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"healthy": false, "reason": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"healthy": true})
}

// serveReady answers 200 when the node can serve clients (snapshot.readiness).
func (s *Server) serveReady(w http.ResponseWriter, r *http.Request) {
	sn, err := s.snapshot(r.Context())
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"ready": false, "reason": err.Error()})
		return
	}
	ok, why := sn.readiness()
	code := http.StatusOK
	if !ok {
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, map[string]any{"ready": ok, "reason": why, "node_id": sn.nodeID})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetIndent("", " ")
	enc.Encode(v)
}
