package api

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/pinakes/pinakes/idl"
	"github.com/pinakes/pinakes/surface/core"
)

// This file owns the REST surface's wiring: NewMux binds every frozen verb's
// RESTMethod+RESTPath (from the single idl registry) to its decode/dispatch handler,
// and Serve wraps that mux in a localhost http.Server with ctx-driven graceful
// shutdown. The route table is DERIVED from idl.NewRegistry().Verbs() — never
// hand-listed — so the REST surface cannot expose a path the contract does not
// declare, nor miss one it does (a verb added to the registry without a handler here
// fails NewMux loudly at construction).

// verbHandler maps a verb to the http.HandlerFunc factory that decodes its native
// REST input and dispatches to the matching core.Handler method. The registry owns
// the route (method + path); this table owns the per-verb parse, and the two are
// joined in NewMux. Keeping it as an explicit verb->factory map (not reflection)
// keeps each verb's handler auditable and lets NewMux assert coverage.
func verbHandlers() map[idl.Verb]func(*core.Handler) http.HandlerFunc {
	return map[idl.Verb]func(*core.Handler) http.HandlerFunc{
		idl.VerbCatalog:  catalogHandler,
		idl.VerbSearch:   searchHandler,
		idl.VerbGet:      getHandler,
		idl.VerbResolve:  resolveHandler,
		idl.VerbEstimate: estimateHandler,
		idl.VerbExport:   exportHandler,
		idl.VerbJobs:     jobsHandler,
		idl.VerbVerify:   verifyHandler,
	}
}

// NewMux builds the REST /v1 surface over the shared core.Handler. It walks the
// frozen verb registry and, for each verb, registers the method-scoped pattern
// "<RESTMethod> <RESTPath>" (Go 1.22+ ServeMux method matching — zero router
// dependency) bound to that verb's handler. A request to a known path with the wrong
// method, or to an unknown path, falls through to ServeMux's built-in 405/404, which
// replies a text/plain body — these are off-contract transport paths, not verb
// outcomes. The eight DECLARED verb routes always reply the idl JSON envelope (a
// success struct or, via writeJSON/writeError, the "error" object). The surface's
// own route-coverage test relies on the built-in text/plain 404 to tell a wired
// route from an unwired one.
//
// NewMux PANICS if a registered verb has no handler in verbHandlers (a contract/
// surface drift that must fail at construction, never at request time): the registry
// is the source of truth and the surface must cover it exactly.
func NewMux(h *core.Handler) http.Handler {
	mux := http.NewServeMux()
	handlers := verbHandlers()
	for verb, spec := range idl.NewRegistry().Verbs() {
		hf, ok := handlers[verb]
		if !ok {
			panic(fmt.Sprintf("api: no REST handler registered for verb %q", spec.Name))
		}
		// Pattern is "METHOD /v1/path"; ServeMux matches the method exactly and
		// returns 405 for a known path under a different method.
		pattern := spec.RESTMethod + " " + spec.RESTPath
		mux.Handle(pattern, hf(h))
	}
	return mux
}

// Serve runs the REST surface on addr (a localhost bind for the in-process
// `pinakes serve`; this surface has no auth and must not be exposed off-host) until
// ctx is cancelled, then drains in-flight requests with a bounded graceful shutdown.
// It returns the first non-nil of the serve error or the shutdown error; a clean
// ctx-driven stop returns nil.
//
// The listener is created up front (not inside ListenAndServe) so a bind failure is
// reported synchronously to the caller — a serve that cannot bind its port must not
// look like it started.
//
// The bind host is ENFORCED to loopback (the docstring's "must not be exposed
// off-host" is a guard, not a hope): an addr whose host is anything other than a
// loopback address, "localhost", or empty (which net.Listen would expand to all
// interfaces) is refused before the listen. This is a defense-in-depth fence for an
// unauthenticated surface, not auth.
func Serve(ctx context.Context, h *core.Handler, addr string) error {
	if err := requireLoopback(addr); err != nil {
		return err
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("api: bind %q: %w", addr, err)
	}

	srv := &http.Server{
		Handler: NewMux(h),
		// BaseContext ties every request's context to the serve ctx, so a ctx cancel
		// also cancels in-flight handler work, not just the accept loop.
		BaseContext:       func(net.Listener) context.Context { return ctx },
		ReadHeaderTimeout: 10 * time.Second,
	}

	serveErr := make(chan error, 1)
	go func() {
		// Serve returns ErrServerClosed on a graceful Shutdown; that is the normal
		// stop path, not an error.
		err := srv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		serveErr <- err
	}()

	select {
	case <-ctx.Done():
		// Drain in-flight requests with a bounded deadline, independent of the
		// already-cancelled serve ctx.
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		shutErr := srv.Shutdown(shutdownCtx)
		// Reap the serve goroutine's result so it cannot leak.
		<-serveErr
		if shutErr != nil {
			return fmt.Errorf("api: graceful shutdown: %w", shutErr)
		}
		return nil
	case err := <-serveErr:
		// Serve returned on its own (a bind/accept failure after start).
		return err
	}
}

// requireLoopback rejects any bind addr that is not on the loopback interface. The
// REST surface is unauthenticated and must stay on-host; a "0.0.0.0:8080" or
// "192.168.x:8080" addr (or any non-loopback host) would silently expose it off-box.
// An empty host (e.g. ":8080") is refused because net.Listen would bind all
// interfaces. "localhost" and any IP that reports IsLoopback are allowed.
func requireLoopback(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("api: bind addr %q: %w", addr, err)
	}
	if host == "localhost" {
		return nil
	}
	if host == "" {
		return fmt.Errorf("api: bind addr %q binds all interfaces; the unauthenticated REST surface must bind loopback (e.g. 127.0.0.1:PORT)", addr)
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("api: bind host %q is not loopback; the unauthenticated REST surface must not be exposed off-host", host)
	}
	return nil
}
