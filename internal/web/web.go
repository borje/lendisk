// Package web serves the status page (OPS-9): what `lendisk status`
// reports, for a person to read in a browser.
//
// It owns the page and the checks on each request. It changes nothing,
// has no login and shows only what the `status --json` document holds,
// which carries no secret (SEC-3). A caller must
//   - give it a loopback listener and nothing else (SEC-8): any program
//     that reaches the listener can read the page;
//   - return from Server.Status the document `status --json` prints, so
//     the page and the command cannot disagree.
//
// Object keys, error texts and alert messages may come from a friend's
// node: they reach the page only through html/template's escaping, and a
// command to copy only through command, which quotes them for a shell.
package web

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"time"
)

//go:embed page/*.html
var pageFiles embed.FS

//go:embed static/style.css static/app.js
var staticFiles embed.FS

// csp lets the page load its own stylesheet and script, and nothing
// else: no other host, no inline code, no form and no frame.
const csp = "default-src 'none'; style-src 'self'; script-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"

// Server serves the page. Make it with New.
type Server struct {
	// Status returns the `status --json` document.
	status func(context.Context) ([]byte, error)
	log    *slog.Logger
	now    func() time.Time
	mux    *http.ServeMux
	// one is held while the status is read: each read walks lendisk.db,
	// so many open pages, or a program asking in a loop, take turns.
	one chan struct{}
}

// New makes a server showing the document status returns, with ages
// counted from now.
func New(status func(context.Context) ([]byte, error), now func() time.Time, log *slog.Logger) *Server {
	if now == nil {
		now = time.Now
	}
	s := &Server{status: status, log: log, now: now, mux: http.NewServeMux(), one: make(chan struct{}, 1)}
	// A GET pattern takes HEAD too; the mux answers other methods 405.
	s.mux.HandleFunc("GET /{$}", s.page("overview", func(v *view, _ string) bool { return true }))
	s.mux.HandleFunc("GET /bucket/{name}", s.page("bucket", (*view).pickBucket))
	s.mux.HandleFunc("GET /friend/{name}", s.page("friend", (*view).pickFriend))
	s.mux.HandleFunc("GET /overflow/{name}", s.page("overflow", (*view).pickOverflow))
	s.mux.HandleFunc("GET /node", s.page("node", func(v *view, _ string) bool { v.Selected = "/node"; return true }))
	static := http.FileServerFS(staticFiles)
	s.mux.Handle("GET /static/style.css", static)
	s.mux.Handle("GET /static/app.js", static)
	return s
}

var pages = parsePages("overview", "bucket", "friend", "overflow", "node", "missing")

// parsePages parses each page with the layout around it.
func parsePages(names ...string) map[string]*template.Template {
	out := map[string]*template.Template{}
	for _, n := range names {
		out[n] = template.Must(template.New("layout.html").ParseFS(pageFiles, "page/layout.html", "page/parts.html", "page/"+n+".html"))
	}
	return out
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h := w.Header()
	h.Set("Content-Security-Policy", csp)
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("Cross-Origin-Resource-Policy", "same-origin")
	h.Set("Cache-Control", "no-store")
	if !loopbackHost(r.Host) {
		// A name pointed at 127.0.0.1 by another website (DNS
		// rebinding), or a proxy: neither may read the page.
		s.log.Warn("status page: refused a request naming another host", "host", r.Host)
		http.Error(w, "the status page answers only to 127.0.0.1, [::1] or localhost; from another machine, use an SSH tunnel", http.StatusForbidden)
		return
	}
	s.mux.ServeHTTP(w, r)
}

// loopbackHost reports whether a request's Host is a loopback IP address
// or localhost, with any port: a tunnel may use another than ours.
func loopbackHost(host string) bool {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	} else {
		host = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.Zone() == "" && ip.IsLoopback()
}

// page serves one kind of page: pick selects what the path names, and
// reports whether there is such a thing.
func (s *Server) page(name string, pick func(*view, string) bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		st, err := s.read(r.Context())
		if err != nil {
			if r.Context().Err() == nil {
				s.log.Warn("status page: reading the status failed", "err", err)
			}
			http.Error(w, "reading the status failed: "+err.Error()+"\n`lendisk status` may say more.", http.StatusInternalServerError)
			return
		}
		v, name, code := newView(st, s.now()), name, http.StatusOK
		if !pick(v, r.PathValue("name")) {
			name, code = "missing", http.StatusNotFound
		}
		var b bytes.Buffer
		if err := pages[name].Execute(&b, v); err != nil {
			s.log.Error("status page: rendering failed", "page", name, "err", err)
			http.Error(w, "rendering the page failed; see the log", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(code)
		w.Write(b.Bytes())
	}
}

func (s *Server) read(ctx context.Context) (*Status, error) {
	select {
	case s.one <- struct{}{}:
		defer func() { <-s.one }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	doc, err := s.status(ctx)
	if err != nil {
		return nil, err
	}
	var st Status
	if err := json.Unmarshal(doc, &st); err != nil {
		return nil, fmt.Errorf("the status document: %w", err)
	}
	return &st, nil
}

// Serve serves on ln until ctx ends.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	srv := &http.Server{
		Handler:           s,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      time.Minute,
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(s.log.Handler(), slog.LevelDebug),
	}
	go func() {
		<-ctx.Done()
		shut, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		srv.Shutdown(shut)
	}()
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
