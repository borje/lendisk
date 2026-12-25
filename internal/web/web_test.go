package web

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"
)

var now = time.Date(2026, 12, 25, 14, 32, 0, 0, time.UTC)

const (
	friendA = "q7f3mzkap2w5xn4hsd6tybarvc2lm2c5vtx7rnq4hw3zksb6jdyfgp2a"
	friendB = "hx2vn5tjr7kd3qmw6bzp4sfyc5gam2c5vtx7rnq4hw3zksb6jdyfgp2a"
	former  = "m3tz6wqar7kd3qmw6bzp4sfyc5gam2c5vtx7rnq4hw3zksb6jdyfgp2a"
)

// attention is a node with work to do: a bucket still sending, a friend
// that does not answer and one whose quota is almost used.
const attention = `{"version":"v9.9.9",
"node":{"id":"k4wqasdh2n7xv5tbm3yczr6plfagm2c5vtx7rnq4hw3zksb6jdyfgp2a","address":"tcnodeaddress"},
"endpoint":{"s3":"http://127.0.0.1:9000","listen":[{"url":"http://192.168.1.10:9000","plaintext":true}]},
"versions":{"versitygw":"v1.10.0","tailcat":"v0.7.1"},
"buckets":[
 {"name":"laptop","profile":"restic","copies":2,"queue":{"objects":100,"bytes":55941529600},
  "replacing":{"queued":126,"queued_bytes":966367641},
  "offsite":{"complete":false,"latest":9,"snapshot":{"captured_at":"2026-12-24T03:11:00Z","offsite":true},
   "latest_snapshot":{"captured_at":"2026-12-25T03:12:00Z","offsite":false},"waiting":{"objects":126,"bytes":966367641}},
  "replicas":[{"peer":"` + friendA + `","last_verified":"2026-12-25T09:32:00Z","last_full_at":"2026-12-20T09:32:00Z"},
   {"peer":"` + friendB + `","last_verified":"2026-12-22T09:32:00Z"},{"peer":"overflow:b2-spare"}]},
 {"name":"photos","profile":"kopia","copies":2,"queue":{"objects":50,"bytes":32641751450},
  "offsite":{"complete":true,"latest":8,"snapshot":{"captured_at":"2026-12-24T22:40:00Z","offsite":true},
   "latest_snapshot":{"captured_at":"2026-12-24T22:40:00Z","offsite":true}}}],
"places":[
 {"place":"` + friendA + `","kind":"friend","state":"ok","last_ok":"2026-12-25T14:30:00Z","path":"relayed","path_relay":"fra"},
 {"place":"` + friendB + `","kind":"friend","state":"retrying","detail":"dial timed out","last_ok":"2026-12-22T14:00:00Z",
  "queue":{"objects":1214,"bytes":1717986918},"lag_seconds":259200},
 {"place":"b2-spare","kind":"overflow","state":"ok"}],
"alerts":[
 {"kind":"friend_unreachable","subject":"` + friendB + `","message":"friend B has not answered","raised_at":"2026-12-23T14:00:00Z"},
 {"kind":"quota_high","subject":"` + friendA + `","message":"this node uses 91% of its quota","raised_at":"2026-12-25T01:00:00Z"}],
"manifest":{"version":43,"friends":2,"pending":[{"peer":"` + friendB + `"}]},
"lending":{"max_total":214748364800,"numbers":171798691840},
"bitrot":{"cycle_started":"2026-12-20T00:00:00Z","objects":18204,"rotten":[]},
"capacity":{"repository_size":88583700480,"protectable":126916283597,"local_copy":88583281050,
 "friends":[{"peer":"` + friendA + `","quota":85899345920,"use_there":78812649881,"use_here":44775034060},
  {"peer":"` + friendB + `","quota":85899345920,"use_there":47459388620,"use_here":70866960384}],
 "overflow":[{"name":"b2-spare","max_bytes":53687091200,"use":1288490188,"endpoint":"https://s3.example.net","bucket":"spare",
  "price_per_gb":0.006,"monthly_cost":0.01,"retention":"client-side"}]}}`

const empty = `{"node":{"id":"k4wqasdh"},"buckets":[],"places":[],"alerts":[]}`

func server(doc string) *Server {
	return New(func(context.Context) ([]byte, error) { return []byte(doc), nil },
		func() time.Time { return now }, slog.New(slog.DiscardHandler))
}

func ask(s http.Handler, method, host, path string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, "http://"+host+path, nil)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func get(t *testing.T, doc, path string) string {
	t.Helper()
	w := ask(server(doc), "GET", "127.0.0.1:9102", path)
	if w.Code != 200 {
		t.Fatalf("GET %s: %d %s", path, w.Code, w.Body)
	}
	return w.Body.String()
}

func wantAll(t *testing.T, body string, wants ...string) {
	t.Helper()
	for _, s := range wants {
		if !strings.Contains(body, s) {
			t.Errorf("the page lacks %q:\n%s", s, body)
		}
	}
}

// OPS-9: only requests addressed to this machine are answered, so a
// website whose name points here (DNS rebinding) reads nothing.
func TestOnlyLoopbackHostsAreAnswered(t *testing.T) {
	s := server(attention)
	for _, h := range []string{"127.0.0.1:9102", "127.0.0.1", "127.0.0.2:80", "[::1]:9102", "[::1]", "localhost:19102", "LOCALHOST"} {
		for _, p := range []string{"/", "/static/style.css"} {
			if w := ask(s, "GET", h, p); w.Code != 200 {
				t.Errorf("host %s %s: %d", h, p, w.Code)
			}
		}
	}
	for _, h := range []string{"evil.example:9102", "192.168.1.10:9102", "127.0.0.1.evil.example", "localhost.evil.example:9102",
		"0.0.0.0:9102", "[::]:9102", "nas.local"} {
		for _, p := range []string{"/", "/static/style.css", "/nothing"} {
			if w := ask(s, "GET", h, p); w.Code != http.StatusForbidden || strings.Contains(w.Body.String(), "laptop") {
				t.Errorf("host %s %s: %d %s", h, p, w.Code, w.Body)
			}
		}
	}
	r := httptest.NewRequest("GET", "/", nil)
	r.Host = ""
	w := httptest.NewRecorder()
	if s.ServeHTTP(w, r); w.Code != http.StatusForbidden {
		t.Errorf("no host: %d", w.Code)
	}
}

// OPS-9: the page changes nothing: only GET and HEAD are accepted, and a
// refused request does not even read the status.
func TestOnlyReadsAreAccepted(t *testing.T) {
	reads := 0
	s := New(func(context.Context) ([]byte, error) { reads++; return []byte(attention), nil }, nil, slog.New(slog.DiscardHandler))
	for _, m := range []string{"POST", "PUT", "PATCH", "DELETE", "OPTIONS"} {
		for _, p := range []string{"/", "/bucket/laptop", "/friend/" + friendA, "/overflow/b2-spare", "/node", "/static/app.js"} {
			if w := ask(s, m, "127.0.0.1", p); w.Code != http.StatusMethodNotAllowed {
				t.Errorf("%s %s: %d", m, p, w.Code)
			}
		}
	}
	if reads != 0 {
		t.Errorf("refused requests read the status %d times", reads)
	}
	if w := ask(s, "HEAD", "127.0.0.1", "/"); w.Code != 200 {
		t.Errorf("HEAD: %d", w.Code)
	}
}

// OPS-9: the page loads nothing from another host, runs nothing inline
// (so the policy may forbid it) and cannot be framed.
func TestThePageLoadsOnlyItsOwnFiles(t *testing.T) {
	s := server(attention)
	refs := regexp.MustCompile(`(?:href|src|action|data)="([^"]*)"`)
	for _, p := range []string{"/", "/bucket/laptop", "/friend/" + friendA, "/overflow/b2-spare", "/node", "/static/style.css", "/static/app.js"} {
		w := ask(s, "GET", "127.0.0.1", p)
		if w.Code != 200 {
			t.Fatalf("%s: %d", p, w.Code)
		}
		c := w.Header().Get("Content-Security-Policy")
		for _, d := range []string{"default-src 'none'", "frame-ancestors 'none'", "form-action 'none'", "script-src 'self'"} {
			if !strings.Contains(c, d) {
				t.Errorf("%s: policy %q lacks %s", p, c, d)
			}
		}
		if strings.Contains(c, "unsafe") || w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("X-Content-Type-Options") != "nosniff" {
			t.Errorf("%s: headers %v", p, w.Header())
		}
		body := w.Body.String()
		for _, m := range refs.FindAllStringSubmatch(body, -1) {
			if !strings.HasPrefix(m[1], "/") || strings.HasPrefix(m[1], "//") {
				t.Errorf("%s refers to %s", p, m[1])
			}
		}
		if strings.Contains(body, "style=") || strings.Contains(body, "<style") || strings.Contains(body, "url(") || strings.Contains(body, "@import") {
			t.Errorf("%s has inline style or loads a file", p)
		}
	}
}

// OPS-9: the overview says first whether the backups are offsite, then
// shows each alert, bucket and friend; the list marks what is wrong.
func TestTheOverviewSaysWhatNeedsAttention(t *testing.T) {
	body := get(t, attention, "/")
	wantAll(t, body, "<h1>laptop is not fully offsite yet</h1>",
		"the snapshot from 11 hours ago still lacks copies of 126 objects (921.6 MiB)", "The one from 35 hours ago is safe.",
		"A friend does not answer", "friend B has not answered", "A quota is almost used up",
		"<code tabindex=\"0\">lendisk peer quota "+friendA+" 120G</code>",
		"73.4 GiB of 80.0 GiB", "1,214 objects, 1.6 GiB", "oldest waited 3 days",
		"82.5 GiB of 118.2 GiB", "126 copies (921.6 MiB) to be sent",
		`<span class="mark warn"><span aria-hidden="true">▲</span> 91% used</span>`,
		`<span class="mark bad"><span aria-hidden="true">▲</span> Not answering</span>`,
		`href="/bucket/laptop"`, `href="/friend/`+friendA+`"`, `href="/overflow/b2-spare"`)
	if strings.Contains(body, "Also going on") {
		t.Error("the overview shows rare events when there are none")
	}
}

// OPS-9: every entry of the list has its own address and works without a
// script; one that is gone is a 404 with a way back.
func TestEachEntryHasItsOwnPage(t *testing.T) {
	wantAll(t, get(t, attention, "/bucket/laptop"), "<h1>laptop</h1>", `aria-current="page"`, "Verified at q7f3mzka", "5 hours ago",
		"every object checked whole 5 days ago", "Verified at b2-spare", "Not yet")
	wantAll(t, get(t, attention, "/friend/"+friendB), "<h1>Friend hx2vn5tj</h1>", friendB, "A friend does not answer", "dial timed out", "3 days ago")
	wantAll(t, get(t, attention, "/friend/"+friendA), "relayed via fra", "laptop verified")
	wantAll(t, get(t, attention, "/overflow/b2-spare"), "1.2 GiB of 50.0 GiB", "0.01 a month", "Not set up", "Held by this node")
	wantAll(t, get(t, attention, "/node"), "tcnodeaddress", "http://192.168.1.10:9000, plaintext", "Not yet at 1 of 2 friends (version 43)",
		"18,204 objects checked this cycle, none damaged now", "lendisk v9.9.9, versitygw v1.10.0, tailcat v0.7.1")
	for _, p := range []string{"/bucket/none", "/friend/none", "/overflow/none"} {
		w := ask(server(attention), "GET", "127.0.0.1", p)
		if w.Code != 404 || !strings.Contains(w.Body.String(), "See the overview") {
			t.Errorf("%s: %d %s", p, w.Code, w.Body)
		}
	}
	if w := ask(server(attention), "GET", "127.0.0.1", "/nothing"); w.Code != 404 {
		t.Errorf("/nothing: %d", w.Code)
	}
}

func TestANewNodeShowsHowToStart(t *testing.T) {
	body := get(t, empty, "/")
	wantAll(t, body, "<h1>Nothing is backed up yet</h1>", "lendisk bucket add laptop --profile restic", "lendisk invite --quota 80G")
	for _, s := range []string{"<table", "Room", "Friends"} {
		if strings.Contains(body, s) {
			t.Errorf("a new node's page has %q", s)
		}
	}
}

func TestBucketsNotWrittenToAreNotCalledOffsite(t *testing.T) {
	body := get(t, `{"buckets":[{"name":"laptop","offsite":{"complete":true,"latest":0}}]}`, "/")
	wantAll(t, body, "<h1>Nothing is backed up yet</h1>", "Empty")
	if strings.Contains(body, "All your backups are offsite") {
		t.Error("an empty bucket is called offsite")
	}
}

// OPS-9: recovery, seeds and ended friendships are shown while they
// last, and what a friend refused is on its entry.
func TestRareStatesAreShown(t *testing.T) {
	doc := `{"buckets":[{"name":"laptop","copies":2,"offsite":{"complete":true,"latest":3}}],
"places":[{"place":"` + friendA + `","kind":"friend","state":"ok","refused":3},{"place":"` + former + `","kind":"friend","removed":true}],
"alerts":[{"kind":"place_refused","subject":"` + friendA + `","message":"refused 3 objects for good","raised_at":"2026-12-25T01:00:00Z"}],
"recovery":{"pending":[{"place":"` + friendB + `","bucket":"laptop","error":"no answer"}],
 "conflicts":[{"bucket":"laptop","key":"keys/4be1","reason":"two versions","places":{"` + friendA + `":"aa","` + friendB + `":"bb"}}],
 "newest":[{"bucket":"laptop","key":"config","sha256":"aa","reason":"newest wins","places":{"` + friendA + `":"aa","` + friendB + `":"bb"}}],
 "unverified":[{"bucket":"laptop","objects":7}],"settle_failed":[{"place":"` + friendA + `","bucket":"laptop","error":"disk full"}]},
"seeds":[{"place":"` + friendA + `","bucket":"laptop","objects":9480,"confirmed":6120,"expires_at":"2027-01-08T14:32:00Z"},
 {"place":"` + friendA + `","bucket":"old","objects":1,"outcome":"confirmed"}],
"former_friends":[{"peer":"` + former + `","removed_at":"2026-12-12T14:32:00Z","notify_error":"no answer","purge_after":"2027-01-11T14:32:00Z"}]}`
	body := get(t, doc, "/")
	wantAll(t, body, "All your backups are offsite", "Also going on", "A friend refused some objects for good", "3 refused",
		"lendisk bucket resolve laptop keys/4be1 "+friendA, "lendisk bucket resolve laptop keys/4be1 "+friendB,
		"lendisk bucket resolve laptop config "+friendB, "a list is not read yet", "7 objects of laptop came from one friend alone",
		"disk full", "6,120 of 9,480 objects confirmed", "in 14 days", "lendisk export --cancel laptop --for "+friendA,
		"Ended friendship: m3tz6wqa", "You ended it 13 days ago", "in 17 days", "It has not been told yet: no answer")
	if strings.Contains(body, "lendisk bucket resolve laptop config "+friendA) {
		t.Error("the version in use is offered as another")
	}
	if strings.Contains(body, "/friend/"+former) {
		t.Error("a former friend is listed among the friends")
	}
}

// A key, an error or a message may come from a friend's node: none of it
// is markup, and a command to copy cannot carry another.
func TestAHostileNameIsNeitherMarkupNorACommand(t *testing.T) {
	doc := func(key string) string {
		k, _ := json.Marshal(key)
		return `{"buckets":[{"name":"laptop","offsite":{"complete":true,"latest":3}}],
"places":[{"place":"` + friendA + `","kind":"friend","state":"retrying","detail":"<img src=x onerror=alert(1)>"}],
"alerts":[{"kind":"key_changed","subject":"laptop","message":"<script>alert(1)</script>"}],
"recovery":{"conflicts":[{"bucket":"laptop","key":` + string(k) + `,"reason":"<b>x</b>","places":{"` + friendA + `":"aa"}}]}}`
	}
	for _, p := range []string{"/", "/friend/" + friendA, "/bucket/laptop"} {
		body := get(t, doc(`"><script>x</script>`), p)
		for _, s := range []string{"<script>", "<img", "<b>"} {
			if strings.Contains(body, s) {
				t.Errorf("%s: %q reached the page as markup", p, s)
			}
		}
	}
	for key, want := range map[string]string{
		"a; rm -rf ~":  "lendisk bucket resolve laptop 'a; rm -rf ~' " + friendA,
		"it's $(id)":   `lendisk bucket resolve laptop 'it'\''s $(id)' ` + friendA,
		"=ls":          "lendisk bucket resolve laptop '=ls' " + friendA,
		"a\nrm -rf ~":  "",
		"a\u202eb":     "",
		"--data-dir=x": "",
	} {
		var st Status
		if err := json.Unmarshal([]byte(doc(key)), &st); err != nil {
			t.Fatal(err)
		}
		got := strings.Join(newView(&st, now).Events[0].Commands, "|")
		if got != want {
			t.Errorf("key %q: command %q, want %q", key, got, want)
		}
	}
}

// A failure to read the status is an error, not an empty page that would
// look like a node with nothing to say.
func TestAFailedReadIsAnError(t *testing.T) {
	s := New(func(context.Context) ([]byte, error) { return nil, errors.New("database is locked") }, nil, slog.New(slog.DiscardHandler))
	w := ask(s, "GET", "127.0.0.1", "/")
	b, _ := io.ReadAll(w.Body)
	if w.Code != 500 || !strings.Contains(string(b), "database is locked") || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/plain") {
		t.Errorf("%d %s: %s", w.Code, w.Header().Get("Content-Type"), b)
	}
}
