package cli

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/borje/lendisk/internal/alert"
	"github.com/borje/lendisk/internal/web"
)

// setWeb adds [web] listen = addr to n's config file.
func (n *node) setWeb(t *testing.T, addr string) {
	t.Helper()
	f, err := os.OpenFile(n.config, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := fmt.Fprintf(f, "\n[web]\nlisten = %q\n", addr); err != nil {
		t.Fatal(err)
	}
}

// OPS-9 (#122): every field the page reads is one `status --json` has,
// by the same name and type, so the page cannot show an empty value for
// one that was misspelt or changed.
func TestThePageReadsFieldsStatusHas(t *testing.T) {
	parallel(t, 0)
	fields := func(t reflect.Type) map[string]reflect.Type {
		out := map[string]reflect.Type{}
		for i := range t.NumField() {
			name, _, _ := strings.Cut(t.Field(i).Tag.Get("json"), ",")
			out[name] = t.Field(i).Type
		}
		return out
	}
	seen := 0
	var same func(path string, page, status reflect.Type)
	same = func(path string, page, status reflect.Type) {
		for page.Kind() == reflect.Pointer {
			page = page.Elem()
		}
		for status.Kind() == reflect.Pointer {
			status = status.Elem()
		}
		if page.Kind() != status.Kind() {
			t.Errorf("%s: the page reads a %s, status has a %s", path, page.Kind(), status.Kind())
			return
		}
		seen++
		switch page.Kind() {
		case reflect.Slice, reflect.Map:
			same(path+"[]", page.Elem(), status.Elem())
		case reflect.Struct:
			has := fields(status)
			for name, ft := range fields(page) {
				if st, ok := has[name]; ok {
					same(path+"."+name, ft, st)
				} else {
					t.Errorf("%s.%s: status --json has no such field", path, name)
				}
			}
		}
	}
	same("", reflect.TypeFor[web.Status](), reflect.TypeFor[Status]())
	if seen < 100 {
		t.Errorf("only %d fields compared", seen)
	}
}

// OPS-9 (#122): each alert there is has a title of its own on the page.
func TestThePageNamesEveryAlert(t *testing.T) {
	parallel(t, 0)
	for _, k := range alert.Kinds() {
		if web.Title(k) == "" {
			t.Errorf("the status page has no title for alert %s", k)
		}
	}
}

// OPS-9, SEC-3 (#122): a serving node's page shows the state `status
// --json` reports, answers only for loopback names, and no page holds
// the bucket's credential; status says where the page is.
func TestTheStatusPageAgreesWithStatus(t *testing.T) {
	serving(t, 0)
	n := newNode(t)
	n.mustInit(t)
	c := n.addBucket(t, "laptop", "restic")
	friend := befriendDirect(t, n, 80<<30, 1)[0]
	addr := freeAddr(t, "127.0.0.1")
	n.setWeb(t, addr)
	d := n.serve(t)
	if _, err := s3client(d.addr, c).PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String("laptop"),
		Key: aws.String("data/00/00aa"), Body: strings.NewReader("some data")}); err != nil {
		t.Fatal(err)
	}
	get := func(path string) string {
		t.Helper()
		res, err := http.Get("http://" + addr + path)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		if res.StatusCode != 200 {
			t.Fatalf("%s: %d %s", path, res.StatusCode, b)
		}
		return string(b)
	}
	st := n.status()
	if st.Endpoint.Web != "http://"+addr+"/" {
		t.Errorf("status says the page is at %q", st.Endpoint.Web)
	}
	if _, text, _ := n.run("", "", "status"); !strings.Contains(text, "Web:     http://"+addr+"/") {
		t.Errorf("status does not print where the page is:\n%s", text)
	}
	if len(st.Buckets) != 1 || st.Buckets[0].Offsite.Complete || len(st.Places) != 1 {
		t.Fatalf("status = %+v", st)
	}
	var all strings.Builder
	for path, wants := range map[string][]string{
		"/":                 {"laptop is not fully offsite yet", friend[:8], "of 80.0 GiB"},
		"/bucket/laptop":    {"restic", "Copies of each object</dt><dd>" + fmt.Sprint(st.Buckets[0].Copies)},
		"/friend/" + friend: {friend, "0 B of 80.0 GiB"},
		"/node":             {st.Node.ID, st.Node.Address, st.Versions.Versitygw, st.Version},
		"/static/app.js":    {"location.reload"},
	} {
		body := get(path)
		all.WriteString(body)
		for _, w := range wants {
			if !strings.Contains(body, w) {
				t.Errorf("%s lacks %q:\n%s", path, w, body)
			}
		}
	}
	for _, a := range st.Alerts {
		if !strings.Contains(all.String(), web.Title(a.Kind)) {
			t.Errorf("the page lacks alert %s", a.Kind)
		}
	}
	for what, secret := range map[string]string{"secret key": c.secret, "access key": c.access} {
		if secret == "" || strings.Contains(all.String(), secret) {
			t.Errorf("the bucket's %s is on the page, or unknown (%q)", what, secret)
		}
	}
	r, _ := http.NewRequest("GET", "http://"+addr+"/", nil)
	r.Host = "evil.example"
	res, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusForbidden {
		t.Errorf("a request naming another host: %d", res.StatusCode)
	}
}

// OPS-9, OPS-6 (#122): the page is off unless its address is set.
func TestNoStatusPageUnlessConfigured(t *testing.T) {
	parallel(t, 0)
	n := newNode(t)
	n.mustInit(t)
	if st := n.status(); st.Endpoint.Web != "" {
		t.Errorf("status names a page at %q", st.Endpoint.Web)
	}
	code, _, e := n.run("", "", "serve", "LENDISK_WEB_LISTEN=192.168.1.10:9102")
	if code == 0 || !strings.Contains(e, "web.listen") || !strings.Contains(e, "loopback") {
		t.Errorf("serve with a network address for the page: %d %s", code, e)
	}
}
