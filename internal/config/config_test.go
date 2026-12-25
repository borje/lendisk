package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/spf13/pflag"

	"github.com/borje/lendisk/internal/identity"
	"github.com/borje/lendisk/internal/pace"
)

func env(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func writeFile(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "lendisk.toml")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// load resolves a command line and environment; an argument
// "LENDISK_X=value" is a variable, added to e.
func load(t *testing.T, args []string, e map[string]string) (*Loaded, error) {
	t.Helper()
	fs := pflag.NewFlagSet("t", pflag.ContinueOnError)
	f := RegisterFlags(fs)
	f.StorePathFlag(fs)
	vars, flags := map[string]string{}, []string{}
	for k, v := range e {
		vars[k] = v
	}
	for _, a := range args {
		if k, v, ok := strings.Cut(a, "="); ok && strings.HasPrefix(k, "LENDISK_") {
			vars[k] = v
			continue
		}
		flags = append(flags, a)
	}
	if err := fs.Parse(flags); err != nil {
		t.Fatal(err)
	}
	return f.Load(env(vars))
}

// TestOnlyWhereANodeIsAndHowItLogsAreFlags is OPS-6's closed list of
// flags.
func TestOnlyWhereANodeIsAndHowItLogsAreFlags(t *testing.T) {
	fs := pflag.NewFlagSet("t", pflag.ContinueOnError)
	f := RegisterFlags(fs)
	names := func() (out []string) {
		fs.VisitAll(func(f *pflag.Flag) { out = append(out, f.Name) })
		return out
	}
	if got, want := names(), []string{"config", "data-dir", "log-format", "log-level"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("every command's flags %v, want %v", got, want)
	}
	f.StorePathFlag(fs)
	if got, want := names(), []string{"config", "data-dir", "log-format", "log-level", "store-path"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("a store command's flags %v, want %v", got, want)
	}
	l, err := load(t, []string{"--store-path", "/srv/flag", "LENDISK_STORE_PATH=/srv/env"}, nil)
	if err != nil || l.StorePath() != "/srv/flag" {
		t.Fatalf("--store-path over the variable: %v", err)
	}
}

// A file naming a store other than plain files is refused, not warned
// about: its backups would go elsewhere than the user said. Settings
// that are gone are only reported.
func TestAFileNamingAnotherStoreIsRefused(t *testing.T) {
	_, err := load(t, []string{"--config", writeFile(t, "[store]\nbackend = \"s3\"\n")}, nil)
	if err == nil || !strings.Contains(err.Error(), "store.backend") {
		t.Fatalf("backend s3: %v", err)
	}
	l, err := load(t, []string{"--config", writeFile(t, "[store]\nbackend = \"posix\"\nreconcile_every = \"6h\"\n"+
		"[replication]\npart_size = \"32M\"\nreroute_after = \"2h\"\n")}, nil)
	want := []string{"replication.part_size", "replication.reroute_after", "store.backend", "store.reconcile_every"}
	if err != nil || !reflect.DeepEqual(l.Unknown, want) {
		t.Fatalf("settings that are gone: %v, unknown %v", err, l.Unknown)
	}
}

// OPS-6: the first config file holds each setting that is not at its
// default, reads back as the same configuration, and leaves out what may
// be a secret.
func TestInitialFileReadsBackAsTheSameSettings(t *testing.T) {
	peer := identity.NodeID{1}.String()
	l, err := load(t, []string{"--config", filepath.Join(t.TempDir(), "none.toml"), "--data-dir", "/srv/a \"b\"\\c", "--store-path", "/srv/store",
		"LENDISK_ENDPOINT_LOOPBACK=127.0.0.1:9100",
		"LENDISK_ENDPOINT_LISTEN=address=192.168.1.10:9000,tls=off;interface=eth0,port=9000",
		"LENDISK_RELAYS_LIST=host=relay.example,stun_port=-1", "LENDISK_RELAYS_ACCEPT_PEER_HINTS=true",
		"LENDISK_RELAYS_TAILSCALE_BOOTSTRAP=false", "LENDISK_TUNNEL_PORT=41641",
		"LENDISK_REPLICATION_COPIES=3", "LENDISK_REPLICATION_PEER_LIMIT=peer=" + peer + ",upload=1M",
		"LENDISK_STORE_BITROT_READ_LIMIT=", "LENDISK_ALERTS_WEBHOOK=https://ntfy.example/s3cr3t"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	body, unsaved, err := l.InitialFile(map[string]string{"replication.copies": "why three"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(body, "s3cr3t") || !reflect.DeepEqual(unsaved, []string{"LENDISK_ALERTS_WEBHOOK"}) {
		t.Fatalf("unsaved %v:\n%s", unsaved, body)
	}
	if !strings.Contains(body, "# why three\ncopies = 3\n") || strings.Contains(body, "max_total") || strings.Contains(body, "[verify]") {
		t.Fatalf("file:\n%s", body)
	}
	back, err := load(t, []string{"--config", writeFile(t, body)}, nil)
	if err != nil {
		t.Fatalf("%v\n%s", err, body)
	}
	want := l.Config
	want.Alerts.Webhook = ""
	if !reflect.DeepEqual(back.Config, want) || len(back.Unknown) != 0 {
		t.Fatalf("read back %+v\nwant %+v\n%s", back.Config, want, body)
	}
}

// TestEverySettingHasAVariable is OPS-6's rule, enforced on every field
// any later change adds to Config.
func TestEverySettingHasAVariable(t *testing.T) {
	ss := settings()
	if len(ss) == 0 {
		t.Fatal("no settings found")
	}
	seenEnv := map[string]string{}
	for _, s := range ss {
		if s.help == "" {
			t.Errorf("%s has no help tag", s.key)
		}
		if prev, dup := seenEnv[s.Env()]; dup {
			t.Errorf("%s and %s share env var %s", prev, s.key, s.Env())
		}
		seenEnv[s.Env()] = s.key
		f := reflect.TypeOf(Config{}).FieldByIndex(s.field)
		switch {
		case f.Type.Kind() == reflect.String:
		case f.Type.Kind() == reflect.Slice && f.Type.Elem().Kind() == reflect.Struct:
			// An array of tables: one variable,
			// entries in the compact form parseList reads.
			if !s.list {
				t.Errorf("%s is a list but not registered as one", s.key)
			}
			for i := 0; i < f.Type.Elem().NumField(); i++ {
				ef := f.Type.Elem().Field(i)
				if k := ef.Type.Kind(); k != reflect.String && k != reflect.Int {
					t.Errorf("%s.%s is %s; the compact form handles strings and ints only, extend it", s.key, ef.Tag.Get("toml"), ef.Type)
				}
			}
		default:
			t.Errorf("%s is %s; the loader handles strings and arrays of tables only, extend it", s.key, f.Type)
		}
	}
}

func TestSettingFlagAndEnvNamesFollowTheKey(t *testing.T) {
	for _, s := range settings() {
		if s.key == "log.level" {
			if s.Flag() != "log-level" || s.Env() != "LENDISK_LOG_LEVEL" {
				t.Fatalf("got %s %s", s.Flag(), s.Env())
			}
			return
		}
	}
	t.Fatal("log.level not found")
}

func TestDefaultsWhenFileMissing(t *testing.T) {
	l, err := load(t, []string{"--config", filepath.Join(t.TempDir(), "none.toml")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if l.FileExists || l.Role != "full" || l.DataDir != "/var/lib/lendisk" || l.Log.Level != "info" {
		t.Fatalf("defaults wrong: %+v", l)
	}
}

func TestFlagOverEnvOverFileOverDefault(t *testing.T) {
	p := writeFile(t, "role = \"lender\"\n[log]\nlevel = \"warn\"\nformat = \"json\"\n")
	e := map[string]string{EnvConfig: p, "LENDISK_LOG_LEVEL": "error", "LENDISK_LOG_FORMAT": "text"}
	l, err := load(t, []string{"--log-format", "json"}, e)
	if err != nil {
		t.Fatal(err)
	}
	if l.Path != p || !l.FileExists {
		t.Fatalf("config path from env not used: %s", l.Path)
	}
	if l.Role != "lender" { // file over default
		t.Errorf("role %q", l.Role)
	}
	if l.Log.Level != "error" { // env over file
		t.Errorf("level %q", l.Log.Level)
	}
	if l.Log.Format != "json" { // flag over env
		t.Errorf("format %q", l.Log.Format)
	}
	if l.ConfigDir() != filepath.Dir(p) {
		t.Errorf("config dir %s", l.ConfigDir())
	}
}

func TestInvalidSettingsAndSyntaxRefused(t *testing.T) {
	cases := []string{
		`role = "borrower"`,
		"[log]\nlevel = \"loud\"",
		`data_dir = "relative/path"`,
	}
	for _, c := range cases {
		if _, err := load(t, []string{"--config", writeFile(t, c)}, nil); err == nil {
			t.Errorf("accepted %q", c)
		}
	}
	if _, err := load(t, []string{"--config", writeFile(t, "role = ")}, nil); err == nil ||
		!strings.Contains(err.Error(), "reading") {
		t.Errorf("syntax error not reported: %v", err)
	}
}

func TestUnknownKeysReported(t *testing.T) {
	p := writeFile(t, "role = \"full\"\n[store]\nengine = \"x\"\n")
	l, err := load(t, []string{"--config", p}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(l.Unknown) != 1 || l.Unknown[0] != "store.engine" {
		t.Fatalf("unknown = %v", l.Unknown)
	}
}

// EP-14 (#8): the store reconciler's delete limit is a setting, 10% by
// default.
func TestReconcileSettings(t *testing.T) {
	none := filepath.Join(t.TempDir(), "none.toml")
	l, err := load(t, []string{"--config", none}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if l.Store.ReconcileDeleteLimit.Int() != 10 {
		t.Fatalf("default %v", l.Store.ReconcileDeleteLimit)
	}
	l, err = load(t, []string{"--config", writeFile(t, "[store]\nreconcile_delete_limit = 25\n")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if l.Store.ReconcileDeleteLimit.Int() != 25 {
		t.Fatalf("from the file %v", l.Store.ReconcileDeleteLimit)
	}
	for _, bad := range [][]string{{"LENDISK_STORE_RECONCILE_DELETE_LIMIT=0"}, {"LENDISK_STORE_RECONCILE_DELETE_LIMIT=101"}, {"LENDISK_STORE_RECONCILE_DELETE_LIMIT=5%"}} {
		if _, err := load(t, append([]string{"--config", none}, bad...), nil); err == nil {
			t.Errorf("accepted %v", bad)
		}
	}
}

// VER-1a (#105): the rolling full check's cycle is 30 days by default,
// given in days or as a duration, by file or environment, and
// from a day to a year.
func TestFullCycleSetting(t *testing.T) {
	none := filepath.Join(t.TempDir(), "none.toml")
	l, err := load(t, []string{"--config", none}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if l.FullCycle() != 30*24*time.Hour {
		t.Fatalf("default %v", l.FullCycle())
	}
	l, err = load(t, []string{"--config", writeFile(t, "[verify]\nfull_cycle = \"7d\"\n")}, nil)
	if err != nil || l.FullCycle() != 7*24*time.Hour {
		t.Fatalf("from the file %v %v", l.FullCycle(), err)
	}
	l, err = load(t, []string{"--config", none}, map[string]string{"LENDISK_VERIFY_FULL_CYCLE": "365d"})
	if err != nil || l.FullCycle() != 365*24*time.Hour {
		t.Fatalf("from the environment %v %v", l.FullCycle(), err)
	}
	for _, bad := range []string{"0", "0d", "12h", "366d", "monthly", "-1d", ""} {
		if _, err := load(t, []string{"--config", none, "LENDISK_VERIFY_FULL_CYCLE=" + bad}, nil); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

// VER-5 (#31): the bit-rot sample is a percentage of the stored bytes a
// week, 0.1 (VER-5's least) by default and never below it, and its
// disk reads are paced, 8M a second by default; empty is no limit.
func TestBitrotSettings(t *testing.T) {
	none := filepath.Join(t.TempDir(), "none.toml")
	l, err := load(t, []string{"--config", none}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if l.BitrotSample() != 0.1 || l.Pace().Scrub != 8<<20 {
		t.Fatalf("defaults %v %d", l.BitrotSample(), l.Pace().Scrub)
	}
	l, err = load(t, []string{"--config", writeFile(t, "[store]\nbitrot_sample = \"2.5\"\nbitrot_read_limit = \"1M\"\n")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if l.BitrotSample() != 2.5 || l.Pace().Scrub != 1<<20 {
		t.Fatalf("from the file %v %d", l.BitrotSample(), l.Pace().Scrub)
	}
	l, err = load(t, []string{"--config", none, "LENDISK_STORE_BITROT_READ_LIMIT="}, map[string]string{"LENDISK_STORE_BITROT_SAMPLE": "100"})
	if err != nil {
		t.Fatal(err)
	}
	if l.BitrotSample() != 100 || l.Pace().Scrub != 0 {
		t.Fatalf("from the environment %v %d", l.BitrotSample(), l.Pace().Scrub)
	}
	for _, bad := range [][]string{{"LENDISK_STORE_BITROT_SAMPLE=0.05"}, {"LENDISK_STORE_BITROT_SAMPLE=0"},
		{"LENDISK_STORE_BITROT_SAMPLE=101"}, {"LENDISK_STORE_BITROT_SAMPLE=1%"}, {"LENDISK_STORE_BITROT_SAMPLE=NaN"},
		{"LENDISK_STORE_BITROT_READ_LIMIT=10K"}, {"LENDISK_STORE_BITROT_READ_LIMIT=fast"}} {
		if _, err := load(t, append([]string{"--config", none}, bad...), nil); err == nil {
			t.Errorf("accepted %v", bad)
		}
	}
}

// VER-2 (#39): the overflow sample is a percentage of each target's
// bytes a week, 0.1 by default.
func TestOverflowSampleSetting(t *testing.T) {
	none := filepath.Join(t.TempDir(), "none.toml")
	l, err := load(t, []string{"--config", none}, nil)
	if err != nil || l.OverflowSample() != 0.1 {
		t.Fatalf("default %v, %v", l.OverflowSample(), err)
	}
	l, err = load(t, []string{"--config", none}, map[string]string{"LENDISK_REPLICATION_OVERFLOW_SAMPLE": "2"})
	if err != nil || l.OverflowSample() != 2 {
		t.Fatalf("from the environment %v, %v", l.OverflowSample(), err)
	}
	for _, bad := range []string{"0", "-1", "101", "1%"} {
		if _, err := load(t, []string{"--config", none, "LENDISK_REPLICATION_OVERFLOW_SAMPLE=" + bad}, nil); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestStoreAndEndpointSettings(t *testing.T) {
	l, err := load(t, []string{"--config", filepath.Join(t.TempDir(), "none.toml"), "--data-dir", "/srv/l"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if l.StorePath() != "/srv/l/store" || l.Endpoint.Loopback != "127.0.0.1:9000" || l.Store.FreeSpaceFloor != "5%" {
		t.Fatalf("defaults: %s %s %s", l.StorePath(), l.Endpoint.Loopback, l.Store.FreeSpaceFloor)
	}
	// EP-5: the loopback setting can never name a network address.
	for _, bad := range []string{"0.0.0.0:9000", "192.168.1.10:9000", ":9000", "[::]:9000", "127.0.0.1"} {
		if _, err := load(t, []string{"--config", filepath.Join(t.TempDir(), "x.toml"), "LENDISK_ENDPOINT_LOOPBACK=" + bad}, nil); err == nil {
			t.Errorf("accepted endpoint.loopback %q", bad)
		}
	}
	for _, good := range []string{"127.0.0.1:0", "[::1]:9000", "localhost:9001"} {
		if _, err := load(t, []string{"--config", filepath.Join(t.TempDir(), "x.toml"), "LENDISK_ENDPOINT_LOOPBACK=" + good}, nil); err != nil {
			t.Errorf("refused endpoint.loopback %q: %v", good, err)
		}
	}
}

func TestFloorParsesPercentOrSizeAndRefusesNonsense(t *testing.T) {
	cases := map[string]Floor{"5%": {Percent: 5}, "0.5%": {Percent: 0.5}, "20G": {Bytes: 20 << 30}, "512MiB": {Bytes: 512 << 20}, "1000": {Bytes: 1000}}
	for in, want := range cases {
		got, err := ParseFloor(in)
		if err != nil || got != want {
			t.Errorf("ParseFloor(%q) = %+v, %v", in, got, err)
		}
	}
	for _, bad := range []string{"", "x", "101%", "-1%", "5Q"} {
		if _, err := ParseFloor(bad); err == nil {
			t.Errorf("ParseFloor(%q) accepted", bad)
		}
	}
}

// EP-17 and OPS-6: [[endpoint.listen]] from the file, the environment
// and a repeatable flag, each replacing the whole list.
func TestEndpointListenSources(t *testing.T) {
	p := writeFile(t, `
[[endpoint.listen]]
address = "192.168.1.10:9000"

[[endpoint.listen]]
interface = "eth0"
port = 9001
tls = "off"

[[endpoint.listen]]
address = "[fd00::5]:9002"
tls = "files"
cert = "/etc/ssl/nas.crt"
key = "/etc/ssl/nas.key"
`)
	l, err := load(t, []string{"--config", p}, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []Listen{
		{Address: "192.168.1.10:9000", TLS: "generate"},
		{Interface: "eth0", Port: 9001, TLS: "off"},
		{Address: "[fd00::5]:9002", TLS: "files", Cert: "/etc/ssl/nas.crt", Key: "/etc/ssl/nas.key"},
	}
	if !reflect.DeepEqual(l.Endpoint.Listen, want) || len(l.Unknown) != 0 {
		t.Fatalf("file: %+v (unknown %v)", l.Endpoint.Listen, l.Unknown)
	}

	e := map[string]string{"LENDISK_ENDPOINT_LISTEN": "address=192.168.1.11:9000,tls=off; interface=eth1,port=9000"}
	l, err = load(t, []string{"--config", p}, e)
	if err != nil {
		t.Fatal(err)
	}
	want = []Listen{{Address: "192.168.1.11:9000", TLS: "off"}, {Interface: "eth1", Port: 9000, TLS: "generate"}}
	if !reflect.DeepEqual(l.Endpoint.Listen, want) {
		t.Fatalf("env: %+v", l.Endpoint.Listen)
	}

	// An empty variable clears the file's list.
	l, err = load(t, []string{"--config", p}, map[string]string{"LENDISK_ENDPOINT_LISTEN": ""})
	if err != nil || len(l.Endpoint.Listen) != 0 {
		t.Fatalf("empty env: %+v %v", l.Endpoint.Listen, err)
	}
}

// EP-17: wildcards, empty hosts, names and malformed entries are refused
// at load, and so is any entry in the lender-only profile (PEER-9).
func TestEndpointListenRefused(t *testing.T) {
	bad := []string{
		"address=0.0.0.0:9000",
		"address=[::]:9000",
		"address=:9000",
		"address=192.168.1.10",
		"address=nas.local:9000",
		"address=192.168.1.10:0",
		"address=192.168.1.10:9000,port=9000",
		"interface=eth0",
		"interface=eth0,port=70000",
		"interface=eth0,address=192.168.1.10:9000,port=9000",
		"port=9000",
		"address=192.168.1.10:9000,tls=maybe",
		"address=192.168.1.10:9000,tls=files",
		"address=192.168.1.10:9000,tls=files,cert=rel.crt,key=/k",
		"address=192.168.1.10:9000,cert=/c,key=/k",
		"address=192.168.1.10:9000,colour=blue",
		"interface=eth0,port=nine",
		"address",
	}
	for _, b := range bad {
		if _, err := load(t, []string{"--config", filepath.Join(t.TempDir(), "x.toml"), "LENDISK_ENDPOINT_LISTEN=" + b}, nil); err == nil {
			t.Errorf("accepted %q", b)
		}
	}
	_, err := load(t, []string{"--config", filepath.Join(t.TempDir(), "x.toml"), "LENDISK_ROLE=lender",
		"LENDISK_ENDPOINT_LISTEN=address=192.168.1.10:9000"}, nil)
	if err == nil || !strings.Contains(err.Error(), "lender") {
		t.Errorf("lender-only profile accepted endpoint.listen: %v", err)
	}
	for _, good := range []string{"address=192.168.1.10:9000", "address=[fd00::1]:9000,tls=off", "interface=lo,port=9000"} {
		if _, err := load(t, []string{"--config", filepath.Join(t.TempDir(), "x.toml"), "LENDISK_ENDPOINT_LISTEN=" + good}, nil); err != nil {
			t.Errorf("refused %q: %v", good, err)
		}
	}
}

// PEER-9, OPS-4 (#41, #43): the lender-only profile has no metrics
// listener, so metrics.listen is refused at load in the lender role,
// from the file or the environment (Config.Validate); a full
// node takes it. A key no version knows is only reported, in both roles.
func TestLenderOnlyRefusesMetricsSettings(t *testing.T) {
	none := filepath.Join(t.TempDir(), "none.toml")
	for _, c := range []struct {
		args []string
		env  map[string]string
	}{
		{[]string{"--config", writeFile(t, "role = \"lender\"\n[metrics]\nlisten = \"127.0.0.1:9101\"\n")}, nil},
		{[]string{"--config", none}, map[string]string{"LENDISK_ROLE": "lender", "LENDISK_METRICS_LISTEN": "127.0.0.1:9101"}},
	} {
		_, err := load(t, c.args, c.env)
		if err == nil || !strings.Contains(err.Error(), "metrics.listen") || !strings.Contains(err.Error(), "PEER-9") {
			t.Errorf("lender-only profile accepted metrics.listen (%v %v): %v", c.args, c.env, err)
		}
	}
	l, err := load(t, []string{"--config", writeFile(t, "role = \"full\"\n[metrics]\nlisten = \"127.0.0.1:9101\"\n")}, nil)
	if err != nil || l.Metrics.Listen != "127.0.0.1:9101" || len(l.Unknown) != 0 {
		t.Errorf("full node: %v %v", l, err)
	}
	// Empty is no listener, in either role.
	if _, err := load(t, []string{"--config", writeFile(t, "role = \"lender\"\n[metrics]\nlisten = \"\"\n")}, nil); err != nil {
		t.Errorf("lender with metrics off: %v", err)
	}
	for _, role := range []string{"full", "lender"} {
		l, err := load(t, []string{"--config", writeFile(t, "role = \""+role+"\"\n[endpoint]\nmetrics = \"127.0.0.1:9101\"\n")}, nil)
		if err != nil || len(l.Unknown) != 1 {
			t.Errorf("%s node with an unknown metrics key: %v %v", role, l, err)
		}
	}
}

// OPS-4, SEC-8 (#43): metrics are served on loopback only; off by
// default.
func TestMetricsListenLoopbackOnly(t *testing.T) {
	none := filepath.Join(t.TempDir(), "none.toml")
	l, err := load(t, []string{"--config", none}, nil)
	if err != nil || l.Metrics.Listen != "" {
		t.Fatalf("default metrics.listen %q: %v", l.Metrics.Listen, err)
	}
	for _, bad := range []string{"192.168.1.10:9101", "0.0.0.0:9101", "[::]:9101", ":9101", "localhost:9101",
		"example.com:9101", "127.0.0.1", "127.0.0.1:99999", "[fd00::1]:9101"} {
		_, err := load(t, []string{"--config", none, "LENDISK_METRICS_LISTEN=" + bad}, nil)
		if err == nil || !strings.Contains(err.Error(), "metrics.listen") || !strings.Contains(err.Error(), "loopback") {
			t.Errorf("accepted %q: %v", bad, err)
		}
	}
	for _, good := range []string{"127.0.0.1:9101", "127.0.0.2:9101", "[::1]:9101", "127.0.0.1:0"} {
		if _, err := load(t, []string{"--config", none, "LENDISK_METRICS_LISTEN=" + good}, nil); err != nil {
			t.Errorf("refused %q: %v", good, err)
		}
	}
}

// OPS-2, OPS-3 (#13): the [alerts] section, its default threshold, and
// refusals that never echo the webhook, which may hold a secret.
func TestAlertSettings(t *testing.T) {
	none := filepath.Join(t.TempDir(), "none.toml")
	l, err := load(t, []string{"--config", none}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if l.Alerts.Command != "" || l.Alerts.Webhook != "" || l.Alerts.UnreachableAfter != "24h" || l.UnreachableAfter() != 24*time.Hour {
		t.Fatalf("defaults %+v", l.Alerts)
	}
	p := writeFile(t, "[alerts]\ncommand = \"/etc/lendisk/hooks/ntfy.sh\"\nwebhook = \"https://hc-ping.com/uuid\"\nunreachable_after = \"6h\"\n")
	l, err = load(t, []string{"--config", p}, map[string]string{"LENDISK_ALERTS_UNREACHABLE_AFTER": "90m"})
	if err != nil {
		t.Fatal(err)
	}
	if l.Alerts.Command != "/etc/lendisk/hooks/ntfy.sh" || l.Alerts.Webhook != "https://hc-ping.com/uuid" || l.UnreachableAfter() != 90*time.Minute {
		t.Fatalf("alerts %+v", l.Alerts)
	}
	for _, bad := range []string{"0", "-1h", "a day"} {
		if _, err := load(t, []string{"--config", none, "LENDISK_ALERTS_UNREACHABLE_AFTER=" + bad}, nil); err == nil {
			t.Errorf("accepted unreachable_after %q", bad)
		}
	}
	for _, bad := range []string{"hc-ping.com/s3cr3t", "ftp://host/s3cr3t", "https:///s3cr3t"} {
		_, err := load(t, []string{"--config", none, "LENDISK_ALERTS_WEBHOOK=" + bad}, nil)
		if err == nil {
			t.Errorf("accepted webhook %q", bad)
		} else if strings.Contains(err.Error(), "s3cr3t") {
			t.Errorf("the refusal echoes the webhook: %v", err)
		}
	}
}

// EP-6, D6 (#19): the [replication] section: copies for buckets created
// without --copies (a TOML integer), and the placement thresholds.
func TestReplicationSettings(t *testing.T) {
	none := filepath.Join(t.TempDir(), "none.toml")
	l, err := load(t, []string{"--config", none}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if l.Replication.Copies.Int() != 2 || l.ReplaceAfter() != 7*24*time.Hour {
		t.Fatalf("defaults %+v", l.Replication)
	}
	p := writeFile(t, "[replication]\ncopies = 1\nreplace_after = \"72h\"\n")
	l, err = load(t, []string{"--config", p}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if l.Replication.Copies.Int() != 1 || l.ReplaceAfter() != 72*time.Hour {
		t.Fatalf("from the file %+v", l.Replication)
	}
	for _, bad := range [][]string{{"LENDISK_REPLICATION_COPIES=0"}, {"LENDISK_REPLICATION_COPIES=two"},
		{"LENDISK_REPLICATION_REPLACE_AFTER=a week"}} {
		if _, err := load(t, append([]string{"--config", none}, bad...), nil); err == nil {
			t.Errorf("accepted %v", bad)
		}
	}
}

// LEND-1, LEND-8 (#24): lending.max_total caps the sum of the node's
// numbers; unset means no cap beyond the store's floor.
func TestLendingMaxTotal(t *testing.T) {
	none := filepath.Join(t.TempDir(), "none.toml")
	l, err := load(t, []string{"--config", none}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if n, ok := l.MaxTotal(); ok || n != 0 || l.Lending.MaxTotal != "" {
		t.Fatalf("default max_total %q: %d %v", l.Lending.MaxTotal, n, ok)
	}
	p := writeFile(t, "[lending]\nmax_total = \"240G\"\n")
	l, err = load(t, []string{"--config", p}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if n, ok := l.MaxTotal(); !ok || n != 240<<30 {
		t.Fatalf("max_total from the file: %d %v", n, ok)
	}
	l, err = load(t, []string{"--config", p}, map[string]string{"LENDISK_LENDING_MAX_TOTAL": "1T"})
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := l.MaxTotal(); n != 1<<40 {
		t.Fatalf("max_total from the environment: %d", n)
	}
	for _, bad := range []string{"lots", "-1G", "0"} {
		if _, err := load(t, []string{"--config", none, "LENDISK_LENDING_MAX_TOTAL=" + bad}, nil); err == nil {
			t.Errorf("accepted max_total %q", bad)
		}
	}
}

// REPL-6, REPL-7, LEND-5 (#23): the schedule, the global
// and per-friend limits of this node's replication, and per-borrower
// limits on what it lends, as pace.Settings. A rate is bytes a second.
func TestPacingSettings(t *testing.T) {
	b, c := identity.NodeID{1}.String(), identity.NodeID{2}.String()
	none := filepath.Join(t.TempDir(), "none.toml")
	l, err := load(t, []string{"--config", none}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if s := l.Pace(); s.Up != 0 || s.Down != 0 || len(s.Peers) != 0 || len(s.Lend) != 0 || len(s.Schedule) != 0 {
		t.Fatalf("default pacing %+v", s)
	}
	p := writeFile(t, `
[replication]
schedule = "01:00-07:00, 12:00-13:00"
upload_limit = "20M"
download_limit = "512K"

[[replication.peer_limit]]
peer = "`+b+`"
upload = "8M"

[lending]
[[lending.borrower_limit]]
peer = "`+c+`"
receive = "1M"
send = "2M"
`)
	l, err = load(t, []string{"--config", p}, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := l.Pace()
	if s.Up != 20<<20 || s.Down != 512<<10 || s.Schedule.String() != "01:00-07:00,12:00-13:00" ||
		s.Peers[b] != (pace.Rates{Up: 8 << 20}) || s.Lend[c] != (pace.Rates{Up: 2 << 20, Down: 1 << 20}) || len(l.Unknown) != 0 {
		t.Fatalf("from the file: %+v, unknown %v", s, l.Unknown)
	}
	l, err = load(t, []string{"--config", p, "LENDISK_REPLICATION_PEER_LIMIT=peer=" + c + ",download=64K"},
		map[string]string{"LENDISK_REPLICATION_SCHEDULE": ""})
	if err != nil {
		t.Fatal(err)
	}
	if s := l.Pace(); len(s.Schedule) != 0 || len(s.Peers) != 1 || s.Peers[c] != (pace.Rates{Down: 64 << 10}) {
		t.Fatalf("from the environment: %+v", s)
	}
	for _, bad := range [][]string{
		{"LENDISK_REPLICATION_SCHEDULE=01:00"}, {"LENDISK_REPLICATION_SCHEDULE=07:00-07:00"},
		{"LENDISK_REPLICATION_UPLOAD_LIMIT=8K"}, {"LENDISK_REPLICATION_DOWNLOAD_LIMIT=fast"},
		{"LENDISK_REPLICATION_PEER_LIMIT=peer=bjorn,upload=8M"}, {"LENDISK_REPLICATION_PEER_LIMIT=upload=8M"},
		{"LENDISK_REPLICATION_PEER_LIMIT=peer=" + b + ",upload=1K"},
		{"LENDISK_REPLICATION_PEER_LIMIT=peer=" + b + ",upload=1M;peer=" + b + ",download=1M"},
		{"LENDISK_LENDING_BORROWER_LIMIT=peer=" + c + ",receive=10K"},
	} {
		if _, err := load(t, append([]string{"--config", none}, bad...), nil); err == nil {
			t.Errorf("accepted %v", bad)
		}
	}
}

// NET-5, NET-5a (#42): [relays] takes a map URL, self-hosted relays as
// `lendisk relay` prints them (in the file, a flag or the variable),
// and two switches written as TOML booleans; by default the project's
// map with the hosted relays as a bootstrap, and no peer hints.
func TestRelaysSettings(t *testing.T) {
	none := filepath.Join(t.TempDir(), "none.toml")
	l, err := load(t, []string{"--config", none}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if l.Relays.MapURL != "" || len(l.Relays.List) != 0 || l.Relays.TailscaleBootstrap != "" || !l.Relays.Bootstrap() || l.Relays.AcceptPeerHints.On() || l.Tunnel.Port.Int() != 0 {
		t.Fatalf("defaults: %+v, tunnel %+v", l.Relays, l.Tunnel)
	}
	pin := "sha256-raw:" + strings.Repeat("ab", 32)
	p := writeFile(t, `
[tunnel]
port = 41641

[relays]
map_url = "https://relays.example/derpmap.json"
tailscale_bootstrap = false
accept_peer_hints = true

[[relays.list]]
host = "relay.example.org"
cert = "`+pin+`"

[[relays.list]]
host = "192.0.2.7"
port = 8443
stun_port = -1
`)
	l, err = load(t, []string{"--config", p}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if l.Relays.MapURL != "https://relays.example/derpmap.json" || l.Relays.Bootstrap() || !l.Relays.AcceptPeerHints.On() || l.Tunnel.Port.Int() != 41641 {
		t.Fatalf("from the file: %+v", l.Relays)
	}
	want := []RelayEntry{{Host: "relay.example.org", Cert: pin}, {Host: "192.0.2.7", Port: 8443, STUNPort: -1}}
	if !reflect.DeepEqual(l.Relays.List, want) {
		t.Fatalf("list %+v, want %+v", l.Relays.List, want)
	}
	l, err = load(t, []string{"--config", p}, map[string]string{"LENDISK_RELAYS_LIST": "host=vps.example,port=443,stun_port=3478,cert=" + pin})
	if err != nil || len(l.Relays.List) != 1 || l.Relays.List[0].Host != "vps.example" || l.Relays.List[0].STUNPort != 3478 {
		t.Fatalf("the variable replaces the file's list: %+v, %v", l.Relays.List, err)
	}
	for _, bad := range [][]string{
		{"LENDISK_RELAYS_MAP_URL=ftp://relays.example/map.json"},
		{"LENDISK_RELAYS_MAP_URL=http://relays.example/map.json"},
		{"LENDISK_RELAYS_LIST=port=443"},
		{"LENDISK_RELAYS_LIST=host=relay.example,port=70000"},
		{"LENDISK_RELAYS_LIST=host=relay.example,stun_port=-2"},
		{"LENDISK_RELAYS_LIST=host=relay.example,cert=sha256:abcd"},
		{"LENDISK_RELAYS_LIST=host=https://relay.example"},
		{"LENDISK_RELAYS_TAILSCALE_BOOTSTRAP=yes"},
		{"LENDISK_RELAYS_ACCEPT_PEER_HINTS=1"},
		{"LENDISK_TUNNEL_PORT=70000"},
		{"LENDISK_RELAY_STUN_PORT=-1"},
	} {
		if _, err := load(t, append([]string{"--config", none}, bad...), nil); err == nil {
			t.Errorf("%v was accepted", bad)
		}
	}
}

// #99: [relay] takes the node IDs the relay is for, separated as a user
// pastes them (spaces, commas, newlines in a multi-line string), and a
// per-key rate limit; by default neither. A mistyped node ID or a rate
// below 16K is refused.
func TestRelayAllowAndRateLimitSettings(t *testing.T) {
	none := filepath.Join(t.TempDir(), "none.toml")
	l, err := load(t, []string{"--config", none}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if ids, err := l.Relay.AllowList(); err != nil || len(ids) != 0 || l.Relay.RateLimitBytes() != 0 {
		t.Fatalf("defaults: %v %v, rate %d", ids, err, l.Relay.RateLimitBytes())
	}
	var want []identity.NodeID
	for range 3 {
		p, _ := identity.NewPhrase()
		id, err := identity.FromPhrase(p)
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, id.NodeID())
	}
	p := writeFile(t, `
[relay]
allow = """
`+want[0].String()+`
`+strings.ToUpper(want[1].String())+`, `+want[2].String()+`
"""
rate_limit = "8M"
`)
	l, err = load(t, []string{"--config", p}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if ids, err := l.Relay.AllowList(); err != nil || !reflect.DeepEqual(ids, want) || l.Relay.RateLimitBytes() != 8<<20 {
		t.Fatalf("from the file: %v %v, rate %d", ids, err, l.Relay.RateLimitBytes())
	}
	l, err = load(t, []string{"--config", none}, map[string]string{"LENDISK_RELAY_ALLOW": want[2].String() + " " + want[0].String()})
	if ids, _ := l.Relay.AllowList(); err != nil || !reflect.DeepEqual(ids, []identity.NodeID{want[2], want[0]}) {
		t.Fatalf("from the variable: %v %v", ids, err)
	}
	mistyped := []byte(want[0].String())
	mistyped[5] ^= 1
	for _, bad := range [][]string{
		{"LENDISK_RELAY_ALLOW=" + string(mistyped)},
		{"LENDISK_RELAY_ALLOW=anna"},
		{"LENDISK_RELAY_RATE_LIMIT=8K"},
		{"LENDISK_RELAY_RATE_LIMIT=fast"},
	} {
		if _, err := load(t, append([]string{"--config", none}, bad...), nil); err == nil {
			t.Errorf("%v was accepted", bad)
		}
	}
}

// #42 review M1, NET-5a: relays.tailscale_bootstrap unset is auto: the
// hosted relays join the set only while the node names no relays of
// its own; naming some leaves them out unless the user asks for them.
func TestTailscaleBootstrapIsAutoUnlessSet(t *testing.T) {
	none := filepath.Join(t.TempDir(), "none.toml")
	pin := "host=relay.example.org"
	for _, tc := range []struct {
		args []string
		want bool
	}{
		{nil, true},
		{[]string{"LENDISK_RELAYS_LIST=" + pin}, false},
		{[]string{"LENDISK_RELAYS_MAP_URL=https://relays.example/map.json"}, false},
		{[]string{"LENDISK_RELAYS_LIST=" + pin, "LENDISK_RELAYS_TAILSCALE_BOOTSTRAP=true"}, true},
		{[]string{"LENDISK_RELAYS_TAILSCALE_BOOTSTRAP=false"}, false},
	} {
		l, err := load(t, append([]string{"--config", none}, tc.args...), nil)
		if err != nil {
			t.Fatalf("%v: %v", tc.args, err)
		}
		if got := l.Relays.Bootstrap(); got != tc.want {
			t.Errorf("%v: bootstrap %v, want %v", tc.args, got, tc.want)
		}
	}
}

// OPS-9, SEC-8 (#122): the status page is served on loopback only, and
// off by default.
func TestWebListenLoopbackOnly(t *testing.T) {
	none := filepath.Join(t.TempDir(), "none.toml")
	l, err := load(t, []string{"--config", none}, nil)
	if err != nil || l.Web.Listen != "" {
		t.Fatalf("default web.listen %q: %v", l.Web.Listen, err)
	}
	for _, bad := range []string{"192.168.1.10:9102", "0.0.0.0:9102", "[::]:9102", ":9102", "localhost:9102",
		"example.com:9102", "127.0.0.1", "127.0.0.1:99999", "[fd00::1]:9102"} {
		_, err := load(t, []string{"--config", none, "LENDISK_WEB_LISTEN=" + bad}, nil)
		if err == nil || !strings.Contains(err.Error(), "web.listen") || !strings.Contains(err.Error(), "loopback") {
			t.Errorf("accepted %q: %v", bad, err)
		}
	}
	for _, good := range []string{"127.0.0.1:9102", "127.0.0.2:9102", "[::1]:9102", "127.0.0.1:0"} {
		if _, err := load(t, []string{"--config", none, "LENDISK_WEB_LISTEN=" + good}, nil); err != nil {
			t.Errorf("refused %q: %v", good, err)
		}
	}
}

// OPS-9, PEER-9 (#122): nothing listens on loopback on a lender-only
// node, so web.listen is refused there; empty is no listener, in either
// role.
func TestLenderOnlyRefusesTheStatusPage(t *testing.T) {
	_, err := load(t, []string{"--config", writeFile(t, "role = \"lender\"\n[web]\nlisten = \"127.0.0.1:9102\"\n")}, nil)
	if err == nil || !strings.Contains(err.Error(), "web.listen") || !strings.Contains(err.Error(), "PEER-9") {
		t.Errorf("lender-only profile accepted web.listen: %v", err)
	}
	for _, role := range []string{"full", "lender"} {
		if _, err := load(t, []string{"--config", writeFile(t, "role = \""+role+"\"\n[web]\nlisten = \"\"\n")}, nil); err != nil {
			t.Errorf("%s with the page off: %v", role, err)
		}
	}
}
