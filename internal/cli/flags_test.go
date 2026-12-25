package cli

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// OPS-6: the settings with a flag are where a node is and how it logs,
// on every command, and the store's path on those that open the store.
// Any other setting given as a flag is an unknown flag, exit 2.
func TestSettingsAreFlagsOnlyWhereTheyApply(t *testing.T) {
	parallel(t, 0)
	root := (&app{}).rootCmd()
	var global []string
	root.PersistentFlags().VisitAll(func(f *pflag.Flag) { global = append(global, f.Name) })
	if got := strings.Join(global, " "); got != "config data-dir log-format log-level" {
		t.Errorf("flags of every command: %s", got)
	}
	var withStore []string
	var walk func(c *cobra.Command)
	walk = func(c *cobra.Command) {
		if c.Flags().Lookup("store-path") != nil {
			withStore = append(withStore, strings.TrimPrefix(c.CommandPath(), "lendisk "))
		}
		for _, sub := range c.Commands() {
			walk(sub)
		}
	}
	walk(root)
	sort.Strings(withStore)
	if got := strings.Join(withStore, ", "); got != "bucket add, bucket import, export, init, recover, serve" {
		t.Errorf("commands with --store-path: %s", got)
	}

	n := newNode(t)
	for _, args := range [][]string{
		{"status", "--endpoint-loopback", "127.0.0.1:9999"},
		{"status", "--store-path", "/srv/x"},
		{"serve", "--role", "lender"},
		{"init", "--role", "lender"},
		{"relay", "--relay-hostname", "relay.example"},
	} {
		if code, _, e := n.run("", "", args...); code != 2 || !strings.Contains(e, "unknown flag: "+args[1]) {
			t.Errorf("%v: %d %s", args, code, e)
		}
	}
}

// OPS-6: a node made with a store path and settings from the
// environment keeps them without either: init saves them in the config
// file it creates, but not the webhook, which may be a secret, and says
// so. A cap the user set stands over the plan's suggestion (LEND-7).
func TestInitSavesTheSettingsItWasGiven(t *testing.T) {
	parallel(t, 0)
	n := newNode(t)
	dir := filepath.Join(t.TempDir(), "disk")
	code, out, e := n.run(newPhrase(t)+"\n", "", "init", "--restore", "--store-path", dir, "--repository-size", "10G", "--copies", "2",
		"LENDISK_LENDING_MAX_TOTAL=50G", "LENDISK_TUNNEL_PORT=41641", "LENDISK_ALERTS_WEBHOOK=https://ntfy.example/s3cr3t")
	if code != 0 {
		t.Fatal(e)
	}
	conf, err := os.ReadFile(n.config)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"[store]\npath = \"" + dir + "\"\n", "max_total = \"50G\"\n", "port = 41641\n"} {
		if !strings.Contains(string(conf), want) {
			t.Errorf("no %q in the config:\n%s", want, conf)
		}
	}
	if strings.Contains(string(conf), "s3cr3t") || strings.Contains(out, "s3cr3t") || !strings.Contains(out, "LENDISK_ALERTS_WEBHOOK is not saved in "+n.config) {
		t.Errorf("the webhook:\n%s\n%s", conf, out)
	}
	if !strings.Contains(out, "Set it as lending.max_total = \"24G\"") {
		t.Errorf("the suggestion beside a cap the user set:\n%s", out)
	}
	if code, _, e := n.run("", "", "bucket", "add", "laptop", "--profile", "restic"); code != 0 {
		t.Fatal(e)
	}
	if _, err := os.Stat(filepath.Join(dir, "laptop")); err != nil {
		t.Errorf("a later command does not use the store init was given: %v", err)
	}
}
