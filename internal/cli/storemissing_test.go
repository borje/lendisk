package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// EP-12 (DESIGN §3.3): after the data directory was emptied, lendisk.db
// knows no store, so serve makes one instead of stopping. From that
// start on the store is known, and one that is gone is refused.
func TestServeMakesTheStoreOfAnEmptiedDataDirectory(t *testing.T) {
	serving(t, 0)
	for _, role := range []string{"full", "lender"} {
		t.Run(role, func(t *testing.T) {
			n := newNode(t)
			n.init()
			n.settings = []string{"LENDISK_ROLE=" + role}
			if err := os.RemoveAll(n.data); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(n.data, 0o700); err != nil {
				t.Fatal(err)
			}
			log := n.serveLogged(n.settings...)()
			dir := filepath.Join(n.data, "store")
			if !strings.Contains(log, "made an empty store") || !strings.Contains(log, dir) {
				t.Fatalf("serve did not say it made the store:\n%s", log)
			}
			fi, err := os.Stat(dir)
			if err != nil {
				t.Fatal(err)
			}
			if fi.Mode().Perm() != 0o700 {
				t.Fatalf("store mode %04o, want 0700", fi.Mode().Perm())
			}
			if log := n.serveLogged(n.settings...)(); strings.Contains(log, "made an empty store") {
				t.Fatalf("the second start made the store again:\n%s", log)
			}
			refusesMissingStore(t, n)
		})
	}
}

// EP-12: a store init made that is gone may be on a disk that is not
// mounted, so serve refuses, saying what to do, and makes nothing.
func TestServeRefusesAStoreThatIsGone(t *testing.T) {
	serving(t, 0)
	n := newNode(t)
	n.init()
	refusesMissingStore(t, n)
}

func refusesMissingStore(t *testing.T, n *node) {
	t.Helper()
	dir := filepath.Join(n.data, "store")
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	code, _, e := n.run("", "", "serve")
	if code != 1 || !strings.Contains(e, dir) || !strings.Contains(e, "mounted") || !strings.Contains(e, "mkdir -m 700") {
		t.Fatalf("serve with its store gone: %d %s", code, e)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("serve made the store it refused: %v", err)
	}
}
