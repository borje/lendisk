package cli

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/borje/lendisk/internal/alert"
	"github.com/borje/lendisk/internal/bridge"
	"github.com/borje/lendisk/internal/config"
	"github.com/borje/lendisk/internal/gateway"
	"github.com/borje/lendisk/internal/identity"
	"github.com/borje/lendisk/internal/profile"
	"github.com/borje/lendisk/internal/state"
	"github.com/borje/lendisk/internal/transport"
	"github.com/borje/lendisk/internal/version"
)

// Status is the `status --json` document. Its top-level shape is stable:
// later versions add fields and sections (buckets, peers, alerts…) but do
// not rename or remove these. StatusSchema changes only on a breaking
// change, which should not happen.
type Status struct {
	Schema   int            `json:"schema"`
	Version  string         `json:"version"`
	Node     StatusNode     `json:"node"`
	Paths    StatusPaths    `json:"paths"`
	Endpoint StatusEndpoint `json:"endpoint"`
	Versions StatusVersions `json:"versions"`
	Buckets  []StatusBucket `json:"buckets"`
	// Pool is the friends that hold copies (#19).
	Pool StatusPool `json:"pool"`
	// Places are where replicas go: each friend, for now (#18).
	Places []StatusPlace `json:"places"`
	// Alerts are the pending alerts, oldest first (OPS-1, OPS-2, #13):
	// what the daemon last recorded, also while it is stopped.
	Alerts []StatusAlert `json:"alerts"`
	// Manifest is the node manifest's version and which friends do not
	// hold it yet (ID-4, #28).
	Manifest StatusManifest `json:"manifest"`
	// Recovery is what a recovered node still has to list (ID-5, #29).
	Recovery StatusRecovery `json:"recovery"`
	// FormerFriends are friendships that ended and whose replicas are
	// kept until the retention window ends (PEER-5, #25).
	FormerFriends []StatusFormer `json:"former_friends"`
	// StoreMarkerMissing is the store marker's path while the store
	// reconciler finds it missing (EP-14, #8): the store may be
	// unmounted or replaced, and nothing is reconciled. Absent otherwise.
	StoreMarkerMissing string `json:"store_marker_missing,omitempty"`
	// Lending is the effective cap on the sum of the node's numbers
	// (LEND-1, #24); absent when it cannot be read.
	Lending *StatusLending `json:"lending,omitempty"`
	// Bitrot is the bit-rot sample's progress and what it found (VER-5,
	// #31); absent before its first check.
	Bitrot *StatusBitrot `json:"bitrot,omitempty"`
	// Capacity is capacity planning: the local copy, use at each friend
	// and overflow target, what each friend is lent and uses, the
	// protectable size and what would cover a deficit (LEND-7, LEND-8,
	// #37).
	Capacity *StatusCapacity `json:"capacity,omitempty"`
	// Seeds are the exports for seeding a friend from a disk (REPL-8,
	// #36), pending or done, by friend and bucket.
	Seeds []StatusSeed `json:"seeds"`
}

// seedExpiry is when a pending seed ends at the latest, if the friend's
// list confirms nothing more (seed.Confirmer's rules).
func seedExpiry(s state.Seed) time.Time {
	if s.Confirmed > 0 && !s.ProgressAt.IsZero() {
		return s.ProgressAt.Add(state.SeedQuietAfter)
	}
	return s.ExportedAt.Add(state.SeedExpiry)
}

// ageText is a duration as a rough age: minutes, hours or days.
func ageText(d time.Duration) string {
	switch {
	case d < time.Hour:
		return plural(int64(d/time.Minute), "minute", "minutes")
	case d < 48*time.Hour:
		return plural(int64(d/time.Hour), "hour", "hours")
	}
	return plural(int64(d/(24*time.Hour)), "day", "days")
}

// StatusSeed is one seed: while Outcome is empty the friend's rows of
// the bucket are held from the network until its list confirms them.
type StatusSeed struct {
	Place      string `json:"place"`
	Bucket     string `json:"bucket"`
	Objects    int64  `json:"objects"` // exported
	Bytes      int64  `json:"bytes"`
	Confirmed  int64  `json:"confirmed"` // acknowledged from the friend's list
	ExportedAt string `json:"exported_at"`
	CheckedAt  string `json:"checked_at,omitempty"`
	Error      string `json:"error,omitempty"` // the last listing's failure
	Outcome    string `json:"outcome,omitempty"`
	DoneAt     string `json:"done_at,omitempty"`
	// ExpiresAt, while pending, is when the hold ends at the latest if
	// the friend's list confirms nothing more: SeedExpiry after the
	// export, or SeedQuietAfter after the last confirmation.
	ExpiresAt string `json:"expires_at,omitempty"`
}

// StatusBitrot is the bit-rot sampler's sweep of the store and the
// rotten objects it found (VER-5, #31).
type StatusBitrot struct {
	// CycleStarted is when the sweep's current cycle began; Objects and
	// Bytes what it checked since; Cycles the cycles done.
	CycleStarted string `json:"cycle_started,omitempty"`
	Cycles       int64  `json:"cycles"`
	Objects      int64  `json:"objects"`
	Bytes        int64  `json:"bytes"`
	LastChecked  string `json:"last_checked,omitempty"`
	// Rotten are the objects found rotten: own ones until a week after
	// their repair, friends' while held.
	Rotten []StatusRot `json:"rotten"`
}

// StatusRot is one rotten object. State is "repaired", "refetching"
// (waiting for a friend holding its version; the rotten copy stays), "kept" (no friend holds
// its version) or, for a friend's object, "lent".
type StatusRot struct {
	Bucket   string `json:"bucket,omitempty"` // an own bucket
	Friend   string `json:"friend,omitempty"` // a friend's object: its node ID
	Sealed   string `json:"sealed,omitempty"` // and its bucket
	Key      string `json:"key"`
	SHA256   string `json:"sha256"`
	Found    string `json:"found"`
	FoundAt  string `json:"found_at"`
	State    string `json:"state"`
	Repaired string `json:"repaired_at,omitempty"`
	Detail   string `json:"detail,omitempty"`
}

// bitrotStatus reads the sweep and the rotten objects.
func bitrotStatus(ctx context.Context, db *state.DB, now time.Time) (*StatusBitrot, error) {
	sw, ok, err := db.Sweep(ctx)
	if err != nil {
		return nil, err
	}
	rs, err := db.Rots(ctx)
	if err != nil {
		return nil, err
	}
	if !ok && len(rs) == 0 {
		return nil, nil
	}
	out := &StatusBitrot{Cycles: sw.Cycles, Objects: sw.Objects, Bytes: sw.Bytes, Rotten: []StatusRot{}}
	if ok {
		out.CycleStarted, out.LastChecked = rfc3339(sw.CycleAt), rfc3339(sw.CheckedAt)
	}
	for _, r := range rs {
		if !r.RepairedAt.IsZero() && now.Sub(r.RepairedAt) > state.RotShown {
			continue
		}
		s := StatusRot{Key: r.Key, SHA256: r.SHA256, Found: r.Found, FoundAt: rfc3339(r.FoundAt), Detail: r.Detail,
			Repaired: rfc3339(r.RepairedAt)}
		switch {
		case r.Lent():
			s.Friend, s.Sealed, s.State = r.Borrower, r.Sealed, "lent"
		case !r.RepairedAt.IsZero():
			s.Bucket, s.State = r.Bucket, "repaired"
		case r.Refetch:
			s.Bucket, s.State = r.Bucket, "refetching"
		default:
			s.Bucket, s.State = r.Bucket, "kept"
		}
		out.Rotten = append(out.Rotten, s)
	}
	return out, nil
}

// bitrotLines are status's lines on the bit-rot sample.
func bitrotLines(b *StatusBitrot) []string {
	if b == nil {
		return nil
	}
	var out []string
	if b.CycleStarted != "" {
		out = append(out, fmt.Sprintf("Bit-rot sample: %d objects, %s checked this cycle (since %s; %d cycles done)",
			b.Objects, humanSize(b.Bytes), b.CycleStarted, b.Cycles))
	}
	for _, r := range b.Rotten {
		switch r.State {
		case "lent":
			out = append(out, fmt.Sprintf("! bit-rot in friend %s's %s/%s here (found %s): this node cannot repair it; check the disk",
				r.Friend, r.Sealed, r.Key, r.FoundAt))
		case "repaired":
			out = append(out, fmt.Sprintf("  bit-rot in %s/%s (found %s): %s at %s", r.Bucket, r.Key, r.FoundAt, r.Detail, r.Repaired))
		default:
			out = append(out, fmt.Sprintf("! bit-rot in %s/%s (found %s): %s", r.Bucket, r.Key, r.FoundAt, r.Detail))
		}
	}
	return out
}

// StatusFormer is one ended friendship in its retention window.
type StatusFormer struct {
	Peer      string `json:"peer"`
	RemovedAt string `json:"removed_at"` // RFC 3339, UTC
	// ByPeer is true when the friend ended it, false when this node did.
	ByPeer bool `json:"by_peer"`
	// NotifiedAt is when the friend was told (or told this node); empty
	// until then, NotifyError saying why the last try failed.
	NotifiedAt  string `json:"notified_at,omitempty"`
	NotifyError string `json:"notify_error,omitempty"`
	// PurgeAfter is when what it stored here is deleted, and it deletes
	// what it holds of this node's.
	PurgeAfter string `json:"purge_after"` // RFC 3339, UTC
}

// StatusRecovery is the lists of places a recovered node has not read
// yet: each place that was offline at `recover` until the daemon lists
// it. Empty on a node that was never recovered or has read them all.
type StatusRecovery struct {
	Pending []StatusRelist `json:"pending"`
	// Conflicts are recovered objects the friends disagree about, as
	// many for one version as for another (or a metadata object one
	// friend alone holds): none is used until `bucket resolve` picks.
	Conflicts []StatusConflict `json:"conflicts"`
	// Newest are recovered objects of rewritable keys (EP-7) the friends
	// disagreed about where one friend's rewrites had replaced the
	// others' version: that newest version is used, and `bucket
	// resolve` may pick another (#74).
	Newest []StatusNewest `json:"newest"`
	// Unverified counts, per bucket outside the encryption guarantee
	// (EP-8), the recovered objects one friend alone listed: nothing
	// checked them. Encrypted tools check their own objects.
	Unverified []StatusUnverified `json:"unverified"`
	// SettleFailed are lists read to their end (or abandoned) whose
	// keys could not be decided again (#72): each is tried again every
	// round, and the lists after it settle meanwhile.
	SettleFailed []StatusSettleFailed `json:"settle_failed"`
}

// StatusSettleFailed is one ended list whose settling failed.
type StatusSettleFailed struct {
	Place  string `json:"place"`
	Bucket string `json:"bucket"`
	Error  string `json:"error"`
	// Failures counts the failed attempts in a row; TriedAt is the
	// last (RFC 3339 UTC).
	Failures int64  `json:"failures"`
	TriedAt  string `json:"tried_at"`
}

// StatusConflict is one recovered object in conflict.
type StatusConflict struct {
	Bucket string `json:"bucket"`
	Key    string `json:"key"`
	Reason string `json:"reason"`
	// Places maps each friend that lists it to the SHA-256 it holds.
	Places map[string]string `json:"places"`
}

// StatusNewest is one recovered object decided as the newest version.
type StatusNewest struct {
	Bucket string `json:"bucket"`
	Key    string `json:"key"`
	SHA256 string `json:"sha256"` // the version used
	// DecidedBy is the friend whose replaced versions named the others'
	// version older.
	DecidedBy string `json:"decided_by"`
	Reason    string `json:"reason"`
	// Places maps each friend that lists it to the SHA-256 it holds.
	Places map[string]string `json:"places"`
}

// StatusUnverified counts a bucket's single-source objects.
type StatusUnverified struct {
	Bucket  string `json:"bucket"`
	Objects int64  `json:"objects"`
}

// StatusRelist is one list still to read.
type StatusRelist struct {
	Place  string `json:"place"`
	Bucket string `json:"bucket"`
	// Error is why the last attempt failed, if one did.
	Error string `json:"error,omitempty"`
	// GoneSince is set when the place is gone past replace_after (no
	// answer since then, RFC 3339 UTC): the list is not read until it
	// answers again, and its copies count as gone (#71).
	GoneSince string `json:"gone_since,omitempty"`
}

// StatusManifest is the node manifest's delivery (ID-4).
type StatusManifest struct {
	// Version counts the manifest's content changes; 0 before the
	// daemon first built it.
	Version   int64  `json:"version"`
	UpdatedAt string `json:"updated_at,omitempty"` // RFC 3339, UTC
	// Friends is how many friends should hold it.
	Friends int `json:"friends"`
	// Pending are the friends not known to hold this version: never
	// acknowledged it, or the last push to them (the daily one too)
	// failed.
	Pending []StatusManifestPending `json:"pending"`
}

// StatusManifestPending is a friend still to receive the manifest.
type StatusManifestPending struct {
	Peer string `json:"peer"`
	// Held is the version it last acknowledged; 0 if none.
	Held int64 `json:"held"`
	// Error is why the last push failed, if it did.
	Error string `json:"error,omitempty"`
}

// manifestStatus reads the manifest's version and its delivery.
func manifestStatus(ctx context.Context, db *state.DB) (StatusManifest, error) {
	out := StatusManifest{Pending: []StatusManifestPending{}}
	v, err := db.ManifestVersion(ctx)
	if err != nil {
		return out, err
	}
	pushes, err := db.ManifestPushes(ctx)
	if err != nil {
		return out, err
	}
	fs, err := db.Friendships(ctx)
	if err != nil {
		return out, err
	}
	out.Version, out.Friends = v.Seq, len(fs)
	if v.Seq > 0 {
		out.UpdatedAt = v.UpdatedAt.UTC().Format(time.RFC3339)
	}
	for _, f := range fs {
		// A failed push, the daily re-push included, means the friend
		// may not hold it: it may have lost its store (ID-4).
		if p := pushes[f.Peer]; p.Seq != v.Seq || v.Seq == 0 || p.Error != "" {
			out.Pending = append(out.Pending, StatusManifestPending{Peer: f.Peer, Held: p.Seq, Error: p.Error})
		}
	}
	return out, nil
}

// StatusAlert is one pending alert: what the hook and the webhook
// received (alert.Message), less the node.
type StatusAlert struct {
	Kind     string `json:"kind"`              // alert.Kind…
	Subject  string `json:"subject,omitempty"` // node ID, bucket, or absent
	Message  string `json:"message"`
	RaisedAt string `json:"raised_at"` // RFC 3339, UTC
}

// StatusPlace is one place in the pool and its replication FIFO
// (REPL-1, REPL-4, REPL-11).
type StatusPlace struct {
	Place string `json:"place"` // the friend's node ID, or the overflow target's name
	Kind  string `json:"kind"`  // friend or overflow
	// Removed is true for a former friend (PEER-5, #25): its copies no
	// longer count, and nothing more is sent there.
	Removed bool `json:"removed,omitempty"`
	// State is how the place answered last: ok, retrying, quota (paused
	// for quota, LEND-2), removed (PEER-5); store when it waits because
	// this node's store cannot be read, Detail saying why (#57); busy
	// when it answered 503 SlowDown, asking this node to send again
	// shortly (its writes in flight, LEND-2; not failing, #92); empty
	// before its first answer.
	State  string `json:"state"`
	Detail string `json:"detail,omitempty"`
	// Queue is what waits to be sent there.
	Queue StatusQueue `json:"queue"`
	// LagSeconds is the age of the oldest object waiting (REPL-11).
	LagSeconds int64 `json:"lag_seconds"`
	// Refused counts objects the place refused for good (EP-11, LEND-4)
	// and not written again since (#57); objects the store could not
	// supply count against their bucket.
	Refused int64 `json:"refused"`
	// Dropping counts copies re-placement is deleting there (REPL-13,
	// #26): moved to other places, or surplus after copies was lowered.
	// They wait in its FIFO as deletes, not in Queue.
	Dropping int64 `json:"dropping"`
	// LastOK is when the place last acknowledged anything (RFC 3339).
	LastOK string `json:"last_ok,omitempty"`
	// Path is how a friend is reached (NET-4): direct or relayed, as the
	// daemon's last disco ping or quota call found it; empty before the
	// first, and for an overflow target. PathRelay names the relay of a
	// relayed path, PathEndpoint the friend's ip:port of a direct one;
	// PathCheckedAt is when the daemon last probed it (RFC 3339).
	Path          string `json:"path,omitempty"`
	PathRelay     string `json:"path_relay,omitempty"`
	PathEndpoint  string `json:"path_endpoint,omitempty"`
	PathCheckedAt string `json:"path_checked_at,omitempty"`
}

// pathText is a friend's path in words, "" when unknown.
func pathText(path, relay string) string {
	switch {
	case path == "relayed" && relay != "":
		return "relayed via " + relay
	case path == "relayed":
		return "relayed"
	}
	return path
}

// replacingLine says what re-placement is doing for bucket b, or "".
func replacingLine(b StatusBucket) string {
	r := b.Replacing
	var parts []string
	if r.Queued > 0 {
		parts = append(parts, fmt.Sprintf("%s (%d bytes) placed after the pool changed %s to be sent",
			countCopies(r.Queued), r.QueuedBytes, waits(r.Queued)))
	}
	if r.Dropping > 0 {
		parts = append(parts, fmt.Sprintf("%s moved away %s to be deleted", countCopies(r.Dropping), waits(r.Dropping)))
	}
	if r.BelowSince != "" {
		parts = append(parts, fmt.Sprintf("objects below %d copies with nowhere to place them since %s", b.Copies, r.BelowSince))
	}
	if len(parts) == 0 {
		return ""
	}
	return "re-placement: " + strings.Join(parts, "; ")
}

func countCopies(n int64) string {
	if n == 1 {
		return "1 copy"
	}
	return fmt.Sprintf("%d copies", n)
}

func waits(n int64) string {
	if n == 1 {
		return "waits"
	}
	return "wait"
}

// placeStates are StatusPlace.State in words.
var placeStates = map[string]string{
	state.ConditionOK:       "ok",
	state.ConditionRetrying: "retrying",
	state.ConditionQuota:    "paused for quota",
	state.ConditionRemoved:  "removed",
	state.ConditionStore:    "waiting for this node's store",
	state.ConditionBusy:     "busy (it asks to send again shortly)",
	"":                      "not contacted yet",
}

// places lists every friend and every other place with rows, friends
// first in friendship order.
func places(ctx context.Context, db *state.DB, now time.Time) ([]StatusPlace, error) {
	fs, err := db.Friendships(ctx)
	if err != nil {
		return nil, err
	}
	stats, err := db.PlaceStats(ctx, now)
	if err != nil {
		return nil, err
	}
	conds, err := db.PlaceConditions(ctx)
	if err != nil {
		return nil, err
	}
	var names []string
	seen := map[string]bool{}
	friends := map[string]state.Friendship{}
	for _, f := range fs {
		names = append(names, f.Peer)
		seen[f.Peer] = true
		friends[f.Peer] = f
	}
	// Overflow targets beside the friends (S3-1).
	targets, err := db.Overflows(ctx)
	if err != nil {
		return nil, err
	}
	for _, o := range targets {
		names = append(names, o.Place())
		seen[o.Place()] = true
	}
	var rest []string
	for p := range stats {
		if !seen[p] {
			rest = append(rest, p)
		}
	}
	slices.Sort(rest)
	out := []StatusPlace{}
	for _, p := range append(names, rest...) {
		st, c := stats[p], conds[p]
		kind, place := "friend", p
		if name, ok := state.OverflowName(p); ok {
			kind, place = "overflow", name
		}
		sp := StatusPlace{Place: place, Kind: kind, Removed: !seen[p], State: c.Condition, Detail: c.Detail,
			Queue:      StatusQueue{Objects: st.Queued, Bytes: st.QueuedBytes},
			LagSeconds: int64(st.Lag / time.Second), Refused: st.Refused, Dropping: st.Dropping}
		if !c.LastOK.IsZero() {
			sp.LastOK = c.LastOK.UTC().Format(time.RFC3339)
		}
		if f, ok := friends[p]; ok {
			sp.Path, sp.PathRelay, sp.PathEndpoint = f.Path, f.PathRelay, f.PathEndpoint
			if !f.PathAt.IsZero() {
				sp.PathCheckedAt = f.PathAt.UTC().Format(time.RFC3339)
			}
		}
		out = append(out, sp)
	}
	return out, nil
}

// StatusEndpoint is where backup tools reach the node (EP-1). S3 is empty
// in the lender-only profile, which has no endpoint (PEER-9).
type StatusEndpoint struct {
	S3 string `json:"s3"`
	// Metrics is where the daemon serves Prometheus metrics (OPS-4),
	// absent when metrics.listen is empty.
	Metrics string `json:"metrics,omitempty"`
	// Web is the status page (OPS-9), absent when web.listen is empty.
	Web string `json:"web,omitempty"`
	// Listen is every non-loopback listener (EP-17), one per address.
	Listen []StatusListener `json:"listen"`
}

// StatusListener is one [[endpoint.listen]] address (EP-17).
type StatusListener struct {
	// URL is the endpoint for backup tools; empty for an interface that
	// has no address now.
	URL       string `json:"url"`
	Interface string `json:"interface,omitempty"`
	TLS       string `json:"tls"`       // generate, files or off
	Plaintext bool   `json:"plaintext"` // TLS is off
}

// lanListeners resolves the [[endpoint.listen]] entries for status.
func lanListeners(cfg *config.Loaded) []StatusListener {
	out := []StatusListener{}
	for _, e := range cfg.Endpoint.Listen {
		addrs := bridge.Resolve([]config.Listen{e}, nil)
		if len(addrs) == 0 {
			out = append(out, StatusListener{Interface: e.Interface, TLS: e.TLS, Plaintext: e.TLS == "off"})
		}
		for _, a := range addrs {
			out = append(out, StatusListener{URL: a.URL(), Interface: e.Interface, TLS: e.TLS, Plaintext: a.Plaintext()})
		}
	}
	return out
}

// StatusVersions are the linked components' versions (EP-12).
type StatusVersions struct {
	Versitygw string `json:"versitygw"`
	Tailcat   string `json:"tailcat"`
}

// StatusBucket is one of the node's own buckets.
type StatusBucket struct {
	Name    string `json:"name"`
	Profile string `json:"profile"`
	Copies  int    `json:"copies"`
	// Queue counts what the bucket captured (REPL-3): Objects and Bytes
	// are every done queue row, puts and deletes, ever captured, and the
	// bytes of its puts; queue rows are never removed once done (§3.4),
	// so this is not the backlog, which is places[].queue. Pending is
	// writes still in flight to the store. The name stays: status
	// --json never renames.
	Queue StatusQueue `json:"queue"`
	// Refused counts objects not replicated because the store could not
	// supply them as captured: gone, changed or rotted since capture, a
	// directory, or too large for one PUT (#50). Each raised an alert.
	Refused int64 `json:"refused"`
	// BelowCopies counts the live objects that fewer than Copies places
	// hold or will hold, and their bytes (REPL-4): the pool lacked room,
	// a place refused them, or a friend gone past replace_after or
	// removed (PEER-5) held them, until re-placement (#26).
	BelowCopies StatusBelow `json:"below_copies"`
	// Replacing is re-placement in progress (REPL-13, OPS-1, #26).
	Replacing StatusReplacing `json:"replacing"`
	// SingleCopy is true when copies is 1: each object is held by one
	// friend, so losing that friend's disk loses the offsite copy (EP-6).
	SingleCopy bool `json:"single_copy"`
	// OutsideTrust is true when the bucket's tool does not encrypt
	// (the generic profile): friends hold its objects in the clear, so
	// it is outside lendisk's trust guarantee (EP-8, P-3).
	OutsideTrust bool `json:"outside_trust"`
	// Offsite is how much of the bucket is offsite at Copies places:
	// the watermark, the latest snapshot and whether it is offsite
	// (REPL-4, REPL-11, #20).
	Offsite StatusOffsite `json:"offsite"`
	// Changed are keys written with other bytes than a friend
	// acknowledged, which the bucket's profile does not name rewritable:
	// the local write stands, but is not replicated (EP-11, #22).
	Changed []StatusChanged `json:"changed"`
	// KopiaFormat1 is set while the bucket holds a Kopia repository in
	// format version 1, which lendisk does not support (COMPAT-1, #79):
	// writes are accepted and replicated as before. Absent otherwise.
	KopiaFormat1 *StatusKopiaFormat1 `json:"kopia_format1,omitempty"`
	// Replicas are the places that hold the bucket's objects, each with
	// its verification (VER-1, VER-4, #27): friends, and since #39 the
	// overflow targets, whose peer is overflow:<name> (S3-6).
	Replicas []StatusReplica `json:"replicas"`
	// Reconciled is what the store reconciler found reached or left the
	// store outside the endpoint (EP-14, #8).
	Reconciled StatusReconciled `json:"reconciled"`
}

// StatusReconciled counts a bucket's reconciled changes (EP-14): writes
// and deletes enqueued, ever, and the deletes held back for the user's
// confirmation.
type StatusReconciled struct {
	Writes  int64 `json:"writes"`
	Deletes int64 `json:"deletes"`
	// HeldDeletes are objects this node held that the last pass found
	// missing, more than store.reconcile_delete_limit allows at once:
	// not deleted anywhere until allowed (Allow, the command) or put
	// back. HeldOf is how many objects it held; HeldSince when the hold
	// began. Zero, and the others absent, when none.
	HeldDeletes int64  `json:"held_deletes"`
	HeldOf      int64  `json:"held_of,omitempty"`
	HeldSince   string `json:"held_since,omitempty"` // RFC 3339, UTC
	Allow       string `json:"allow,omitempty"`
	LastPass    string `json:"last_pass,omitempty"` // RFC 3339, UTC; absent before the first
}

// StatusReplica is one place's replica of a bucket and when it was last
// verified (VER-4). Times are RFC 3339, UTC, absent when never.
type StatusReplica struct {
	// Peer is the friend's node ID, or overflow:<name> for an overflow
	// target (#39), checked by the provider's stored checksums and a
	// downloaded sample rather than challenges (S3-6).
	Peer string `json:"peer"`
	// LastVerified is the last challenge it passed; LastFull the last
	// `lendisk verify --full` it passed.
	LastVerified string `json:"last_verified,omitempty"`
	LastFull     string `json:"last_full,omitempty"`
	// LastFullAt is when every object held there was last checked whole
	// with no failure: the rolling full check's last completed cycle
	// (VER-1a, #105), or LastFull if later.
	LastFullAt string `json:"last_full_at,omitempty"`
	// Unverified is set once it failed a challenge, since
	// UnverifiedSince, Detail saying what failed: re-placement moves its
	// copies of the bucket to other friends until a full check passes.
	Unverified      bool   `json:"unverified"`
	UnverifiedSince string `json:"unverified_since,omitempty"`
	Detail          string `json:"detail,omitempty"`
	// Error is why the last challenge got no answer, if it did not: no
	// failure, tried again within the hour.
	Error string `json:"error,omitempty"`
}

// replicaLine is what status prints of replica r.
func replicaLine(r StatusReplica) string {
	switch {
	case r.Unverified:
		return fmt.Sprintf("! UNVERIFIED at %s since %s: %s; its copies move to other friends until `lendisk verify --full` passes",
			r.Peer, r.UnverifiedSince, r.Detail)
	case r.LastVerified == "" && r.Error != "":
		return fmt.Sprintf("not verified yet at %s (last challenge: %s)", r.Peer, r.Error)
	case r.LastVerified == "":
		return fmt.Sprintf("not verified yet at %s", r.Peer)
	}
	line := fmt.Sprintf("verified at %s %s", r.Peer, r.LastVerified)
	if r.LastFullAt != "" {
		line += ", every object checked whole " + r.LastFullAt
	}
	return line
}

// rfc3339 is t in RFC 3339, UTC, or "" for the zero time.
func rfc3339(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

// replicaStatus is each bucket's replicas.
func replicaStatus(ctx context.Context, db *state.DB) (map[string][]StatusReplica, error) {
	cs, err := db.ReplicaChecks(ctx)
	if err != nil {
		return nil, err
	}
	out := map[string][]StatusReplica{}
	for _, c := range cs {
		out[c.Bucket] = append(out[c.Bucket], StatusReplica{Peer: c.Place, LastVerified: rfc3339(c.VerifiedAt),
			LastFull: rfc3339(c.FullAt), LastFullAt: rfc3339(c.AllCheckedAt), Unverified: c.Unverified(), UnverifiedSince: rfc3339(c.UnverifiedAt),
			Detail: c.Detail, Error: c.Error})
	}
	return out, nil
}

// StatusKopiaFormat1 says a bucket holds a Kopia format-1 repository.
type StatusKopiaFormat1 struct {
	Since string `json:"since"` // RFC 3339, UTC: when Key was captured
	Key   string `json:"key"`   // the first format-1 blob captured
	Fix   string `json:"fix"`   // the command that upgrades it
}

// StatusChanged is one changed key (EP-11).
type StatusChanged struct {
	Key        string `json:"key"`
	Seq        int64  `json:"seq"`
	CapturedAt string `json:"captured_at"` // RFC 3339, UTC
	// Acknowledged is the SHA-256 a friend acknowledged, or said it
	// holds when it refused the new bytes; empty if it did not say.
	Acknowledged string `json:"acknowledged_sha256"`
	// SHA256 is the new bytes', held only in the local store.
	SHA256 string `json:"sha256"`
	// Places maps each friend holding another version to its SHA-256.
	Places map[string]string `json:"places"`
	// ReportedBy are the friends in Places that refused the new bytes
	// (412) saying they hold their hash: their word, never acknowledged
	// here, and a broken or hostile friend may say so of every key.
	// Empty when the change was held back at capture.
	ReportedBy []string `json:"reported_by"`
}

// changedShown is how many changed keys status prints per bucket;
// status --json lists them all.
const changedShown = 10

// StatusPool is the pool of friends that hold copies (D6).
type StatusPool struct {
	// Friends counts the friends that are places for copies: with an
	// address, not refusing this node, not gone past replace_after.
	Friends int `json:"friends"`
	// SingleFriend is true with exactly one: one lost disk loses every
	// offsite copy (EP-6).
	SingleFriend bool `json:"single_friend"`
}

// StatusReplacing is a bucket's re-placement in progress (REPL-13, #26):
// copies it placed after the pool changed that still wait to be sent,
// copies it is deleting at places that no longer hold them, and, while
// objects stay below copies with nowhere to put the missing copies,
// since when (OPS-2's below_copies alert fires once that is longer than
// replication.replace_after).
type StatusReplacing struct {
	Queued      int64  `json:"queued"`
	QueuedBytes int64  `json:"queued_bytes"`
	Dropping    int64  `json:"dropping"`
	BelowSince  string `json:"below_since,omitempty"` // RFC 3339, UTC
}

// StatusBelow counts objects and bytes below a bucket's copies.
type StatusBelow struct {
	Objects int64 `json:"objects"`
	Bytes   int64 `json:"bytes"`
}

// StatusQueue is a count of queue rows and their bytes. For a bucket it
// is every captured write and delete (EP-2) and the writes still in
// flight to the store; for a place, what waits to be sent there.
type StatusQueue struct {
	Objects int64 `json:"objects"`
	Bytes   int64 `json:"bytes"`
	Pending int64 `json:"pending"`
}

// StatusNode describes this node.
type StatusNode struct {
	ID   string `json:"id"`
	Role string `json:"role"`
	// Address is the tunnel address friends dial (SEC-14), empty until
	// a relay region is saved.
	Address string `json:"address"`
}

// StatusPaths are the directories the node uses.
type StatusPaths struct {
	Config string `json:"config"`
	Data   string `json:"data"`
}

func listenerLine(l StatusListener) string {
	what := cmp.Or(l.URL, l.Interface+" (no address now)")
	switch {
	case l.Plaintext:
		return what + " (plaintext)"
	case l.TLS == "generate":
		return what + " (TLS, generated certificate)"
	default:
		return what + " (TLS, your certificate)"
	}
}

// changedLines are the lines status prints under bucket b for its
// changed keys (EP-11): each key with the acknowledged hash and the new
// one, and what to do.
func changedLines(b StatusBucket) []string {
	if len(b.Changed) == 0 {
		return nil
	}
	out := []string{fmt.Sprintf("! %s written with other bytes than a friend acknowledged or holds; the local write stands but is not replicated (EP-11):",
		plural(int64(len(b.Changed)), "key", "keys"))}
	for i, c := range b.Changed {
		if i == changedShown {
			out = append(out, fmt.Sprintf("  … and %d more (status --json lists them all)", len(b.Changed)-changedShown))
			break
		}
		if len(c.ReportedBy) > 0 {
			f := c.ReportedBy[0]
			out = append(out, fmt.Sprintf("  %s: friend %s reports holding other bytes, %s (as reported by %s), now %s",
				c.Key, f, cmp.Or(c.Places[f], "unknown"), f, c.SHA256))
			continue
		}
		out = append(out, fmt.Sprintf("  %s: acknowledged %s, now %s", c.Key, cmp.Or(c.Acknowledged, "unknown"), c.SHA256))
	}
	return append(out, "  write the acknowledged bytes back, or, to keep the new ones, delete the key and write it again;",
		"  a friend that reports other bytes for every key is at fault (see its refusals under Places)")
}

// kopiaFormat1 is what status says of a bucket holding a Kopia
// format-1 repository (COMPAT-1), nil for any other.
func kopiaFormat1(b state.Bucket) *StatusKopiaFormat1 {
	if !b.Format1() {
		return nil
	}
	return &StatusKopiaFormat1{Since: b.Format1At.UTC().Format(time.RFC3339), Key: b.Format1Key, Fix: alert.KopiaUpgrade}
}

// reconciledStatus is what status says of a bucket's reconciler record
// (EP-14).
func reconciledStatus(bucket string, r state.ReconcileState) StatusReconciled {
	s := StatusReconciled{Writes: r.Writes, Deletes: r.Deletes, HeldDeletes: r.Held}
	if r.Held > 0 {
		s.HeldOf, s.HeldSince = r.HeldOf, r.HeldAt.UTC().Format(time.RFC3339)
		s.Allow = fmt.Sprintf("lendisk bucket reconcile %s --allow-deletes %d", bucket, r.Held)
	}
	if !r.PassedAt.IsZero() {
		s.LastPass = r.PassedAt.UTC().Format(time.RFC3339)
	}
	return s
}

// reconciledLines are the lines status prints under a bucket for its
// reconciled changes and held deletes (EP-14).
func reconciledLines(r StatusReconciled) []string {
	var out []string
	if r.Writes+r.Deletes > 0 {
		out = append(out, fmt.Sprintf("reconciled outside the endpoint: %s, %s",
			plural(r.Writes, "write", "writes"), plural(r.Deletes, "delete", "deletes")))
	}
	if r.HeldDeletes > 0 {
		out = append(out, fmt.Sprintf("! %d of %d objects held here are missing from the store (since %s); not deleted at friends:",
			r.HeldDeletes, r.HeldOf, r.HeldSince),
			"  if you removed them: `"+r.Allow+"`; otherwise put them back")
	}
	return out
}

// StatusSchema is the current `status --json` schema number.
const StatusSchema = 1

// collectStatus reads the node's whole status from db: what `status`
// and `status --json` print and the status page shows (OPS-1, OPS-9), so
// none can say other than the rest. db has the clock and ReplaceAfter
// the daemon judges friends with.
func (a *app) collectStatus(ctx context.Context, cfg *config.Loaded, id *identity.Identity, db *state.DB,
	profiles profile.Set, log *slog.Logger) (Status, error) {
	st := Status{
		Schema:   StatusSchema,
		Version:  version.Version,
		Node:     StatusNode{ID: id.NodeID().String(), Role: cfg.Role},
		Paths:    StatusPaths{Config: cfg.ConfigDir(), Data: cfg.DataDir},
		Versions: StatusVersions{Versitygw: gateway.Version(), Tailcat: transport.Version()},
		Buckets:  []StatusBucket{},
		Places:   []StatusPlace{},
		Alerts:   []StatusAlert{},

		FormerFriends: []StatusFormer{},
	}
	if cfg.Role == "full" {
		st.Endpoint.S3 = "http://" + cfg.Endpoint.Loopback
		if cfg.Metrics.Listen != "" {
			st.Endpoint.Metrics = "http://" + cfg.Metrics.Listen + "/metrics"
		}
		if cfg.Web.Listen != "" {
			st.Endpoint.Web = "http://" + cfg.Web.Listen + "/"
		}
	}
	st.Endpoint.Listen = lanListeners(cfg)
	// The whole report reads one snapshot, so a write the daemon
	// commits meanwhile cannot tear it: a place and the capacity
	// read before and after a pass (#110). The daemon writes on.
	db, done, err := db.Snapshot(ctx)
	if err != nil {
		return Status{}, err
	}
	defer done()
	if region, err := transport.SavedRegion(ctx, db); err != nil {
		log.Warn("cannot read the saved tunnel region", "err", err)
	} else if region != nil {
		st.Node.Address = transport.AddressOf(id, region)
	}
	bs, err := db.Buckets(ctx)
	if err != nil {
		return Status{}, err
	}
	queues, err := db.QueueStats(ctx)
	if err != nil {
		return Status{}, err
	}
	refused, err := db.RefusedObjects(ctx)
	if err != nil {
		return Status{}, err
	}
	below, err := db.BelowCopies(ctx)
	if err != nil {
		return Status{}, err
	}
	replacing, err := db.Replacing(ctx)
	if err != nil {
		return Status{}, err
	}
	belowSince, err := db.BelowCopiesSince(ctx)
	if err != nil {
		return Status{}, err
	}
	cks, err := db.ChangedKeys(ctx)
	if err != nil {
		return Status{}, err
	}
	changed := map[string][]StatusChanged{}
	for _, c := range cks {
		changed[c.Bucket] = append(changed[c.Bucket], StatusChanged{Key: c.Key, Seq: c.Seq,
			CapturedAt: c.CapturedAt.UTC().Format(time.RFC3339), Acknowledged: c.Acknowledged, SHA256: c.SHA256,
			Places: c.Places, ReportedBy: append([]string{}, c.ReportedBy...)})
	}
	replicas, err := replicaStatus(ctx, db)
	if err != nil {
		return Status{}, err
	}
	recs, err := db.ReconcileStates(ctx)
	if err != nil {
		return Status{}, err
	}
	if st.StoreMarkerMissing, _, err = db.GetNode(ctx, state.NodeMarkerMissing); err != nil {
		return Status{}, err
	}
	if st.Bitrot, err = bitrotStatus(ctx, db, a.now()); err != nil {
		return Status{}, err
	}
	for _, b := range bs {
		q, bc := queues[b.Name], below[b.Name]
		off, err := offsiteStatus(ctx, db, b, profiles.Get(b.Profile))
		if err != nil {
			return Status{}, err
		}
		if changed[b.Name] == nil {
			changed[b.Name] = []StatusChanged{}
		}
		if replicas[b.Name] == nil {
			replicas[b.Name] = []StatusReplica{}
		}
		r := replacing[b.Name]
		rs := StatusReplacing{Queued: r.Queued, QueuedBytes: r.QueuedBytes, Dropping: r.Dropping}
		if bs, ok := belowSince[b.Name]; ok {
			rs.BelowSince = bs.Since.UTC().Format(time.RFC3339)
		}
		st.Buckets = append(st.Buckets, StatusBucket{Name: b.Name, Profile: b.Profile, Copies: b.Copies, Replacing: rs,
			Queue: StatusQueue{Objects: q.Entries, Bytes: q.Bytes, Pending: q.Pending}, Refused: refused[b.Name],
			BelowCopies: StatusBelow{Objects: bc.Objects, Bytes: bc.Bytes}, SingleCopy: b.Copies == 1,
			OutsideTrust: !profiles.Get(b.Profile).Encrypted, Offsite: off,
			Changed: changed[b.Name], KopiaFormat1: kopiaFormat1(b), Replicas: replicas[b.Name],
			Reconciled: reconciledStatus(b.Name, recs[b.Name])})
	}
	if st.Pool.Friends, err = db.PoolSize(ctx); err != nil {
		return Status{}, err
	}
	st.Pool.SingleFriend = st.Pool.Friends == 1
	if l, err := a.lendingStatus(ctx, cfg, db); err == nil {
		st.Lending = &l
	} else {
		log.Warn("cannot read the lending cap", "err", err)
	}
	if st.Places, err = places(ctx, db, a.now()); err != nil {
		return Status{}, err
	}
	if a.betweenStatusReads != nil {
		a.betweenStatusReads()
	}
	if st.Capacity, err = a.capacityStatus(ctx, db, cfg.Replication.Copies.Int(), a.now()); err != nil {
		return Status{}, err
	}
	as, err := db.ActiveAlerts(ctx)
	if err != nil {
		return Status{}, err
	}
	for _, al := range as {
		st.Alerts = append(st.Alerts, StatusAlert{Kind: al.Kind, Subject: al.Subject, Message: al.Message,
			RaisedAt: al.RaisedAt.UTC().Format(time.RFC3339)})
	}
	if st.Manifest, err = manifestStatus(ctx, db); err != nil {
		return Status{}, err
	}
	formers, err := db.FormerFriends(ctx)
	if err != nil {
		return Status{}, err
	}
	for _, f := range formers {
		sf := StatusFormer{Peer: f.Peer, RemovedAt: f.RemovedAt.UTC().Format(time.RFC3339), ByPeer: f.ByPeer,
			NotifyError: f.NotifyError, PurgeAfter: f.PurgeAfter.UTC().Format(time.RFC3339)}
		if !f.NotifiedAt.IsZero() {
			sf.NotifiedAt = f.NotifiedAt.UTC().Format(time.RFC3339)
		}
		st.FormerFriends = append(st.FormerFriends, sf)
	}
	seeds, err := db.Seeds(ctx)
	if err != nil {
		return Status{}, err
	}
	st.Seeds = []StatusSeed{}
	for _, sd := range seeds {
		ss := StatusSeed{Place: sd.Place, Bucket: sd.Bucket, Objects: sd.Objects, Bytes: sd.Bytes, Confirmed: sd.Confirmed,
			ExportedAt: sd.ExportedAt.UTC().Format(time.RFC3339), Error: sd.Error, Outcome: sd.Outcome}
		if !sd.CheckedAt.IsZero() {
			ss.CheckedAt = sd.CheckedAt.UTC().Format(time.RFC3339)
		}
		if !sd.DoneAt.IsZero() {
			ss.DoneAt = sd.DoneAt.UTC().Format(time.RFC3339)
		} else {
			ss.ExpiresAt = seedExpiry(sd).UTC().Format(time.RFC3339)
		}
		st.Seeds = append(st.Seeds, ss)
	}
	rls, err := db.Relists(ctx)
	if err != nil {
		return Status{}, err
	}
	gone, err := db.GonePlaces(ctx, a.now())
	if err != nil {
		return Status{}, err
	}
	st.Recovery.Pending = []StatusRelist{}
	for _, r := range rls {
		sr := StatusRelist{Place: r.Place, Bucket: r.Bucket, Error: r.Error}
		if since, ok := gone[r.Place]; ok {
			sr.GoneSince = since.UTC().Format(time.RFC3339)
		}
		st.Recovery.Pending = append(st.Recovery.Pending, sr)
	}
	cs, err := db.Conflicts(ctx)
	if err != nil {
		return Status{}, err
	}
	st.Recovery.Conflicts = []StatusConflict{}
	for _, c := range cs {
		st.Recovery.Conflicts = append(st.Recovery.Conflicts, StatusConflict{Bucket: c.Bucket, Key: c.Key,
			Reason: c.Reason, Places: c.Places})
	}
	ns, err := db.NewestKeys(ctx)
	if err != nil {
		return Status{}, err
	}
	st.Recovery.Newest = []StatusNewest{}
	for _, k := range ns {
		st.Recovery.Newest = append(st.Recovery.Newest, StatusNewest{Bucket: k.Bucket, Key: k.Key, SHA256: k.SHA256,
			DecidedBy: k.DecidedBy, Reason: k.Reason, Places: k.Places})
	}
	singles, err := db.SingleSources(ctx)
	if err != nil {
		return Status{}, err
	}
	st.Recovery.Unverified = []StatusUnverified{}
	if len(singles) > 0 {
		for _, b := range bs {
			if n := singles[b.Name]; n > 0 && !profiles.Get(b.Profile).Encrypted {
				st.Recovery.Unverified = append(st.Recovery.Unverified, StatusUnverified{Bucket: b.Name, Objects: n})
			}
		}
	}
	sfs, err := db.SettleFailed(ctx)
	if err != nil {
		return Status{}, err
	}
	st.Recovery.SettleFailed = []StatusSettleFailed{}
	for _, f := range sfs {
		st.Recovery.SettleFailed = append(st.Recovery.SettleFailed, StatusSettleFailed{Place: f.Place, Bucket: f.Bucket,
			Error: f.SettleError, Failures: f.SettleFailures, TriedAt: f.SettleTriedAt.UTC().Format(time.RFC3339)})
	}
	return st, nil
}

func (a *app) statusCmd() *cobra.Command {
	var asJSON, quiet bool
	var wait string
	var timeout time.Duration
	cmd := &cobra.Command{
		Use:   "status",
		Short: "Show this node's state",
		Long: `Show this node's state.

With --wait <bucket>, wait instead until the bucket's latest snapshot
captured before the wait began (for a bucket with no snapshot keys, its
latest write) is offsite at the bucket's copies, so a backup script can
block on replication. Exit codes: 0 offsite; 1 an error, or the daemon
is not running; 2 a usage error; 3 timed out; 4 it cannot be offsite as
things stand (objects refused by a friend, dropped at a full or gone
friend, or with no room in the pool), which status shows.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if wait != "" && asJSON {
				return usageError{errors.New("--wait prints one line; leave out --json")}
			}
			if timeout < 0 {
				return usageError{fmt.Errorf("--timeout %v is negative; 0 waits without a limit", timeout)}
			}
			cfg, log, err := a.load(a.errOut)
			if err != nil {
				return err
			}
			id, err := identity.Load(cfg.ConfigDir())
			if err != nil {
				return err
			}
			if wait != "" {
				db, err := state.Open(cmd.Context(), cfg.DataDir, log)
				if err != nil {
					return err
				}
				defer db.Close()
				db.Clock, db.ReplaceAfter = a.clock, cfg.ReplaceAfter()
				return a.waitOffsite(cmd.Context(), cfg, db, wait, timeout, quiet)
			}
			if quiet {
				return nil
			}
			db, err := state.Open(cmd.Context(), cfg.DataDir, log)
			if err != nil {
				return err
			}
			defer db.Close()
			// As the daemon judges reachability: which friends are gone (D6).
			db.Clock, db.ReplaceAfter = a.clock, cfg.ReplaceAfter()
			profiles, err := profile.Load(filepath.Join(cfg.ConfigDir(), "profiles"))
			if err != nil {
				return err
			}
			st, err := a.collectStatus(cmd.Context(), cfg, id, db, profiles, log)
			if err != nil {
				return err
			}
			if asJSON {
				enc := json.NewEncoder(a.out)
				enc.SetIndent("", "  ")
				return enc.Encode(st)
			}
			fmt.Fprintf(a.out, "Node ID: %s\n", st.Node.ID)
			fmt.Fprintf(a.out, "Role:    %s\n", st.Node.Role)
			fmt.Fprintf(a.out, "Address: %s\n", cmp.Or(st.Node.Address, "none yet; `lendisk serve` chooses a relay region"))
			fmt.Fprintf(a.out, "Config:  %s\n", st.Paths.Config)
			fmt.Fprintf(a.out, "Data:    %s\n", st.Paths.Data)
			if st.Endpoint.S3 != "" {
				fmt.Fprintf(a.out, "S3:      %s\n", st.Endpoint.S3)
			}
			for _, l := range st.Endpoint.Listen {
				fmt.Fprintf(a.out, "LAN:     %s\n", listenerLine(l))
			}
			if st.Endpoint.Metrics != "" {
				fmt.Fprintf(a.out, "Metrics: %s\n", st.Endpoint.Metrics)
			}
			if st.Endpoint.Web != "" {
				fmt.Fprintf(a.out, "Web:     %s\n", st.Endpoint.Web)
			}
			fmt.Fprintf(a.out, "Buckets: %d\n", len(st.Buckets))
			for _, b := range st.Buckets {
				fmt.Fprintf(a.out, "  %s (%s, copies %d), captured %d objects, %d bytes", b.Name, b.Profile, b.Copies,
					b.Queue.Objects, b.Queue.Bytes)
				if b.Queue.Pending > 0 {
					fmt.Fprintf(a.out, ", %d writes in flight", b.Queue.Pending)
				}
				if b.Refused > 0 {
					fmt.Fprintf(a.out, ", %d not replicated (the store's copy changed or cannot be sent; see the log)", b.Refused)
				}
				if b.BelowCopies.Objects > 0 {
					fmt.Fprintf(a.out, ", %d objects, %d bytes at fewer than %d places", b.BelowCopies.Objects,
						b.BelowCopies.Bytes, b.Copies)
					if len(st.FormerFriends) > 0 {
						fmt.Fprint(a.out, " (copies at an ended friendship no longer count)")
					}
				}
				fmt.Fprintln(a.out)
				if b.OutsideTrust {
					fmt.Fprintf(a.out, "    %s\n", outsideTrustLine)
				}
				if b.SingleCopy {
					fmt.Fprintf(a.out, "    %s\n", singleCopyLine)
				}
				for _, l := range offsiteLines(b) {
					fmt.Fprintf(a.out, "    %s\n", l)
				}
				for _, l := range changedLines(b) {
					fmt.Fprintf(a.out, "    %s\n", l)
				}
				if f := b.KopiaFormat1; f != nil {
					fmt.Fprintf(a.out, "    ! Kopia repository in format version 1, which lendisk does not support (blob %s, %s);\n", f.Key, f.Since)
					fmt.Fprintf(a.out, "      writes are accepted and replicated as before; run `%s` (Kopia 0.9 or later)\n", f.Fix)
				}
				if l := replacingLine(b); l != "" {
					fmt.Fprintf(a.out, "    %s\n", l)
				}
				for _, l := range reconciledLines(b.Reconciled) {
					fmt.Fprintf(a.out, "    %s\n", l)
				}
				for _, r := range b.Replicas {
					fmt.Fprintf(a.out, "    %s\n", replicaLine(r))
				}
			}
			if st.Pool.SingleFriend && st.Node.Role != "lender" { // no copies to lose (PEER-9)
				fmt.Fprintln(a.out, singleFriendLine)
			}
			if m := st.StoreMarkerMissing; m != "" {
				fmt.Fprintf(a.out, "! Store marker %s is missing: the store may be unmounted or replaced, so nothing is reconciled;\n", m)
				fmt.Fprintf(a.out, "  check the mount, and if the store is the right one: touch %s\n", m)
			}
			for _, l := range bitrotLines(st.Bitrot) {
				fmt.Fprintln(a.out, l)
			}
			if st.Lending != nil {
				fmt.Fprintf(a.out, "Lending: at most %s (%s); numbers and open invites take %s\n",
					humanSize(st.Lending.MaxTotal), st.Lending.From, humanSize(st.Lending.Numbers))
			}
			for _, l := range capacityLines(st.Capacity, st.Node.Role) {
				fmt.Fprintln(a.out, l)
			}
			if st.Node.Role == "lender" {
				fmt.Fprintf(a.out, "  to back up here too, set role = \"full\" in %s and restart `lendisk serve`; friendships stay as they are\n", cfg.Path)
			}
			// Places are where this node's copies go; a lender-only node
			// sends none (PEER-9), and its friends are in the lines above.
			// status --json keeps them.
			if len(st.Places) > 0 && st.Node.Role != "lender" {
				fmt.Fprintf(a.out, "Places:  %d\n", len(st.Places))
			} else if len(st.Places) > 0 {
				fmt.Fprintln(a.out, "Paths:")
			}
			for _, p := range st.Places {
				if st.Node.Role == "lender" {
					// No copies go out (PEER-9), but how each friend is
					// reached still matters (NET-4).
					if p.Kind == "friend" && !p.Removed {
						fmt.Fprintf(a.out, "  %s (friend): %s\n", p.Place, cmp.Or(pathText(p.Path, p.PathRelay), "path not known yet"))
					}
					continue
				}
				if p.Removed {
					fmt.Fprintf(a.out, "  %s (former friend): its copies no longer count; nothing more is sent there\n", p.Place)
					continue
				}
				fmt.Fprintf(a.out, "  %s (%s): %s, queue %d objects, %d bytes, lag %s", p.Place, p.Kind, placeStates[p.State],
					p.Queue.Objects, p.Queue.Bytes, time.Duration(p.LagSeconds)*time.Second)
				if t := pathText(p.Path, p.PathRelay); t != "" {
					fmt.Fprintf(a.out, ", %s", t)
				}
				if p.Refused > 0 {
					fmt.Fprintf(a.out, ", %d refused", p.Refused)
				}
				if p.Dropping > 0 {
					fmt.Fprintf(a.out, ", %s moved away to delete", countCopies(p.Dropping))
				}
				if p.Detail != "" {
					fmt.Fprintf(a.out, " (%s)", p.Detail)
				}
				fmt.Fprintln(a.out)
			}
			switch m := st.Manifest; {
			case m.Version == 0:
				fmt.Fprintln(a.out, "Manifest: not built yet; `lendisk serve` builds it")
			case m.Friends == 0:
				fmt.Fprintf(a.out, "Manifest: version %d, no friend to hold it\n", m.Version)
			case len(m.Pending) == 0:
				fmt.Fprintf(a.out, "Manifest: version %d, held by every friend\n", m.Version)
			default:
				fmt.Fprintf(a.out, "Manifest: version %d, not yet at %d of %d friends\n", m.Version, len(m.Pending), m.Friends)
				for _, p := range m.Pending {
					fmt.Fprintf(a.out, "  %s holds version %d", p.Peer, p.Held)
					if p.Error != "" {
						fmt.Fprintf(a.out, " (last push: %s)", p.Error)
					}
					fmt.Fprintln(a.out)
				}
			}
			for _, sd := range st.Seeds {
				if sd.Outcome != "" {
					continue
				}
				fmt.Fprintf(a.out, "Seeding %s from a disk: bucket %s, %d of %d objects confirmed; held from the network until the friend imports it\n",
					sd.Place, sd.Bucket, sd.Confirmed, sd.Objects)
				exported, _ := time.Parse(time.RFC3339, sd.ExportedAt)
				fmt.Fprintf(a.out, "  exported %s ago; if the friend's list confirms nothing more, the rest go by the network from %s\n",
					ageText(a.now().Sub(exported)), textTime(sd.ExpiresAt))
				fmt.Fprintf(a.out, "  to send it by the network now instead: lendisk export --cancel %s --for %s\n", sd.Bucket, sd.Place)
				if sd.Error != "" {
					fmt.Fprintf(a.out, "  (last list: %s)\n", sd.Error)
				}
			}
			if n := len(st.Recovery.Pending); n > 0 {
				fmt.Fprintf(a.out, "Recovery: %d lists of what a friend holds not read yet; read when the friend answers\n", n)
				for _, r := range st.Recovery.Pending {
					fmt.Fprintf(a.out, "  %s at %s", r.Bucket, r.Place)
					if r.GoneSince != "" {
						fmt.Fprintf(a.out, " (gone: no answer since %s, longer than replication.replace_after; "+
							"not listed until it answers again, and its copies count as gone)", textTime(r.GoneSince))
					} else if r.Error != "" {
						fmt.Fprintf(a.out, " (last try: %s)", r.Error)
					}
					fmt.Fprintln(a.out)
				}
			}
			if n := len(st.Recovery.Conflicts); n > 0 {
				fmt.Fprintf(a.out, "Recovery: %d objects in conflict, used by nothing until you pick a friend's version:\n", n)
				for _, c := range st.Recovery.Conflicts {
					fmt.Fprintf(a.out, "  %s %s: %s\n", c.Bucket, c.Key, c.Reason)
					for _, p := range slices.Sorted(maps.Keys(c.Places)) {
						fmt.Fprintf(a.out, "    %s holds %s: `lendisk bucket resolve %s %s %s`\n", p, c.Places[p], c.Bucket, c.Key, p)
					}
				}
			}
			if n := len(st.Recovery.Newest); n > 0 {
				fmt.Fprintf(a.out, "Recovery: %d objects the friends disagreed about; the newest version is used:\n", n)
				for _, k := range st.Recovery.Newest {
					fmt.Fprintf(a.out, "  %s %s: %s\n", k.Bucket, k.Key, k.Reason)
					for _, p := range slices.Sorted(maps.Keys(k.Places)) {
						if k.Places[p] != k.SHA256 {
							fmt.Fprintf(a.out, "    to use %s's %s instead: `lendisk bucket resolve %s %s %s`\n", p, k.Places[p], k.Bucket, k.Key, p)
						}
					}
				}
			}
			for _, u := range st.Recovery.Unverified {
				fmt.Fprintf(a.out, "Recovery: %d objects of %s came from one friend alone, unverified\n", u.Objects, u.Bucket)
			}
			if n := len(st.Recovery.SettleFailed); n > 0 {
				fmt.Fprintf(a.out, "Recovery: %d lists read whose objects could not be decided yet; tried again every round:\n", n)
				for _, f := range st.Recovery.SettleFailed {
					fmt.Fprintf(a.out, "  %s at %s (%d tries, last %s: %s)\n", f.Bucket, f.Place, f.Failures, textTime(f.TriedAt), f.Error)
				}
			}
			if n := len(st.FormerFriends); n > 0 {
				fmt.Fprintf(a.out, "Ended friendships: %d, replicas kept until the purge\n", n)
				tw := tabwriter.NewWriter(a.out, 0, 4, 1, ' ', 0)
				formerLines(tw, st.FormerFriends)
				tw.Flush()
			}
			if len(st.Alerts) == 0 {
				fmt.Fprintln(a.out, "Alerts:  none")
			} else {
				fmt.Fprintf(a.out, "Alerts:  %d\n", len(st.Alerts))
			}
			for _, al := range st.Alerts {
				fmt.Fprintf(a.out, "  since %s: %s\n", al.RaisedAt, al.Message)
			}
			fmt.Fprintf(a.out, "versitygw %s, tailcat %s\n", st.Versions.Versitygw, st.Versions.Tailcat)
			return nil
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "print status as JSON")
	cmd.Flags().BoolVar(&quiet, "quiet", false, "print nothing; exit 0 if the node is set up (for health checks)")
	cmd.Flags().StringVar(&wait, "wait", "", "wait until `bucket`'s latest snapshot is offsite at its copies (exit 3 on timeout, 4 if it cannot be)")
	cmd.Flags().DurationVar(&timeout, "timeout", 24*time.Hour, "with --wait, how long to wait; 0 waits without a limit")
	return cmd
}
