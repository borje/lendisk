package web

import (
	"fmt"
	"slices"
	"strings"
)

// titles are the alerts' kinds in a few words; the alert's own message,
// the one `status` prints, follows it. A test in internal/cli holds the
// list to the kinds there are.
var titles = map[string]string{
	"friend_unreachable":     "A friend does not answer",
	"store_unreadable":       "This node's store cannot be read",
	"objects_not_replicated": "Some objects cannot be replicated",
	"place_refused":          "A friend refused some objects for good",
	"pool_too_small":         "Too few friends for the copies you asked for",
	"copies_dropped":         "Some objects have too few copies",
	"upload_unmatchable":     "An upload blocks replication",
	"key_changed":            "A stored object was changed",
	"kopia_format1":          "A Kopia repository is in an unsupported format",
	"friend_removed":         "A friend ended the friendship",
	"friend_refuses":         "A friend refuses this node",
	"replica_purge_soon":     "An ended friendship is purged soon",
	"quota_high":             "A quota is almost used up",
	"quota_exhausted":        "A friend has no room left for you",
	"lent_over_quota":        "A friend stores more here than its quota",
	"below_copies":           "Some objects have had too few copies for long",
	"replica_unverified":     "A friend failed a check of your data",
	"replica_unchecked":      "A friend's copies have not been checked lately",
	"reconcile_held":         "Objects are missing from the store",
	"store_marker_missing":   "The store may not be mounted",
	"bitrot":                 "This disk damaged some of your objects",
	"lent_bitrot":            "This disk damaged a friend's objects",
	"recovery_sheet_stale":   "Your recovery sheet is out of date",
	"protectable_size":       "Your data nearly outgrows what friends can hold",
	"overflow_receiving":     "Copies are going to an overflow target",
	"overflow_high":          "An overflow target is almost full",
	"overflow_full":          "An overflow target is full",
	"overflow_unreachable":   "An overflow target does not answer",
	"overflow_versioning":    "Versioning changed at an overflow target",
	"seed_stale":             "A seed disk has not been imported",
}

// Title is an alert kind in a few words, "" for one it does not know.
func Title(kind string) string { return titles[kind] }

// alert is a pending alert for the page: what it is about, and a command
// to copy where one is safe to suggest.
func (v *view) alert(st *Status, a Alert) note {
	n := note{Title: titles[a.Kind], Text: a.Message, Urgent: true, Since: v.when(a.RaisedAt)}
	if n.Title == "" {
		n.Title = strings.ReplaceAll(a.Kind, "_", " ")
	}
	place, bucket := subject(st, a)
	switch {
	case place == "":
	case strings.HasPrefix(place, overflowPrefix):
		name := strings.TrimPrefix(place, overflowPrefix)
		n.About = append(n.About, link{Text: name, Href: overflowHref(name)})
	case isFriend(st, place): // one that ended has no page
		n.About = append(n.About, link{Text: short(place), Href: friendHref(place), Title: place})
	}
	if bucket != "" {
		n.About = append(n.About, link{Text: bucket, Href: bucketHref(bucket)})
	}
	switch a.Kind {
	case "quota_high", "quota_exhausted":
		if size := higherQuota(st, place); size != "" {
			n.Commands = commands("lendisk", "peer", "quota", place, size)
		}
	case "replica_unverified":
		n.Commands = commands("lendisk", "verify", bucket, "--peer", place, "--full")
	case "replica_unchecked":
		n.Commands = commands("lendisk", "verify", bucket, "--peer", place)
	case "recovery_sheet_stale":
		n.Commands = commands("lendisk", "recovery-sheet")
	case "seed_stale":
		n.Commands = commands("lendisk", "export", "--cancel", bucket, "--for", place)
	}
	return n
}

// subject is the place, as replicas name it, and the bucket an alert is
// about, "" for none.
func subject(st *Status, a Alert) (place, bucket string) {
	if strings.HasPrefix(a.Kind, "overflow_") {
		return overflowPrefix + a.Subject, ""
	}
	if p, b, ok := strings.Cut(a.Subject, "/"); ok {
		return p, b
	}
	if slices.ContainsFunc(st.Buckets, func(b Bucket) bool { return b.Name == a.Subject }) {
		return "", a.Subject
	}
	return a.Subject, ""
}

func isFriend(st *Status, id string) bool {
	return slices.ContainsFunc(st.Places, func(p Place) bool { return p.Kind == "friend" && !p.Removed && p.Place == id })
}

// higherQuota is a number to suggest for a friendship whose quota runs
// out: the one that covers the node's deficit if there is one, else half
// as much again, in whole GiB or MiB.
func higherQuota(st *Status, peer string) string {
	if st.Capacity == nil {
		return ""
	}
	for _, f := range st.Capacity.Friends {
		if f.Peer != peer || f.Quota <= 0 {
			continue
		}
		n, unit, letter := max(f.Cover, f.Quota+f.Quota/2), int64(1<<30), "G"
		if n < unit {
			unit, letter = 1<<20, "M"
		}
		return fmt.Sprintf("%d%s", (n+unit-1)/unit, letter)
	}
	return ""
}
