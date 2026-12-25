package web

import (
	"cmp"
	"fmt"
	"maps"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
)

// overflowPrefix marks an overflow target where a place is a friend's
// node ID or a target: replicas and alert subjects.
const overflowPrefix = "overflow:"

// Tones are how a mark is coloured; each has a symbol of its own, so
// colour never carries the meaning alone.
const (
	good  = "ok"
	doing = "doing"
	warn  = "warn"
	bad   = "bad"
	plain = "plain"
)

// mark is a state in a word or two.
type mark struct{ Tone, Text string }

// Symbol is the mark's symbol, "" for a plain one.
func (m mark) Symbol() string {
	return map[string]string{good: "●", doing: "◐", warn: "▲", bad: "▲"}[m.Tone]
}

// moment is a time as an age, with the exact time beside it.
type moment struct{ ISO, Exact, Ago string }

// meter is a use of a limit.
type meter struct {
	Used, Of string
	Percent  int64
	High     bool // above 90%
}

// note is an alert, or something going on that wants a line or more.
type note struct {
	Title, Text string
	Urgent      bool
	Since       *moment
	About       []link
	Commands    []string
}

type link struct{ Text, Href, Title string }

type entry struct {
	link
	Mark mark
	Code bool // the text is a node ID
}

type group struct {
	Title   string
	Entries []entry
}

type fact struct {
	Name  string
	Text  string // also what stands where When is absent
	When  *moment
	More  string // follows When
	Meter *meter
	Mark  *mark
	Copy  bool // Text is an ID or address to copy
}

type bucketView struct {
	link
	State, Flag mark
	Latest      *moment
	Safe        *moment
	Facts       []fact
	Notes       []note
}

type friendView struct {
	link
	ID           string
	State, Flag  mark
	Path         string
	There, Here  *meter
	Waiting, Lag string
	Facts        []fact
	Notes        []note
}

type overflowView struct {
	link
	Flag  mark
	Facts []fact
	Notes []note
}

// view is what the templates render.
type view struct {
	Title       string
	Selected    string // the path of the entry shown
	Checked     moment
	Headline    string
	Summary     string
	New         bool // no bucket yet
	Alerts      []note
	Events      []note
	Buckets     []bucketView
	Friends     []friendView
	Overflows   []overflowView
	Room        []fact
	Node        []fact
	Bucket      *bucketView
	Friend      *friendView
	Overflow    *overflowView
	NewCommands []note
	now         time.Time
}

// Nav is the list beside the page.
func (v *view) Nav() []group {
	over := entry{link: link{Text: "Overview", Href: "/"}}
	if n := len(v.Alerts); n > 0 {
		over.Mark = mark{warn, count(int64(n), "alert", "alerts")}
	}
	out := []group{{Entries: []entry{over}}}
	var es []entry
	for _, b := range v.Buckets {
		es = append(es, entry{link: b.link, Mark: b.Flag})
	}
	out = append(out, group{"Buckets", es})
	es = nil
	for _, f := range v.Friends {
		es = append(es, entry{link: f.link, Mark: f.Flag, Code: true})
	}
	out = append(out, group{"Friends", es})
	es = nil
	for _, o := range v.Overflows {
		es = append(es, entry{link: o.link, Mark: o.Flag})
	}
	out = append(out, group{"Overflow", es}, group{Entries: []entry{{link: link{Text: "This node", Href: "/node"}}}})
	return slices.DeleteFunc(out, func(g group) bool { return len(g.Entries) == 0 })
}

func (v *view) pickBucket(name string) bool {
	for i := range v.Buckets {
		if v.Buckets[i].Text == name {
			v.Bucket = &v.Buckets[i]
			v.Selected, v.Title = v.Bucket.Href, name
			return true
		}
	}
	return false
}

func (v *view) pickFriend(id string) bool {
	for i := range v.Friends {
		if v.Friends[i].ID == id {
			v.Friend = &v.Friends[i]
			v.Selected, v.Title = v.Friend.Href, "Friend "+v.Friend.Text
			return true
		}
	}
	return false
}

func (v *view) pickOverflow(name string) bool {
	for i := range v.Overflows {
		if v.Overflows[i].Text == name {
			v.Overflow = &v.Overflows[i]
			v.Selected, v.Title = v.Overflow.Href, name
			return true
		}
	}
	return false
}

func newView(st *Status, now time.Time) *view {
	v := &view{Selected: "/", now: now, New: len(st.Buckets) == 0,
		Checked: moment{ISO: now.UTC().Format(time.RFC3339), Exact: exact(now)}}
	about := map[string][]note{} // by bucketHref, friendHref or overflowHref
	for _, a := range st.Alerts {
		n := v.alert(st, a)
		v.Alerts = append(v.Alerts, n)
		for _, l := range n.About {
			about[l.Href] = append(about[l.Href], n)
		}
	}
	replicas := map[string]map[string]Replica{} // place, then bucket
	for _, b := range st.Buckets {
		for _, r := range b.Replicas {
			if replicas[r.Peer] == nil {
				replicas[r.Peer] = map[string]Replica{}
			}
			replicas[r.Peer][b.Name] = r
		}
		v.Buckets = append(v.Buckets, v.bucket(b, about[bucketHref(b.Name)]))
	}
	var room Capacity
	if st.Capacity != nil {
		room = *st.Capacity
	}
	for _, p := range st.Places {
		if p.Kind != "friend" || p.Removed {
			continue
		}
		f := Friend{Peer: p.Place}
		if i := slices.IndexFunc(room.Friends, func(f Friend) bool { return f.Peer == p.Place }); i >= 0 {
			f = room.Friends[i]
		}
		v.Friends = append(v.Friends, v.friend(p, f, replicas[p.Place], about[friendHref(p.Place)]))
	}
	for _, o := range room.Overflow {
		var p Place
		if i := slices.IndexFunc(st.Places, func(p Place) bool { return p.Kind == "overflow" && p.Place == o.Name }); i >= 0 {
			p = st.Places[i]
		}
		v.Overflows = append(v.Overflows, v.overflow(o, p, replicas[overflowPrefix+o.Name], about[overflowHref(o.Name)]))
	}
	v.Events = v.events(st)
	v.verdict(st)
	v.Title = v.Headline
	v.Room = v.room(st, room)
	v.Node = v.node(st)
	if v.New {
		v.NewCommands = []note{
			{Title: "Make a bucket for your backup tool", Commands: []string{"lendisk bucket add laptop --profile restic"}},
			{Title: "Invite a friend, and send them the invite it prints", Commands: []string{"lendisk invite --quota 80G"}}}
	}
	return v
}

// verdict answers whether the backups are offsite.
func (v *view) verdict(st *Status) {
	var short []Bucket
	written := false
	for _, b := range st.Buckets {
		written = written || b.Offsite.Latest > 0
		if !b.Offsite.Complete {
			short = append(short, b)
		}
	}
	switch {
	case v.New:
		v.Headline, v.Summary = "Nothing is backed up yet", "Two commands get you started."
	case len(short) == 0 && !written:
		v.Headline = "Nothing is backed up yet"
		v.Summary = "Your buckets are empty. `lendisk bucket show <name>` prints the settings for your backup tool."
	case len(short) == 0:
		v.Headline, v.Summary = "All your backups are offsite", "Everything written has the copies you asked for."
	default:
		var names []string
		for _, b := range short {
			names = append(names, b.Name)
		}
		switch len(names) {
		case 1:
			v.Headline = names[0] + " is not fully offsite yet"
		case 2:
			v.Headline = names[0] + " and " + names[1] + " are not fully offsite yet"
		default:
			v.Headline = fmt.Sprintf("%d buckets are not fully offsite yet", len(names))
		}
		var parts []string
		for _, b := range short {
			parts = append(parts, v.shortText(b))
		}
		v.Summary = strings.Join(parts, " ")
	}
}

// shortText says what a bucket that is not offsite lacks, and what of it
// is safe.
func (v *view) shortText(b Bucket) string {
	o, s := b.Offsite, ""
	switch {
	case o.LatestSnapshot != nil && o.LatestSnapshot.Offsite:
		return b.Name + ": the latest snapshot is offsite; what was written after it is not yet."
	case o.LatestSnapshot != nil:
		s = fmt.Sprintf("%s: the snapshot from %s still lacks copies of %s (%s).", b.Name, v.ago(o.LatestSnapshot.CapturedAt),
			count(o.Waiting.Objects, "object", "objects"), size(o.Waiting.Bytes))
	default:
		s = fmt.Sprintf("%s: %s (%s) lack copies.", b.Name, count(o.Waiting.Objects, "object", "objects"), size(o.Waiting.Bytes))
	}
	if o.Stuck.Objects > 0 {
		s += fmt.Sprintf(" %s cannot be sent as things stand.", count(o.Stuck.Objects, "object", "objects"))
	}
	if o.Snapshot != nil {
		s += fmt.Sprintf(" The one from %s is safe.", v.ago(o.Snapshot.CapturedAt))
	}
	return s
}

func (v *view) bucket(b Bucket, notes []note) bucketView {
	o := b.Offsite
	out := bucketView{link: link{Text: b.Name, Href: bucketHref(b.Name)}, Notes: notes}
	switch {
	case o.Latest == 0:
		out.State = mark{plain, "Empty"}
	case o.Complete:
		out.State = mark{good, "Offsite"}
	case o.Stuck.Objects > 0:
		out.State = mark{bad, count(o.Stuck.Objects, "object", "objects") + " stuck"}
	case o.Waiting.Objects > 0:
		out.State = mark{doing, count(o.Waiting.Objects, "object", "objects") + " to go"}
	default:
		out.State = mark{doing, "Sending"}
	}
	out.Flag = out.State
	if len(notes) > 0 && out.State.Tone != bad {
		out.Flag = mark{warn, "Alert"}
	}
	if o.LatestSnapshot != nil {
		out.Latest = v.when(o.LatestSnapshot.CapturedAt)
	}
	switch {
	case o.Snapshot != nil:
		out.Safe = v.when(o.Snapshot.CapturedAt)
	case o.LatestSnapshot == nil:
		out.Safe = v.when(o.Through)
	}
	if b.SingleCopy {
		out.Notes = append(slices.Clone(notes), note{Title: "Each object is held by one friend only",
			Text: "If that friend is lost, so is the offsite copy.", Commands: commands("lendisk", "bucket", "set", b.Name, "--copies", "2")})
	}
	if b.OutsideTrust {
		out.Notes = append(slices.Clone(out.Notes), note{Title: "Friends can read this bucket",
			Text: "Its tool does not encrypt, so every friend holding a copy can read it."})
	}
	out.Facts = []fact{
		{Name: "Latest snapshot", When: out.Latest, Text: "None yet"},
		{Name: "Offsite up to", When: out.Safe, Text: "Nothing yet"},
		{Name: "Still lacks copies", Text: objects(o.Waiting.Objects, o.Waiting.Bytes, "Nothing")},
	}
	if o.Stuck.Objects > 0 {
		out.Facts = append(out.Facts, fact{Name: "Cannot be sent", Mark: &mark{bad, objects(o.Stuck.Objects, o.Stuck.Bytes, "")}})
	}
	if b.Refused > 0 {
		out.Facts = append(out.Facts, fact{Name: "Not replicated", Mark: &mark{warn, count(b.Refused, "object", "objects") + " the store cannot supply"}})
	}
	if t := replacing(b.Replacing); t != "" {
		out.Facts = append(out.Facts, fact{Name: "Moving copies", Text: t})
	}
	out.Facts = append(out.Facts,
		fact{Name: "Below its copies", Text: objects(b.BelowCopies.Objects, b.BelowCopies.Bytes, "Nothing")},
		fact{Name: "Copies of each object", Text: fmt.Sprint(b.Copies)},
		fact{Name: "Backup tool", Text: b.Profile},
		fact{Name: "Written", Text: objects(b.Queue.Objects, b.Queue.Bytes, "Nothing")})
	for _, r := range b.Replicas {
		out.Facts = append(out.Facts, v.check("Verified at "+placeText(r.Peer), r))
	}
	return out
}

func (v *view) check(name string, r Replica) fact {
	switch {
	case r.Unverified:
		return fact{Name: name, Mark: &mark{bad, strings.TrimSuffix("Failed a check "+v.ago(r.UnverifiedSince)+": "+r.Detail, ": ")}}
	case r.LastVerified == "" && r.Error != "":
		return fact{Name: name, Text: "Not yet; the last check got no answer: " + r.Error}
	case r.LastVerified == "":
		return fact{Name: name, Text: "Not yet"}
	}
	f := fact{Name: name, When: v.when(r.LastVerified)}
	if r.LastFullAt != "" {
		f.More = "every object checked whole " + v.ago(r.LastFullAt)
	}
	return f
}

// placeStates are Place.State for a person; an unknown one is shown as
// it is.
var placeStates = map[string]mark{
	"ok":       {good, "Online"},
	"retrying": {bad, "Not answering"},
	"removed":  {bad, "Refuses this node"},
	"quota":    {warn, "No room left"},
	"busy":     {warn, "Busy"},
	"store":    {warn, "Waits for this node's store"},
	"":         {plain, "Not contacted yet"},
}

func stateMark(s string) mark {
	if m, ok := placeStates[s]; ok {
		return m
	}
	return mark{warn, s}
}

func (v *view) friend(p Place, f Friend, replicas map[string]Replica, notes []note) friendView {
	out := friendView{link: link{Text: short(p.Place), Href: friendHref(p.Place), Title: p.Place}, ID: p.Place,
		State: stateMark(p.State), There: use(f.UseThere, f.Quota), Here: use(f.UseHere, f.Quota), Notes: notes,
		Waiting: objects(p.Queue.Objects, p.Queue.Bytes, "Nothing")}
	if p.State == "ok" {
		out.Path = p.Path
		if p.Path == "relayed" && p.PathRelay != "" {
			out.Path = "relayed via " + p.PathRelay
		}
	}
	if p.Queue.Objects > 0 && p.LagSeconds > 0 {
		out.Lag = "oldest waited " + span(time.Duration(p.LagSeconds)*time.Second)
	}
	failed := false
	for _, r := range replicas {
		failed = failed || r.Unverified
	}
	// The worst thing about it, so the list never hides an alert.
	switch {
	case out.State.Tone == bad:
		out.Flag = out.State
	case failed:
		out.Flag = mark{bad, "Failed a check"}
	case p.Refused > 0:
		out.Flag = mark{warn, fmt.Sprintf("%d refused", p.Refused)}
	case out.State.Tone == warn:
		out.Flag = out.State
	case out.There.High:
		out.Flag = mark{warn, fmt.Sprintf("%d%% used", out.There.Percent)}
	case len(notes) > 0:
		out.Flag = mark{warn, "Alert"}
	default:
		out.Flag = out.State
	}
	out.Facts = []fact{
		{Name: "Node ID", Text: p.Place, Copy: true},
		{Name: "Last answered", When: v.when(p.LastOK), Text: "Never"},
		{Name: "You store there", Meter: out.There},
		{Name: "They store here", Meter: out.Here},
		{Name: "Waiting to be sent", Text: strings.TrimSuffix(out.Waiting+", "+out.Lag, ", ")},
	}
	if p.PathEndpoint != "" && p.State == "ok" {
		out.Facts = append(out.Facts, fact{Name: "Reached at", Text: p.PathEndpoint})
	}
	if p.Detail != "" {
		out.Facts = append(out.Facts, fact{Name: "Last problem", Text: p.Detail})
	}
	if p.Refused > 0 {
		out.Facts = append(out.Facts, fact{Name: "Refused for good", Mark: &mark{warn, count(p.Refused, "object", "objects")}})
	}
	if p.Dropping > 0 {
		out.Facts = append(out.Facts, fact{Name: "To be deleted there", Text: count(p.Dropping, "copy", "copies") + " moved elsewhere"})
	}
	for _, b := range slices.Sorted(maps.Keys(replicas)) {
		out.Facts = append(out.Facts, v.check(b+" verified", replicas[b]))
	}
	return out
}

func (v *view) overflow(o Overflow, p Place, replicas map[string]Replica, notes []note) overflowView {
	m := use(o.Use, o.MaxBytes)
	out := overflowView{link: link{Text: o.Name, Href: overflowHref(o.Name)}, Notes: notes}
	state := stateMark(p.State)
	switch {
	case state.Tone == bad || state.Tone == warn:
		out.Flag = state
	case len(notes) > 0 && !m.High:
		out.Flag = mark{warn, "Alert"}
	case m.High:
		out.Flag = mark{warn, fmt.Sprintf("%d%% used", m.Percent)}
	case o.MaxBytes > 0:
		out.Flag = mark{plain, fmt.Sprintf("%d%% used", m.Percent)}
	}
	out.Facts = []fact{
		{Name: "State", Mark: &state},
		{Name: "Used", Meter: m},
		{Name: "Copies no friend has room for", Text: objects(o.DataObjects, o.DataBytes, "None")},
		{Name: "Waiting to be sent", Text: objects(p.Queue.Objects, p.Queue.Bytes, "Nothing")},
		{Name: "Where", Text: strings.TrimSpace(o.Bucket + " at " + o.Endpoint)},
	}
	if o.PricePerGB > 0 {
		out.Facts = append(out.Facts, fact{Name: "Estimated cost", Text: fmt.Sprintf("%.2f a month, at the %g a GB you set", o.MonthlyCost, o.PricePerGB)})
	}
	full := "Not set up"
	if o.FullCycleSeconds > 0 {
		full = "Every object within " + span(time.Duration(o.FullCycleSeconds)*time.Second)
	}
	out.Facts = append(out.Facts, fact{Name: "Full check", Text: full})
	switch o.Retention {
	case "provider":
		out.Facts = append(out.Facts, fact{Name: "Deleted copies", Text: "Kept by the provider"})
	case "client-side":
		out.Facts = append(out.Facts, fact{Name: "Deleted copies", Text: "Held by this node: " + objects(o.Tombstones, o.TombstoneBytes, "none")})
	}
	if o.DeleteDenied > 0 {
		out.Facts = append(out.Facts, fact{Name: "Deletes refused", Mark: &mark{warn, objects(o.DeleteDenied, o.DeleteDeniedBytes, "")}})
	}
	if o.Removing != "" {
		out.Facts = append(out.Facts, fact{Name: "Being removed since", When: v.when(o.Removing)})
	}
	if p.Detail != "" {
		out.Facts = append(out.Facts, fact{Name: "Last problem", Text: p.Detail})
	}
	for _, b := range slices.Sorted(maps.Keys(replicas)) {
		out.Facts = append(out.Facts, v.check(b+" verified", replicas[b]))
	}
	return out
}

func (v *view) room(st *Status, c Capacity) []fact {
	var out []fact
	if st.Capacity != nil {
		out = append(out, fact{Name: "Your data, of what quotas can protect", Meter: use(c.RepositorySize, c.Protectable)})
	}
	if l := st.Lending; l != nil {
		out = append(out, fact{Name: "Lent to friends, of the most you lend", Meter: use(l.Numbers, l.MaxTotal)})
	}
	var r Replacing
	for _, b := range st.Buckets {
		r.Queued, r.QueuedBytes, r.Dropping = r.Queued+b.Replacing.Queued, r.QueuedBytes+b.Replacing.QueuedBytes, r.Dropping+b.Replacing.Dropping
	}
	return append(out, fact{Name: "Moving copies", Text: cmp.Or(replacing(r), "Nothing")})
}

func (v *view) node(st *Status) []fact {
	out := []fact{{Name: "Node ID", Text: st.Node.ID, Copy: true}}
	if st.Node.Address != "" {
		out = append(out, fact{Name: "Address", Text: st.Node.Address, Copy: true})
	} else {
		out = append(out, fact{Name: "Address", Text: "None yet"})
	}
	if st.Endpoint.S3 != "" {
		out = append(out, fact{Name: "S3 endpoint", Text: st.Endpoint.S3})
	}
	for _, l := range st.Endpoint.Listen {
		f := fact{Name: "S3 on the network", Text: cmp.Or(l.URL, "no address on "+l.Interface+" now")}
		if l.Plaintext {
			f.Text += ", plaintext"
		}
		out = append(out, f)
	}
	if st.Endpoint.Metrics != "" {
		out = append(out, fact{Name: "Metrics", Text: st.Endpoint.Metrics})
	}
	m, held := st.Manifest, ""
	switch {
	case m.Version == 0:
		held = "Not built yet"
	case m.Friends == 0:
		held = "No friend to hold it"
	case len(m.Pending) == 0:
		held = fmt.Sprintf("Held by every friend (version %d)", m.Version)
	default:
		held = fmt.Sprintf("Not yet at %d of %s (version %d)", len(m.Pending), count(int64(m.Friends), "friend", "friends"), m.Version)
	}
	out = append(out, fact{Name: "Recovery manifest", Text: held})
	disk := "Not started"
	if b := st.Bitrot; b != nil {
		disk = count(b.Objects, "object", "objects") + " checked this cycle"
		n := int64(0)
		for _, r := range b.Rotten {
			if r.State != "repaired" {
				n++
			}
		}
		if n > 0 {
			out = append(out, fact{Name: "Damaged on this disk", Mark: &mark{bad, count(n, "object", "objects")}})
		} else {
			disk += ", none damaged now"
		}
	}
	if st.Capacity != nil {
		out = append(out, fact{Name: "Local copy", Text: size(st.Capacity.LocalCopy)})
	}
	return append(out, fact{Name: "Local disk check", Text: disk},
		fact{Name: "Versions", Text: fmt.Sprintf("lendisk %s, versitygw %s, tailcat %s", st.Version, st.Versions.Versitygw, st.Versions.Tailcat)})
}

// events are what is rarely there: recovery, seeds, ended friendships.
func (v *view) events(st *Status) []note {
	var out []note
	resolve := func(bucket, key string, places map[string]string, but string) []string {
		var cs []string
		for _, p := range slices.Sorted(maps.Keys(places)) {
			if places[p] != but && !strings.HasPrefix(key, "-") { // it would read as an option
				cs = append(cs, commands("lendisk", "bucket", "resolve", bucket, key, p)...)
			}
		}
		return cs
	}
	r := st.Recovery
	for _, c := range r.Conflicts {
		out = append(out, note{Title: "Recovery: choose a version of an object", Urgent: true,
			Text:     fmt.Sprintf("%s, %s: %s. Nothing uses the object until you choose a friend's version.", c.Bucket, c.Key, c.Reason),
			Commands: resolve(c.Bucket, c.Key, c.Places, "")})
	}
	for _, k := range r.Newest {
		out = append(out, note{Title: "Recovery: friends disagreed, the newest version is used",
			Text:     fmt.Sprintf("%s, %s: %s. To use another friend's version instead:", k.Bucket, k.Key, k.Reason),
			Commands: resolve(k.Bucket, k.Key, k.Places, k.SHA256)})
	}
	for _, p := range r.Pending {
		n := note{Title: "Recovery: a list is not read yet", Text: fmt.Sprintf("What %s holds of %s is read when it answers.", placeText(p.Place), p.Bucket)}
		if p.GoneSince != "" {
			n.Text += " It last answered " + v.ago(p.GoneSince) + ", so its copies count as gone."
		} else if p.Error != "" {
			n.Text += " Last try: " + p.Error
		}
		out = append(out, n)
	}
	for _, f := range r.SettleFailed {
		out = append(out, note{Title: "Recovery: a list could not be decided yet",
			Text: fmt.Sprintf("%s at %s, tried again every round: %s", f.Bucket, placeText(f.Place), f.Error)})
	}
	for _, u := range r.Unverified {
		out = append(out, note{Title: "Recovery: some objects are unverified",
			Text: fmt.Sprintf("%s of %s came from one friend alone.", count(u.Objects, "object", "objects"), u.Bucket)})
	}
	for _, s := range st.Seeds {
		if s.Outcome != "" {
			continue
		}
		n := note{Title: "Seeding a friend from a disk",
			Text: fmt.Sprintf("%s for %s: %s of %s confirmed. The rest wait for your friend to import the disk, and go over the network %s if nothing more is confirmed. To send them over the network now:",
				s.Bucket, placeText(s.Place), digits(s.Confirmed), count(s.Objects, "object", "objects"), v.ago(s.ExpiresAt)),
			Commands: commands("lendisk", "export", "--cancel", s.Bucket, "--for", s.Place)}
		if s.Error != "" {
			n.Text = "The last list failed: " + s.Error + ". " + n.Text
		}
		out = append(out, n)
	}
	for _, f := range st.FormerFriends {
		by := "You"
		if f.ByPeer {
			by = "They"
		}
		n := note{Title: "Ended friendship: " + short(f.Peer),
			Text: fmt.Sprintf("%s ended it %s. Its copies of your data no longer count. Both sides delete what they hold %s.", by, v.ago(f.RemovedAt), v.ago(f.PurgeAfter))}
		if f.NotifiedAt == "" && !f.ByPeer {
			n.Text += strings.TrimSuffix(" It has not been told yet: "+f.NotifyError, ": ") + "."
		}
		out = append(out, n)
	}
	return out
}

func replacing(r Replacing) string {
	var parts []string
	if r.Queued > 0 {
		parts = append(parts, fmt.Sprintf("%s (%s) to be sent", count(r.Queued, "copy", "copies"), size(r.QueuedBytes)))
	}
	if r.Dropping > 0 {
		parts = append(parts, count(r.Dropping, "copy", "copies")+" to be deleted")
	}
	return strings.Join(parts, ", ")
}

func bucketHref(name string) string   { return "/bucket/" + url.PathEscape(name) }
func friendHref(id string) string     { return "/friend/" + url.PathEscape(id) }
func overflowHref(name string) string { return "/overflow/" + url.PathEscape(name) }

// short is a node ID short enough to read; friends have no names.
func short(id string) string { return id[:min(len(id), 8)] }

// placeText names a place: a friend's short ID or a target's name.
func placeText(p string) string {
	if name, ok := strings.CutPrefix(p, overflowPrefix); ok {
		return name
	}
	return short(p)
}

func use(used, of int64) *meter {
	m := &meter{Used: size(used), Of: size(of)}
	if of > 0 {
		m.Percent = min(max(used, 0)*100/of, 999)
		m.High = used*100 > of*90
	}
	return m
}

// Width is the filled part of the bar.
func (m *meter) Width() int64 { return min(m.Percent, 100) }

func count(n int64, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return digits(n) + " " + many
}

// digits writes n with a comma between thousands.
func digits(n int64) string {
	s := fmt.Sprint(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

func objects(n, bytes int64, none string) string {
	if n == 0 {
		return none
	}
	return fmt.Sprintf("%s, %s", count(n, "object", "objects"), size(bytes))
}

func size(n int64) string {
	units := []string{"B", "KiB", "MiB", "GiB", "TiB", "PiB"}
	f, i := float64(n), 0
	for f >= 1024 && i < len(units)-1 {
		f, i = f/1024, i+1
	}
	if i == 0 {
		return fmt.Sprintf("%d B", n)
	}
	return fmt.Sprintf("%.1f %s", f, units[i])
}

func exact(t time.Time) string { return t.UTC().Format("2006-01-02 15:04 UTC") }

// when is an RFC 3339 time, nil when absent.
func (v *view) when(s string) *moment {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return nil
	}
	return &moment{ISO: s, Exact: exact(t), Ago: v.ago(s)}
}

// ago is an RFC 3339 time as an age, or as how long is left.
func (v *view) ago(s string) string {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return "at an unknown time"
	}
	switch d := v.now.Sub(t); {
	case d >= time.Minute:
		return span(d) + " ago"
	case d > -time.Minute:
		return "just now"
	default:
		return "in " + span(-d)
	}
}

func span(d time.Duration) string {
	switch {
	case d < time.Minute:
		return "less than a minute"
	case d < time.Hour:
		return count(int64(d/time.Minute), "minute", "minutes")
	case d < 48*time.Hour:
		return count(int64(d/time.Hour), "hour", "hours")
	}
	return count(int64(d/(24*time.Hour)), "day", "days")
}

// bare is an argument a shell takes as it is.
var bare = regexp.MustCompile(`^[A-Za-z0-9_./:@+,-]+$`)

// commands is one command line to copy, its arguments quoted for a
// shell, or none: an argument may be a key a friend's node reported, and
// one with a control or invisible character is not offered. A caller passes nothing
// from a friend where an option could stand.
func commands(args ...string) []string {
	out := make([]string, len(args))
	for i, a := range args {
		switch {
		case a == "" || strings.ContainsFunc(a, func(r rune) bool { return !unicode.IsPrint(r) }):
			return nil
		case bare.MatchString(a):
			out[i] = a
		default:
			out[i] = "'" + strings.ReplaceAll(a, "'", `'\''`) + "'"
		}
	}
	return []string{strings.Join(out, " ")}
}
