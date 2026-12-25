package web

// Status is the part of the `status --json` document the page shows, by
// the same names. A field here must exist there with the same type; a
// test in internal/cli holds the two together.
type Status struct {
	Version string `json:"version"`
	Node    struct {
		ID      string `json:"id"`
		Address string `json:"address"`
	} `json:"node"`
	Endpoint struct {
		S3      string     `json:"s3"`
		Metrics string     `json:"metrics"`
		Listen  []Listener `json:"listen"`
	} `json:"endpoint"`
	Versions struct {
		Versitygw string `json:"versitygw"`
		Tailcat   string `json:"tailcat"`
	} `json:"versions"`
	Buckets  []Bucket `json:"buckets"`
	Places   []Place  `json:"places"`
	Alerts   []Alert  `json:"alerts"`
	Manifest struct {
		Version int64 `json:"version"`
		Friends int   `json:"friends"`
		Pending []struct {
			Peer string `json:"peer"`
		} `json:"pending"`
	} `json:"manifest"`
	Recovery      Recovery  `json:"recovery"`
	FormerFriends []Former  `json:"former_friends"`
	Lending       *Lending  `json:"lending"`
	Bitrot        *Bitrot   `json:"bitrot"`
	Capacity      *Capacity `json:"capacity"`
	Seeds         []Seed    `json:"seeds"`
}

// Listener is a non-loopback address of the S3 endpoint.
type Listener struct {
	URL       string `json:"url"`
	Interface string `json:"interface"`
	Plaintext bool   `json:"plaintext"`
}

// Bucket is one of the node's buckets.
type Bucket struct {
	Name         string    `json:"name"`
	Profile      string    `json:"profile"`
	Copies       int       `json:"copies"`
	Queue        Queue     `json:"queue"`
	Refused      int64     `json:"refused"`
	BelowCopies  Count     `json:"below_copies"`
	Replacing    Replacing `json:"replacing"`
	SingleCopy   bool      `json:"single_copy"`
	OutsideTrust bool      `json:"outside_trust"`
	Offsite      Offsite   `json:"offsite"`
	Replicas     []Replica `json:"replicas"`
}

// Queue is objects and their bytes.
type Queue struct {
	Objects int64 `json:"objects"`
	Bytes   int64 `json:"bytes"`
}

// Count is objects and their bytes.
type Count struct {
	Objects int64 `json:"objects"`
	Bytes   int64 `json:"bytes"`
}

// Replacing is what re-placement is doing for a bucket.
type Replacing struct {
	Queued      int64 `json:"queued"`
	QueuedBytes int64 `json:"queued_bytes"`
	Dropping    int64 `json:"dropping"`
}

// Offsite is how far a bucket is offsite.
type Offsite struct {
	Complete       bool      `json:"complete"`
	Latest         int64     `json:"latest"`
	Snapshot       *Snapshot `json:"snapshot"`
	LatestSnapshot *Snapshot `json:"latest_snapshot"`
	Through        string    `json:"through"`
	Waiting        Shortfall `json:"waiting"`
	Stuck          Shortfall `json:"stuck"`
}

// Snapshot is a backup tool's snapshot.
type Snapshot struct {
	CapturedAt string `json:"captured_at"`
	Offsite    bool   `json:"offsite"`
}

// Shortfall is the objects short of copies.
type Shortfall struct {
	Objects int64 `json:"objects"`
	Bytes   int64 `json:"bytes"`
}

// Replica is a place's replica of a bucket and its checks.
type Replica struct {
	Peer            string `json:"peer"`
	LastVerified    string `json:"last_verified"`
	LastFullAt      string `json:"last_full_at"`
	Unverified      bool   `json:"unverified"`
	UnverifiedSince string `json:"unverified_since"`
	Detail          string `json:"detail"`
	Error           string `json:"error"`
}

// Place is a friend or an overflow target.
type Place struct {
	Place        string `json:"place"`
	Kind         string `json:"kind"`
	Removed      bool   `json:"removed"`
	State        string `json:"state"`
	Detail       string `json:"detail"`
	Queue        Queue  `json:"queue"`
	LagSeconds   int64  `json:"lag_seconds"`
	Refused      int64  `json:"refused"`
	Dropping     int64  `json:"dropping"`
	LastOK       string `json:"last_ok"`
	Path         string `json:"path"`
	PathRelay    string `json:"path_relay"`
	PathEndpoint string `json:"path_endpoint"`
}

// Alert is a pending alert.
type Alert struct {
	Kind     string `json:"kind"`
	Subject  string `json:"subject"`
	Message  string `json:"message"`
	RaisedAt string `json:"raised_at"`
}

// Recovery is what a recovered node still has to list or decide.
type Recovery struct {
	Pending []struct {
		Place     string `json:"place"`
		Bucket    string `json:"bucket"`
		Error     string `json:"error"`
		GoneSince string `json:"gone_since"`
	} `json:"pending"`
	Conflicts []struct {
		Bucket string            `json:"bucket"`
		Key    string            `json:"key"`
		Reason string            `json:"reason"`
		Places map[string]string `json:"places"`
	} `json:"conflicts"`
	Newest []struct {
		Bucket string            `json:"bucket"`
		Key    string            `json:"key"`
		SHA256 string            `json:"sha256"`
		Reason string            `json:"reason"`
		Places map[string]string `json:"places"`
	} `json:"newest"`
	Unverified []struct {
		Bucket  string `json:"bucket"`
		Objects int64  `json:"objects"`
	} `json:"unverified"`
	SettleFailed []struct {
		Place  string `json:"place"`
		Bucket string `json:"bucket"`
		Error  string `json:"error"`
	} `json:"settle_failed"`
}

// Former is a friendship that ended.
type Former struct {
	Peer        string `json:"peer"`
	RemovedAt   string `json:"removed_at"`
	ByPeer      bool   `json:"by_peer"`
	NotifiedAt  string `json:"notified_at"`
	NotifyError string `json:"notify_error"`
	PurgeAfter  string `json:"purge_after"`
}

// Lending is the cap on what the node lends and what takes of it.
type Lending struct {
	MaxTotal int64 `json:"max_total"`
	Numbers  int64 `json:"numbers"`
}

// Bitrot is the bit-rot sample.
type Bitrot struct {
	CycleStarted string `json:"cycle_started"`
	Objects      int64  `json:"objects"`
	Rotten       []struct {
		State string `json:"state"`
	} `json:"rotten"`
}

// Capacity is the room friends and overflow targets give.
type Capacity struct {
	RepositorySize int64      `json:"repository_size"`
	Protectable    int64      `json:"protectable"`
	LocalCopy      int64      `json:"local_copy"`
	Friends        []Friend   `json:"friends"`
	Overflow       []Overflow `json:"overflow"`
}

// Friend is a friendship's quota and use both ways.
type Friend struct {
	Peer     string `json:"peer"`
	Quota    int64  `json:"quota"`
	UseThere int64  `json:"use_there"`
	UseHere  int64  `json:"use_here"`
	Cover    int64  `json:"cover"`
}

// Overflow is an overflow target's room and use.
type Overflow struct {
	Name              string  `json:"name"`
	MaxBytes          int64   `json:"max_bytes"`
	Use               int64   `json:"use"`
	Endpoint          string  `json:"endpoint"`
	Bucket            string  `json:"bucket"`
	DataObjects       int64   `json:"data_objects"`
	DataBytes         int64   `json:"data_bytes"`
	PricePerGB        float64 `json:"price_per_gb"`
	MonthlyCost       float64 `json:"monthly_cost"`
	FullCycleSeconds  int64   `json:"full_cycle_seconds"`
	Retention         string  `json:"retention"`
	Tombstones        int64   `json:"tombstones"`
	TombstoneBytes    int64   `json:"tombstone_bytes"`
	DeleteDenied      int64   `json:"delete_denied"`
	DeleteDeniedBytes int64   `json:"delete_denied_bytes"`
	Removing          string  `json:"removing"`
}

// Seed is an export that seeds a friend from a disk.
type Seed struct {
	Place     string `json:"place"`
	Bucket    string `json:"bucket"`
	Objects   int64  `json:"objects"`
	Confirmed int64  `json:"confirmed"`
	Error     string `json:"error"`
	Outcome   string `json:"outcome"`
	ExpiresAt string `json:"expires_at"`
}
