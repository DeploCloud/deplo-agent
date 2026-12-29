package dockercli

import (
	"sync"
	"time"
)

// reads keeps what a read-only docker command printed, for a moment: the agent asked the same ps and inspect
// several times a second, each a new docker process (c38: 9 a second on eu-2, a quarter of its one core).
var reads = struct {
	sync.Mutex
	ttl time.Duration
	gen uint64
	at  map[string]cachedRead
}{at: map[string]cachedRead{}}

type cachedRead struct {
	res Result
	at  time.Time
	gen uint64
}

// CacheReads keeps read-only answers for ttl; zero, the default and every test's, asks docker each time.
func CacheReads(ttl time.Duration) {
	reads.Lock()
	reads.ttl = ttl
	reads.Unlock()
}

func cacheable(args []string) bool {
	return len(args) > 0 && (args[0] == "ps" || args[0] == "inspect" || args[0] == "version" || args[0] == "info")
}

// changes says whether a docker command may change what a read answers: anything but a read.
func changes(args []string) bool {
	if len(args) == 0 || cacheable(args) {
		return false
	}
	switch args[0] {
	// An exec runs inside a container and leaves what ps and inspect say as it was: a backup's or a cron job's no
	// longer clears every read (c39: half of a one-core server's docker processes were the same ps again).
	case "logs", "stats", "events", "images", "system", "exec":
		return false
	}
	return true
}

func forgetReads() {
	reads.Lock()
	reads.gen++
	clear(reads.at)
	reads.Unlock()
}

// forgetAfter clears the reads again once a change has ended: one read while it ran may hold the state before it.
func forgetAfter(args []string) {
	if changes(args) {
		forgetReads()
	}
}
