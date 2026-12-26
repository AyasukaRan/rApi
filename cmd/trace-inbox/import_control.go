package main

import (
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/service"
)

// Backpressure is local to the trace importer. The signed loopback receipt
// covers parsing and the database commit, so its latency is also our measure
// of downstream load. Never query the gateway or DB just to pick a worker count.
type hostLoad struct {
	total, idle      uint64
	busy, memoryHigh bool
}

func sampleHostLoad(previous hostLoad) hostLoad {
	var load hostLoad
	if data, err := os.ReadFile("/proc/stat"); err == nil {
		first, _, _ := strings.Cut(string(data), "\n")
		f := strings.Fields(first)
		if len(f) >= 9 && f[0] == "cpu" {
			for i, field := range f[1:9] {
				value, _ := strconv.ParseUint(field, 10, 64)
				load.total += value
				if i == 3 {
					load.idle = value
				}
			}
			if previous.total != 0 && load.total > previous.total && load.idle >= previous.idle {
				load.busy = (load.idle-previous.idle)*5 < load.total-previous.total
			}
		}
	}
	if data, err := os.ReadFile("/proc/meminfo"); err == nil {
		var total, available uint64
		for line := range strings.SplitSeq(string(data), "\n") {
			k, v, _ := strings.Cut(line, ":")
			if k != "MemTotal" && k != "MemAvailable" {
				continue
			}
			n, _, _ := strings.Cut(strings.TrimSpace(v), " ")
			value, _ := strconv.ParseUint(n, 10, 64)
			if k == "MemTotal" {
				total = value
			} else {
				available = value
			}
		}
		load.memoryHigh = total != 0 && available != 0 && available*10 < total
	}
	// A container can be under pressure even on an otherwise idle host.
	for _, resource := range []string{"cpu", "memory"} {
		data, err := os.ReadFile("/sys/fs/cgroup/" + resource + ".pressure")
		if err != nil {
			continue
		}
		_, avg, _ := strings.Cut(string(data), "some avg10=")
		v, _, _ := strings.Cut(avg, " ")
		pct, _ := strconv.ParseFloat(v, 64)
		if resource == "cpu" && pct > 20 {
			load.busy = true
		}
		if resource == "memory" && pct > 1 {
			load.memoryHigh = true
		}
	}
	return load
}

// Shared receivers reserve half of the 600/min allowance for other work.
// An operator can raise this only when targeting a separate trace receiver.
// Even then, leave at least 20% headroom for retries and legacy senders.
const (
	defaultTraceStarts = 5
	maxTraceStarts     = 8
)

type importControl struct {
	ceiling, limit            int
	inflightLimit             int64
	load                      hostLoad
	starts                    []time.Time
	cursor                    int
	since                     time.Time
	count                     int
	plainBytes                int64
	elapsed, slowest, latency time.Duration
}

func newImportControl(maximum, startsPerSecond int) importControl {
	ceiling := min(maxImportWorkers, max(1, maximum))
	// Expand only the aggregate budget for a dedicated receiver. Each
	// envelope keeps its own size limit and exclusive expansion policy.
	budget := service.SatelliteSyncBodyLimit
	if mib, err := strconv.ParseInt(os.Getenv("TRACE_IMPORT_INFLIGHT_MIB"), 10, 32); err == nil &&
		startsPerSecond > defaultTraceStarts && mib >= budget>>20 && mib <= 2*budget>>20 {
		budget = mib << 20
	}
	return importControl{ceiling: ceiling, limit: min(3, ceiling), inflightLimit: budget, latency: 225 * time.Millisecond,
		starts: make([]time.Time, min(maxTraceStarts, max(1, startsPerSecond)))}
}

// On a dedicated receiver, one large successful transaction should reduce
// concurrency for a sample window, not stop every worker for the retry period.
// Shared receivers keep their original conservative three-second boundary.
func (c *importControl) stalled(r importResult) bool {
	return r.failed || r.duration >= 6*time.Second || (r.duration >= 3*time.Second && len(c.starts) <= defaultTraceStarts)
}

func (c *importControl) observe(r importResult) {
	c.count++
	c.plainBytes += r.plainBytes
	c.elapsed += r.duration
	c.slowest = max(c.slowest, r.duration)
	if c.stalled(r) {
		c.limit = 1
		c.slowest = max(c.slowest, 3*time.Second)
	}
}

func (c *importControl) adjust(now time.Time, ready int, load hostLoad) {
	c.since = now
	c.load = load
	samples := c.count
	if samples > 0 {
		c.latency = c.elapsed / time.Duration(samples)
	}
	// A dedicated receiver commonly needs a second to commit a full batch.
	// Keep capacity for those batches. Any slow sample still halves the
	// next window, and failed receipts immediately stop parallel work.
	grow, shrink, halve := 750*time.Millisecond, 900*time.Millisecond, 1500*time.Millisecond
	dedicated := len(c.starts) > defaultTraceStarts
	if dedicated {
		grow, shrink, halve = 1250*time.Millisecond, 1600*time.Millisecond, 2100*time.Millisecond
	}
	// A full catch-up batch can take two seconds even at a healthy byte
	// rate. Allow one more concurrent commit while each lane is still
	// committing at least 6 MiB/s. Leave small or stalled batches on the
	// latency policy. The independent in-flight byte limit still applies.
	bulk := dedicated && samples > 0 && c.plainBytes >= int64(samples)*(8<<20) &&
		c.elapsed > 0 && c.plainBytes*1000 >= c.elapsed.Milliseconds()*(6<<20)
	switch {
	case load.memoryHigh || load.busy || c.slowest >= 3*time.Second:
		c.limit = max(1, c.limit/2)
	case bulk && ready >= 8:
		if samples >= c.limit && c.limit < int(c.inflightLimit/(16<<20)) {
			c.limit = min(c.ceiling, c.limit+1)
		}
	case !bulk && c.latency >= halve:
		c.limit = max(1, c.limit/2)
	case dedicated && ready < 8:
		// awaitStart already caps work by the number of ready batches.
		// One idle poll must not serialize the next five seconds of a burst.
		c.limit = min(3, c.ceiling)
	case ready < 2:
		c.limit = 1
	case ready < 8:
		c.limit = min(3, ready, c.ceiling)
	case samples == 0:
		// Preserve the low limit until actual receipts arrive.
	case c.latency > shrink:
		c.limit = max(1, c.limit-1)
	case c.latency < grow && samples >= c.limit:
		c.limit = min(c.ceiling, c.limit+1)
	}
	c.count, c.plainBytes, c.elapsed, c.slowest = 0, 0, 0, 0
}

func (c *importControl) started(at time.Time) time.Time {
	c.starts[c.cursor] = at
	c.cursor = (c.cursor + 1) % len(c.starts)
	// Space starts according to recent commit latency. The rolling cap
	// remains independent of how quickly a database acknowledges a batch.
	// Leave modest room for catch-up after jitter, without hitting the
	// receiver with the entire one-second budget at the same instant.
	gap := max(800*time.Millisecond/time.Duration(len(c.starts)), min(time.Second, c.latency/time.Duration(max(1, c.limit)*2)))
	next := at.Add(gap)
	if floor := c.starts[c.cursor].Add(time.Second); floor.After(next) {
		next = floor
	}
	return next
}
