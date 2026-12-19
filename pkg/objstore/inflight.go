package objstore

import (
	"context"
	"log"
	"sync"
	"sync/atomic"
)

// maxOverlapLogs bounds the stderr lines one tracker writes. The count and the
// per-event flags carry the full picture; the log only has to make the first
// collisions obvious in the pod log.
const maxOverlapLogs = 20

// This file holds the diagnostics that tell a NooBaa-side failure apart from
// a harness-side one. None of it changes what the workload sends: it only
// observes. In particular nothing here serialises uploads. The tool exists
// to expose concurrency problems, so the tracker reports an overlapping
// upload of one key and lets it go ahead.

type ctxKey int

const (
	iterationKey ctxKey = iota
	attemptKey
)

// WithIteration tags every S3 call made under ctx with the sustained-mode
// pass it belongs to (1 is the first walk of the shard).
func WithIteration(ctx context.Context, n int) context.Context {
	return context.WithValue(ctx, iterationKey, n)
}

func iterationOf(ctx context.Context) int {
	n, _ := ctx.Value(iterationKey).(int)
	return n
}

// attemptInfo carries facts about one attempt from the operation body, which
// is the only place that sees the response, back to the retry loop, which is
// the only place that emits the event.
type attemptInfo struct {
	requestID string
}

func withAttempt(ctx context.Context, a *attemptInfo) context.Context {
	return context.WithValue(ctx, attemptKey, a)
}

// noteRequestID records the S3 request id of a successful attempt so its ok
// event can be matched to the server's own log line. Failed attempts already
// carry the id on the error.
func noteRequestID(ctx context.Context, id string) {
	if a, _ := ctx.Value(attemptKey).(*attemptInfo); a != nil && id != "" {
		a.requestID = id
	}
}

// InflightTracker counts concurrent uploads per bucket and key.
// It is safe for concurrent use.
type InflightTracker struct {
	mu       sync.Mutex
	active   map[string][]*InflightToken
	overlaps atomic.Uint64
	logged   atomic.Uint64
}

// InflightToken is one upload attempt registered with the tracker.
type InflightToken struct {
	t        *InflightTracker
	id       string
	inFlight int
	overlap  bool
}

// NewInflightTracker returns an empty tracker.
func NewInflightTracker() *InflightTracker {
	return &InflightTracker{active: map[string][]*InflightToken{}}
}

// Begin registers an upload of bucket/key. Every upload of that key already
// running is marked as overlapped as well, so both sides of a collision
// report it, not only the one that arrived second.
func (t *InflightTracker) Begin(bucket, key string) *InflightToken {
	if t == nil {
		return nil
	}
	id := bucket + "\x00" + key
	tok := &InflightToken{t: t, id: id}
	t.mu.Lock()
	defer t.mu.Unlock()
	cur := t.active[id]
	if len(cur) > 0 {
		if t.logged.Add(1) <= maxOverlapLogs {
			log.Printf("Concurrent upload detected for object key: bucket=%s key=%s in_flight=%d", bucket, key, len(cur)+1)
		}
		for _, o := range cur {
			if !o.overlap {
				o.overlap = true
				t.overlaps.Add(1)
			}
		}
		tok.overlap = true
		t.overlaps.Add(1)
	}
	tok.inFlight = len(cur) + 1
	t.active[id] = append(cur, tok)
	return tok
}

// End removes the upload and reports whether it overlapped another upload
// of the same key at any point, and how many were running when it started.
func (tok *InflightToken) End() (inFlight int, overlap bool) {
	if tok == nil {
		return 0, false
	}
	t := tok.t
	t.mu.Lock()
	defer t.mu.Unlock()
	cur := t.active[tok.id]
	for i, o := range cur {
		if o == tok {
			cur = append(cur[:i], cur[i+1:]...)
			break
		}
	}
	if len(cur) == 0 {
		delete(t.active, tok.id)
	} else {
		t.active[tok.id] = cur
	}
	return tok.inFlight, tok.overlap
}

// Overlaps is how many uploads were seen running alongside another upload of
// the same key.
func (t *InflightTracker) Overlaps() uint64 {
	if t == nil {
		return 0
	}
	return t.overlaps.Load()
}

// isUpload reports the ops that write an object body, which are the ones a
// same-key collision matters for.
func isUpload(op string) bool {
	return op == "PutObject" || op == "Multipart"
}
