package objstore

import (
	"bytes"
	"context"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/red-hat-storage/odf-io-stress/pkg/objstore/fakes3"
)

func TestInflightTrackerSequentialUploadsDoNotOverlap(t *testing.T) {
	tr := NewInflightTracker()
	for i := 0; i < 3; i++ {
		tok := tr.Begin("b", "k")
		inFlight, overlap := tok.End()
		if inFlight != 1 || overlap {
			t.Fatalf("upload %d: inFlight=%d overlap=%v, want 1,false", i, inFlight, overlap)
		}
	}
	if got := tr.Overlaps(); got != 0 {
		t.Fatalf("overlaps = %d, want 0", got)
	}
}

// Both sides of a collision must report it. If only the later arrival did, a
// failure on the earlier upload would look like a clean single-writer case.
func TestInflightTrackerMarksBothSidesOfACollision(t *testing.T) {
	tr := NewInflightTracker()
	first := tr.Begin("b", "k")
	second := tr.Begin("b", "k")

	secondIn, secondOverlap := second.End()
	firstIn, firstOverlap := first.End()

	if !firstOverlap || !secondOverlap {
		t.Fatalf("overlap first=%v second=%v, want both true", firstOverlap, secondOverlap)
	}
	if firstIn != 1 || secondIn != 2 {
		t.Fatalf("inFlight first=%d second=%d, want 1 and 2", firstIn, secondIn)
	}
	if got := tr.Overlaps(); got != 2 {
		t.Fatalf("overlaps = %d, want 2 (each side counted once)", got)
	}
}

func TestInflightTrackerKeysAreIndependent(t *testing.T) {
	tr := NewInflightTracker()
	a := tr.Begin("b", "k1")
	b := tr.Begin("b", "k2")
	c := tr.Begin("other", "k1")
	for name, tok := range map[string]*InflightToken{"a": a, "b": b, "c": c} {
		if _, overlap := tok.End(); overlap {
			t.Errorf("%s: different bucket or key must not overlap", name)
		}
	}
}

func TestInflightTrackerNilIsInert(t *testing.T) {
	var tr *InflightTracker
	tok := tr.Begin("b", "k")
	if tok != nil {
		t.Fatal("nil tracker returned a token")
	}
	if in, overlap := tok.End(); in != 0 || overlap {
		t.Fatalf("nil token End = %d,%v", in, overlap)
	}
	if tr.Overlaps() != 0 {
		t.Fatal("nil tracker reports overlaps")
	}
}

func TestInflightTrackerConcurrentUse(t *testing.T) {
	tr := NewInflightTracker()
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				tr.Begin("b", "shared").End()
			}
		}()
	}
	wg.Wait()
	tr.mu.Lock()
	left := len(tr.active)
	tr.mu.Unlock()
	if left != 0 {
		t.Fatalf("%d key(s) still registered after every upload ended", left)
	}
}

// Two real uploads of one key, with the server holding the first one open,
// must be flagged on the event stream. Tracking must not delay either upload.
func TestClientFlagsConcurrentSameKeyUpload(t *testing.T) {
	srv := fakes3.New(t)
	srv.CreateBucket("bkt")
	srv.InjectFault("bkt", "k1", fakes3.Fault{Delay: 300 * time.Millisecond, Remaining: 1})

	var buf bytes.Buffer
	em := NewEmitter(&buf, 0, 1)
	em.SetRunID("run-a")
	c, err := NewClient(context.Background(), Options{
		Endpoint:  srv.URL,
		Region:    "us-east-1",
		AccessKey: "AKID",
		SecretKey: "SECRET",
		OpTimeout: 5 * time.Second,
		Events:    em,
		Inflight:  NewInflightTracker(),
	})
	if err != nil {
		t.Fatal(err)
	}

	body := func() io.Reader { return strings.NewReader("payload") }
	ctx := WithIteration(context.Background(), 4)
	var wg sync.WaitGroup
	started := time.Now()
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if i == 1 {
				time.Sleep(50 * time.Millisecond) // land inside the delayed upload
			}
			if _, err := c.PutObject(ctx, "bkt", "k1", 7, nil, body); err != nil {
				t.Errorf("PutObject %d: %v", i, err)
			}
		}(i)
	}
	wg.Wait()
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("uploads took %v; tracking must not serialise them", elapsed)
	}
	if err := em.Flush(); err != nil {
		t.Fatal(err)
	}

	events := decodeEvents(t, &buf)
	if len(events) != 2 {
		t.Fatalf("got %d events, want 2: %q", len(events), buf.String())
	}
	for _, ev := range events {
		if !ev.Overlap {
			t.Errorf("event %+v: overlap = false, want true on both sides", ev)
		}
		if ev.RunID != "run-a" {
			t.Errorf("runId = %q, want run-a", ev.RunID)
		}
		if ev.Iteration != 4 {
			t.Errorf("iteration = %d, want 4", ev.Iteration)
		}
		if ev.Start.IsZero() || ev.Start.After(ev.TS) {
			t.Errorf("start %v must be set and not after ts %v", ev.Start, ev.TS)
		}
		if ev.RequestID == "" {
			t.Error("a successful upload must carry the server request id")
		}
	}
	if got := c.inflight.Overlaps(); got != 2 {
		t.Errorf("tracker overlaps = %d, want 2", got)
	}
}

// Without a tracker the stream must not claim anything about overlap.
func TestClientWithoutTrackerLeavesOverlapUnset(t *testing.T) {
	srv := fakes3.New(t)
	srv.CreateBucket("bkt")
	var buf bytes.Buffer
	c, em := eventClient(t, srv.URL, 0, 1, &buf)
	body := func() io.Reader { return strings.NewReader("x") }
	if _, err := c.PutObject(context.Background(), "bkt", "k", 1, nil, body); err != nil {
		t.Fatal(err)
	}
	if err := em.Flush(); err != nil {
		t.Fatal(err)
	}
	ev := decodeEvents(t, &buf)[0]
	if ev.Overlap || ev.InFlight != 0 {
		t.Fatalf("untracked event reports overlap=%v inFlight=%d", ev.Overlap, ev.InFlight)
	}
}

// A failed upload must keep the server's error text on the event, and the
// per-operation counters must name the op that failed.
func TestClientRecordsErrorTextAndPerOpCounts(t *testing.T) {
	srv := fakes3.New(t)
	srv.CreateBucket("bkt")
	srv.InjectFault("bkt", "k1", fakes3.Fault{StatusCode: 500, Code: "InternalError", Remaining: 1})

	var buf bytes.Buffer
	c, em := eventClient(t, srv.URL, 0, 1, &buf)
	body := func() io.Reader { return strings.NewReader("x") }
	if _, err := c.PutObject(context.Background(), "bkt", "k1", 1, nil, body); err == nil {
		t.Fatal("PutObject should fail with retries disabled")
	}
	if err := em.Flush(); err != nil {
		t.Fatal(err)
	}

	ev := decodeEvents(t, &buf)[0]
	if ev.Status != "error" || ev.Error == "" {
		t.Fatalf("event = %+v, want status error with error text", ev)
	}
	if ev.RequestID == "" {
		t.Error("a failed attempt must carry the request id from the error")
	}
	if got := c.Stats().OpErrors()["PutObject/InternalError"]; got != 1 {
		t.Errorf("OpErrors = %v, want PutObject/InternalError=1", c.Stats().OpErrors())
	}
}

func TestEmitterStampsRunIDAndStart(t *testing.T) {
	var buf bytes.Buffer
	e := NewEmitter(&buf, 1, 1)
	e.SetRunID("r1")
	e.Emit(Event{Bucket: "b", Op: "PutObject", Status: "ok", Start: time.Now().Add(-time.Second)})
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}
	ev := decodeEvents(t, &buf)[0]
	if ev.RunID != "r1" || ev.Start.IsZero() {
		t.Fatalf("event = %+v, want runId r1 and a start time", ev)
	}
}
