package worker

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/red-hat-storage/odf-io-stress/pkg/config"
	"github.com/red-hat-storage/odf-io-stress/pkg/objstore/fakes3"
)

// RunID, concurrency and the per-op failure breakdown must reach the result a
// worker hands back, because the control plane only ever sees that result.
func TestWorkerResultCarriesRunIDConcurrencyAndOpErrors(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKID")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "SECRET")

	srv := fakes3.NewTLS(t)
	srv.CreateBucket("b")
	srv.InjectGlobalFault(fakes3.Fault{StatusCode: 503, Code: "SlowDown", Remaining: 2})

	spec := writeSpec(t, srv, "", 1)
	spec.RunID = "run-xyz"
	spec.Concurrency = 1

	var buf bytes.Buffer
	if err := Run(context.Background(), spec, &buf); err != nil {
		t.Fatalf("transient SlowDown is retryable: %v", err)
	}
	results, err := ParseResults(buf.String())
	if err != nil {
		t.Fatal(err)
	}
	res := results[0]
	if res.RunID != "run-xyz" {
		t.Errorf("runId = %q, want run-xyz", res.RunID)
	}
	if res.Concurrency != 1 {
		t.Errorf("concurrency = %d, want 1", res.Concurrency)
	}
	if got := res.S3OpRetries["PutObject/SlowDown"]; got != 2 {
		t.Errorf("S3OpRetries = %v, want PutObject/SlowDown=2", res.S3OpRetries)
	}
	if res.ConcurrentSameKey != nil {
		t.Errorf("concurrentSameKey = %d with tracking off, want it absent", *res.ConcurrentSameKey)
	}
}

// Tracking on, with every key owned by exactly one goroutine, must report
// zero collisions. That zero is the evidence a failure is server-side.
func TestWorkerTrackInflightReportsZeroForDisjointKeys(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKID")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "SECRET")

	srv := fakes3.NewTLS(t)
	srv.CreateBucket("b")

	spec := writeSpec(t, srv, "", 1)
	spec.TrackInflight = true
	spec.Concurrency = 8

	var buf bytes.Buffer
	if err := Run(context.Background(), spec, &buf); err != nil {
		t.Fatal(err)
	}
	results, err := ParseResults(buf.String())
	if err != nil {
		t.Fatal(err)
	}
	got := results[0].ConcurrentSameKey
	if got == nil {
		t.Fatal("concurrentSameKey absent with tracking on")
	}
	if *got != 0 {
		t.Fatalf("concurrentSameKey = %d, want 0: sharding gives each key one owner", *got)
	}
}

// Every pass of a sustained run must be numbered on its events, so a failure
// can be placed in the pass that produced it and told apart from a first write.
func TestSustainedEventsCarryIteration(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKID")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "SECRET")

	srv := fakes3.NewTLS(t)
	srv.CreateBucket("b")
	path := filepath.Join(t.TempDir(), "events.ndjson")

	spec := writeSpec(t, srv, path, 1)
	spec.RunID = "sus"
	spec.Duration = config.Duration(400 * time.Millisecond)

	var buf bytes.Buffer
	if err := Run(context.Background(), spec, &buf); err != nil {
		t.Fatal(err)
	}
	seen := map[int]bool{}
	for _, ev := range readEvents(t, path) {
		if ev.Op != "PutObject" {
			continue
		}
		if ev.Iteration < 1 {
			t.Fatalf("PutObject event without an iteration: %+v", ev)
		}
		if ev.RunID != "sus" {
			t.Fatalf("event runId = %q, want sus", ev.RunID)
		}
		seen[ev.Iteration] = true
	}
	if !seen[1] || !seen[2] {
		t.Fatalf("iterations seen = %v, want at least 1 and 2 in a sustained run", seen)
	}
}

// A single-pass run is iteration 1 and nothing else.
func TestSinglePassEventsAreIterationOne(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKID")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "SECRET")

	srv := fakes3.NewTLS(t)
	srv.CreateBucket("b")
	path := filepath.Join(t.TempDir(), "events.ndjson")

	var buf bytes.Buffer
	if err := Run(context.Background(), writeSpec(t, srv, path, 1), &buf); err != nil {
		t.Fatal(err)
	}
	for _, ev := range readEvents(t, path) {
		if ev.Op == "PutObject" && ev.Iteration != 1 {
			t.Fatalf("single-pass PutObject iteration = %d, want 1", ev.Iteration)
		}
	}
}
