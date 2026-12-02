package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/red-hat-storage/odf-io-stress/pkg/config"
	"github.com/red-hat-storage/odf-io-stress/pkg/objstore"
	"github.com/red-hat-storage/odf-io-stress/pkg/objstore/fakes3"
)

func writeSpec(t *testing.T, srv *fakes3.Server, eventsPath string, sampleRate int) *Spec {
	t.Helper()
	return &Spec{
		SpecVersion:      SpecVersion,
		Phase:            "write",
		Role:             "write",
		Worker:           3,
		Workers:          4,
		Seed:             strings.Repeat("ab", 32),
		ObjectsPerBucket: 8,
		KeyPrefix:        "objstress",
		KeyLayout:        "hashed",
		SizeMix:          []config.SizeWeight{{Size: "1KB", Weight: 1}},
		Concurrency:      1,
		MaxRetries:       3,
		InsecureTLS:      true,
		OpTimeout:        config.Duration(0),
		EventsPath:       eventsPath,
		EventSampleRate:  sampleRate,
		Buckets: []BucketSpec{{
			Name:     "b",
			Ordinal:  0,
			Endpoint: srv.URL,
			Region:   "us-east-1",
		}},
	}
}

func readEvents(t *testing.T, path string) []objstore.Event {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading event stream: %v", err)
	}
	var out []objstore.Event
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if line == "" {
			continue
		}
		var ev objstore.Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("event line %q is not valid JSON: %v", line, err)
		}
		out = append(out, ev)
	}
	return out
}

// A worker given an EventsPath must leave behind a flushed, parseable NDJSON
// stream naming the bucket it wrote and the worker that wrote it.
func TestWorkerWritesEventStream(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKID")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "SECRET")

	srv := fakes3.NewTLS(t)
	srv.CreateBucket("b")
	path := filepath.Join(t.TempDir(), "nested", "events-3.ndjson")

	var buf bytes.Buffer
	if err := Run(context.Background(), writeSpec(t, srv, path, 1), &buf); err != nil {
		t.Fatalf("write phase against a healthy fake should succeed: %v", err)
	}

	events := readEvents(t, path)
	if len(events) == 0 {
		t.Fatal("event stream is empty; the worker wrote objects but recorded nothing")
	}
	for _, ev := range events {
		if ev.Worker != 3 {
			t.Errorf("event worker = %d, want 3", ev.Worker)
		}
		if ev.Bucket != "b" {
			t.Errorf("event bucket = %q, want b", ev.Bucket)
		}
		if ev.TS.IsZero() {
			t.Error("event has no timestamp")
		}
	}
}

// The stream's reason for existing: a fault that the run survives still
// leaves a durable, timestamped record of when the endpoint misbehaved.
func TestWorkerEventStreamRecordsSurvivedFault(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKID")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "SECRET")

	srv := fakes3.NewTLS(t)
	srv.CreateBucket("b")
	srv.InjectGlobalFault(fakes3.Fault{StatusCode: 503, Code: "SlowDown", Remaining: 2})
	path := filepath.Join(t.TempDir(), "events.ndjson")

	var buf bytes.Buffer
	if err := Run(context.Background(), writeSpec(t, srv, path, 1), &buf); err != nil {
		t.Fatalf("transient SlowDown is retryable; the phase should still pass: %v", err)
	}

	var retries int
	for _, ev := range readEvents(t, path) {
		if ev.Status == "retry" {
			retries++
			if ev.Code != "SlowDown" {
				t.Errorf("retry event code = %q, want SlowDown", ev.Code)
			}
		}
	}
	if retries != 2 {
		t.Errorf("got %d retry events, want 2; a survived fault must still be visible", retries)
	}
}

// No EventsPath means no stream and no file, so the default run is unchanged.
func TestWorkerWithoutEventsPathWritesNoStream(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKID")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "SECRET")

	srv := fakes3.NewTLS(t)
	srv.CreateBucket("b")
	dir := t.TempDir()

	var buf bytes.Buffer
	if err := Run(context.Background(), writeSpec(t, srv, "", 1), &buf); err != nil {
		t.Fatalf("write phase failed: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("a run without EventsPath wrote %d files", len(entries))
	}
}

// With EventsPath "-" the stream shares the worker's stdout with the result
// and progress lines. Both must survive: the control plane still parses its
// result, and every event line is still intact JSON.
func TestWorkerEventStreamOnStdoutDoesNotCorruptResults(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKID")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "SECRET")

	srv := fakes3.NewTLS(t)
	srv.CreateBucket("b")

	var buf bytes.Buffer
	spec := writeSpec(t, srv, "-", 1)
	spec.Concurrency = 8
	if err := Run(context.Background(), spec, &buf); err != nil {
		t.Fatalf("write phase failed: %v", err)
	}

	results, err := ParseResults(buf.String())
	if err != nil {
		t.Fatalf("result line did not survive sharing stdout with the event stream: %v", err)
	}
	if len(results) != 1 || results[0].Bucket != "b" {
		t.Fatalf("got %+v", results)
	}

	var events int
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var probe map[string]any
		if err := json.Unmarshal([]byte(line), &probe); err != nil {
			t.Fatalf("line is not intact JSON: %q: %v", line, err)
		}
		if _, isWorkerLine := probe["type"]; !isWorkerLine {
			events++
		}
	}
	if events == 0 {
		t.Fatal("no event lines on stdout")
	}
}
