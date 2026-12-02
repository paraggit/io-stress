package workload

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/red-hat-storage/odf-io-stress/pkg/config"
	"github.com/red-hat-storage/odf-io-stress/pkg/objstore"
	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

func sustainedRun(t *testing.T) *objectRun {
	t.Helper()
	cfg := config.NewDefault()
	cfg.Tools.Object.Enabled = true
	cfg.Tools.Object.Seed = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	cfg.Tools.Object.Duration = config.Duration(10 * time.Minute)
	cfg.Tools.Object.Events = true
	cfg.Tools.Object.EventSampleRate = 100
	return &objectRun{cfg: cfg, collector: report.NewCollector()}
}

func specFor(t *testing.T, o *objectRun, role string) (dur time.Duration, eventsPath string, sample int) {
	t.Helper()
	job := waveJob{Worker: 0, Workers: 1, Buckets: []bucketBind{{Name: "b", Ordinal: 0}}}
	spec, _, err := o.jobSpec(role, role, job)
	if err != nil {
		t.Fatalf("jobSpec(%s): %v", role, err)
	}
	return spec.Duration.Duration(), spec.EventsPath, spec.EventSampleRate
}

// Only write and read may sustain. Handing the window to verify would turn
// the quiescent correctness check into part of the load.
func TestJobSpecGivesTheSustainedWindowOnlyToWriteAndRead(t *testing.T) {
	o := sustainedRun(t)
	for _, role := range []string{"write", "read"} {
		if dur, _, _ := specFor(t, o, role); dur != 10*time.Minute {
			t.Errorf("role %s duration = %v, want 10m", role, dur)
		}
	}
	for _, role := range []string{"verify", "list", "copy", "delete", "setup", "teardown"} {
		if dur, _, _ := specFor(t, o, role); dur != 0 {
			t.Errorf("role %s duration = %v, want 0", role, dur)
		}
	}
}

// Every role records events, and "-" is the stdout the control plane
// already collects as pod logs.
func TestJobSpecEnablesTheEventStreamForEveryRole(t *testing.T) {
	o := sustainedRun(t)
	for _, role := range []string{"write", "read", "verify", "delete"} {
		_, path, sample := specFor(t, o, role)
		if path != "-" {
			t.Errorf("role %s eventsPath = %q, want %q", role, path, "-")
		}
		if sample != 100 {
			t.Errorf("role %s sample rate = %d, want 100", role, sample)
		}
	}
}

// A run that asks for neither feature must produce the spec it always did.
func TestJobSpecLeavesBothOffByDefault(t *testing.T) {
	cfg := config.NewDefault()
	cfg.Tools.Object.Enabled = true
	o := &objectRun{cfg: cfg, collector: report.NewCollector()}
	dur, path, sample := specFor(t, o, "write")
	if dur != 0 || path != "" || sample != 0 {
		t.Fatalf("duration %v, eventsPath %q, sample %d; want all zero", dur, path, sample)
	}
}

// The exclusion list the write phase produced must reach the verify wave,
// and only that wave.
func TestJobSpecPassesTheUnwrittenLedgerToVerifyOnly(t *testing.T) {
	o := sustainedRun(t)
	o.collectUnwritten([]report.ObjectResult{
		{Bucket: "b", UnwrittenRanges: [][2]uint64{{10, 20}}},
		{Bucket: "b", UnwrittenRanges: [][2]uint64{{20, 25}}},
	})

	job := waveJob{Worker: 0, Workers: 1, Buckets: []bucketBind{{Name: "b", Ordinal: 0}}}
	verify, _, err := o.jobSpec("verify", "verify", job)
	if err != nil {
		t.Fatal(err)
	}
	// The two workers' adjacent ranges must arrive merged, not as two.
	got := verify.Buckets[0].UnwrittenRanges
	want := [][2]uint64{{10, 25}}
	if len(got) != 1 || got[0] != want[0] {
		t.Fatalf("verify ranges = %v, want %v", got, want)
	}

	write, _, err := o.jobSpec("write", "write", job)
	if err != nil {
		t.Fatal(err)
	}
	if len(write.Buckets[0].UnwrittenRanges) != 0 {
		t.Errorf("write spec carries the exclusion list: %v", write.Buckets[0].UnwrittenRanges)
	}
}

func TestCollectUnwrittenMergesAcrossWorkers(t *testing.T) {
	o := sustainedRun(t)
	o.collectUnwritten([]report.ObjectResult{
		{Bucket: "b1", UnwrittenRanges: [][2]uint64{{0, 5}}},
		{Bucket: "b2", UnwrittenRanges: [][2]uint64{{7, 9}}},
		{Bucket: "b1", UnwrittenRanges: [][2]uint64{{100, 101}}},
	})
	if got := o.unwritten["b1"].Count(); got != 6 {
		t.Errorf("b1 count = %d, want 6", got)
	}
	if got := o.unwritten["b2"].Count(); got != 2 {
		t.Errorf("b2 count = %d, want 2", got)
	}
	if _, ok := o.unwritten["b3"]; ok {
		t.Error("a bucket with no failed writes should not get an entry")
	}
}

// Event lines are the ones with no "type" field; result and progress lines
// must stay out of the saved stream.
func TestSaveEventsSplitsTheStreamOutOfPodLogs(t *testing.T) {
	o := sustainedRun(t)
	dir := t.TempDir()
	o.cfg.Cluster.ResultsDir = dir

	logs := "plain log line that is not JSON\n" +
		`{"ts":"2026-12-02T10:00:00Z","worker":0,"bucket":"b","op":"PutObject","status":"error","code":"SlowDown","latencyMs":12}` + "\n" +
		`{"type":"progress","phase":"write","worker":0,"objectsOk":256}` + "\n" +
		`{"ts":"2026-12-02T10:00:01Z","worker":0,"bucket":"b","op":"PutObject","status":"ok","latencyMs":3}` + "\n" +
		`{"type":"result","result":{"bucket":"b","phase":"write"}}` + "\n"

	o.saveEvents("pod-write-0", logs)

	data, err := os.ReadFile(filepath.Join(dir, "object-events", "pod-write-0.ndjson"))
	if err != nil {
		t.Fatalf("reading saved events: %v", err)
	}
	events, err := decodeNDJSON(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 {
		t.Fatalf("saved %d events, want 2:\n%s", len(events), data)
	}
	if events[0].Status != "error" || events[0].Code != "SlowDown" {
		t.Errorf("first event = %+v", events[0])
	}
	if events[1].Status != "ok" {
		t.Errorf("second event = %+v", events[1])
	}
}

// Without --object-events nothing is written, so an ordinary run leaves no
// new directory behind.
func TestSaveEventsIsOffByDefault(t *testing.T) {
	cfg := config.NewDefault()
	cfg.Tools.Object.Enabled = true
	dir := t.TempDir()
	cfg.Cluster.ResultsDir = dir
	o := &objectRun{cfg: cfg, collector: report.NewCollector()}

	o.saveEvents("pod", `{"ts":"2026-12-02T10:00:00Z","op":"PutObject","status":"ok"}`+"\n")

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("wrote %d entries with events disabled", len(entries))
	}
}

func decodeNDJSON(data []byte) ([]objstore.Event, error) {
	var out []objstore.Event
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if line == "" {
			continue
		}
		var ev objstore.Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, nil
}
