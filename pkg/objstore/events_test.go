package objstore

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// countLines returns the number of non-blank lines in s. Unlike scanning
// a *bytes.Buffer directly (which drains it), this is non-destructive, so
// callers can inspect the same content more than once.
func countLines(t *testing.T, s string) int {
	t.Helper()
	n := 0
	sc := bufio.NewScanner(strings.NewReader(s))
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		if strings.TrimSpace(sc.Text()) == "" {
			continue
		}
		n++
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("scanning buffer: %v", err)
	}
	return n
}

func TestEmitterSamplesSuccessOnly(t *testing.T) {
	var buf bytes.Buffer
	e := NewEmitter(&buf, 0, 10)

	for i := 0; i < 1000; i++ {
		e.Emit(Event{Bucket: "b", Op: "put", Status: "ok", LatencyMs: 1})
	}
	for i := 0; i < 50; i++ {
		e.Emit(Event{Bucket: "b", Op: "put", Status: "error", Code: "SlowDown", LatencyMs: 1})
	}
	if err := e.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	got := countLines(t, buf.String())
	wantOK := 100
	wantErr := 50
	want := wantOK + wantErr
	if got != want {
		t.Fatalf("got %d lines, want %d (ok=%d err=%d)", got, want, wantOK, wantErr)
	}

	// Verify every error line survived by counting status=="error" lines.
	sc := bufio.NewScanner(strings.NewReader(buf.String()))
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	errCount := 0
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var ev Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("unmarshal line %q: %v", line, err)
		}
		if ev.Status == "error" {
			errCount++
		}
	}
	if errCount != wantErr {
		t.Fatalf("got %d error lines, want %d (an error event was dropped)", errCount, wantErr)
	}
}

func TestEmitterSampleRateOneEmitsAll(t *testing.T) {
	for _, rate := range []int{1, 0, -5} {
		var buf bytes.Buffer
		e := NewEmitter(&buf, 0, rate)
		for i := 0; i < 37; i++ {
			e.Emit(Event{Bucket: "b", Op: "get", Status: "ok", LatencyMs: 1})
		}
		if err := e.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		got := countLines(t, buf.String())
		if got != 37 {
			t.Fatalf("sampleRate=%d: got %d lines, want 37 (sampleRate<=1 must emit everything)", rate, got)
		}
	}
}

func TestEmitterNDJSONShape(t *testing.T) {
	var buf bytes.Buffer
	e := NewEmitter(&buf, 3, 1)
	e.Emit(Event{Bucket: "mybucket", Op: "put", Key: "a/b", Status: "ok", LatencyMs: 12.5, RequestID: "req-1"})
	e.Emit(Event{Bucket: "mybucket", Op: "get", Status: "error", Code: "NoSuchKey", HTTP: 404, LatencyMs: 3.1, Attempt: 2})
	if err := e.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	lines := strings.Split(strings.TrimRight(buf.String(), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d lines, want 2", len(lines))
	}

	for _, line := range lines {
		var ev Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("line does not unmarshal independently: %v (line=%q)", err, line)
		}
		if ev.Worker != 3 {
			t.Fatalf("got worker %d, want 3", ev.Worker)
		}
		if ev.TS.Location() != time.UTC {
			t.Fatalf("ts is not UTC: %v (location %v)", ev.TS, ev.TS.Location())
		}
		// Round-trip through raw JSON to check the wire "ts" field directly.
		var raw map[string]interface{}
		if err := json.Unmarshal([]byte(line), &raw); err != nil {
			t.Fatalf("unmarshal raw: %v", err)
		}
		tsStr, ok := raw["ts"].(string)
		if !ok {
			t.Fatalf("ts field missing or not a string: %v", raw)
		}
		if !strings.HasSuffix(tsStr, "Z") {
			t.Fatalf("ts %q is not UTC (Z suffix) RFC3339Nano", tsStr)
		}
		if _, err := time.Parse(time.RFC3339Nano, tsStr); err != nil {
			t.Fatalf("wire ts %q does not parse as RFC3339Nano: %v", tsStr, err)
		}
	}
}

func TestEmitterSanitizesNonFiniteLatency(t *testing.T) {
	var buf bytes.Buffer
	e := NewEmitter(&buf, 0, 1)
	e.Emit(Event{Bucket: "b", Op: "put", Status: "error", Code: "Timeout", LatencyMs: math.NaN()})
	e.Emit(Event{Bucket: "b", Op: "put", Status: "error", Code: "Timeout", LatencyMs: math.Inf(1)})
	if err := e.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	lines := strings.Split(strings.TrimRight(buf.String(), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d lines, want 2 (a non-finite LatencyMs must not cause the event to be dropped)", len(lines))
	}
	for _, line := range lines {
		var ev Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("unmarshal line %q: %v", line, err)
		}
	}
}

func TestEmitterDegradesOnMarshalFailure(t *testing.T) {
	var buf bytes.Buffer
	e := NewEmitter(&buf, 2, 1)

	// Drive the marshal-failure fallback deliberately, rather than waiting
	// for some future Event field to become unmarshalable: inject a
	// failing marshal function (white-box, same package) in place of
	// json.Marshal.
	injectedErr := errors.New("boom")
	e.marshal = func(v interface{}) ([]byte, error) {
		return nil, injectedErr
	}

	// Capture the loud stderr line Emit must log on a marshal failure, so
	// both the test's own -v output stays clean and the log content can
	// be asserted on directly.
	var logBuf bytes.Buffer
	prevOut, prevFlags := log.Writer(), log.Flags()
	log.SetOutput(&logBuf)
	log.SetFlags(0)
	defer func() {
		log.SetOutput(prevOut)
		log.SetFlags(prevFlags)
	}()

	e.Emit(Event{Bucket: "b", Op: "put", Status: "error", Code: "Timeout", LatencyMs: 5})
	if err := e.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	if !strings.Contains(logBuf.String(), "boom") {
		t.Fatalf("marshal failure was not logged loudly to stderr: got %q", logBuf.String())
	}

	line := strings.TrimRight(buf.String(), "\n")
	if line == "" {
		t.Fatalf("no line written when marshal fails: the event was dropped, which must never happen")
	}

	var raw map[string]interface{}
	if err := json.Unmarshal([]byte(line), &raw); err != nil {
		t.Fatalf("degraded line is not valid JSON: %v (line=%q)", err, line)
	}
	marshalErr, ok := raw["marshalError"].(string)
	if !ok || marshalErr == "" {
		t.Fatalf("degraded line missing a marshalError marker: %v", raw)
	}
	if !strings.Contains(marshalErr, "boom") {
		t.Fatalf("marshalError = %q, want it to mention the underlying failure", marshalErr)
	}
	if raw["status"] != "error" {
		t.Fatalf("degraded line status = %v, want %q", raw["status"], "error")
	}
	if raw["code"] != "Timeout" {
		t.Fatalf("degraded line code = %v, want %q", raw["code"], "Timeout")
	}
	if _, ok := raw["ts"].(string); !ok {
		t.Fatalf("degraded line missing ts: %v", raw)
	}
}

func TestEmitterConcurrent(t *testing.T) {
	// buf is written to only from inside Emit's critical section; relying on
	// Emitter's own mutex (not an extra lock here) is the point of this test
	// under `go test -race`.
	var buf bytes.Buffer
	e := NewEmitter(&buf, 1, 1) // sampleRate=1: emit everything, so count is exact.

	const goroutines = 8
	const perGoroutine = 1000
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func(g int) {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				status := "ok"
				if i%97 == 0 {
					status = "error"
				}
				e.Emit(Event{Worker: g, Bucket: "b", Op: "put", Status: status, LatencyMs: float64(i)})
			}
		}(g)
	}
	wg.Wait()
	if err := e.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	lines := strings.Split(strings.TrimRight(buf.String(), "\n"), "\n")
	if len(lines) != goroutines*perGoroutine {
		t.Fatalf("got %d lines, want %d", len(lines), goroutines*perGoroutine)
	}
	for i, line := range lines {
		var ev Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("line %d is not valid JSON (interleaved write?): %v (line=%q)", i, err, line)
		}
	}
}

// brokenWriter is an io.Writer whose every write fails, standing in for
// the control plane's pipe going away mid-run.
type brokenWriter struct {
	writes atomic.Int64
	err    error
}

func (w *brokenWriter) Write(p []byte) (int, error) {
	w.writes.Add(1)
	return 0, w.err
}

// TestEmitterReportsADeadStreamOnce pins that a broken underlying writer
// is announced, and announced exactly once.
//
// The NDJSON stream is the evidence of record; if the pipe it goes to
// breaks, every later Emit succeeds silently into a dead bufio.Writer and
// the stream simply stops. A reader then cannot tell "no errors happened
// after this point" from "nothing was recorded after this point" — the
// one ambiguity this file exists to eliminate. And it must be once, not
// per event: a broken pipe fails every subsequent write, and a line each
// would bury the first, informative one under its own noise.
func TestEmitterReportsADeadStreamOnce(t *testing.T) {
	w := &brokenWriter{err: errors.New("broken pipe")}
	// A sample rate of 1 and a tiny buffer, so each Emit reaches the
	// underlying writer rather than sitting in bufio's buffer.
	e := NewEmitter(io.Discard, 0, 1)
	e.w = bufio.NewWriterSize(w, 16)

	var logBuf bytes.Buffer
	prevOut, prevFlags := log.Writer(), log.Flags()
	log.SetOutput(&logBuf)
	log.SetFlags(0)
	defer func() {
		log.SetOutput(prevOut)
		log.SetFlags(prevFlags)
	}()

	const events = 20
	for i := 0; i < events; i++ {
		e.Emit(Event{Bucket: "b", Op: "PutObject", Status: "error", Code: "SlowDown", LatencyMs: 1})
	}
	if err := e.Flush(); err == nil {
		t.Error("Flush() = nil on a dead writer, want the sticky write error")
	}

	if w.writes.Load() == 0 {
		t.Fatal("the underlying writer was never written to; this test is not exercising the write path")
	}
	if got := strings.Count(logBuf.String(), "no longer writable"); got != 1 {
		t.Errorf("the dead stream was reported %d times over %d events plus a Flush, want exactly 1:\n%s",
			got, events, logBuf.String())
	}
	if e.WriteErr() == nil {
		t.Error("WriteErr() = nil after every write failed, want the first write error")
	}
}
