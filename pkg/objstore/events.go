// This file is the observability layer for the NooBaa object stress
// workload: every attempted S3 operation is recorded as one Event on a
// wall-clock timeline, serialised as newline-delimited JSON (NDJSON).
//
// Fault injection against the cluster under test (krkn, node drains, etc.)
// is performed by tools external to this process, on their own clock. The
// only way to later line this run's error timeline up against the
// operator's fault timeline — "endpoint restarted at 14:31 -> 400 SlowDown
// for 90s -> clean after" — is a per-event, timestamped record. Aggregating
// into tallies by error code at emission time, instead of streaming events,
// would destroy that time axis permanently; tallies must be computable
// later, from the stream, never instead of it.
//
// Because the stream is the evidence of record, the one rule that is never
// negotiable is: an "error" or "retry" event is never dropped. Only
// successful ("ok") events are eligible for sampling, and only to bound
// NDJSON volume on a multi-hour, high-throughput run.
package objstore

import (
	"bufio"
	"encoding/json"
	"io"
	"log"
	"math"
	"sync"
	"time"
)

// degradedEvent is the fallback record Emit writes when the full Event
// fails to marshal (see Emit). It carries only fields that are already
// known-safe to marshal by the time it's built — a time.Time Emit set
// itself, plain strings and an int — so this marshal step is effectively
// guaranteed to succeed even when the full Event's did not, keeping the
// stream alive at reduced fidelity instead of going silent.
type degradedEvent struct {
	TS           time.Time `json:"ts"`
	Worker       int       `json:"worker"`
	Bucket       string    `json:"bucket,omitempty"`
	Op           string    `json:"op,omitempty"`
	Status       string    `json:"status"`
	Code         string    `json:"code,omitempty"`
	MarshalError string    `json:"marshalError"`
}

// Event is one attempted S3 operation, emitted as a single line of NDJSON.
// Field names and JSON tags are a wire-format contract: the whole point of
// this file is that an external observer (jq, a log pipeline, a human)
// reads this stream hours or days after the run.
type Event struct {
	// TS is when the attempt ended. Start is when it began, so start..ts is
	// the window another attempt on the same key can be compared against.
	TS        time.Time `json:"ts"`
	Start     time.Time `json:"start,omitzero"`
	RunID     string    `json:"runId,omitempty"`
	Worker    int       `json:"worker"`
	Bucket    string    `json:"bucket"`
	Op        string    `json:"op"`
	Key       string    `json:"key,omitempty"`
	Status    string    `json:"status"` // ok | error | retry
	Code      string    `json:"code,omitempty"`
	HTTP      int       `json:"http,omitempty"`
	LatencyMs float64   `json:"latencyMs"`
	Attempt   int       `json:"attempt,omitempty"`
	RequestID string    `json:"requestId,omitempty"`
	// Error is the S3 error text, capped, so a server-side message such as
	// a DB pool exhaustion reaches the stream and not only the S3 code.
	Error string `json:"error,omitempty"`
	// Iteration is the sustained-mode pass (1 is the first walk of the
	// shard). Zero means the call was not made from a walk.
	Iteration int `json:"iteration,omitempty"`
	// InFlight is how many uploads of this same key were running when this
	// call started, itself included. Set only with in-flight tracking on,
	// and only for uploads. Overlap is true when that number is above one.
	InFlight int  `json:"inFlight,omitempty"`
	Overlap  bool `json:"overlap,omitempty"`
}

// Emitter writes Events as NDJSON to an underlying io.Writer, one per
// worker goroutine's call site but safe to share across many goroutines.
//
// Every write is serialised under a mutex, so a single Emit call's bytes
// can never be interleaved with another's on the wire: concurrent callers
// simply queue behind the mutex, they never corrupt a line into invalid
// JSON. Writes go through a bufio.Writer to keep per-event syscalls cheap
// on a high-throughput run; Flush must be called (by the caller, periodically
// and always before process exit) to push buffered bytes to the
// underlying writer. Until Flush (or a buffer-filling write) happens,
// buffered events — including error events — only exist in memory, so a
// crash between Emit and Flush can lose them; callers that care about
// losing zero error evidence on a crash should flush promptly after
// emitting an error or retry event.
type Emitter struct {
	mu         sync.Mutex
	w          *bufio.Writer
	worker     int
	runID      string
	sampleRate int
	okSeen     uint64
	// writeErr is the first error the underlying writer ever returned, kept
	// so the failure is reported exactly once rather than once per event.
	writeErr error
	// marshal defaults to json.Marshal; overridable (same-package,
	// white-box only) so a marshal failure can be driven deliberately in
	// tests without waiting for a real field to become unmarshalable.
	marshal func(v interface{}) ([]byte, error)
	// autoFlush makes Emit flush before returning, so each event reaches
	// the underlying writer as one complete write. See SetAutoFlush.
	autoFlush bool
}

// SetAutoFlush makes Emit flush after every event. That costs a write per
// event, so it is off by default, but it is required when the underlying
// writer is shared with another producer: without it the bufio.Writer
// flushes at arbitrary buffer boundaries, which can cut an event line in
// half and let the other producer's output land in the middle of it.
// With it, the buffer is empty at the start of each Emit, so a whole line
// goes out in a single underlying write.
//
// It also bounds how long an error event can sit in memory, which matters
// when the process is about to be killed by the very fault being recorded.
func (e *Emitter) SetAutoFlush(on bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.autoFlush = on
}

// SetRunID stamps every later Event with the run id, so streams from
// separate runs that end up in one log pipeline stay apart.
func (e *Emitter) SetRunID(id string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.runID = id
}

// NewEmitter returns an Emitter that stamps every Event with worker and
// writes NDJSON to w. sampleRate controls how many "ok" events are
// emitted: 1 in sampleRate. A sampleRate of 1 or less emits every event,
// of any status. "error" and "retry" events are always emitted regardless
// of sampleRate.
func NewEmitter(w io.Writer, worker, sampleRate int) *Emitter {
	return &Emitter{
		w:          bufio.NewWriter(w),
		worker:     worker,
		sampleRate: sampleRate,
		marshal:    json.Marshal,
	}
}

// Emit writes ev as one line of NDJSON, after stamping it with the
// Emitter's worker id and the current wall-clock time in UTC. It is safe
// to call concurrently from many goroutines.
//
// Sampling (design doc §7.1): only ev.Status == "ok" is ever subject to
// sampling, and only 1 in sampleRate such events are written. Every
// "error" and "retry" event is written, unconditionally, with no code
// path that can drop one — that is the one invariant this type exists to
// uphold, since fault-injection evidence that silently went missing would
// be worse than no tool at all.
func (e *Emitter) Emit(ev Event) {
	ev.Worker = e.worker
	ev.TS = time.Now().UTC()
	if !ev.Start.IsZero() {
		ev.Start = ev.Start.UTC()
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	ev.RunID = e.runID

	if ev.Status == "ok" && !e.shouldSampleOKLocked() {
		return
	}

	// encoding/json refuses to marshal a NaN or +/-Inf float64. A caller
	// could in principle hand Emit a malformed LatencyMs (e.g. derived
	// from a bad duration computation); sanitize it here so this one
	// known cause never reaches the marshal-failure fallback below. This
	// is about avoiding an avoidable failure, not about avoiding a drop:
	// even an unsanitized NaN/Inf would still be caught by that fallback
	// and still produce a line — see below for why dropping is never the
	// outcome here.
	if math.IsNaN(ev.LatencyMs) || math.IsInf(ev.LatencyMs, 0) {
		ev.LatencyMs = 0
	}

	data, err := e.marshal(ev)
	if err != nil {
		// A marshal failure must never take the whole process down: a
		// panic here would kill every worker goroutine and stop
		// recording *every subsequent event for the rest of the run* —
		// strictly worse than losing fidelity on this one event. Fault
		// windows (the entire reason this tool exists) are exactly when
		// a dependency is most likely to hand back something unusual, so
		// crashing on this path would make the evidence vanish right
		// when it's most needed. Degrade instead: log loudly so the
		// failure is visible in the pod log, and still write a minimal
		// record carrying the fields most useful for correlating against
		// a fault timeline.
		log.Printf("objstore: failed to marshal event (worker=%d bucket=%q op=%q status=%q): %v", ev.Worker, ev.Bucket, ev.Op, ev.Status, err)
		data, err = json.Marshal(degradedEvent{
			TS:           ev.TS,
			Worker:       ev.Worker,
			Bucket:       ev.Bucket,
			Op:           ev.Op,
			Status:       ev.Status,
			Code:         ev.Code,
			MarshalError: err.Error(),
		})
		if err != nil {
			// degradedEvent is built entirely from a time.Time Emit set
			// itself and plain strings/an int, none of them subject to
			// the NaN/Inf failure mode above; this is unreachable. If it
			// somehow still fails, there is nothing left that is safe to
			// write, so this one line — and only this one — is dropped,
			// loudly, rather than crashing the run.
			log.Printf("objstore: degraded event also failed to marshal, dropping this one line: %v", err)
			return
		}
	}
	if _, werr := e.w.Write(data); werr != nil {
		e.noteWriteErrorLocked(werr)
		return
	}
	if werr := e.w.WriteByte('\n'); werr != nil {
		e.noteWriteErrorLocked(werr)
		return
	}
	if e.autoFlush {
		if werr := e.w.Flush(); werr != nil {
			e.noteWriteErrorLocked(werr)
		}
	}
}

// noteWriteErrorLocked records and reports the first failure of the
// underlying writer. Must be called with e.mu held.
//
// The stream is the evidence of record, and the writer behind it is the
// control plane's pipe: if that pipe breaks (the reader exits, the pod's
// stdout is closed mid-drain), every subsequent Emit silently succeeds
// into a dead bufio.Writer and the run goes on producing a Result whose
// event stream simply stops partway through, with nothing anywhere saying
// why. A reader of that stream cannot tell "no errors occurred after
// 14:31" from "nothing was recorded after 14:31", which is the exact
// ambiguity this whole file exists to eliminate.
//
// Reported once, not per event: a broken pipe fails every one of the
// hundreds of thousands of writes that follow it, and a log line per
// failed write would bury the first (and only informative) one under its
// own noise, on the same stderr an operator is trying to read.
func (e *Emitter) noteWriteErrorLocked(err error) {
	if e.writeErr != nil {
		return
	}
	e.writeErr = err
	log.Printf("objstore: the NDJSON event stream is no longer writable; events from here on are lost: %v", err)
}

// WriteErr returns the first error the underlying writer returned, or nil
// if the stream has been healthy so far. It lets a caller that wants to
// act on a dead event stream (rather than merely have it logged) ask.
func (e *Emitter) WriteErr() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.writeErr
}

// shouldSampleOKLocked reports whether the current "ok" event should be
// written, given sampleRate. Must be called with e.mu held.
func (e *Emitter) shouldSampleOKLocked() bool {
	if e.sampleRate <= 1 {
		return true
	}
	e.okSeen++
	return e.okSeen%uint64(e.sampleRate) == 0
}

// Flush pushes any buffered bytes to the underlying writer. Callers
// should flush periodically and always before process exit: until Flush
// runs, buffered events exist only in this process's memory.
//
// A flush failure is reported through noteWriteErrorLocked as well as
// returned, because the bufio.Writer's error is sticky: a caller that
// ignores this return (several deliberately do — a worker that cannot
// write its event stream must still try to write its Result line) would
// otherwise leave a dead stream completely unannounced.
func (e *Emitter) Flush() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	err := e.w.Flush()
	if err != nil {
		e.noteWriteErrorLocked(err)
	}
	return err
}
