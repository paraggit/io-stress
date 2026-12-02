package objstore

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/red-hat-storage/odf-io-stress/pkg/objstore/fakes3"
)

// eventClient builds a Client whose every attempt is recorded on an NDJSON
// stream, pointed at a fake S3 server.
func eventClient(t *testing.T, endpoint string, retries, sampleRate int, w io.Writer) (*Client, *Emitter) {
	t.Helper()
	em := NewEmitter(w, 7, sampleRate)
	c, err := NewClient(context.Background(), Options{
		Endpoint:   endpoint,
		Region:     "us-east-1",
		AccessKey:  "AKID",
		SecretKey:  "SECRET",
		MaxRetries: retries,
		OpTimeout:  5 * time.Second,
		Events:     em,
	})
	if err != nil {
		t.Fatal(err)
	}
	return c, em
}

func decodeEvents(t *testing.T, buf *bytes.Buffer) []Event {
	t.Helper()
	var out []Event
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var ev Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("event line %q is not valid JSON: %v", line, err)
		}
		out = append(out, ev)
	}
	return out
}

// A transient fault must leave a retry event and then an ok event on the
// stream, both naming the bucket and key. This is the whole point of the
// stream: the retry is the evidence that the endpoint wobbled, and it would
// be invisible in a success/failure tally.
func TestEventStreamRecordsRetryThenSuccess(t *testing.T) {
	srv := fakes3.New(t)
	srv.CreateBucket("bkt")
	srv.InjectFault("bkt", "k1", fakes3.Fault{
		StatusCode: 503,
		Code:       "SlowDown",
		Remaining:  1,
	})

	var buf bytes.Buffer
	c, em := eventClient(t, srv.URL, 3, 1, &buf)

	body := func() io.Reader { return strings.NewReader("payload") }
	if _, err := c.PutObject(context.Background(), "bkt", "k1", 7, nil, body); err != nil {
		t.Fatalf("PutObject after a single transient fault should succeed: %v", err)
	}
	if err := em.Flush(); err != nil {
		t.Fatal(err)
	}

	events := decodeEvents(t, &buf)
	if len(events) != 2 {
		t.Fatalf("got %d events, want 2 (one retry, one ok): %q", len(events), buf.String())
	}
	retry, ok := events[0], events[1]
	if retry.Status != "retry" {
		t.Errorf("first event status = %q, want retry", retry.Status)
	}
	if retry.Code != "SlowDown" {
		t.Errorf("retry event code = %q, want SlowDown", retry.Code)
	}
	if retry.HTTP != 503 {
		t.Errorf("retry event http = %d, want 503", retry.HTTP)
	}
	if ok.Status != "ok" {
		t.Errorf("second event status = %q, want ok", ok.Status)
	}
	if ok.Attempt != 1 {
		t.Errorf("ok event attempt = %d, want 1 (the retry succeeded)", ok.Attempt)
	}
	for _, ev := range events {
		if ev.Bucket != "bkt" || ev.Key != "k1" {
			t.Errorf("event %+v does not name the bucket and key it acted on", ev)
		}
		if ev.Op != "PutObject" {
			t.Errorf("event op = %q, want PutObject", ev.Op)
		}
		if ev.Worker != 7 {
			t.Errorf("event worker = %d, want 7", ev.Worker)
		}
		if ev.TS.IsZero() {
			t.Error("event has no timestamp; the time axis is the reason this stream exists")
		}
	}
}

// A terminal (non-retryable) failure must land on the stream as an error
// event carrying the S3 code, not merely be counted.
func TestEventStreamRecordsTerminalError(t *testing.T) {
	srv := fakes3.New(t)
	srv.CreateBucket("bkt")
	srv.InjectFault("bkt", "k1", fakes3.Fault{StatusCode: 403, Code: "AccessDenied"})

	var buf bytes.Buffer
	c, em := eventClient(t, srv.URL, 3, 1, &buf)

	body := func() io.Reader { return strings.NewReader("payload") }
	_, err := c.PutObject(context.Background(), "bkt", "k1", 7, nil, body)
	if err == nil {
		t.Fatal("PutObject against an AccessDenied fault should fail")
	}
	if err := em.Flush(); err != nil {
		t.Fatal(err)
	}

	events := decodeEvents(t, &buf)
	if len(events) != 1 {
		t.Fatalf("got %d events, want 1; AccessDenied is not retryable: %q", len(events), buf.String())
	}
	ev := events[0]
	if ev.Status != "error" {
		t.Errorf("status = %q, want error", ev.Status)
	}
	if ev.Code != "AccessDenied" {
		t.Errorf("code = %q, want AccessDenied", ev.Code)
	}
	if ev.HTTP != 403 {
		t.Errorf("http = %d, want 403", ev.HTTP)
	}
	if ev.Op != "PutObject" {
		t.Errorf("op = %q, want PutObject", ev.Op)
	}
}

// A HEAD response carries no body, so there is no XML <Code> for the SDK to
// read and the error code degrades to the HTTP status text. The event must
// still pin down what happened via the status code.
func TestEventStreamHeadErrorFallsBackToStatus(t *testing.T) {
	srv := fakes3.New(t)
	srv.CreateBucket("bkt")
	srv.InjectFault("bkt", "k1", fakes3.Fault{StatusCode: 403, Code: "AccessDenied"})

	var buf bytes.Buffer
	c, em := eventClient(t, srv.URL, 0, 1, &buf)

	if _, err := c.HeadObject(context.Background(), "bkt", "k1", ""); err == nil {
		t.Fatal("HeadObject against an AccessDenied fault should fail")
	}
	if err := em.Flush(); err != nil {
		t.Fatal(err)
	}

	events := decodeEvents(t, &buf)
	if len(events) != 1 {
		t.Fatalf("got %d events, want 1: %q", len(events), buf.String())
	}
	if got := events[0].HTTP; got != 403 {
		t.Errorf("http = %d, want 403", got)
	}
	if events[0].Status != "error" {
		t.Errorf("status = %q, want error", events[0].Status)
	}
}

// Sampling bounds NDJSON volume on a long run, but it must never drop the
// evidence of a fault. With an aggressive sample rate, successes thin out
// while every error survives.
func TestEventStreamSamplingNeverDropsErrors(t *testing.T) {
	srv := fakes3.New(t)
	srv.CreateBucket("bkt")

	var buf bytes.Buffer
	c, em := eventClient(t, srv.URL, 0, 1000, &buf)

	ctx := context.Background()
	body := func() io.Reader { return strings.NewReader("x") }
	for i := 0; i < 20; i++ {
		if _, err := c.PutObject(ctx, "bkt", "ok-key", 1, nil, body); err != nil {
			t.Fatalf("unfaulted PutObject failed: %v", err)
		}
	}

	srv.InjectFault("bkt", "bad-key", fakes3.Fault{StatusCode: 403, Code: "AccessDenied"})
	const wantErrors = 5
	for i := 0; i < wantErrors; i++ {
		if _, err := c.PutObject(ctx, "bkt", "bad-key", 1, nil, body); err == nil {
			t.Fatal("faulted PutObject should fail")
		}
	}
	if err := em.Flush(); err != nil {
		t.Fatal(err)
	}

	var okCount, errCount int
	for _, ev := range decodeEvents(t, &buf) {
		switch ev.Status {
		case "ok":
			okCount++
		case "error":
			errCount++
		}
	}
	if errCount != wantErrors {
		t.Errorf("got %d error events, want %d; sampling must never drop an error", errCount, wantErrors)
	}
	if okCount >= 20 {
		t.Errorf("got %d ok events from 20 successes, want sampling to thin them", okCount)
	}
}

// With no emitter configured the client must behave exactly as before, which
// is what keeps the stream free for the control plane and existing callers.
func TestNilEmitterIsInert(t *testing.T) {
	srv := fakes3.New(t)
	srv.CreateBucket("bkt")
	c := testClient(t, srv.URL, 1)
	if c.Events() != nil {
		t.Fatal("client built without Options.Events should report a nil emitter")
	}
	body := func() io.Reader { return strings.NewReader("x") }
	if _, err := c.PutObject(context.Background(), "bkt", "k", 1, nil, body); err != nil {
		t.Fatalf("PutObject without an emitter failed: %v", err)
	}
}
