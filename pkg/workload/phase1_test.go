package workload

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestFioOutputRaw_JSON(t *testing.T) {
	in := []byte(`{"jobs":[{"jobname":"x"}]}`)
	raw := fioOutputRaw(in)
	if !json.Valid(raw) {
		t.Fatalf("expected valid JSON, got %q", raw)
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		t.Fatal(err)
	}
	if _, ok := obj["jobs"]; !ok {
		t.Fatalf("expected jobs key, got %#v", obj)
	}
}

func TestFioOutputRaw_NormalText(t *testing.T) {
	in := []byte("fio-3.1\nStarting 1 process\n")
	raw := fioOutputRaw(in)
	if !json.Valid(raw) {
		t.Fatalf("wrapped output must be valid JSON, got %q", raw)
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		t.Fatal(err)
	}
	if s != string(in) {
		t.Fatalf("got %q, want %q", s, in)
	}

	// Embedding into a JobResult must keep the whole report marshalable.
	type wrap struct {
		Out json.RawMessage `json:"fioOutput"`
	}
	b, err := json.Marshal(wrap{Out: raw})
	if err != nil {
		t.Fatalf("marshal report fragment: %v", err)
	}
	if !json.Valid(b) {
		t.Fatalf("report fragment invalid: %s", b)
	}
}

func TestClassifyFIOExec(t *testing.T) {
	out := []byte(`{"jobs":[]}`)
	cases := []struct {
		name     string
		stdout   []byte
		stderr   []byte
		exit     int
		err      error
		want     string
		wantText string
	}{
		{"fio report", out, nil, 0, nil, "pass", ""},
		{"non-zero exit", nil, []byte("verify failed"), 1, nil, "fail", "verify failed"},
		{"exec error", nil, []byte("x"), -1, errors.New("stream reset"), "fail", "stream reset"},
		// The regression: exit 0 and nothing on stdout used to count as a pass.
		{"exit 0, no output", nil, nil, 0, nil, "infra-fail", "no output"},
		{"exit 0, whitespace only", []byte(" \n"), nil, 0, nil, "infra-fail", "no output"},
		{"exit 0, no output, stderr kept", nil, []byte("oops"), 0, nil, "infra-fail", "stderr: oops"},
	}
	for _, c := range cases {
		got, msg := classifyFIOExec(c.stdout, c.stderr, c.exit, c.err, 45*time.Second)
		if got != c.want {
			t.Errorf("%s: status = %q, want %q", c.name, got, c.want)
		}
		if !strings.Contains(msg, c.wantText) {
			t.Errorf("%s: error %q should contain %q", c.name, msg, c.wantText)
		}
	}
}
