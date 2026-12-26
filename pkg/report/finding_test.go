package report

import (
	"bytes"
	"strings"
	"testing"
)

func TestHasError(t *testing.T) {
	if HasError([]Finding{{Severity: SeverityWarn}}) {
		t.Error("warn-only must not be an error")
	}
	if !HasError([]Finding{{Severity: SeverityWarn}, {Severity: SeverityError}}) {
		t.Error("any error makes the set an error")
	}
	if HasError(nil) {
		t.Error("nil must not be an error")
	}
}

func TestSortFindingsPutsErrorsFirst(t *testing.T) {
	f := []Finding{
		{Severity: SeverityWarn, Kind: "ceph-health", Summary: "b"},
		{Severity: SeverityError, Kind: "leak-rbd-image", Summary: "a"},
		{Severity: SeverityWarn, Kind: "ceph-health", Summary: "a"},
	}
	SortFindings(f)
	want := []string{"a", "a", "b"}
	for i, w := range want {
		if f[i].Summary != w {
			t.Errorf("index %d: got %q want %q", i, f[i].Summary, w)
		}
	}
	if f[0].Severity != SeverityError {
		t.Errorf("errors must sort first, got %q", f[0].Severity)
	}
}

func TestWriteFindingsLine(t *testing.T) {
	var b bytes.Buffer
	WriteFindings(&b, []Finding{
		{Severity: SeverityError, Kind: "leak-rbd-image", Summary: "2 orphan RBD images", Count: 2},
		{Severity: SeverityWarn, Kind: "ceph-health", Summary: "HEALTH_WARN: 1 slow op"},
	})
	out := b.String()
	for _, want := range []string{"=== FINDINGS ===", "ERROR  leak-rbd-image", "WARN   ceph-health", "2 orphan RBD images"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
}

func TestWriteFindingsEmptyPrintsNothing(t *testing.T) {
	var b bytes.Buffer
	WriteFindings(&b, nil)
	if b.Len() != 0 {
		t.Errorf("want no output, got %q", b.String())
	}
}
