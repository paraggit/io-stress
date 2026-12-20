package report

import (
	"bytes"
	"strings"
	"testing"
)

func TestWriteSummaryObjectOnlyOmitsFIOLines(t *testing.T) {
	var buf bytes.Buffer
	writeSummary(&buf, []JobResult{{
		Job: "write", Category: "object-write", Status: "pass",
		ObjectOutput: &ObjectResult{Bucket: "b", Phase: "write", ObjectsOK: 2, BytesMoved: 10},
	}}, true)
	got := buf.String()
	if strings.Contains(got, "Phase 1") || strings.Contains(got, "Combined") {
		t.Fatalf("object-only summary still has FIO lines:\n%s", got)
	}
	if !strings.Contains(got, "Object    - Total: 1") || !strings.Contains(got, "written: 2") {
		t.Fatalf("object lines missing:\n%s", got)
	}
}

func TestWriteSummaryFIOKeepsPhase1AndCombined(t *testing.T) {
	var buf bytes.Buffer
	writeSummary(&buf, []JobResult{{Job: "j", Category: "stress", Status: "pass"}}, false)
	got := buf.String()
	if !strings.Contains(got, "Phase 1") || !strings.Contains(got, "Combined") {
		t.Fatalf("FIO summary = %s", got)
	}
}

func TestWriteSummaryObjectShowsPerOpErrorsAndOverlaps(t *testing.T) {
	two, zero := uint64(2), uint64(0)
	var buf bytes.Buffer
	writeSummary(&buf, []JobResult{
		{Job: "w0", Category: "object-write", Status: "fail", ObjectOutput: &ObjectResult{
			Bucket: "b", Phase: "write", ObjectsOK: 1,
			S3OpErrors: map[string]uint64{"PutObject/InternalError": 3}, ConcurrentSameKey: &two,
		}},
		{Job: "w1", Category: "object-write", Status: "pass", ObjectOutput: &ObjectResult{
			Bucket: "b", Phase: "write", ObjectsOK: 1,
			S3OpErrors: map[string]uint64{"PutObject/InternalError": 1}, ConcurrentSameKey: &zero,
		}},
	}, true)
	got := buf.String()
	if !strings.Contains(got, "Object S3 errors by op - ") || !strings.Contains(got, "PutObject/InternalError") {
		t.Fatalf("per-op errors missing:\n%s", got)
	}
	if !strings.Contains(got, "Object same-key overlaps - 2") {
		t.Fatalf("overlap total missing or wrong:\n%s", got)
	}
}

// Tracking off leaves ConcurrentSameKey nil; the line must not claim zero.
func TestWriteSummaryOmitsOverlapLineWhenTrackingOff(t *testing.T) {
	var buf bytes.Buffer
	writeSummary(&buf, []JobResult{{
		Job: "w", Category: "object-write", Status: "pass",
		ObjectOutput: &ObjectResult{Bucket: "b", Phase: "write", ObjectsOK: 1},
	}}, true)
	if strings.Contains(buf.String(), "same-key") {
		t.Fatalf("overlap line printed with tracking off:\n%s", buf.String())
	}
}
