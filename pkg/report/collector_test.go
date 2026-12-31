package report

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestCollectorConcurrent(t *testing.T) {
	c := NewCollector()
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			c.Add(JobResult{
				Pod:    "pod-1",
				Job:    "job",
				Status: "pass",
			})
		}(i)
	}
	wg.Wait()
	results := c.Results()
	if len(results) != 100 {
		t.Errorf("got %d results, want 100", len(results))
	}
}

func TestComputeSummary(t *testing.T) {
	results := []JobResult{
		{Job: "a", Category: "stress", Status: "pass"},
		{Job: "b", Category: "stress", Status: "fail"},
		{Job: "c", Category: "stress", Status: "skip"},
		{Job: "d", Category: "lifecycle", Status: "pass"},
		{Job: "e", Category: "lifecycle", Status: "fail"},
	}
	s := ComputeSummary(results)
	if s.Total != 5 {
		t.Errorf("Total = %d, want 5", s.Total)
	}
	if s.Passed != 2 {
		t.Errorf("Passed = %d, want 2", s.Passed)
	}
	if s.Failed != 2 {
		t.Errorf("Failed = %d, want 2", s.Failed)
	}
	if s.Skipped != 1 {
		t.Errorf("Skipped = %d, want 1", s.Skipped)
	}
	if s.Lifecycle.Total != 2 {
		t.Errorf("Lifecycle.Total = %d, want 2", s.Lifecycle.Total)
	}
	if s.Phase1.Total != 3 {
		t.Errorf("Phase1.Total = %d, want 3", s.Phase1.Total)
	}
}

func TestComputeSummary_ObjectPhase(t *testing.T) {
	results := []JobResult{
		{Job: "a", Category: "stress", Status: "pass"},
		{Job: "b", Category: "lifecycle", Status: "fail"},
		{Job: "c", Category: "object-write", Status: "pass"},
		{Job: "d", Category: "object-verify", Status: "fail"},
		{Job: "e", Category: "object-verify", Status: "infra-fail"},
		{Job: "f", Category: "object-teardown", Status: "cleanup-fail"},
		{Job: "g", Category: "object-list", Status: "skip"},
	}
	s := ComputeSummary(results)
	if s.Phase1.Total != 1 || s.Phase1.Passed != 1 {
		t.Fatalf("phase1 = %+v", s.Phase1)
	}
	if s.Lifecycle.Total != 1 || s.Lifecycle.Failed != 1 {
		t.Fatalf("lifecycle = %+v", s.Lifecycle)
	}
	if s.Object.Total != 5 || s.Object.Passed != 1 || s.Object.Failed != 1 || s.Object.Skipped != 1 || s.Object.Infra != 1 || s.Object.Cleanup != 1 {
		t.Fatalf("object = %+v", s.Object)
	}
	if s.Failed != 2 || s.Infra != 1 || s.Cleanup != 1 {
		t.Fatalf("summary = %+v", s)
	}
}

func TestComputeSummary_SlowNotFailed(t *testing.T) {
	results := []JobResult{
		{Job: "clone-bound", Category: "lifecycle", Status: "slow"},
		{Job: "clone-bound", Category: "lifecycle", Status: "retryable"},
		{Job: "expand-verify", Category: "lifecycle", Status: "fail"},
		{Job: "phase1", Category: "stress", Status: "pass"},
	}
	s := ComputeSummary(results)
	if s.Failed != 1 {
		t.Errorf("Failed = %d, want 1 (slow/retryable must not count as fail)", s.Failed)
	}
	if s.Slow != 2 {
		t.Errorf("Slow = %d, want 2", s.Slow)
	}
	if s.Lifecycle.Slow != 2 {
		t.Errorf("Lifecycle.Slow = %d, want 2", s.Lifecycle.Slow)
	}
	if s.Lifecycle.Failed != 1 {
		t.Errorf("Lifecycle.Failed = %d, want 1", s.Lifecycle.Failed)
	}
	if s.Passed != 1 {
		t.Errorf("Passed = %d, want 1", s.Passed)
	}
}

func TestWriteJSON(t *testing.T) {
	dir := t.TempDir()
	rpt := &RunReport{
		StartTime: time.Now(),
		EndTime:   time.Now(),
		Results: []JobResult{
			{Pod: "p1", Job: "j1", Status: "pass"},
		},
		Summary: ComputeSummary([]JobResult{{Status: "pass"}}),
	}
	if err := WriteJSON(dir, rpt); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "report.json"))
	if err != nil {
		t.Fatal(err)
	}
	var decoded RunReport
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	if len(decoded.Results) != 1 {
		t.Errorf("decoded %d results, want 1", len(decoded.Results))
	}
}

func TestWriteJobFile(t *testing.T) {
	dir := t.TempDir()
	r := JobResult{
		Pod:       "rbd-pod-1",
		Job:       "unaligned-direct",
		Status:    "pass",
		FIOOutput: json.RawMessage(`{"key":"value"}`),
	}
	if err := WriteJobFile(dir, r); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "rbd-pod-1-unaligned-direct.json")
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("job file not created: %v", err)
	}
}

func TestWriteSummaryShowsFIOInfraFailures(t *testing.T) {
	var b strings.Builder
	writeSummary(&b, []JobResult{
		{Job: "a", Category: "stress", Status: "pass"},
		{Job: "b", Category: "stress", Status: "infra-fail"},
	}, false)
	got := b.String()
	if strings.Count(got, "Infra: 1") != 2 { // phase 1 line and combined line
		t.Errorf("want Infra on the Phase 1 and Combined lines, got:\n%s", got)
	}
}
