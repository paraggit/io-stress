package resource

import (
	"strings"
	"testing"

	"github.com/red-hat-storage/odf-io-stress/pkg/health"
	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

func TestCorrelateFindings_OOMKillingEventAndRestarts(t *testing.T) {
	// 1. Initial bug: Memory leak on rook-ceph-operator
	initialBugs := []BugEvidence{
		{
			Kind:           "resource-memory-leak",
			Severity:       report.SeverityWarn,
			Classification: BugMemoryLeak,
			Component:      "rook-ceph-operator",
			Pod:            "rook-ceph-operator-79cbbdfbf7-r8f6t",
			Summary:        "Memory grew continuously",
			Detail:         "100MiB -> 500MiB -> 1024MiB",
			Diagnostics: QEDiagnostics{
				AffectedComponent: "rook-ceph-operator",
				AffectedPod:       "rook-ceph-operator-79cbbdfbf7-r8f6t",
			},
		},
	}

	// 2. Pod health showed 2 restarts
	podStates := []health.PodState{
		{
			Name:         "rook-ceph-operator-79cbbdfbf7-r8f6t",
			Phase:        "Running",
			Ready:        true,
			RestartCount: 2,
		},
	}

	// 3. K8s Warning event: OOMKilling
	events := []health.EventState{
		{
			UID:     "evt-1",
			Object:  "Pod/rook-ceph-operator-79cbbdfbf7-r8f6t",
			Reason:  "OOMKilling",
			Message: "Memory cgroup out of memory: Killed process 4123 (rook-ceph-operator) total-vm:2097152kB, anon-rss:1048576kB",
			Count:   2,
		},
	}

	// 4. Raw pod logs showing panic / out of memory
	rawLogs := map[string]string{
		"rook-ceph-operator-79cbbdfbf7-r8f6t": `
2026-12-31 10:15:00.123 E | op-cluster: reconciling ceph cluster
fatal error: runtime: out of memory
runtime: goroutine stack exceeds 1000000000-byte limit
runtime: goroutines created: 450210
`,
	}

	correlated := CorrelateFindings(initialBugs, podStates, events, nil, rawLogs)

	if len(correlated) != 1 {
		t.Fatalf("expected 1 correlated bug, got %d", len(correlated))
	}

	b := correlated[0]
	if b.Severity != report.SeverityError {
		t.Errorf("correlated OOM bug should be escalated to SeverityError, got %s", b.Severity)
	}
	if b.Classification != BugOOMRisk {
		t.Errorf("classification should be BugOOMRisk after OOMKilling event, got %s", b.Classification)
	}

	// Verify correlated events
	if len(b.CorrelatedEvents) < 2 {
		t.Errorf("expected at least 2 correlated events (restarts + OOMKilling), got %d: %v", len(b.CorrelatedEvents), b.CorrelatedEvents)
	}

	// Verify correlated logs
	if len(b.CorrelatedLogs) == 0 {
		t.Errorf("expected correlated logs for out of memory / goroutine stack")
	}

	// Verify Evidence Summary
	if !strings.Contains(b.Diagnostics.EvidenceSummary, "CORRELATED EVENTS") ||
		!strings.Contains(b.Diagnostics.EvidenceSummary, "OOMKilling") {
		t.Errorf("evidence summary does not contain expected event correlation:\n%s", b.Diagnostics.EvidenceSummary)
	}
}

func TestCorrelateFindings_MDSMemoryAndLogCorrelation(t *testing.T) {
	initialBugs := []BugEvidence{
		{
			Kind:           "resource-abnormal-usage",
			Severity:       report.SeverityWarn,
			Classification: BugAbnormalComponentUsage,
			Component:      "ceph-mds",
			Pod:            "rook-ceph-mds-ocs-storagecluster-cephfilesystem-a",
			Summary:        "MDS memory exceeded threshold",
			Detail:         "Memory at 4.2 GiB",
		},
	}

	rawLogs := map[string]string{
		"rook-ceph-mds-ocs-storagecluster-cephfilesystem-a": `
2026-12-31 10:20:00.000 7f8123456700 -1 mds.0.cache mds_cache_memory_limit exceeded (4294967296), failing to recall caps from client.4102
2026-12-31 10:20:01.000 7f8123456700 -1 mds.0.cache client.4102 failing to respond to cap release, memory climbing
`,
	}

	correlated := CorrelateFindings(initialBugs, nil, nil, nil, rawLogs)
	if len(correlated) != 1 {
		t.Fatalf("expected 1 bug, got %d", len(correlated))
	}

	b := correlated[0]
	if b.Severity != report.SeverityError {
		t.Errorf("MDS cache limit failure should escalate severity to error, got %s", b.Severity)
	}
	foundLog := false
	for _, l := range b.CorrelatedLogs {
		if strings.Contains(l, "CephFS MDS client cache recall failure") {
			foundLog = true
		}
	}
	if !foundLog {
		t.Errorf("expected MDS cache log pattern match, got %v", b.CorrelatedLogs)
	}
}

func TestCorrelateFindings_OperatorErrorLogs(t *testing.T) {
	initialBugs := []BugEvidence{
		{
			Kind:           "resource-cpu-hog",
			Severity:       report.SeverityWarn,
			Classification: BugExcessiveCPU,
			Component:      "rook-ceph-operator",
			Pod:            "rook-ceph-operator-abc",
			Summary:        "High CPU on operator",
		},
	}

	operatorLogs := []health.LogError{
		{
			Pod:     "rook-ceph-operator-abc",
			Message: "reconcile loop failed: context deadline exceeded in reconcile loop",
			Count:   50,
		},
	}

	correlated := CorrelateFindings(initialBugs, nil, nil, operatorLogs, nil)
	if len(correlated) != 1 {
		t.Fatalf("expected 1 correlated bug, got %d", len(correlated))
	}
	if len(correlated[0].CorrelatedLogs) == 0 {
		t.Errorf("expected operator log correlation")
	}
}
