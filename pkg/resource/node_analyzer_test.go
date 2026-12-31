package resource

import (
	"strings"
	"testing"

	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

func TestNodeAnalyzer_CleanNodes(t *testing.T) {
	nodes := []NodeMetrics{
		{Name: "node-1", CPUCores: 800, CPUPercent: 20.0, MemoryBytes: 8 * 1024 * 1024 * 1024, MemoryPercent: 25.0, RawCPU: "800m", RawMemory: "8Gi"},
		{Name: "node-2", CPUCores: 1000, CPUPercent: 25.0, MemoryBytes: 10 * 1024 * 1024 * 1024, MemoryPercent: 30.0, RawCPU: "1000m", RawMemory: "10Gi"},
	}
	procs := map[string][]ProcessInfo{
		"node-1": {
			{Node: "node-1", PID: 101, CPUPercent: 5.0, MemoryPercent: 8.0, Component: "ceph-osd", IsODF: true},
			{Node: "node-1", PID: 102, CPUPercent: 2.0, MemoryPercent: 3.0, Component: "csi-rbdplugin", IsODF: true},
		},
		"node-2": {
			{Node: "node-2", PID: 201, CPUPercent: 6.0, MemoryPercent: 9.0, Component: "ceph-osd", IsODF: true},
		},
	}

	cfg := DefaultNodeAnalysisConfig()
	result := AnalyzeNodes(nodes, procs, cfg)

	if len(result.Bugs) != 0 {
		t.Fatalf("expected 0 bugs on clean nodes, got %d: %+v", len(result.Bugs), result.Bugs)
	}
	if len(result.Findings) != 0 {
		t.Fatalf("expected 0 findings on clean nodes, got %d", len(result.Findings))
	}
}

func TestNodeAnalyzer_MemoryPressureFromODF(t *testing.T) {
	// Node is at 92% memory utilization, 60% of which is taken by ceph-osd and ceph-mds
	nodes := []NodeMetrics{
		{Name: "node-storage-1", CPUCores: 2000, CPUPercent: 50.0, MemoryBytes: 30 * 1024 * 1024 * 1024, MemoryPercent: 92.0, RawCPU: "2000m", RawMemory: "30Gi"},
	}
	procs := map[string][]ProcessInfo{
		"node-storage-1": {
			{Node: "node-storage-1", PID: 501, CPUPercent: 15.0, MemoryPercent: 45.0, MemoryBytes: 14 * 1024 * 1024 * 1024, Command: "/usr/bin/ceph-osd -i 0", Component: "ceph-osd", IsODF: true},
			{Node: "node-storage-1", PID: 502, CPUPercent: 10.0, MemoryPercent: 20.0, MemoryBytes: 6 * 1024 * 1024 * 1024, Command: "/usr/bin/ceph-mds -i a", Component: "ceph-mds", IsODF: true},
			{Node: "node-storage-1", PID: 10, CPUPercent: 1.0, MemoryPercent: 2.0, MemoryBytes: 500 * 1024 * 1024, Command: "/usr/bin/kubelet", Component: "non-odf", IsODF: false},
		},
	}

	cfg := DefaultNodeAnalysisConfig()
	result := AnalyzeNodes(nodes, procs, cfg)

	if len(result.Bugs) == 0 {
		t.Fatalf("expected memory pressure bug to be flagged, got 0")
	}

	foundMemBug := false
	for _, b := range result.Bugs {
		if b.Classification == BugMemoryPressure {
			foundMemBug = true
			if b.Severity != report.SeverityError {
				t.Errorf("memory pressure bug should be SeverityError, got %s", b.Severity)
			}
			if b.Node != "node-storage-1" {
				t.Errorf("expected node-storage-1, got %s", b.Node)
			}
			if !strings.Contains(b.Detail, "ceph-osd") {
				t.Errorf("expected detail to mention ceph-osd: %s", b.Detail)
			}
			if len(b.Diagnostics.InspectCommands) == 0 {
				t.Errorf("expected QE inspect commands to be provided")
			}
		}
	}
	if !foundMemBug {
		t.Errorf("BugMemoryPressure was not generated")
	}
}

func TestNodeAnalyzer_MemoryPressureFromNonODF_NotBlamedOnODF(t *testing.T) {
	// Node memory is at 95%, but caused entirely by a third-party user database or java process, ODF is using only 3%
	nodes := []NodeMetrics{
		{Name: "node-mixed-1", CPUCores: 2000, CPUPercent: 30.0, MemoryBytes: 31 * 1024 * 1024 * 1024, MemoryPercent: 95.0, RawCPU: "2000m", RawMemory: "31Gi"},
	}
	procs := map[string][]ProcessInfo{
		"node-mixed-1": {
			{Node: "node-mixed-1", PID: 999, CPUPercent: 20.0, MemoryPercent: 88.0, MemoryBytes: 28 * 1024 * 1024 * 1024, Command: "java -jar bigapp.jar", Component: "non-odf", IsODF: false},
			{Node: "node-mixed-1", PID: 105, CPUPercent: 1.0, MemoryPercent: 3.0, MemoryBytes: 1024 * 1024 * 1024, Command: "csi-rbdplugin", Component: "csi-rbdplugin", IsODF: true},
		},
	}

	cfg := DefaultNodeAnalysisConfig()
	result := AnalyzeNodes(nodes, procs, cfg)

	for _, b := range result.Bugs {
		if b.Classification == BugMemoryPressure {
			t.Errorf("non-ODF memory pressure must NOT be blamed on ODF as a product bug: %+v", b)
		}
	}
}

func TestNodeAnalyzer_ExcessiveCPUAndProcessSpin(t *testing.T) {
	// Node at 94% CPU, ceph-osd spinning at 88% CPU on node-1
	nodes := []NodeMetrics{
		{Name: "node-storage-2", CPUCores: 3800, CPUPercent: 94.0, MemoryBytes: 16 * 1024 * 1024 * 1024, MemoryPercent: 50.0, RawCPU: "3800m", RawMemory: "16Gi"},
	}
	procs := map[string][]ProcessInfo{
		"node-storage-2": {
			{Node: "node-storage-2", PID: 888, CPUPercent: 88.0, MemoryPercent: 15.0, MemoryBytes: 4 * 1024 * 1024 * 1024, Command: "/usr/bin/ceph-osd -i 1", Component: "ceph-osd", IsODF: true},
		},
	}

	cfg := DefaultNodeAnalysisConfig()
	result := AnalyzeNodes(nodes, procs, cfg)

	foundExcessiveCPU := false
	foundProcessSpin := false
	for _, b := range result.Bugs {
		if b.Classification == BugExcessiveCPU {
			foundExcessiveCPU = true
		}
		if b.Classification == BugRunawaySpin {
			foundProcessSpin = true
			if !strings.Contains(b.Summary, "PID 888") {
				t.Errorf("summary should contain PID 888: %s", b.Summary)
			}
			if b.Diagnostics.SuspectedRootCause == "" {
				t.Errorf("suspected root cause missing")
			}
		}
	}

	if !foundExcessiveCPU {
		t.Errorf("expected BugExcessiveCPU finding")
	}
	if !foundProcessSpin {
		t.Errorf("expected BugRunawaySpin finding")
	}
}

func TestNodeAnalyzer_CrossNodeDaemonSkew(t *testing.T) {
	// 3 storage nodes with ceph-osd: OSD on node-1 takes 92% CPU, while peer OSDs on node-2 and node-3 take 4% CPU
	nodes := []NodeMetrics{
		{Name: "node-1", CPUCores: 3600, CPUPercent: 92.0, MemoryBytes: 16 * 1024 * 1024 * 1024, MemoryPercent: 40.0},
		{Name: "node-2", CPUCores: 400, CPUPercent: 10.0, MemoryBytes: 16 * 1024 * 1024 * 1024, MemoryPercent: 40.0},
		{Name: "node-3", CPUCores: 400, CPUPercent: 10.0, MemoryBytes: 16 * 1024 * 1024 * 1024, MemoryPercent: 40.0},
	}
	procs := map[string][]ProcessInfo{
		"node-1": {
			{Node: "node-1", PID: 1001, CPUPercent: 92.0, MemoryPercent: 12.0, Component: "ceph-osd", IsODF: true},
		},
		"node-2": {
			{Node: "node-2", PID: 1002, CPUPercent: 4.0, MemoryPercent: 12.0, Component: "ceph-osd", IsODF: true},
		},
		"node-3": {
			{Node: "node-3", PID: 1003, CPUPercent: 4.0, MemoryPercent: 12.0, Component: "ceph-osd", IsODF: true},
		},
	}

	cfg := DefaultNodeAnalysisConfig()
	result := AnalyzeNodes(nodes, procs, cfg)

	foundSkew := false
	for _, b := range result.Bugs {
		if b.Classification == BugResourceSkew {
			foundSkew = true
			if b.Node != "node-1" {
				t.Errorf("expected skew bug to name node-1, got %s", b.Node)
			}
			if !strings.Contains(b.Summary, "Severe CPU skew") {
				t.Errorf("unexpected summary: %s", b.Summary)
			}
		}
	}
	if !foundSkew {
		t.Errorf("expected daemon skew bug to be flagged")
	}
}
