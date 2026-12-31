package resource

import (
	"strings"
	"testing"
	"time"

	"github.com/red-hat-storage/odf-io-stress/pkg/health"
	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

// Scenario 1: Rook-Ceph Operator Memory Leak with OOMKill & Goroutine Stack
func TestE2E_RookOperatorMemoryLeak_WithOOMAndGoroutineLeak(t *testing.T) {
	now := time.Now()
	// Multi-sample metric timeline of rook-ceph-operator in openshift-storage
	podSeries := map[string][]PodMetrics{
		"rook-ceph-operator-79cbbdfbf7-r8f6t": {
			{PodName: "rook-ceph-operator-79cbbdfbf7-r8f6t", CPUCores: 250, MemoryBytes: 150 * 1024 * 1024, IsODF: true, Component: "rook-ceph-operator", Timestamp: now},
			{PodName: "rook-ceph-operator-79cbbdfbf7-r8f6t", CPUCores: 320, MemoryBytes: 380 * 1024 * 1024, IsODF: true, Component: "rook-ceph-operator", Timestamp: now.Add(5 * time.Minute)},
			{PodName: "rook-ceph-operator-79cbbdfbf7-r8f6t", CPUCores: 410, MemoryBytes: 720 * 1024 * 1024, IsODF: true, Component: "rook-ceph-operator", Timestamp: now.Add(10 * time.Minute)},
			{PodName: "rook-ceph-operator-79cbbdfbf7-r8f6t", CPUCores: 450, MemoryBytes: 1250 * 1024 * 1024, IsODF: true, Component: "rook-ceph-operator", Timestamp: now.Add(15 * time.Minute)},
			{PodName: "rook-ceph-operator-79cbbdfbf7-r8f6t", CPUCores: 480, MemoryBytes: 1850 * 1024 * 1024, IsODF: true, Component: "rook-ceph-operator", Timestamp: now.Add(20 * time.Minute)},
		},
	}

	nsCfg := DefaultNamespaceAnalysisConfig()
	nsResult := AnalyzeNamespacePods(podSeries, nsCfg)

	if len(nsResult.Bugs) == 0 {
		t.Fatalf("expected namespace analyzer to detect memory leak bug")
	}

	// Correlate with cluster health, events, and logs
	podStates := []health.PodState{
		{
			Name:         "rook-ceph-operator-79cbbdfbf7-r8f6t",
			Phase:        "Running",
			Ready:        true,
			RestartCount: 1,
		},
	}
	events := []health.EventState{
		{
			UID:     "oom-event-1",
			Object:  "Pod/rook-ceph-operator-79cbbdfbf7-r8f6t",
			Reason:  "OOMKilling",
			Message: "Memory cgroup out of memory: Killed process 8192 (rook-ceph-operator) total-vm:2500000kB, anon-rss:1850000kB",
			Count:   1,
		},
	}
	rawLogs := map[string]string{
		"rook-ceph-operator-79cbbdfbf7-r8f6t": `
2026-12-31 10:40:00.100 E | op-cluster: reconciling ceph block pool
fatal error: runtime: out of memory
runtime: goroutine stack exceeds 1000000000-byte limit
`,
	}

	correlatedBugs := CorrelateFindings(nsResult.Bugs, podStates, events, nil, rawLogs)
	if len(correlatedBugs) == 0 {
		t.Fatalf("expected correlated bugs")
	}

	primaryBug := correlatedBugs[0]
	if primaryBug.Severity != report.SeverityError {
		t.Errorf("expected SeverityError, got %s", primaryBug.Severity)
	}

	// Verify diagnostic evidence
	diag := primaryBug.Diagnostics
	if diag.AffectedComponent != "rook-ceph-operator" {
		t.Errorf("affected component mismatch: %s", diag.AffectedComponent)
	}
	if len(diag.InspectCommands) == 0 {
		t.Errorf("missing inspect commands")
	}
	if len(diag.ReproductionSteps) == 0 {
		t.Errorf("missing reproduction steps")
	}
	if !strings.Contains(diag.EvidenceSummary, "OOMKilling") {
		t.Errorf("evidence summary missing OOM event: %s", diag.EvidenceSummary)
	}
}

// Scenario 2: Node-Level Memory Pressure Caused by Ceph OSD Memory Runaway
func TestE2E_NodeMemoryPressure_CephOSDRunaway(t *testing.T) {
	nodeTopOutput := `
NAME                                                CPU(cores)   CPU%   MEMORY(bytes)   MEMORY%   
worker-storage-01.cluster.local                     2400m        60%    30500Mi         95%       
worker-storage-02.cluster.local                     1200m        30%    12000Mi         38%       
`
	nodes, err := ParseTopNodes(nodeTopOutput)
	if err != nil {
		t.Fatalf("ParseTopNodes error: %v", err)
	}

	psOutputNode1 := `
USER         PID %CPU %MEM    VSZ   RSS TTY      STAT START   TIME COMMAND
root           1  0.0  0.1 168432 11200 ?        Ss   08:00   0:04 /usr/lib/systemd/systemd
ceph        4512 45.0 68.0 28000000 22020096 ?   Ssl  08:10  65:20 /usr/bin/ceph-osd -f --cluster ceph --id 0
ceph        4515  5.0  8.0 4000000 2621440 ?    Ssl  08:10   5:10 /usr/bin/ceph-mon -f --cluster ceph --id a
root         800  1.0  0.5 450000 50000 ?        Ssl  08:00   0:30 /usr/bin/kubelet
`
	procsNode1, err := ParseProcessList(psOutputNode1, "worker-storage-01.cluster.local")
	if err != nil {
		t.Fatalf("ParseProcessList error: %v", err)
	}

	procsMap := map[string][]ProcessInfo{
		"worker-storage-01.cluster.local": procsNode1,
	}

	nodeCfg := DefaultNodeAnalysisConfig()
	nodeResult := AnalyzeNodes(nodes, procsMap, nodeCfg)

	if len(nodeResult.Bugs) == 0 {
		t.Fatalf("expected node memory pressure bug from ceph-osd runaway")
	}

	foundOSDMemBug := false
	for _, b := range nodeResult.Bugs {
		if b.Classification == BugMemoryPressure || b.Classification == BugAbnormalComponentUsage {
			foundOSDMemBug = true
			if b.Node != "worker-storage-01.cluster.local" {
				t.Errorf("node mismatch: %s", b.Node)
			}
			if !strings.Contains(b.Detail, "ceph-osd") {
				t.Errorf("detail should name ceph-osd: %s", b.Detail)
			}
			// Check QE diagnostics
			if len(b.Diagnostics.InspectCommands) == 0 {
				t.Errorf("missing inspect commands in diagnostics")
			}
		}
	}
	if !foundOSDMemBug {
		t.Errorf("expected node memory pressure bug caused by OSD")
	}
}

// Scenario 3: CephFS MDS Cache Limit Exceeded with Client Cap Recall Failures
func TestE2E_CephFSMDS_CacheRecallFailure(t *testing.T) {
	now := time.Now()
	// Ceph MDS memory climbing: 1.5GiB -> 2.8GiB -> 4.5GiB (threshold: 3.5GiB)
	podSeries := map[string][]PodMetrics{
		"rook-ceph-mds-ocs-storagecluster-cephfilesystem-a": {
			{PodName: "rook-ceph-mds-ocs-storagecluster-cephfilesystem-a", CPUCores: 800, MemoryBytes: 1500 * 1024 * 1024, IsODF: true, Component: "ceph-mds", Timestamp: now},
			{PodName: "rook-ceph-mds-ocs-storagecluster-cephfilesystem-a", CPUCores: 1200, MemoryBytes: 2800 * 1024 * 1024, IsODF: true, Component: "ceph-mds", Timestamp: now.Add(5 * time.Minute)},
			{PodName: "rook-ceph-mds-ocs-storagecluster-cephfilesystem-a", CPUCores: 1800, MemoryBytes: 4600 * 1024 * 1024, IsODF: true, Component: "ceph-mds", Timestamp: now.Add(10 * time.Minute)},
		},
	}

	nsCfg := DefaultNamespaceAnalysisConfig()
	nsResult := AnalyzeNamespacePods(podSeries, nsCfg)

	rawLogs := map[string]string{
		"rook-ceph-mds-ocs-storagecluster-cephfilesystem-a": `
2026-12-31 10:45:00.000 7f8123456700 -1 mds.0.cache mds_cache_memory_limit exceeded (4294967296), failing to recall caps from client.5001
2026-12-31 10:45:05.000 7f8123456700 -1 mds.0.cache client.5001 failing to respond to cap release
`,
	}

	correlated := CorrelateFindings(nsResult.Bugs, nil, nil, nil, rawLogs)
	if len(correlated) == 0 {
		t.Fatalf("expected MDS memory bugs")
	}

	foundMDSLog := false
	for _, b := range correlated {
		for _, l := range b.CorrelatedLogs {
			if strings.Contains(l, "CephFS MDS client cache recall failure") {
				foundMDSLog = true
			}
		}
	}
	if !foundMDSLog {
		t.Errorf("expected MDS cache recall failure log correlation")
	}
}

// Scenario 4: CSI RBD Provisioner CPU Spin Loop during PVC Binding Storm
func TestE2E_CSIRBDProvisioner_CPUSpinLoop(t *testing.T) {
	now := time.Now()
	podSeries := map[string][]PodMetrics{
		"csi-rbdplugin-provisioner-7dc8fc8d68-4m87q": {
			{PodName: "csi-rbdplugin-provisioner-7dc8fc8d68-4m87q", CPUCores: 3600, MemoryBytes: 180 * 1024 * 1024, IsODF: true, Component: "csi-rbd-provisioner", Timestamp: now},
			{PodName: "csi-rbdplugin-provisioner-7dc8fc8d68-4m87q", CPUCores: 3800, MemoryBytes: 190 * 1024 * 1024, IsODF: true, Component: "csi-rbd-provisioner", Timestamp: now.Add(2 * time.Minute)},
			{PodName: "csi-rbdplugin-provisioner-7dc8fc8d68-4m87q", CPUCores: 3950, MemoryBytes: 200 * 1024 * 1024, IsODF: true, Component: "csi-rbd-provisioner", Timestamp: now.Add(4 * time.Minute)},
		},
	}

	nsCfg := DefaultNamespaceAnalysisConfig()
	nsResult := AnalyzeNamespacePods(podSeries, nsCfg)

	if len(nsResult.Bugs) == 0 {
		t.Fatalf("expected CSI provisioner CPU spin bug to be flagged")
	}

	foundCPUBug := false
	for _, b := range nsResult.Bugs {
		if b.Classification == BugExcessiveCPU && b.Component == "csi-rbd-provisioner" {
			foundCPUBug = true
			if !strings.Contains(b.Summary, "csi-rbd-provisioner") {
				t.Errorf("summary mismatch: %s", b.Summary)
			}
			if len(b.Diagnostics.InspectCommands) == 0 {
				t.Errorf("missing inspect commands in diagnostics")
			}
		}
	}
	if !foundCPUBug {
		t.Errorf("BugExcessiveCPU for csi-rbd-provisioner not found")
	}
}

// Scenario 5: Daemon CPU Skew Across Replicas
func TestE2E_CephOSD_CPUSkewAcrossNodes(t *testing.T) {
	nodes := []NodeMetrics{
		{Name: "worker-01", CPUCores: 3800, CPUPercent: 95.0, MemoryBytes: 16 * 1024 * 1024 * 1024, MemoryPercent: 40.0},
		{Name: "worker-02", CPUCores: 500, CPUPercent: 12.0, MemoryBytes: 16 * 1024 * 1024 * 1024, MemoryPercent: 40.0},
		{Name: "worker-03", CPUCores: 450, CPUPercent: 11.0, MemoryBytes: 16 * 1024 * 1024 * 1024, MemoryPercent: 40.0},
	}
	procs := map[string][]ProcessInfo{
		"worker-01": {
			{Node: "worker-01", PID: 5001, CPUPercent: 92.5, MemoryPercent: 15.0, Component: "ceph-osd", IsODF: true},
		},
		"worker-02": {
			{Node: "worker-02", PID: 5002, CPUPercent: 3.5, MemoryPercent: 15.0, Component: "ceph-osd", IsODF: true},
		},
		"worker-03": {
			{Node: "worker-03", PID: 5003, CPUPercent: 4.0, MemoryPercent: 15.0, Component: "ceph-osd", IsODF: true},
		},
	}

	nodeCfg := DefaultNodeAnalysisConfig()
	res := AnalyzeNodes(nodes, procs, nodeCfg)

	foundSkew := false
	for _, b := range res.Bugs {
		if b.Classification == BugResourceSkew {
			foundSkew = true
			if b.Node != "worker-01" {
				t.Errorf("expected worker-01, got %s", b.Node)
			}
		}
	}
	if !foundSkew {
		t.Errorf("expected CPU skew bug to be flagged")
	}
}
