package resource

import (
	"strings"
	"testing"
	"time"

	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

func TestNamespaceAnalyzer_HealthyWorkload(t *testing.T) {
	now := time.Now()
	// Pod with normal fluctuating cache: 200MiB -> 350MiB -> 220MiB -> 300MiB
	podSeries := map[string][]PodMetrics{
		"rook-ceph-mon-a": {
			{PodName: "rook-ceph-mon-a", CPUCores: 150, MemoryBytes: 200 * 1024 * 1024, IsODF: true, Component: "ceph-mon", Timestamp: now},
			{PodName: "rook-ceph-mon-a", CPUCores: 250, MemoryBytes: 350 * 1024 * 1024, IsODF: true, Component: "ceph-mon", Timestamp: now.Add(5 * time.Minute)},
			{PodName: "rook-ceph-mon-a", CPUCores: 180, MemoryBytes: 220 * 1024 * 1024, IsODF: true, Component: "ceph-mon", Timestamp: now.Add(10 * time.Minute)},
			{PodName: "rook-ceph-mon-a", CPUCores: 190, MemoryBytes: 300 * 1024 * 1024, IsODF: true, Component: "ceph-mon", Timestamp: now.Add(15 * time.Minute)},
		},
	}

	cfg := DefaultNamespaceAnalysisConfig()
	result := AnalyzeNamespacePods(podSeries, cfg)

	if len(result.Bugs) != 0 {
		t.Fatalf("expected 0 bugs for normal cache fluctuation, got %d: %+v", len(result.Bugs), result.Bugs)
	}
}

func TestNamespaceAnalyzer_MemoryLeakDetection(t *testing.T) {
	now := time.Now()
	// Operator with continuous monotonic memory climb: 100MiB -> 250MiB -> 450MiB -> 750MiB -> 1100MiB (+1000%)
	podSeries := map[string][]PodMetrics{
		"rook-ceph-operator-abc": {
			{PodName: "rook-ceph-operator-abc", CPUCores: 200, MemoryBytes: 100 * 1024 * 1024, IsODF: true, Component: "rook-ceph-operator", Timestamp: now},
			{PodName: "rook-ceph-operator-abc", CPUCores: 250, MemoryBytes: 250 * 1024 * 1024, IsODF: true, Component: "rook-ceph-operator", Timestamp: now.Add(5 * time.Minute)},
			{PodName: "rook-ceph-operator-abc", CPUCores: 300, MemoryBytes: 450 * 1024 * 1024, IsODF: true, Component: "rook-ceph-operator", Timestamp: now.Add(10 * time.Minute)},
			{PodName: "rook-ceph-operator-abc", CPUCores: 280, MemoryBytes: 750 * 1024 * 1024, IsODF: true, Component: "rook-ceph-operator", Timestamp: now.Add(15 * time.Minute)},
			{PodName: "rook-ceph-operator-abc", CPUCores: 310, MemoryBytes: 1100 * 1024 * 1024, IsODF: true, Component: "rook-ceph-operator", Timestamp: now.Add(20 * time.Minute)},
		},
	}

	cfg := DefaultNamespaceAnalysisConfig()
	result := AnalyzeNamespacePods(podSeries, cfg)

	if len(result.Bugs) == 0 {
		t.Fatalf("expected memory leak bug to be detected")
	}

	foundLeak := false
	for _, b := range result.Bugs {
		if b.Classification == BugMemoryLeak {
			foundLeak = true
			if b.Severity != report.SeverityError {
				t.Errorf("memory leak should be SeverityError, got %s", b.Severity)
			}
			if b.Component != "rook-ceph-operator" {
				t.Errorf("expected rook-ceph-operator component, got %s", b.Component)
			}
			if !strings.Contains(b.Detail, "Memory timeline") {
				t.Errorf("expected detail to contain memory timeline: %s", b.Detail)
			}
			if len(b.Diagnostics.InspectCommands) == 0 {
				t.Errorf("expected inspect commands for QE")
			}
		}
	}
	if !foundLeak {
		t.Errorf("BugMemoryLeak not found in bugs")
	}
}

func TestNamespaceAnalyzer_AbnormalCPUOnController(t *testing.T) {
	now := time.Now()
	// CSI provisioner running away with 3800m CPU (3.8 cores) in a reconcile spin loop
	podSeries := map[string][]PodMetrics{
		"csi-rbdplugin-provisioner-xyz": {
			{PodName: "csi-rbdplugin-provisioner-xyz", CPUCores: 3500, MemoryBytes: 200 * 1024 * 1024, IsODF: true, Component: "csi-rbd-provisioner", Timestamp: now},
			{PodName: "csi-rbdplugin-provisioner-xyz", CPUCores: 3800, MemoryBytes: 210 * 1024 * 1024, IsODF: true, Component: "csi-rbd-provisioner", Timestamp: now.Add(2 * time.Minute)},
			{PodName: "csi-rbdplugin-provisioner-xyz", CPUCores: 3900, MemoryBytes: 205 * 1024 * 1024, IsODF: true, Component: "csi-rbd-provisioner", Timestamp: now.Add(4 * time.Minute)},
		},
	}

	cfg := DefaultNamespaceAnalysisConfig()
	result := AnalyzeNamespacePods(podSeries, cfg)

	foundCPU := false
	for _, b := range result.Bugs {
		if b.Classification == BugExcessiveCPU {
			foundCPU = true
			if !strings.Contains(b.Summary, "csi-rbd-provisioner") {
				t.Errorf("summary mismatch: %s", b.Summary)
			}
			if b.Diagnostics.SuspectedRootCause == "" {
				t.Errorf("missing suspected root cause")
			}
		}
	}
	if !foundCPU {
		t.Errorf("expected BugExcessiveCPU to be detected")
	}
}

func TestNamespaceAnalyzer_ComponentMemoryThresholdExceeded(t *testing.T) {
	now := time.Now()
	// ocs-operator using 2.5 GiB memory (safe bound is 1.0 GiB)
	podSeries := map[string][]PodMetrics{
		"ocs-operator-789": {
			{PodName: "ocs-operator-789", CPUCores: 100, MemoryBytes: 2600 * 1024 * 1024, IsODF: true, Component: "ocs-operator", Timestamp: now},
		},
	}

	cfg := DefaultNamespaceAnalysisConfig()
	result := AnalyzeNamespacePods(podSeries, cfg)

	foundHog := false
	for _, b := range result.Bugs {
		if b.Classification == BugAbnormalComponentUsage {
			foundHog = true
			if !strings.Contains(b.Summary, "ocs-operator") {
				t.Errorf("summary mismatch: %s", b.Summary)
			}
		}
	}
	if !foundHog {
		t.Errorf("expected BugAbnormalComponentUsage to be detected")
	}
}
