package resource

import (
	"fmt"
	"sort"
	"strings"

	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

// NamespaceAnalysisConfig configures thresholds for namespace-level pod resource analysis.
type NamespaceAnalysisConfig struct {
	Namespace                  string           // Target namespace, default "openshift-storage"
	MemoryLeakMinSamples       int              // Min samples needed to establish a leak trend (default: 3)
	MemoryLeakMinGrowthBytes   int64            // Min absolute memory growth to consider a leak (default: 40MiB)
	MemoryLeakMinGrowthPercent float64          // Min percentage growth to consider a leak (default: 25%)
	MemoryLeakMonotonicRatio   float64          // Ratio of increasing intervals to total intervals (default: 0.75)
	AbnormalCPUMillicores      int64            // Millicores threshold for runaway controller CPU (default: 2000m)
	ComponentMemoryLimits      map[string]int64 // Expected safe memory bounds per component
}

// DefaultNamespaceAnalysisConfig returns production-tuned defaults.
func DefaultNamespaceAnalysisConfig() NamespaceAnalysisConfig {
	return NamespaceAnalysisConfig{
		Namespace:                  "openshift-storage",
		MemoryLeakMinSamples:       3,
		MemoryLeakMinGrowthBytes:   40 * 1024 * 1024, // 40 MiB
		MemoryLeakMinGrowthPercent: 25.0,             // 25%
		MemoryLeakMonotonicRatio:   0.75,             // 75% of intervals must be upward
		AbnormalCPUMillicores:      2000,             // 2000m = 2 cores
		ComponentMemoryLimits: map[string]int64{
			"rook-ceph-operator":  1500 * 1024 * 1024, // 1.5 GiB
			"ocs-operator":        1000 * 1024 * 1024, // 1.0 GiB
			"odf-operator":        800 * 1024 * 1024,  // 800 MiB
			"noobaa-operator":     1000 * 1024 * 1024, // 1.0 GiB
			"csi-rbd-provisioner": 1200 * 1024 * 1024, // 1.2 GiB
			"csi-cephfs-provisioner": 1200 * 1024 * 1024, // 1.2 GiB
			"csi-rbd-nodeplugin":  800 * 1024 * 1024,  // 800 MiB
			"csi-cephfs-nodeplugin": 800 * 1024 * 1024,  // 800 MiB
			"ceph-mon":            3500 * 1024 * 1024, // 3.5 GiB
			"ceph-mgr":            4000 * 1024 * 1024, // 4.0 GiB
		},
	}
}

// NamespaceAnalysisResult holds the outcome of namespace-level pod analysis.
type NamespaceAnalysisResult struct {
	Namespace    string           `json:"namespace"`
	SampleCount  int              `json:"sampleCount"`
	PodSummaries []PodSummary     `json:"podSummaries"`
	Bugs         []BugEvidence    `json:"bugs,omitempty"`
	Findings     []report.Finding `json:"findings,omitempty"`
}

// PodSummary gives a consolidated view of a pod's resource behavior across samples.
type PodSummary struct {
	PodName          string  `json:"podName"`
	Component        string  `json:"component"`
	IsODF            bool    `json:"isOdf"`
	InitialMemory    int64   `json:"initialMemory"`
	FinalMemory      int64   `json:"finalMemory"`
	PeakMemory       int64   `json:"peakMemory"`
	MemoryGrowthPct  float64 `json:"memoryGrowthPct"`
	MemoryGrowthByte int64   `json:"memoryGrowthByte"`
	PeakCPUMillicores int64  `json:"peakCpuMillicores"`
	AvgCPUMillicores  int64  `json:"avgCpuMillicores"`
	LeakSuspected    bool    `json:"leakSuspected"`
}

// AnalyzeNamespacePods evaluates multi-sample time-series data for pods in a namespace
// to detect memory leaks, excessive CPU loops, and abnormal component resource hogging.
func AnalyzeNamespacePods(podSeries map[string][]PodMetrics, cfg NamespaceAnalysisConfig) *NamespaceAnalysisResult {
	if cfg.Namespace == "" {
		cfg.Namespace = "openshift-storage"
	}
	if cfg.MemoryLeakMinSamples <= 0 {
		cfg.MemoryLeakMinSamples = 3
	}
	if cfg.MemoryLeakMinGrowthBytes <= 0 {
		cfg.MemoryLeakMinGrowthBytes = 40 * 1024 * 1024
	}
	if cfg.MemoryLeakMinGrowthPercent <= 0 {
		cfg.MemoryLeakMinGrowthPercent = 25.0
	}
	if cfg.MemoryLeakMonotonicRatio <= 0 {
		cfg.MemoryLeakMonotonicRatio = 0.75
	}
	if cfg.AbnormalCPUMillicores <= 0 {
		cfg.AbnormalCPUMillicores = 2000
	}

	result := &NamespaceAnalysisResult{
		Namespace: cfg.Namespace,
	}

	for podKey, samples := range podSeries {
		if len(samples) == 0 {
			continue
		}
		if len(samples) > result.SampleCount {
			result.SampleCount = len(samples)
		}

		// Sort samples chronologically
		sort.Slice(samples, func(i, j int) bool {
			return samples[i].Timestamp.Before(samples[j].Timestamp)
		})

		first := samples[0]
		last := samples[len(samples)-1]
		component := first.Component
		if component == "" || component == "non-odf" {
			component, _ = ClassifyODFPod(first.PodName)
		}

		var peakMem, peakCPU, totalCPU int64
		for _, s := range samples {
			if s.MemoryBytes > peakMem {
				peakMem = s.MemoryBytes
			}
			if s.CPUCores > peakCPU {
				peakCPU = s.CPUCores
			}
			totalCPU += s.CPUCores
		}
		avgCPU := totalCPU / int64(len(samples))

		memGrowthBytes := last.MemoryBytes - first.MemoryBytes
		var memGrowthPct float64
		if first.MemoryBytes > 0 {
			memGrowthPct = (float64(memGrowthBytes) / float64(first.MemoryBytes)) * 100.0
		}

		summary := PodSummary{
			PodName:          first.PodName,
			Component:        component,
			IsODF:            first.IsODF,
			InitialMemory:    first.MemoryBytes,
			FinalMemory:      last.MemoryBytes,
			PeakMemory:       peakMem,
			MemoryGrowthByte: memGrowthBytes,
			MemoryGrowthPct:  memGrowthPct,
			PeakCPUMillicores: peakCPU,
			AvgCPUMillicores:  avgCPU,
		}

		// 1. Detect Potential Memory Leak
		if len(samples) >= cfg.MemoryLeakMinSamples && first.IsODF {
			isLeak, monotonicRatio := evaluateMemoryLeak(samples, cfg)
			if isLeak {
				summary.LeakSuspected = true
				bug := createMemoryLeakBug(cfg.Namespace, podKey, component, samples, memGrowthBytes, memGrowthPct, monotonicRatio)
				result.Bugs = append(result.Bugs, bug)
				result.Findings = append(result.Findings, bug.ToFinding())
			}
		}

		// 2. Detect Abnormal CPU Utilization / Runaway Spin on ODF Controllers/Pods
		if first.IsODF && peakCPU >= cfg.AbnormalCPUMillicores {
			// Operators and CSI controllers should not consume massive continuous CPU
			if strings.Contains(component, "operator") || strings.Contains(component, "provisioner") || avgCPU >= cfg.AbnormalCPUMillicores {
				bug := createNamespaceAbnormalCPUBug(cfg.Namespace, podKey, component, samples, peakCPU, avgCPU)
				result.Bugs = append(result.Bugs, bug)
				result.Findings = append(result.Findings, bug.ToFinding())
			}
		}

		// 3. Detect Component Exceeding Safe Resource Bounds (Abnormal Resource Hog)
		if first.IsODF {
			if limit, exists := cfg.ComponentMemoryLimits[component]; exists && limit > 0 {
				if peakMem > limit {
					bug := createComponentMemoryLimitBug(cfg.Namespace, podKey, component, peakMem, limit)
					result.Bugs = append(result.Bugs, bug)
					result.Findings = append(result.Findings, bug.ToFinding())
				}
			}
		}

		result.PodSummaries = append(result.PodSummaries, summary)
	}

	return result
}

// evaluateMemoryLeak checks whether a series of pod metrics displays continuous monotonic memory growth.
func evaluateMemoryLeak(samples []PodMetrics, cfg NamespaceAnalysisConfig) (bool, float64) {
	if len(samples) < cfg.MemoryLeakMinSamples {
		return false, 0
	}

	first := samples[0]
	last := samples[len(samples)-1]
	growthBytes := last.MemoryBytes - first.MemoryBytes
	if growthBytes < cfg.MemoryLeakMinGrowthBytes {
		return false, 0
	}

	var growthPct float64
	if first.MemoryBytes > 0 {
		growthPct = (float64(growthBytes) / float64(first.MemoryBytes)) * 100.0
	}
	if growthPct < cfg.MemoryLeakMinGrowthPercent {
		return false, 0
	}

	// Check monotonic progression: count steps where memory strictly increased or stayed flat
	increasingSteps := 0
	totalSteps := len(samples) - 1

	for i := 1; i < len(samples); i++ {
		// Memory stayed steady or grew
		if samples[i].MemoryBytes >= samples[i-1].MemoryBytes {
			increasingSteps++
		}
	}

	monotonicRatio := float64(increasingSteps) / float64(totalSteps)
	if monotonicRatio < cfg.MemoryLeakMonotonicRatio {
		return false, monotonicRatio
	}

	return true, monotonicRatio
}

func createMemoryLeakBug(ns, podName, comp string, samples []PodMetrics, growthBytes int64, growthPct float64, monotonicRatio float64) BugEvidence {
	var progression []string
	for _, s := range samples {
		progression = append(progression, formatBytes(s.MemoryBytes))
	}
	progressionStr := strings.Join(progression, " -> ")

	summary := fmt.Sprintf("Potential memory leak detected in ODF component %s (%s): memory grew by %s (+%.1f%%) across %d samples",
		comp, podName, formatBytes(growthBytes), growthPct, len(samples))
	detail := fmt.Sprintf("Namespace: %s | Pod: %s | Component: %s | Memory timeline: [%s] | Monotonic growth ratio: %.0f%%",
		ns, podName, comp, progressionStr, monotonicRatio*100)

	return BugEvidence{
		Kind:           "resource-memory-leak",
		Severity:       report.SeverityError,
		Classification: BugMemoryLeak,
		Component:      comp,
		Pod:            podName,
		Summary:        summary,
		Detail:         detail,
		Diagnostics: QEDiagnostics{
			SuspectedRootCause: fmt.Sprintf("Continuous uncollected memory allocations or goroutine leak in %s under stress", comp),
			AffectedComponent:  comp,
			AffectedPod:        podName,
			MetricProgression:  progression,
			InspectCommands: []string{
				fmt.Sprintf("oc adm top pod %s -n %s --containers", podName, ns),
				fmt.Sprintf("oc logs -n %s %s --tail=200", ns, podName),
				fmt.Sprintf("oc describe pod %s -n %s | grep -A 5 -E 'Limits|Requests'", podName, ns),
			},
			ReproductionSteps: []string{
				"Run continuous sustained I/O workload",
				fmt.Sprintf("Sample pod memory periodically: `oc adm top pod %s -n %s`", podName, ns),
				"Verify if memory ever garbage collects / stabilizes or climbs until OOMKilled",
			},
			EvidenceSummary: detail,
		},
	}
}

func createNamespaceAbnormalCPUBug(ns, podName, comp string, samples []PodMetrics, peakCPU, avgCPU int64) BugEvidence {
	summary := fmt.Sprintf("Abnormal CPU consumption detected in ODF controller/pod %s (%s): peak %dm, avg %dm",
		comp, podName, peakCPU, avgCPU)
	detail := fmt.Sprintf("Namespace: %s | Pod: %s | Component: %s | Peak CPU: %dm | Avg CPU: %dm across %d samples",
		ns, podName, comp, peakCPU, avgCPU, len(samples))

	return BugEvidence{
		Kind:           "resource-cpu-hog",
		Severity:       report.SeverityError,
		Classification: BugExcessiveCPU,
		Component:      comp,
		Pod:            podName,
		Summary:        summary,
		Detail:         detail,
		Diagnostics: QEDiagnostics{
			SuspectedRootCause: fmt.Sprintf("Infinite reconcile loop, aggressive polling, or CPU starvation in %s", comp),
			AffectedComponent:  comp,
			AffectedPod:        podName,
			MetricProgression:  []string{fmt.Sprintf("Peak: %dm, Avg: %dm", peakCPU, avgCPU)},
			InspectCommands: []string{
				fmt.Sprintf("oc adm top pod %s -n %s", podName, ns),
				fmt.Sprintf("oc logs -n %s %s --tail=100", ns, podName),
			},
			ReproductionSteps: []string{
				fmt.Sprintf("Observe reconcile rate of %s during high volume churn", comp),
				"Check for CPU throttling via container metrics",
			},
			EvidenceSummary: detail,
		},
	}
}

func createComponentMemoryLimitBug(ns, podName, comp string, peakMem, limit int64) BugEvidence {
	summary := fmt.Sprintf("ODF component %s (%s) exceeded expected safe memory boundary: %s (limit threshold: %s)",
		comp, podName, formatBytes(peakMem), formatBytes(limit))
	detail := fmt.Sprintf("Namespace: %s | Pod: %s | Component: %s | Peak Memory: %s | Max Allowed: %s",
		ns, podName, comp, formatBytes(peakMem), formatBytes(limit))

	return BugEvidence{
		Kind:           "resource-abnormal-usage",
		Severity:       report.SeverityError,
		Classification: BugAbnormalComponentUsage,
		Component:      comp,
		Pod:            podName,
		Summary:        summary,
		Detail:         detail,
		Diagnostics: QEDiagnostics{
			SuspectedRootCause: fmt.Sprintf("Memory consumption of %s exceeds expected resource profile for healthy operations", comp),
			AffectedComponent:  comp,
			AffectedPod:        podName,
			MetricProgression:  []string{fmt.Sprintf("Observed: %s, Threshold: %s", formatBytes(peakMem), formatBytes(limit))},
			InspectCommands: []string{
				fmt.Sprintf("oc adm top pod %s -n %s --containers", podName, ns),
				fmt.Sprintf("oc describe pod %s -n %s", podName, ns),
			},
			ReproductionSteps: []string{
				"Monitor memory usage of " + comp + " while scaling I/O threads",
			},
			EvidenceSummary: detail,
		},
	}
}
