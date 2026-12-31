package resource

import (
	"fmt"
	"sort"
	"strings"

	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

// NodeAnalysisConfig configures thresholds for detecting node-level resource bugs.
type NodeAnalysisConfig struct {
	// CPUThresholdPercent flags a node as having excessive CPU if utilization exceeds this.
	CPUThresholdPercent float64 // Default: 85.0%
	// MemoryThresholdPercent flags a node as having unusual memory pressure if utilization exceeds this.
	MemoryThresholdPercent float64 // Default: 85.0%
	// ProcessCPUThresholdPercent flags an individual ODF process as a runaway CPU hog.
	ProcessCPUThresholdPercent float64 // Default: 50.0%
	// ProcessMemoryThresholdPercent flags an individual ODF process as a memory hog.
	ProcessMemoryThresholdPercent float64 // Default: 35.0%
	// SkewThresholdRatio flags asymmetric resource drain across similar ODF daemons (e.g. OSD on node A using 4x OSD on node B).
	SkewThresholdRatio float64 // Default: 3.0
	// MinProcessMemoryBytes sets the minimum memory bytes to consider for process-level memory hogs (e.g. 1 GiB).
	MinProcessMemoryBytes int64 // Default: 1 GiB
}

// DefaultNodeAnalysisConfig provides sensible production defaults for ODF clusters.
func DefaultNodeAnalysisConfig() NodeAnalysisConfig {
	return NodeAnalysisConfig{
		CPUThresholdPercent:           85.0,
		MemoryThresholdPercent:        85.0,
		ProcessCPUThresholdPercent:    50.0,
		ProcessMemoryThresholdPercent: 35.0,
		SkewThresholdRatio:            3.0,
		MinProcessMemoryBytes:         1024 * 1024 * 1024, // 1 GiB
	}
}

// NodeResourceReport summarizes the resource analysis for one node.
type NodeResourceReport struct {
	Node                   NodeMetrics   `json:"node"`
	MemoryPressureDetected bool          `json:"memoryPressureDetected"`
	ExcessiveCPUDetected   bool          `json:"excessiveCpuDetected"`
	TotalODFCPUPercent     float64       `json:"totalOdfCpuPercent"`
	TotalODFMemPercent     float64       `json:"totalOdfMemPercent"`
	TotalNonODFCPUPercent  float64       `json:"totalNonOdfCpuPercent"`
	TotalNonODFMemPercent  float64       `json:"totalNonOdfMemPercent"`
	ODFProcesses           []ProcessInfo `json:"odfProcesses,omitempty"`
	NonODFProcesses        []ProcessInfo `json:"nonOdfProcesses,omitempty"`
}

// NodeAnalysisResult contains the overall findings from analyzing all nodes.
type NodeAnalysisResult struct {
	NodeReports []NodeResourceReport `json:"nodeReports"`
	Bugs        []BugEvidence        `json:"bugs,omitempty"`
	Findings    []report.Finding     `json:"findings,omitempty"`
}

// AnalyzeNodes evaluates node metrics and process lists across nodes to identify
// potential ODF product bugs related to CPU and memory consumption.
func AnalyzeNodes(nodes []NodeMetrics, processesPerNode map[string][]ProcessInfo, cfg NodeAnalysisConfig) *NodeAnalysisResult {
	if cfg.CPUThresholdPercent == 0 {
		cfg.CPUThresholdPercent = 85.0
	}
	if cfg.MemoryThresholdPercent == 0 {
		cfg.MemoryThresholdPercent = 85.0
	}
	if cfg.ProcessCPUThresholdPercent == 0 {
		cfg.ProcessCPUThresholdPercent = 50.0
	}
	if cfg.ProcessMemoryThresholdPercent == 0 {
		cfg.ProcessMemoryThresholdPercent = 35.0
	}
	if cfg.SkewThresholdRatio == 0 {
		cfg.SkewThresholdRatio = 3.0
	}

	result := &NodeAnalysisResult{}
	var odfProcsByComp = make(map[string][]ProcessInfo) // component -> list of processes across nodes

	for _, node := range nodes {
		reportItem := NodeResourceReport{
			Node:                   node,
			MemoryPressureDetected: node.MemoryPercent >= cfg.MemoryThresholdPercent,
			ExcessiveCPUDetected:   node.CPUPercent >= cfg.CPUThresholdPercent,
		}

		procs := processesPerNode[node.Name]
		for _, p := range procs {
			if p.IsODF {
				reportItem.TotalODFCPUPercent += p.CPUPercent
				reportItem.TotalODFMemPercent += p.MemoryPercent
				reportItem.ODFProcesses = append(reportItem.ODFProcesses, p)
				odfProcsByComp[p.Component] = append(odfProcsByComp[p.Component], p)
			} else {
				reportItem.TotalNonODFCPUPercent += p.CPUPercent
				reportItem.TotalNonODFMemPercent += p.MemoryPercent
				reportItem.NonODFProcesses = append(reportItem.NonODFProcesses, p)
			}
		}

		// Sort processes descending by CPU and Memory
		sort.Slice(reportItem.ODFProcesses, func(i, j int) bool {
			return reportItem.ODFProcesses[i].CPUPercent > reportItem.ODFProcesses[j].CPUPercent
		})

		// 1. Check for Node-level Memory Pressure driven by ODF components
		if reportItem.MemoryPressureDetected {
			if reportItem.TotalODFMemPercent >= (reportItem.Node.MemoryPercent * 0.5) || reportItem.TotalODFMemPercent >= 40.0 {
				bug := createNodeMemoryPressureBug(node, reportItem)
				result.Bugs = append(result.Bugs, bug)
				result.Findings = append(result.Findings, bug.ToFinding())
			}
		}

		// 2. Check for Excessive Node CPU driven by ODF components
		if reportItem.ExcessiveCPUDetected {
			if reportItem.TotalODFCPUPercent >= (reportItem.Node.CPUPercent * 0.5) || reportItem.TotalODFCPUPercent >= 50.0 {
				bug := createNodeExcessiveCPUBug(node, reportItem)
				result.Bugs = append(result.Bugs, bug)
				result.Findings = append(result.Findings, bug.ToFinding())
			}
		}

		// 3. Check for Individual ODF Process Runaway / Resource Hog
		for _, p := range reportItem.ODFProcesses {
			if p.CPUPercent >= cfg.ProcessCPUThresholdPercent {
				bug := createProcessCPUHogBug(node, p, cfg.ProcessCPUThresholdPercent)
				result.Bugs = append(result.Bugs, bug)
				result.Findings = append(result.Findings, bug.ToFinding())
			}
			if p.MemoryPercent >= cfg.ProcessMemoryThresholdPercent && (cfg.MinProcessMemoryBytes == 0 || p.MemoryBytes >= cfg.MinProcessMemoryBytes) {
				bug := createProcessMemoryHogBug(node, p, cfg.ProcessMemoryThresholdPercent)
				result.Bugs = append(result.Bugs, bug)
				result.Findings = append(result.Findings, bug.ToFinding())
			}
		}

		result.NodeReports = append(result.NodeReports, reportItem)
	}

	// 4. Check for Cross-Node Daemon Resource Skew (e.g. 1 OSD consuming 90% CPU while other OSDs use 5%)
	skewBugs := detectDaemonSkew(odfProcsByComp, cfg.SkewThresholdRatio)
	for _, bug := range skewBugs {
		result.Bugs = append(result.Bugs, bug)
		result.Findings = append(result.Findings, bug.ToFinding())
	}

	return result
}

func createNodeMemoryPressureBug(node NodeMetrics, rep NodeResourceReport) BugEvidence {
	var odfNames []string
	for _, p := range rep.ODFProcesses {
		if p.MemoryPercent >= 5.0 {
			odfNames = append(odfNames, fmt.Sprintf("%s(PID:%d, %.1f%% mem, %s)", p.Component, p.PID, p.MemoryPercent, formatBytes(p.MemoryBytes)))
		}
	}
	summary := fmt.Sprintf("Node %s is under severe memory pressure (%.1f%%) primarily driven by ODF daemons (%.1f%%)",
		node.Name, node.MemoryPercent, rep.TotalODFMemPercent)
	detail := fmt.Sprintf("Node memory: %s / %.1f%%. ODF consumption: %.1f%%. Non-ODF: %.1f%%. Dominant ODF daemons: %s",
		node.RawMemory, node.MemoryPercent, rep.TotalODFMemPercent, rep.TotalNonODFMemPercent, strings.Join(odfNames, ", "))

	return BugEvidence{
		Kind:           "node-memory-pressure",
		Severity:       report.SeverityError,
		Classification: BugMemoryPressure,
		Component:      "odf-node-daemons",
		Node:           node.Name,
		Summary:        summary,
		Detail:         detail,
		Diagnostics: QEDiagnostics{
			SuspectedRootCause: "ODF daemons (e.g. Ceph OSD/MDS/MGR) cache or buffer runaway exhausting node memory and risking Kubelet evictions",
			AffectedComponent:  "odf-node-daemons",
			AffectedNode:       node.Name,
			MetricProgression:  []string{fmt.Sprintf("Node Memory: %.1f%%, ODF Mem: %.1f%%", node.MemoryPercent, rep.TotalODFMemPercent)},
			InspectCommands: []string{
				fmt.Sprintf("oc adm top node %s", node.Name),
				fmt.Sprintf("oc describe node %s | grep -A 10 'Allocated resources'", node.Name),
				fmt.Sprintf("oc debug node/%s -- chroot /host ps aux --sort=-%%mem | head -n 15", node.Name),
			},
			ReproductionSteps: []string{
				"Run sustained IO load across multiple RBD and CephFS volumes",
				fmt.Sprintf("Observe node memory exhaustion on %s", node.Name),
				"Check if osd_memory_target or mds_cache_memory_limit were exceeded",
			},
			EvidenceSummary: detail,
		},
	}
}

func createNodeExcessiveCPUBug(node NodeMetrics, rep NodeResourceReport) BugEvidence {
	var odfNames []string
	for _, p := range rep.ODFProcesses {
		if p.CPUPercent >= 10.0 {
			odfNames = append(odfNames, fmt.Sprintf("%s(PID:%d, %.1f%% cpu)", p.Component, p.PID, p.CPUPercent))
		}
	}
	summary := fmt.Sprintf("Node %s has excessive CPU consumption (%.1f%%) primarily driven by ODF daemons (%.1f%%)",
		node.Name, node.CPUPercent, rep.TotalODFCPUPercent)
	detail := fmt.Sprintf("Node CPU: %s / %.1f%%. ODF consumption: %.1f%%. Non-ODF: %.1f%%. Active ODF daemons: %s",
		node.RawCPU, node.CPUPercent, rep.TotalODFCPUPercent, rep.TotalNonODFCPUPercent, strings.Join(odfNames, ", "))

	return BugEvidence{
		Kind:           "node-cpu-hog",
		Severity:       report.SeverityError,
		Classification: BugExcessiveCPU,
		Component:      "odf-node-daemons",
		Node:           node.Name,
		Summary:        summary,
		Detail:         detail,
		Diagnostics: QEDiagnostics{
			SuspectedRootCause: "ODF daemons or CSI plugins engaging in high-frequency polling, spin locks, or unbounded CPU worker loops",
			AffectedComponent:  "odf-node-daemons",
			AffectedNode:       node.Name,
			MetricProgression:  []string{fmt.Sprintf("Node CPU: %.1f%%, ODF CPU: %.1f%%", node.CPUPercent, rep.TotalODFCPUPercent)},
			InspectCommands: []string{
				fmt.Sprintf("oc adm top node %s", node.Name),
				fmt.Sprintf("oc debug node/%s -- chroot /host ps aux --sort=-%%cpu | head -n 15", node.Name),
				fmt.Sprintf("oc logs -n openshift-storage -l app=rook-ceph-osd --tail=100", ),
			},
			ReproductionSteps: []string{
				"Execute sustained parallel FIO write jobs with mixed block sizes",
				fmt.Sprintf("Monitor node %s CPU saturation", node.Name),
			},
			EvidenceSummary: detail,
		},
	}
}

func createProcessCPUHogBug(node NodeMetrics, p ProcessInfo, thresh float64) BugEvidence {
	summary := fmt.Sprintf("ODF process %s (PID %d) on node %s consumed excessive CPU (%.1f%% >= %.1f%% threshold)",
		p.Component, p.PID, node.Name, p.CPUPercent, thresh)
	detail := fmt.Sprintf("Command: %s | CPU: %.1f%%, Mem: %.1f%% (%s)",
		truncateStr(p.Command, 120), p.CPUPercent, p.MemoryPercent, formatBytes(p.MemoryBytes))

	return BugEvidence{
		Kind:           "odf-process-cpu-spin",
		Severity:       report.SeverityError,
		Classification: BugRunawaySpin,
		Component:      p.Component,
		Node:           node.Name,
		Summary:        summary,
		Detail:         detail,
		Diagnostics: QEDiagnostics{
			SuspectedRootCause: fmt.Sprintf("Runaway thread, infinite reconcile loop, or deadlock spin in %s", p.Component),
			AffectedComponent:  p.Component,
			AffectedNode:       node.Name,
			InspectCommands: []string{
				fmt.Sprintf("oc debug node/%s -- chroot /host top -b -n 1 -p %d", node.Name, p.PID),
				fmt.Sprintf("oc debug node/%s -- chroot /host strace -p %d -c -f -t -T 2>&1 | head -n 30", node.Name, p.PID),
			},
			ReproductionSteps: []string{
				fmt.Sprintf("Inspect process %s execution state on node %s", p.Component, node.Name),
				"Collect thread stack dump / goroutine dump",
			},
			EvidenceSummary: detail,
		},
	}
}

func createProcessMemoryHogBug(node NodeMetrics, p ProcessInfo, thresh float64) BugEvidence {
	summary := fmt.Sprintf("ODF process %s (PID %d) on node %s consumed excessive memory (%.1f%% / %s >= %.1f%% threshold)",
		p.Component, p.PID, node.Name, p.MemoryPercent, formatBytes(p.MemoryBytes), thresh)
	detail := fmt.Sprintf("Command: %s | Memory: %.1f%% (%s), CPU: %.1f%%",
		truncateStr(p.Command, 120), p.MemoryPercent, formatBytes(p.MemoryBytes), p.CPUPercent)

	return BugEvidence{
		Kind:           "odf-process-memory-hog",
		Severity:       report.SeverityError,
		Classification: BugAbnormalComponentUsage,
		Component:      p.Component,
		Node:           node.Name,
		Summary:        summary,
		Detail:         detail,
		Diagnostics: QEDiagnostics{
			SuspectedRootCause: fmt.Sprintf("Unbounded memory allocation, buffer leak, or missing cache reclamation in %s", p.Component),
			AffectedComponent:  p.Component,
			AffectedNode:       node.Name,
			InspectCommands: []string{
				fmt.Sprintf("oc debug node/%s -- chroot /host pmap -x %d | tail -n 20", node.Name, p.PID),
				fmt.Sprintf("oc logs -n openshift-storage -l app=%s --tail=200", p.Component),
			},
			ReproductionSteps: []string{
				"Monitor RSS growth of " + p.Component,
				"Verify if memory targets / limits are respected",
			},
			EvidenceSummary: detail,
		},
	}
}

func detectDaemonSkew(odfProcs map[string][]ProcessInfo, skewRatio float64) []BugEvidence {
	var bugs []BugEvidence
	for comp, procs := range odfProcs {
		// Only check daemons with multiple instances across nodes (e.g. ceph-osd, csi plugins, mon, mds)
		if len(procs) < 2 {
			continue
		}
		var maxCPU, minCPU float64 = 0, 999999
		var maxProc ProcessInfo
		for _, p := range procs {
			if p.CPUPercent > maxCPU {
				maxCPU = p.CPUPercent
				maxProc = p
			}
			if p.CPUPercent < minCPU {
				minCPU = p.CPUPercent
			}
		}

		// If highest instance uses significant CPU (>30%) and exceeds min instance by ratio
		if maxCPU >= 30.0 && (minCPU < 5.0 || (maxCPU/minCPU) >= skewRatio) {
			summary := fmt.Sprintf("Severe CPU skew detected in ODF %s daemons: PID %d on %s consumed %.1f%% CPU (min daemon was %.1f%% CPU, %.1fx ratio)",
				comp, maxProc.PID, maxProc.Node, maxCPU, minCPU, maxCPU/max(minCPU, 1.0))
			detail := fmt.Sprintf("Daemon %s on node %s is consuming %.1f%% CPU while peers consume ~%.1f%%. Indicates stuck thread, lock contention, or unbalanced workload routing bug.",
				comp, maxProc.Node, maxCPU, minCPU)

			bugs = append(bugs, BugEvidence{
				Kind:           "odf-daemon-skew",
				Severity:       report.SeverityError,
				Classification: BugResourceSkew,
				Component:      comp,
				Node:           maxProc.Node,
				Summary:        summary,
				Detail:         detail,
				Diagnostics: QEDiagnostics{
					SuspectedRootCause: fmt.Sprintf("Lock contention, thread spin, or unbalanced client requests targeted at %s on node %s", comp, maxProc.Node),
					AffectedComponent:  comp,
					AffectedNode:       maxProc.Node,
					InspectCommands: []string{
						fmt.Sprintf("oc debug node/%s -- chroot /host top -b -n 1 -p %d", maxProc.Node, maxProc.PID),
						"oc get pods -n openshift-storage -o wide",
					},
					ReproductionSteps: []string{
						"Run concurrent I/O stress on replicated volumes",
						fmt.Sprintf("Compare CPU across all %s instances", comp),
					},
					EvidenceSummary: detail,
				},
			})
		}
	}
	return bugs
}

func formatBytes(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(b)/float64(div), "KMGTPE"[exp])
}

func truncateStr(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}

func max(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}
