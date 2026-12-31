package resource

import (
	"time"

	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

// NodeMetrics represents the CPU and memory consumption of a Kubernetes/OpenShift node.
type NodeMetrics struct {
	Name           string  `json:"name"`
	CPUCores       int64   `json:"cpuCores"`       // Millicores (e.g. 1500m = 1500)
	CPUPercent     float64 `json:"cpuPercent"`     // Node CPU utilization percentage (0-100)
	MemoryBytes    int64   `json:"memoryBytes"`    // Memory used in bytes
	MemoryPercent  float64 `json:"memoryPercent"`  // Node Memory utilization percentage (0-100)
	RawCPU         string  `json:"rawCpu,omitempty"`
	RawMemory      string  `json:"rawMemory,omitempty"`
	Timestamp      time.Time `json:"timestamp,omitempty"`
}

// ProcessInfo represents a running process on a node with resource stats.
type ProcessInfo struct {
	Node          string  `json:"node"`
	PID           int     `json:"pid"`
	User          string  `json:"user"`
	CPUPercent    float64 `json:"cpuPercent"`
	MemoryPercent float64 `json:"memoryPercent"`
	MemoryBytes   int64   `json:"memoryBytes"`
	Command       string  `json:"command"`
	Component     string  `json:"component"` // Identified ODF component name or "non-odf"
	IsODF         bool    `json:"isOdf"`     // True if process belongs to ODF / Ceph / Rook / CSI
}

// PodMetrics represents the resource usage of a pod or container in a namespace.
type PodMetrics struct {
	Namespace     string    `json:"namespace"`
	PodName       string    `json:"podName"`
	ContainerName string    `json:"containerName,omitempty"`
	CPUCores      int64     `json:"cpuCores"`    // Millicores (e.g. 250m = 250)
	MemoryBytes   int64     `json:"memoryBytes"` // Memory used in bytes
	RawCPU        string    `json:"rawCpu,omitempty"`
	RawMemory     string    `json:"rawMemory,omitempty"`
	Component     string    `json:"component,omitempty"`
	IsODF         bool      `json:"isOdf"`
	Timestamp     time.Time `json:"timestamp"`
}

// BugClassification categorizes the nature of the detected ODF product bug.
type BugClassification string

const (
	BugMemoryLeak             BugClassification = "odf-memory-leak"
	BugMemoryPressure         BugClassification = "odf-node-memory-pressure"
	BugExcessiveCPU           BugClassification = "odf-excessive-cpu"
	BugRunawaySpin            BugClassification = "odf-runaway-cpu-spin"
	BugResourceSkew           BugClassification = "odf-daemon-resource-skew"
	BugOOMRisk                BugClassification = "odf-oom-risk"
	BugAbnormalComponentUsage BugClassification = "odf-abnormal-resource-hog"
)

// QEDiagnostics provides actionable diagnostic information for QE and developers
// to reproduce, investigate, and triage the issue.
type QEDiagnostics struct {
	SuspectedRootCause string   `json:"suspectedRootCause"`
	AffectedComponent  string   `json:"affectedComponent"`
	AffectedNode       string   `json:"affectedNode,omitempty"`
	AffectedPod        string   `json:"affectedPod,omitempty"`
	MetricProgression  []string `json:"metricProgression,omitempty"`
	InspectCommands    []string `json:"inspectCommands"`
	ReproductionSteps  []string `json:"reproductionSteps"`
	EvidenceSummary    string   `json:"evidenceSummary"`
}

// BugEvidence contains verified diagnostic evidence proving a potential ODF product bug.
type BugEvidence struct {
	Kind              string            `json:"kind"`     // Finding Kind slug e.g. "resource-memory-leak"
	Severity          string            `json:"severity"` // report.SeverityError or report.SeverityWarn
	Classification    BugClassification `json:"classification"`
	Component         string            `json:"component"`
	Node              string            `json:"node,omitempty"`
	Pod               string            `json:"pod,omitempty"`
	Container         string            `json:"container,omitempty"`
	Summary           string            `json:"summary"`
	Detail            string            `json:"detail"`
	CorrelatedEvents  []string          `json:"correlatedEvents,omitempty"`
	CorrelatedLogs    []string          `json:"correlatedLogs,omitempty"`
	Diagnostics       QEDiagnostics     `json:"diagnostics"`
}

// ToFinding converts a BugEvidence into a standard report.Finding.
func (b *BugEvidence) ToFinding() report.Finding {
	detail := b.Detail
	if len(b.CorrelatedEvents) > 0 {
		detail += " | Events: " + joinLimited(b.CorrelatedEvents, 3)
	}
	if len(b.CorrelatedLogs) > 0 {
		detail += " | Logs: " + joinLimited(b.CorrelatedLogs, 2)
	}
	return report.Finding{
		Kind:     b.Kind,
		Severity: b.Severity,
		Summary:  b.Summary,
		Detail:   detail,
		Count:    1,
	}
}

func joinLimited(items []string, max int) string {
	if len(items) == 0 {
		return ""
	}
	if len(items) > max {
		return items[0] + " (+more)"
	}
	res := items[0]
	for i := 1; i < len(items); i++ {
		res += "; " + items[i]
	}
	return res
}
