package report

import (
	"fmt"
	"io"
	"sort"
)

// Severity levels for a Finding. Only SeverityError can change a run's exit
// code, and only when the workload itself passed.
const (
	SeverityWarn  = "warn"
	SeverityError = "error"
)

// Finding is something the run observed about the cluster rather than about a
// job: the Ceph cluster degraded while the workload ran, an ODF pod restarted,
// or a backend resource was left behind with no Kubernetes object owning it.
//
// Findings are reported alongside job results, never instead of them. A
// failing job is still the headline; a finding is the second question —
// "and what did this do to the cluster?" — that the suites could not answer
// before.
type Finding struct {
	// Kind is a stable slug such as "ceph-health" or "leak-rbd-image", so a
	// caller can branch on the class of problem without parsing Summary.
	Kind string `json:"kind"`
	// Severity is SeverityWarn or SeverityError.
	Severity string `json:"severity"`
	// Summary is one line naming the problem.
	Summary string `json:"summary"`
	// Detail carries the concrete values behind Summary: before/after numbers,
	// or the names of the resources involved.
	Detail string `json:"detail,omitempty"`
	// Count is how many items Summary covers, when it covers a set.
	Count int `json:"count,omitempty"`
}

// HasError reports whether any finding is severity error.
func HasError(findings []Finding) bool {
	for _, f := range findings {
		if f.Severity == SeverityError {
			return true
		}
	}
	return false
}

// SortFindings orders findings errors-first, then by Kind, then by Summary, so
// the most important line is the one a reader sees first.
func SortFindings(findings []Finding) {
	sort.SliceStable(findings, func(i, j int) bool {
		a, b := findings[i], findings[j]
		if rank(a.Severity) != rank(b.Severity) {
			return rank(a.Severity) < rank(b.Severity)
		}
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		return a.Summary < b.Summary
	})
}

func rank(severity string) int {
	if severity == SeverityError {
		return 0
	}
	return 1
}

// WriteFindings prints the human-readable findings block. An empty set writes
// nothing at all, so a clean run's output is unchanged.
func WriteFindings(w io.Writer, findings []Finding) {
	if len(findings) == 0 {
		return
	}
	sorted := make([]Finding, len(findings))
	copy(sorted, findings)
	SortFindings(sorted)

	fmt.Fprintln(w, "=== FINDINGS ===")
	for _, f := range sorted {
		label := "WARN "
		if f.Severity == SeverityError {
			label = "ERROR"
		}
		fmt.Fprintf(w, "  %s  %s  %s\n", label, f.Kind, f.Summary)
		if f.Detail != "" {
			fmt.Fprintf(w, "           %s\n", f.Detail)
		}
	}
}
