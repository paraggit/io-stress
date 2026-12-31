package report

import (
	"fmt"
	"io"
)

// Overall verdicts of a sensitive-information scan.
const (
	SensitiveScanPass = "PASS"
	SensitiveScanFail = "FAIL"
)

// maxSkippedShown bounds the human-readable list of unreadable containers.
// The full list is always in the JSON.
const maxSkippedShown = 20

// SensitiveLeak is one distinct potential leak: the same value matched by the
// same pattern in the same container is one leak however often it was logged.
//
// It never carries the matched value. Masked only says how long it was.
type SensitiveLeak struct {
	Pod       string `json:"pod"`
	Container string `json:"container"`
	// Pattern is the name of the detection pattern that matched.
	Pattern string `json:"pattern"`
	// LogFile is the saved log file where the leak was found.
	LogFile string `json:"logFile,omitempty"`
	// Source is "current" or "previous" (the log of the container's last
	// terminated instance) for the first occurrence.
	Source string `json:"source"`
	// Line is the 1-based line of the first occurrence in LogFile.
	Line        int    `json:"line"`
	Masked      string `json:"masked"`
	Occurrences int    `json:"occurrences"`
}

// SensitiveSkip is a container whose log could not be fully read, and why.
type SensitiveSkip struct {
	Pod       string `json:"pod"`
	Container string `json:"container"`
	Reason    string `json:"reason"`
}

// SensitiveScan is the result of scanning a namespace's pod logs.
type SensitiveScan struct {
	Namespace string `json:"namespace"`
	// Status is SensitiveScanPass or SensitiveScanFail.
	Status string `json:"status"`
	// Patterns is how many detection patterns were active.
	Patterns int `json:"patterns"`

	PodsTotal         int `json:"podsTotal"`
	PodsScanned       int `json:"podsScanned"`
	ContainersTotal   int `json:"containersTotal"`
	ContainersScanned int `json:"containersScanned"`
	// LogsScanned counts log streams read. A restarted container has two:
	// the current log and the previous instance's.
	LogsScanned int `json:"logsScanned"`
	// LogLines is the number of log entries (lines) scanned.
	LogLines int   `json:"logLines"`
	LogBytes int64 `json:"logBytes"`
	// TruncatedLogs counts logs that hit the per-log byte limit, so only
	// their first bytes were scanned.
	TruncatedLogs int `json:"truncatedLogs,omitempty"`

	LogFile        string          `json:"logFile,omitempty"`
	PotentialLeaks int             `json:"potentialLeaks"`
	Leaks          []SensitiveLeak `json:"leaks"`
	Skipped        []SensitiveSkip `json:"skipped,omitempty"`
}

// WriteSensitiveScan prints the human-readable scan block. A nil scan writes
// nothing, so every other run's output is unchanged.
func WriteSensitiveScan(w io.Writer, s *SensitiveScan) {
	if s == nil {
		return
	}
	fmt.Fprintln(w, "=== SENSITIVE INFO LEAK SCAN ===")
	fmt.Fprintf(w, "  Namespace            : %s\n", s.Namespace)
	if s.LogFile != "" {
		fmt.Fprintf(w, "  Log file             : %s\n", s.LogFile)
	}
	fmt.Fprintf(w, "  Pods scanned         : %d of %d\n", s.PodsScanned, s.PodsTotal)
	fmt.Fprintf(w, "  Containers scanned   : %d of %d\n", s.ContainersScanned, s.ContainersTotal)
	fmt.Fprintf(w, "  Log streams scanned  : %d\n", s.LogsScanned)
	fmt.Fprintf(w, "  Log entries scanned  : %d\n", s.LogLines)
	if s.TruncatedLogs > 0 {
		fmt.Fprintf(w, "  Truncated logs       : %d (per-log byte limit reached)\n", s.TruncatedLogs)
	}
	fmt.Fprintf(w, "  Potential leaks      : %d\n", s.PotentialLeaks)
	for _, l := range s.Leaks {
		if l.LogFile != "" {
			fmt.Fprintf(w, "    LEAK  file=%s line=%d pod=%s container=%s pattern=%s %s value=%s occurrences=%d\n",
				l.LogFile, l.Line, l.Pod, l.Container, l.Pattern, l.Source, l.Masked, l.Occurrences)
		} else {
			fmt.Fprintf(w, "    LEAK  pod=%s container=%s pattern=%s %s line=%d value=%s occurrences=%d\n",
				l.Pod, l.Container, l.Pattern, l.Source, l.Line, l.Masked, l.Occurrences)
		}
	}
	if len(s.Skipped) > 0 {
		fmt.Fprintf(w, "  Logs not fully read  : %d\n", len(s.Skipped))
		for i, sk := range s.Skipped {
			if i == maxSkippedShown {
				fmt.Fprintf(w, "    ... and %d more (see report)\n", len(s.Skipped)-maxSkippedShown)
				break
			}
			fmt.Fprintf(w, "    SKIP  pod=%s container=%s: %s\n", sk.Pod, sk.Container, sk.Reason)
		}
	}
	fmt.Fprintf(w, "  Overall              : %s\n", s.Status)
}
