package report

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// ReportFileName is report.json, or report-<run id>.json when the run has an id.
func ReportFileName(runID string) string {
	return fileName("report", runID)
}

// SummaryFileName is summary.json, or summary-<run id>.json when the run has an id.
func SummaryFileName(runID string) string {
	return fileName("summary", runID)
}

// SensitiveLogFileName is pod-logs.log, or pod-logs-<run id>.log when the run has an id.
func SensitiveLogFileName(runID string) string {
	if runID == "" {
		return "pod-logs.log"
	}
	return "pod-logs-" + runID + ".log"
}

func fileName(base, runID string) string {
	if runID == "" {
		return base + ".json"
	}
	return base + "-" + runID + ".json"
}

func WriteJSON(dir string, rpt *RunReport) error {
	data, err := json.MarshalIndent(rpt, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal report: %w", err)
	}
	return os.WriteFile(filepath.Join(dir, ReportFileName(rpt.RunID)), data, 0644)
}

func WriteJobFile(dir string, r JobResult) error {
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal job result: %w", err)
	}
	filename := fmt.Sprintf("%s-%s.json", r.Pod, r.Job)
	return os.WriteFile(filepath.Join(dir, filename), data, 0644)
}
