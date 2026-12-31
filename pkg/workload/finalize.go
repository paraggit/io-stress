package workload

import (
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

// UsageError is a bad flag combination or a preflight refusal. Exit code 2.
type UsageError struct{ Err error }

func (e *UsageError) Error() string {
	if e == nil || e.Err == nil {
		return "invalid object run"
	}
	return e.Err.Error()
}
func (e *UsageError) Unwrap() error { return e.Err }

// CleanupError is a passing workload that left resources behind. Exit code 2.
type CleanupError struct{ Err error }

func (e *CleanupError) Error() string {
	if e == nil || e.Err == nil {
		return "cleanup failed"
	}
	return e.Err.Error()
}
func (e *CleanupError) Unwrap() error { return e.Err }

// ExitError is a finished run whose process exit code is Code.
// Emitted means the agent JSON summary was already written to stdout.
type ExitError struct {
	Code    int
	Err     error
	Emitted bool
}

func (e *ExitError) Error() string {
	if e == nil || e.Err == nil {
		return "run failed"
	}
	return e.Err.Error()
}

func (e *ExitError) Unwrap() error { return e.Err }

type finalizeOpts struct {
	writeReport bool
	printHuman  bool
	start       time.Time
	hasOptions  bool
	options     report.UsedOptions
	// findings are cluster-level observations from the health gate and the
	// leak check. They can turn a pass into ExitHealth but never change the
	// code of a run that already failed.
	findings []report.Finding
	// sensitiveScan is the result of check-sensitive-info-leak. It replaces
	// the volume summary block and is carried into report.json and the
	// agent summary.
	sensitiveScan *report.SensitiveScan
}

// finalize writes report.json when requested, then writes the agent summary
// to w and to summary.json. A nil error means exit 0.
func finalize(w io.Writer, dir string, results []report.JobResult, runErr error, opts finalizeOpts) error {
	if results == nil {
		results = []report.JobResult{}
	}
	counts := report.ComputeSummary(results)
	if opts.options.ObjectOnly {
		counts.OmitVolumePhases()
	}

	code := report.ExitPass
	var usage *UsageError
	var cleanup *CleanupError
	switch {
	case counts.Failed > 0:
		code = report.ExitJobsFailed
		if runErr == nil {
			runErr = fmt.Errorf("%d job(s) failed", counts.Failed)
		}
	case counts.Infra > 0:
		code = report.ExitInfra
		if runErr == nil {
			runErr = fmt.Errorf("%d infrastructure failure(s)", counts.Infra)
		}
	case errors.As(runErr, &usage):
		code = report.ExitUsage
	case counts.Cleanup > 0 || errors.As(runErr, &cleanup):
		code = report.ExitCleanup
		if runErr == nil {
			runErr = fmt.Errorf("%d cleanup failure(s)", counts.Cleanup)
		}
	case runErr != nil:
		code = report.ExitCluster
	}

	// A finding only speaks when the workload itself had nothing to say. The
	// headline of a run with failed jobs is the failed jobs; escalating a
	// pass is the only move findings get.
	if code == report.ExitPass && report.HasError(opts.findings) {
		code = report.ExitHealth
		runErr = fmt.Errorf("%d cluster health/leak finding(s)", countErrors(opts.findings))
	}

	reportWritten := false
	if opts.writeReport && dir != "" {
		end := time.Now()
		start := opts.start
		if start.IsZero() {
			start = end
		}
		rpt := &report.RunReport{
			RunID:     opts.options.RunID,
			StartTime: start,
			EndTime:   end,
			Results:   results,
			Summary:   counts,

			SensitiveScan: opts.sensitiveScan,
		}
		if err := report.WriteJSON(dir, rpt); err != nil {
			log.Printf("warning: failed to write report: %v", err)
		} else {
			reportWritten = true
		}
	}

	agent := report.BuildAgentSummary(code, dir, results, runErr, reportWritten)
	agent.RunID = opts.options.RunID
	if agent.Report != "" {
		agent.Report = filepath.Join(dir, report.ReportFileName(agent.RunID))
	}
	if opts.options.ObjectOnly {
		agent.Summary.OmitVolumePhases()
	}
	if opts.hasOptions {
		recorded := opts.options
		agent.Options = &recorded
	}
	if len(opts.findings) > 0 {
		agent.Findings = opts.findings
		report.SortFindings(agent.Findings)
	}
	agent.SensitiveScan = opts.sensitiveScan
	if opts.printHuman {
		if opts.sensitiveScan != nil {
			report.WriteSensitiveScan(os.Stderr, opts.sensitiveScan)
		} else {
			report.PrintSummary(results, opts.options.ObjectOnly)
		}
		report.WriteFindings(os.Stderr, opts.findings)
	}
	if dir != "" {
		log.Printf("Results in %s", dir)
	}
	if err := report.EmitAgentSummary(w, agent); err != nil {
		log.Printf("warning: agent summary: %v", err)
	}

	if code == report.ExitPass {
		return nil
	}
	return &ExitError{Code: code, Err: runErr, Emitted: true}
}

// EmitUsage prints the agent summary for a config or CLI error and returns exit code 2.
func EmitUsage(w io.Writer, err error) int {
	s := report.BuildAgentSummary(report.ExitUsage, "", nil, err, false)
	if emitErr := report.EmitAgentSummary(w, s); emitErr != nil {
		log.Printf("warning: agent summary: %v", emitErr)
	}
	return report.ExitUsage
}

// countErrors is how many findings are severity error.
func countErrors(findings []report.Finding) int {
	n := 0
	for _, f := range findings {
		if f.Severity == report.SeverityError {
			n++
		}
	}
	return n
}
