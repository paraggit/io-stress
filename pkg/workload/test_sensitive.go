package workload

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/red-hat-storage/odf-io-stress/pkg/config"
	"github.com/red-hat-storage/odf-io-stress/pkg/k8s"
	"github.com/red-hat-storage/odf-io-stress/pkg/report"
	"github.com/red-hat-storage/odf-io-stress/pkg/sensitive"
)

// TestSensitiveInfoLeak is the test name of the pod-log sensitive information
// scan: `odf-io-stress run test check-sensitive-info-leak`.
const TestSensitiveInfoLeak = "check-sensitive-info-leak"

// runSensitiveInfoLeakTest scans the logs of every container in the target
// namespace for sensitive information.
//
// Unlike the lifecycle tests it provisions nothing: it does not create or
// reset a namespace, PVCs, pods or snapshots, and it runs no health, leak or
// resource probes. It only lists pods and reads their logs, so it cannot
// disturb the workloads it inspects.
func runSensitiveInfoLeakTest(ctx context.Context, cfg *config.Config, base finalizeOpts) error {
	sc := cfg.Cluster.Sensitive
	base.options.SensitivePatternsFile = sc.PatternsFile
	base.options.SensitiveMaxLogBytes = sc.MaxLogBytes
	base.hasOptions = true
	base.writeReport = true
	base.printHuman = true
	base.start = time.Now()

	// A bad pattern is a usage error and must be reported before the
	// cluster is touched.
	rules, err := sensitive.BuildRules(sc)
	if err != nil {
		return finalize(os.Stdout, cfg.Cluster.ResultsDir, nil, &UsageError{Err: err}, base)
	}

	client, err := k8s.NewClient(cfg.Cluster.Kubeconfig)
	if err != nil {
		return finalize(os.Stdout, cfg.Cluster.ResultsDir, nil, fmt.Errorf("create k8s client: %w", err), base)
	}
	return scanAndFinalize(ctx, os.Stdout, client, cfg, rules, base, nil)
}

// scanAndFinalize collects pod logs, saves them to a log file, analyzes the
// saved log file, and writes the report and agent summary to w.
// fetch is nil in production, which reads logs through the Kubernetes API.
func scanAndFinalize(ctx context.Context, w io.Writer, client *k8s.Client, cfg *config.Config, rules []*sensitive.Rule, base finalizeOpts, fetch sensitive.LogFetcher) error {
	ns := cfg.Cluster.Namespace
	log.Printf("═══ SENSITIVE INFO LEAK CHECK: namespace=%s, patterns=%d ═══", ns, len(rules))

	// Step 1: Collect logs from all pods and containers in the namespace.
	collected, err := sensitive.CollectNamespaceLogs(ctx, client, sensitive.Options{
		Namespace:   ns,
		Rules:       rules,
		MaxLogBytes: cfg.Cluster.Sensitive.MaxLogBytes,
		Fetch:       fetch,
	})
	if err != nil {
		// A scan that read nothing says nothing about leaks, so it is a
		// cluster failure, never a pass. Whatever was gathered is kept.
		if collected != nil {
			base.sensitiveScan = collected.ToScan()
		}
		return finalize(w, cfg.Cluster.ResultsDir, nil, fmt.Errorf("sensitive info leak check: %w", err), base)
	}

	// Step 2: Save collected logs into a log file before starting analysis.
	logPath, cleanupTemp, err := sensitiveLogFilePath(cfg.Cluster.ResultsDir, cfg.Cluster.RunID)
	if err != nil {
		base.sensitiveScan = collected.ToScan()
		return finalize(w, cfg.Cluster.ResultsDir, nil, fmt.Errorf("sensitive info leak check: %w", err), base)
	}
	if cleanupTemp {
		defer os.Remove(logPath)
	}
	saved, err := sensitive.SaveCollectedLogs(logPath, collected)
	if err != nil {
		base.sensitiveScan = collected.ToScan()
		return finalize(w, cfg.Cluster.ResultsDir, nil, fmt.Errorf("sensitive info leak check: %w", err), base)
	}
	log.Printf("Saved collected pod logs to %s (%d stream(s))", saved.Path, collected.LogsScanned)

	// Step 3: Analyze the saved log file.
	scan, err := sensitive.AnalyzeLogFile(saved, collected, rules)
	base.sensitiveScan = scan
	if err != nil {
		return finalize(w, cfg.Cluster.ResultsDir, nil, fmt.Errorf("sensitive info leak check: %w", err), base)
	}
	log.Printf("═══ SENSITIVE INFO LEAK CHECK COMPLETE: %s (%d potential leak(s)) ═══", scan.Status, scan.PotentialLeaks)

	return finalize(w, cfg.Cluster.ResultsDir, sensitiveResults(scan, base.start), nil, base)
}

func sensitiveLogFilePath(resultsDir, runID string) (string, bool, error) {
	if resultsDir != "" {
		return filepath.Join(resultsDir, report.SensitiveLogFileName(runID)), false, nil
	}
	f, err := os.CreateTemp("", "odf-io-stress-pod-logs-*.log")
	if err != nil {
		return "", false, fmt.Errorf("create temp log file: %w", err)
	}
	path := f.Name()
	_ = f.Close()
	return path, true, nil
}

// sensitiveResults turns a scan into job results so the standard agent
// summary, exit code and report.json carry it. Each container with a
// potential leak is one failed job; a clean scan is one passed job. Error
// text names patterns and counts only, never a value.
func sensitiveResults(scan *report.SensitiveScan, start time.Time) []report.JobResult {
	elapsed := time.Since(start)
	type key struct{ pod, container string }
	byContainer := map[key][]report.SensitiveLeak{}
	var order []key
	for _, l := range scan.Leaks {
		k := key{l.Pod, l.Container}
		if _, ok := byContainer[k]; !ok {
			order = append(order, k)
		}
		byContainer[k] = append(byContainer[k], l)
	}
	if len(order) == 0 {
		return []report.JobResult{{
			Pod:      scan.Namespace,
			Job:      TestSensitiveInfoLeak,
			Category: report.CategorySensitiveScan,
			Status:   "pass",
			Duration: elapsed,
		}}
	}
	sort.Slice(order, func(i, j int) bool {
		if order[i].pod != order[j].pod {
			return order[i].pod < order[j].pod
		}
		return order[i].container < order[j].container
	})
	results := make([]report.JobResult, 0, len(order))
	for _, k := range order {
		leaks := byContainer[k]
		parts := make([]string, len(leaks))
		for i, l := range leaks {
			if l.LogFile != "" {
				parts[i] = fmt.Sprintf("%s (%s, %s:%d, %s)", l.Pattern, l.Masked, l.LogFile, l.Line, l.Source)
			} else {
				parts[i] = fmt.Sprintf("%s (%s, %s line %d)", l.Pattern, l.Masked, l.Source, l.Line)
			}
		}
		results = append(results, report.JobResult{
			Pod:      k.pod,
			Job:      k.container,
			Category: report.CategorySensitiveScan,
			Status:   "fail",
			ExitCode: 1,
			Duration: elapsed,
			Error:    fmt.Sprintf("%d potential sensitive leak(s): %s", len(leaks), strings.Join(parts, "; ")),
		})
	}
	return results
}

// dryRunSensitiveInfoLeak describes what the test would do. It creates
// nothing and does not need a cluster.
func dryRunSensitiveInfoLeak(cfg *config.Config) error {
	rules, err := sensitive.BuildRules(cfg.Cluster.Sensitive)
	if err != nil {
		return &UsageError{Err: err}
	}
	log.Printf("DRY_RUN — %s: would read the logs of every init, regular and ephemeral container in namespace %s with %d pattern(s); no resources are created",
		TestSensitiveInfoLeak, cfg.Cluster.Namespace, len(rules))
	return nil
}
