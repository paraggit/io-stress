package resource

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/red-hat-storage/odf-io-stress/pkg/health"
	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

// Known error log patterns that signal memory/CPU/thread bugs in ODF components.
var bugLogPatterns = []struct {
	Pattern *regexp.Regexp
	Reason  string
}{
	{regexp.MustCompile(`(?i)out of memory|fatal error: runtime: out of memory`), "Fatal Out Of Memory (OOM) panic in Go runtime"},
	{regexp.MustCompile(`(?i)runtime: goroutine stack exceeds|too many goroutines|goroutine leak`), "Goroutine leak or runaway call stack"},
	{regexp.MustCompile(`(?i)mds_cache_memory_limit exceeded|failed to recall client caps|failing to recall caps`), "CephFS MDS client cache recall failure leading to memory exhaustion"},
	{regexp.MustCompile(`(?i)osd_memory_target.*exceeded|tcmalloc:.*exceeded`), "Ceph OSD memory allocation exceeded target limit"},
	{regexp.MustCompile(`(?i)heartbeat timeout|slow request.*blocked|osd_op_thread_timeout`), "Ceph heartbeat timeout or thread lock starvation"},
	{regexp.MustCompile(`(?i)context deadline exceeded.*reconcile|reconcile loop failed`), "Operator reconcile worker timeout or controller spin"},
	{regexp.MustCompile(`(?i)cannot allocate memory|failed to allocate`), "Memory allocation syscall failure (ENOMEM)"},
}

// CorrelateFindings enhances detected resource anomalies (bugs) with pod health,
// warning events, and component logs to produce high-confidence evidence of product bugs.
func CorrelateFindings(
	bugs []BugEvidence,
	podStates []health.PodState,
	events []health.EventState,
	operatorLogs []health.LogError,
	rawPodLogs map[string]string, // podName -> raw log contents
) []BugEvidence {
	var correlated []BugEvidence

	// Index pod states
	podStateMap := make(map[string]health.PodState)
	for _, ps := range podStates {
		podStateMap[ps.Name] = ps
	}

	for _, bug := range bugs {
		enhanced := bug

		// 1. Correlate with Pod Health (restarts, not ready)
		if ps, found := podStateMap[bug.Pod]; found {
			if ps.RestartCount > 0 {
				eventMsg := fmt.Sprintf("Pod %s restarted %d time(s)", ps.Name, ps.RestartCount)
				enhanced.CorrelatedEvents = append(enhanced.CorrelatedEvents, eventMsg)
				enhanced.Diagnostics.MetricProgression = append(enhanced.Diagnostics.MetricProgression, eventMsg)
				enhanced.Severity = report.SeverityError
			}
			if !ps.Ready {
				eventMsg := fmt.Sprintf("Pod %s is in NotReady state (Phase: %s)", ps.Name, ps.Phase)
				enhanced.CorrelatedEvents = append(enhanced.CorrelatedEvents, eventMsg)
			}
		}

		// 2. Correlate with Kubernetes Warning Events (OOMKilling, Evicted, BackOff)
		for _, ev := range events {
			// Check if event targets this pod, component, or node
			match := false
			if bug.Pod != "" && strings.Contains(ev.Object, bug.Pod) {
				match = true
			} else if bug.Node != "" && strings.Contains(ev.Message, bug.Node) {
				match = true
			} else if bug.Component != "" && strings.Contains(strings.ToLower(ev.Object), strings.ToLower(bug.Component)) {
				match = true
			}

			if match {
				msg := fmt.Sprintf("[%s] %s x%d: %s", ev.Reason, ev.Object, ev.Count, ev.Message)
				enhanced.CorrelatedEvents = append(enhanced.CorrelatedEvents, msg)

				if ev.Reason == "OOMKilling" || ev.Reason == "Evicted" {
					enhanced.Severity = report.SeverityError
					enhanced.Classification = BugOOMRisk
					enhanced.Diagnostics.SuspectedRootCause = fmt.Sprintf("Component %s triggered %s: %s", bug.Component, ev.Reason, ev.Message)
				}
			}
		}

		// 3. Correlate with Operator Error Logs
		for _, logErr := range operatorLogs {
			if (bug.Pod != "" && strings.Contains(logErr.Pod, bug.Pod)) ||
				(bug.Component != "" && strings.Contains(strings.ToLower(logErr.Pod), strings.ToLower(bug.Component))) {
				logSnippet := fmt.Sprintf("Operator %s error x%d: %s", logErr.Pod, logErr.Count, logErr.Message)
				enhanced.CorrelatedLogs = append(enhanced.CorrelatedLogs, logSnippet)
			}
		}

		// 4. Correlate with Raw Container / Pod Logs using regex pattern matching
		if rawLog, exists := rawPodLogs[bug.Pod]; exists {
			for _, matcher := range bugLogPatterns {
				if matcher.Pattern.MatchString(rawLog) {
					logHit := fmt.Sprintf("Log pattern matched [%s]: %s", matcher.Reason, extractSnippet(rawLog, matcher.Pattern))
					enhanced.CorrelatedLogs = append(enhanced.CorrelatedLogs, logHit)
					enhanced.Severity = report.SeverityError
				}
			}
		}

		// Re-synthesize diagnostics evidence summary
		enhanced.Diagnostics.EvidenceSummary = synthesizeEvidenceSummary(enhanced)

		correlated = append(correlated, enhanced)
	}

	return correlated
}

func synthesizeEvidenceSummary(b BugEvidence) string {
	parts := []string{
		fmt.Sprintf("SUMMARY: %s", b.Summary),
		fmt.Sprintf("DETAIL: %s", b.Detail),
	}
	if len(b.CorrelatedEvents) > 0 {
		parts = append(parts, fmt.Sprintf("CORRELATED EVENTS: %s", strings.Join(b.CorrelatedEvents, "; ")))
	}
	if len(b.CorrelatedLogs) > 0 {
		parts = append(parts, fmt.Sprintf("CORRELATED LOGS: %s", strings.Join(b.CorrelatedLogs, "; ")))
	}
	return strings.Join(parts, "\n")
}

func extractSnippet(log string, pattern *regexp.Regexp) string {
	lines := strings.Split(log, "\n")
	for _, l := range lines {
		if pattern.MatchString(l) {
			return truncateStr(strings.TrimSpace(l), 150)
		}
	}
	return ""
}
