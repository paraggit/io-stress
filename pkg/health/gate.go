package health

import (
	"fmt"
	"sort"
	"strings"

	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

// Snapshot is the cluster state at one point in a run. Take never returns nil:
// a probe that could not run leaves Status nil and fills Err, so the gate can
// tell "the cluster is fine" apart from "nobody looked".
type Snapshot struct {
	Status *Status    `json:"ceph,omitempty"`
	Pods   []PodState `json:"pods,omitempty"`
	Err    string     `json:"error,omitempty"`
}

// Compare diffs two snapshots into findings.
//
// The guiding rule is that the run is only answerable for damage it caused. A
// cluster that was already in HEALTH_WARN before the workload started stays a
// warning; the same warning appearing during the run is an error. A nil before
// means no baseline was taken, so only the absolute rules apply.
func Compare(before, after *Snapshot) []report.Finding {
	if after == nil {
		return nil
	}
	var findings []report.Finding
	add := func(kind, severity, summary, detail string) {
		findings = append(findings, report.Finding{
			Kind: kind, Severity: severity, Summary: summary, Detail: detail,
		})
	}

	var prev *Status
	if before != nil {
		prev = before.Status
	}

	if cur := after.Status; cur != nil {
		switch {
		case cur.Health == "HEALTH_ERR":
			add("ceph-health", report.SeverityError,
				"Ceph is in HEALTH_ERR", checkDetail(cur))
		case cur.Health == "HEALTH_WARN" && prev != nil && prev.Health == "HEALTH_OK":
			add("ceph-health", report.SeverityError,
				"Ceph went from HEALTH_OK to HEALTH_WARN during the run", checkDetail(cur))
		case cur.Health == "HEALTH_WARN" && (prev == nil || prev.Health != "HEALTH_OK"):
			add("ceph-health", report.SeverityWarn,
				"Ceph is in HEALTH_WARN (pre-existing, not caused by this run)", checkDetail(cur))
		}

		if prev != nil && cur.PGsNotActiveClean > prev.PGsNotActiveClean {
			add("pg-not-clean", report.SeverityError,
				fmt.Sprintf("%d PGs are not active+clean", cur.PGsNotActiveClean),
				fmt.Sprintf("was %d before the run, now %d of %d; states: %s",
					prev.PGsNotActiveClean, cur.PGsNotActiveClean, cur.PGsTotal, pgStateDetail(cur)))
		}
		// Slow ops follow the same attribution rule as HEALTH_WARN: a cluster
		// that was already grinding before the workload started is not this
		// run's finding.
		switch {
		case prev != nil && cur.SlowOps > prev.SlowOps:
			add("slow-ops", report.SeverityError,
				fmt.Sprintf("Ceph reports %d slow ops", cur.SlowOps),
				fmt.Sprintf("%d before the run, %d now; %s", prev.SlowOps, cur.SlowOps, checkDetail(cur)))
		case prev == nil && cur.SlowOps > 0:
			add("slow-ops", report.SeverityWarn,
				fmt.Sprintf("Ceph reports %d slow ops (no baseline to attribute them)", cur.SlowOps),
				checkDetail(cur))
		}
		if prev != nil && cur.BlocklistedClients > prev.BlocklistedClients {
			add("blocklist", report.SeverityError,
				fmt.Sprintf("%d Ceph clients are blocklisted", cur.BlocklistedClients),
				fmt.Sprintf("was %d before the run, now %d", prev.BlocklistedClients, cur.BlocklistedClients))
		}
		if prev != nil && cur.OSDsUp < prev.OSDsUp {
			add("osd-down", report.SeverityError,
				fmt.Sprintf("%d of %d OSDs are up", cur.OSDsUp, cur.OSDsTotal),
				fmt.Sprintf("%d were up before the run", prev.OSDsUp))
		}
		if prev != nil && cur.MONsInQuorum < prev.MONsInQuorum {
			add("mon-quorum", report.SeverityError,
				fmt.Sprintf("%d MONs in quorum", cur.MONsInQuorum),
				fmt.Sprintf("%d were in quorum before the run", prev.MONsInQuorum))
		}
	}

	var prevPods []PodState
	if before != nil {
		prevPods = before.Pods
	}
	restarted, notReady := PodDelta(prevPods, after.Pods)
	if len(restarted) > 0 {
		add("pod-restart", report.SeverityError,
			fmt.Sprintf("%d ODF pod(s) restarted during the run", len(restarted)),
			podDetail(restarted))
	}
	if len(notReady) > 0 {
		add("pod-not-ready", report.SeverityError,
			fmt.Sprintf("%d ODF pod(s) are not ready", len(notReady)),
			podDetail(notReady))
	}

	if after.Err != "" {
		add("probe-failed", report.SeverityWarn,
			"could not read cluster health", after.Err)
	}
	// A baseline that never ran silently disables every comparative rule
	// above, so the user has to be told; otherwise a green gate looks like
	// evidence when it is only an absence of evidence.
	if before != nil && before.Err != "" {
		add("probe-failed", report.SeverityWarn,
			"no baseline: comparisons against the pre-run state were skipped", before.Err)
	}
	return findings
}

func checkDetail(s *Status) string {
	parts := make([]string, 0, len(s.Checks))
	for _, c := range s.Checks {
		parts = append(parts, fmt.Sprintf("%s: %s", c.Code, c.Summary))
	}
	return strings.Join(parts, "; ")
}

func pgStateDetail(s *Status) string {
	parts := make([]string, 0, len(s.PGStates))
	for state, n := range s.PGStates {
		if state == activeClean {
			continue
		}
		parts = append(parts, fmt.Sprintf("%s=%d", state, n))
	}
	sort.Strings(parts)
	return strings.Join(parts, " ")
}

func podDetail(pods []PodState) string {
	parts := make([]string, 0, len(pods))
	for _, p := range pods {
		parts = append(parts, fmt.Sprintf("%s(phase=%s ready=%t restarts=%d)",
			p.Name, p.Phase, p.Ready, p.RestartCount))
	}
	return strings.Join(parts, " ")
}
