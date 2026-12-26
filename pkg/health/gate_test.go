package health

import (
	"slices"
	"strings"
	"testing"

	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

func findingKinds(f []report.Finding) []string {
	out := make([]string, 0, len(f))
	for _, x := range f {
		out = append(out, x.Kind)
	}
	return out
}

func TestCompareCleanRunHasNoFindings(t *testing.T) {
	s := &Snapshot{Status: &Status{Health: "HEALTH_OK", PGsTotal: 100}}
	if got := Compare(s, &Snapshot{Status: &Status{Health: "HEALTH_OK", PGsTotal: 100}}); len(got) != 0 {
		t.Errorf("want no findings, got %v", got)
	}
}

func TestCompareNewWarnIsAnError(t *testing.T) {
	got := Compare(
		&Snapshot{Status: &Status{Health: "HEALTH_OK"}},
		&Snapshot{Status: &Status{Health: "HEALTH_WARN"}},
	)
	if len(got) != 1 || got[0].Kind != "ceph-health" || got[0].Severity != report.SeverityError {
		t.Fatalf("got %+v", got)
	}
}

func TestComparePreExistingWarnIsOnlyAWarning(t *testing.T) {
	got := Compare(
		&Snapshot{Status: &Status{Health: "HEALTH_WARN"}},
		&Snapshot{Status: &Status{Health: "HEALTH_WARN"}},
	)
	if len(got) != 1 || got[0].Severity != report.SeverityWarn {
		t.Fatalf("pre-existing warn must not fail the run: %+v", got)
	}
}

func TestCompareDetectsDegradation(t *testing.T) {
	before := &Snapshot{Status: &Status{Health: "HEALTH_OK", PGsNotActiveClean: 0, OSDsUp: 6, MONsInQuorum: 3}}
	after := &Snapshot{Status: &Status{Health: "HEALTH_ERR", PGsNotActiveClean: 7, SlowOps: 2, BlocklistedClients: 1, OSDsUp: 4, MONsInQuorum: 2}}
	got := Compare(before, after)
	kinds := findingKinds(got)
	for _, want := range []string{"ceph-health", "pg-not-clean", "slow-ops", "blocklist", "osd-down", "mon-quorum"} {
		if !slices.Contains(kinds, want) {
			t.Errorf("missing %q in %v", want, kinds)
		}
	}
	if !report.HasError(got) {
		t.Error("want HasError")
	}
}

func TestComparePodRestartIsAFinding(t *testing.T) {
	before := &Snapshot{Pods: []PodState{{Name: "csi-rbdplugin-a", RestartCount: 0, Ready: true}}}
	after := &Snapshot{Pods: []PodState{{Name: "csi-rbdplugin-a", RestartCount: 2, Ready: true}}}
	got := Compare(before, after)
	if len(got) != 1 || got[0].Kind != "pod-restart" {
		t.Fatalf("got %+v", got)
	}
	if !strings.Contains(got[0].Detail, "csi-rbdplugin-a") {
		t.Errorf("detail must name the pod: %q", got[0].Detail)
	}
}

func TestCompareWithNilBaselineSkipsComparativeRules(t *testing.T) {
	got := Compare(nil, &Snapshot{Status: &Status{Health: "HEALTH_WARN", PGsNotActiveClean: 5}})
	if slices.Contains(findingKinds(got), "pg-not-clean") {
		t.Error("pg-not-clean needs a baseline")
	}
}

func TestCompareProbeErrorIsOnlyAWarning(t *testing.T) {
	got := Compare(nil, &Snapshot{Err: "no rook-ceph-tools pod"})
	if len(got) != 1 || got[0].Kind != "probe-failed" || got[0].Severity != report.SeverityWarn {
		t.Fatalf("got %+v", got)
	}
}

func TestCompareNilAfterReturnsNil(t *testing.T) {
	if got := Compare(&Snapshot{}, nil); got != nil {
		t.Errorf("got %v", got)
	}
}

func TestCompareSlowOpsIsComparativeWithABaseline(t *testing.T) {
	before := &Snapshot{Status: &Status{Health: "HEALTH_WARN", SlowOps: 3}}
	after := &Snapshot{Status: &Status{Health: "HEALTH_WARN", SlowOps: 3}}
	for _, f := range Compare(before, after) {
		if f.Kind == "slow-ops" {
			t.Errorf("pre-existing slow ops must not be a new finding: %+v", f)
		}
	}
}

func TestCompareSlowOpsWithoutBaselineIsOnlyAWarning(t *testing.T) {
	got := Compare(nil, &Snapshot{Status: &Status{Health: "HEALTH_WARN", SlowOps: 2}})
	for _, f := range got {
		if f.Kind == "slow-ops" && f.Severity != report.SeverityWarn {
			t.Errorf("no baseline means slow ops cannot be attributed: %+v", f)
		}
	}
}

func TestCompareReportsAFailedBaseline(t *testing.T) {
	before := &Snapshot{Err: "exec: no such pod"}
	after := &Snapshot{Status: &Status{Health: "HEALTH_OK"}}
	kinds := findingKinds(Compare(before, after))
	if !slices.Contains(kinds, "probe-failed") {
		t.Errorf("a baseline that never ran must be visible, got %v", kinds)
	}
}
