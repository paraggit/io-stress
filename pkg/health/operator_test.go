package health

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/red-hat-storage/odf-io-stress/pkg/k8s"
	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

func TestParseOperatorLogGroupsAndFiltersErrors(t *testing.T) {
	log := strings.Join([]string{
		"2026-12-28 10:00:00.123456 I | op-mon: mons running",
		"2026-12-28 10:00:01.123456 E | ceph-cluster-controller: failed to reconcile: boom",
		"2026-12-28 10:00:09.654321 E | ceph-cluster-controller: failed to reconcile: boom",
		"2026-12-28T10:00:10.000Z\tERROR\tcontroller\tOperation cannot be fulfilled on storagecluster",
		"2026-12-28T10:00:11.000Z\tERROR\tcontroller\tstorage class missing",
		`{"level":"error","msg":"reconcile failed","error":"timeout"}`,
		`{"level":"info","msg":"fine"}`,
		"",
	}, "\n")
	got := ParseOperatorLog("rook-ceph-operator-x", log)
	counts := map[string]int{}
	for _, e := range got {
		counts[e.Message] = e.Count
	}
	if len(got) != 3 {
		t.Fatalf("got %d entries: %+v", len(got), got)
	}
	if counts["ceph-cluster-controller: failed to reconcile: boom"] != 2 {
		t.Errorf("repeated error not grouped: %+v", counts)
	}
	if counts["reconcile failed: timeout"] != 1 || counts["controller\tstorage class missing"] != 1 {
		t.Errorf("unexpected entries: %+v", counts)
	}
	if got[0].Count != 2 {
		t.Errorf("most frequent entry should sort first: %+v", got)
	}
}

func TestScrapeOperatorLogsNeedsABaseline(t *testing.T) {
	c := &k8s.Client{Clientset: k8sfake.NewSimpleClientset()}
	got, err := ScrapeOperatorLogs(context.Background(), c, "openshift-storage", time.Time{})
	if got != nil || err != nil {
		t.Fatalf("got %v, %v", got, err)
	}
}

func TestScrapeOperatorLogsSelectsOperatorPods(t *testing.T) {
	mk := func(name string, phase corev1.PodPhase, containers ...string) *corev1.Pod {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "openshift-storage"},
			Status:     corev1.PodStatus{Phase: phase},
		}
		for _, c := range containers {
			p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: c})
		}
		return p
	}
	cs := k8sfake.NewSimpleClientset(
		mk("rook-ceph-operator-abc", corev1.PodRunning, "rook-ceph-operator"),
		mk("rook-ceph-osd-0", corev1.PodRunning, "osd"),
		mk("ocs-operator-x", corev1.PodSucceeded, "manager"),
	)
	// The fake clientset serves a fixed "fake logs" body for GetLogs.
	got, err := ScrapeOperatorLogs(context.Background(),
		&k8s.Client{Clientset: cs}, "openshift-storage", time.Now().Add(-time.Minute))
	if err != nil {
		t.Fatalf("err = %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("fake log body has no error lines, got %+v", got)
	}
}

func TestCompareReportsOperatorErrorsAsWarning(t *testing.T) {
	after := &Snapshot{OperatorErrors: []LogError{{Pod: "rook-ceph-operator-a", Message: "boom", Count: 3}}}
	got := Compare(&Snapshot{}, after)
	for _, f := range got {
		if f.Kind == "operator-errors" {
			if f.Severity != report.SeverityWarn || f.Count != 3 {
				t.Fatalf("finding = %+v", f)
			}
			return
		}
	}
	t.Fatalf("no operator-errors finding in %+v", got)
}

func TestParseOperatorLogIgnoresReconcileIDs(t *testing.T) {
	line := func(id string) string {
		return `{"level":"error","msg":"failed to get configmap","reconcileID":"` + id + `","error":"not found"}`
	}
	log := line("5dde5b23-3a5e-472a-bda8-a7f12f2ecdc7") + "\n" + line("64e241cd-5cc0-4d19-a765-21dcb8e1a0e8")
	got := ParseOperatorLog("odf-operator", log)
	if len(got) != 1 || got[0].Count != 2 {
		t.Fatalf("got %+v", got)
	}
}
