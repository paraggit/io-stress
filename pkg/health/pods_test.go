package health

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// pod builds a Pod with one container status per entry in restarts.
func pod(name, phase string, ready bool, restarts ...int32) corev1.Pod {
	p := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: corev1.PodStatus{
			Phase: corev1.PodPhase(phase),
			Conditions: []corev1.PodCondition{{
				Type:   corev1.PodReady,
				Status: corev1.ConditionFalse,
			}},
		},
	}
	if ready {
		p.Status.Conditions[0].Status = corev1.ConditionTrue
	}
	for _, r := range restarts {
		p.Status.ContainerStatuses = append(p.Status.ContainerStatuses, corev1.ContainerStatus{RestartCount: r})
	}
	return p
}

func TestSummarizePodsSumsRestartsAcrossContainers(t *testing.T) {
	got := SummarizePods([]corev1.Pod{pod("csi-rbdplugin-abc", "Running", true, 2, 3)})
	if len(got) != 1 {
		t.Fatalf("len = %d, want 1", len(got))
	}
	if got[0].RestartCount != 5 {
		t.Errorf("RestartCount = %d, want 5", got[0].RestartCount)
	}
	if !got[0].Ready {
		t.Error("want Ready")
	}
}

func TestSummarizePodsSortsByName(t *testing.T) {
	got := SummarizePods([]corev1.Pod{pod("b", "Running", true, 0), pod("a", "Running", true, 0)})
	if got[0].Name != "a" || got[1].Name != "b" {
		t.Errorf("not sorted: %v", got)
	}
}

func TestPodDeltaDetectsRestart(t *testing.T) {
	before := []PodState{{Name: "a", RestartCount: 1, Ready: true}, {Name: "b", RestartCount: 0, Ready: true}}
	after := []PodState{{Name: "a", RestartCount: 3, Ready: true}, {Name: "b", RestartCount: 0, Ready: false}}
	restarted, notReady := PodDelta(before, after)
	if len(restarted) != 1 || restarted[0].Name != "a" || restarted[0].RestartCount != 3 {
		t.Errorf("restarted = %v", restarted)
	}
	if len(notReady) != 1 || notReady[0].Name != "b" {
		t.Errorf("notReady = %v", notReady)
	}
}

// A Completed rook-ceph-osd-prepare Job pod always has Ready=False. Counting
// it as "not ready" would make the gate fire on every real ODF cluster.
func TestSummarizePodsSkipsTerminalPods(t *testing.T) {
	got := SummarizePods([]corev1.Pod{
		pod("rook-ceph-osd-prepare-0", "Succeeded", false, 0),
		pod("csi-rbdplugin-a", "Running", true, 0),
		pod("some-failed-job", "Failed", false, 0),
	})
	if len(got) != 1 || got[0].Name != "csi-rbdplugin-a" {
		t.Errorf("want only the Running pod, got %v", got)
	}
}

func TestPodDeltaWithoutBaselineReportsNothing(t *testing.T) {
	restarted, notReady := PodDelta(nil, []PodState{
		{Name: "long-lived", RestartCount: 7, Ready: true},
		{Name: "down", RestartCount: 0, Ready: false},
	})
	if len(restarted) != 0 {
		t.Errorf("lifetime restarts are not this run's doing: %v", restarted)
	}
	if len(notReady) != 0 {
		t.Errorf("a pod already down before the run is not this run's doing: %v", notReady)
	}
}

func TestPodDeltaNotReadyNeedsAReadyBaseline(t *testing.T) {
	before := []PodState{{Name: "a", Ready: true}, {Name: "b", Ready: false}}
	after := []PodState{{Name: "a", Ready: false}, {Name: "b", Ready: false}}
	_, notReady := PodDelta(before, after)
	if len(notReady) != 1 || notReady[0].Name != "a" {
		t.Errorf("only a pod that went Ready->NotReady counts, got %v", notReady)
	}
}

func TestPodDeltaIgnoresPodsAbsentFromBaseline(t *testing.T) {
	before := []PodState{{Name: "a", Ready: true}}
	after := []PodState{{Name: "a", Ready: true}, {Name: "new", RestartCount: 3, Ready: true}}
	restarted, _ := PodDelta(before, after)
	if len(restarted) != 0 {
		t.Errorf("a pod created during the run has no comparable baseline: %v", restarted)
	}
}
