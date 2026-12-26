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

func TestPodDeltaTreatsNewPodAsZeroBaseline(t *testing.T) {
	restarted, _ := PodDelta(nil, []PodState{{Name: "new", RestartCount: 2, Ready: true}})
	if len(restarted) != 1 {
		t.Errorf("want the new pod's 2 restarts reported, got %v", restarted)
	}
}
