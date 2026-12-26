package health

import (
	"sort"

	corev1 "k8s.io/api/core/v1"
)

// PodState is the part of a pod the gate compares between two points in a run.
// A restart count that moved while the workload ran is the cheapest signal
// that an ODF component crashed under the load.
type PodState struct {
	Name         string `json:"name"`
	Phase        string `json:"phase"`
	Ready        bool   `json:"ready"`
	RestartCount int32  `json:"restartCount"`
}

// SummarizePods reduces pods to PodState, summing restarts across containers,
// sorted by name so two snapshots of the same cluster compare cleanly.
func SummarizePods(pods []corev1.Pod) []PodState {
	out := make([]PodState, 0, len(pods))
	for i := range pods {
		p := &pods[i]
		s := PodState{
			Name:  p.Name,
			Phase: string(p.Status.Phase),
			Ready: podReady(p),
		}
		for _, cs := range p.Status.ContainerStatuses {
			s.RestartCount += cs.RestartCount
		}
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func podReady(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// PodDelta reports which pods restarted between before and after, and which
// are not ready in after. A pod absent from before counts as a zero baseline,
// so a component that was replaced during the run still shows its restarts
// rather than disappearing from the comparison.
func PodDelta(before, after []PodState) (restarted, notReady []PodState) {
	baseline := make(map[string]int32, len(before))
	for _, p := range before {
		baseline[p.Name] = p.RestartCount
	}
	for _, p := range after {
		if p.RestartCount > baseline[p.Name] {
			restarted = append(restarted, p)
		}
		if !p.Ready {
			notReady = append(notReady, p)
		}
	}
	return restarted, notReady
}
