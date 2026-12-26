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
//
// Pods in a terminal phase are skipped. openshift-storage routinely holds
// Completed rook-ceph-osd-prepare and osd-removal Job pods, and a Succeeded
// pod always reports Ready=False with reason PodCompleted. Counting those as
// unhealthy would make the gate fire on every real cluster.
func SummarizePods(pods []corev1.Pod) []PodState {
	out := make([]PodState, 0, len(pods))
	for i := range pods {
		p := &pods[i]
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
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
// went from Ready to not-Ready.
//
// Both answers are strictly comparative, and a pod with no entry in before is
// skipped entirely. An ODF cluster that has been up for weeks has pods with
// large lifetime restart counts and components that were already down; none
// of that is the run's doing, and treating an absent baseline as zero would
// report all of it as damage this run caused. No baseline means no comparison.
func PodDelta(before, after []PodState) (restarted, notReady []PodState) {
	if len(before) == 0 {
		return nil, nil
	}
	baseline := make(map[string]PodState, len(before))
	for _, p := range before {
		baseline[p.Name] = p
	}
	for _, p := range after {
		was, known := baseline[p.Name]
		if !known {
			continue
		}
		if p.RestartCount > was.RestartCount {
			restarted = append(restarted, p)
		}
		if was.Ready && !p.Ready {
			notReady = append(notReady, p)
		}
	}
	return restarted, notReady
}
