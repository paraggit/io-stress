package health

import (
	"sort"

	corev1 "k8s.io/api/core/v1"
)

// EventState is the part of a Kubernetes Warning event the gate compares
// between two points in a run.
type EventState struct {
	UID     string `json:"uid"`
	Object  string `json:"object"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
	Count   int32  `json:"count"`
}

// errorEventReasons are Warning events that name damage rather than noise. An
// OOM kill or an eviction of an ODF component is never benign, and BackOff is
// the kubelet saying a container is crash-looping. Every other Warning is
// reported as a warning only: probe failures and FailedMount routinely appear
// transiently while a perfectly healthy cluster rolls a pod.
var errorEventReasons = map[string]bool{
	"OOMKilling": true,
	"Evicted":    true,
	"BackOff":    true,
}

// SummarizeEvents keeps only Warning events, sorted so two snapshots of the
// same cluster compare cleanly. A zero Count is treated as 1: an event that
// exists has happened at least once.
func SummarizeEvents(events []corev1.Event) []EventState {
	out := make([]EventState, 0, len(events))
	for i := range events {
		ev := &events[i]
		if ev.Type != corev1.EventTypeWarning {
			continue
		}
		count := ev.Count
		if count < 1 {
			count = 1
		}
		out = append(out, EventState{
			UID:     string(ev.UID),
			Object:  ev.InvolvedObject.Kind + "/" + ev.InvolvedObject.Name,
			Reason:  ev.Reason,
			Message: ev.Message,
			Count:   count,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Object != b.Object {
			return a.Object < b.Object
		}
		if a.Reason != b.Reason {
			return a.Reason < b.Reason
		}
		return a.UID < b.UID
	})
	return out
}

// EventDelta returns the events that occurred between before and after: ones
// with no baseline entry, and ones whose count went up. Kubernetes folds a
// repeating event into one object with a rising Count, so comparing by UID
// and count needs no clock and no assumption about event TTL. The returned
// Count is the number of occurrences during the run, not the lifetime total,
// so a probe that had already failed thousands of times is not blamed for them.
//
// Like PodDelta it is strictly comparative. The caller must not call it when
// the baseline list could not be read, because an empty baseline would then
// attribute every event the cluster already had to this run.
func EventDelta(before, after []EventState) []EventState {
	baseline := make(map[string]int32, len(before))
	for _, e := range before {
		baseline[e.UID] = e.Count
	}
	var out []EventState
	for _, e := range after {
		if was, known := baseline[e.UID]; !known || e.Count > was {
			e.Count -= baseline[e.UID]
			out = append(out, e)
		}
	}
	return out
}

// GroupEvents merges events with the same object, reason and message into one
// entry whose Count is the sum, so eight identical events read as one line
// with x8. Order of first appearance is kept.
func GroupEvents(events []EventState) []EventState {
	type key struct{ object, reason, message string }
	index := map[key]int{}
	var out []EventState
	for _, e := range events {
		k := key{e.Object, e.Reason, e.Message}
		if i, ok := index[k]; ok {
			out[i].Count += e.Count
			continue
		}
		index[k] = len(out)
		out = append(out, e)
	}
	return out
}
