package health

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

func event(uid, typ, kind, name, reason string, count int32) corev1.Event {
	return corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{UID: types.UID(uid)},
		Type:           typ,
		Reason:         reason,
		Message:        reason + " message",
		Count:          count,
		InvolvedObject: corev1.ObjectReference{Kind: kind, Name: name},
	}
}

func TestSummarizeEventsKeepsOnlyWarnings(t *testing.T) {
	got := SummarizeEvents([]corev1.Event{
		event("1", corev1.EventTypeNormal, "Pod", "a", "Pulled", 1),
		event("2", corev1.EventTypeWarning, "Pod", "b", "BackOff", 0),
	})
	if len(got) != 1 || got[0].UID != "2" {
		t.Fatalf("got %+v", got)
	}
	if got[0].Count != 1 {
		t.Errorf("zero count should read as 1, got %d", got[0].Count)
	}
}

func TestEventDeltaReportsNewAndRepeatedEvents(t *testing.T) {
	before := []EventState{{UID: "old", Count: 2}, {UID: "rep", Count: 1}}
	after := []EventState{{UID: "old", Count: 2}, {UID: "rep", Count: 4}, {UID: "new", Count: 1}}
	got := EventDelta(before, after)
	if len(got) != 2 || got[0].UID != "rep" || got[1].UID != "new" {
		t.Fatalf("got %+v", got)
	}
}

func TestCompareClassifiesNewEvents(t *testing.T) {
	before := &Snapshot{EventsRead: true, Events: []EventState{{UID: "old", Reason: "BackOff", Count: 1}}}
	after := &Snapshot{EventsRead: true, Events: []EventState{
		{UID: "old", Object: "Pod/a", Reason: "BackOff", Count: 1},
		{UID: "oom", Object: "Pod/osd", Reason: "OOMKilling", Count: 1},
		{UID: "fm", Object: "Pod/b", Reason: "FailedMount", Count: 1},
	}}
	got := Compare(before, after)
	var errs, warns int
	for _, f := range got {
		if f.Kind != "k8s-event" {
			continue
		}
		switch f.Severity {
		case report.SeverityError:
			errs += f.Count
		case report.SeverityWarn:
			warns += f.Count
		}
	}
	if errs != 1 || warns != 1 {
		t.Fatalf("errors=%d warns=%d findings=%+v", errs, warns, got)
	}
}

func TestCompareSkipsEventsWithoutReadableBaseline(t *testing.T) {
	after := &Snapshot{EventsRead: true, Events: []EventState{{UID: "x", Reason: "OOMKilling", Count: 1}}}
	for _, before := range []*Snapshot{nil, {EventsRead: false}} {
		for _, f := range Compare(before, after) {
			if f.Kind == "k8s-event" {
				t.Fatalf("unexpected event finding without a baseline: %+v", f)
			}
		}
	}
}

func TestEventDeltaCountsOnlyOccurrencesDuringTheRun(t *testing.T) {
	before := []EventState{{UID: "probe", Count: 6000}}
	after := []EventState{{UID: "probe", Count: 6226}, {UID: "new", Count: 3}}
	got := EventDelta(before, after)
	if len(got) != 2 || got[0].Count != 226 || got[1].Count != 3 {
		t.Fatalf("got %+v", got)
	}
}

func TestGroupEventsMergesIdenticalEvents(t *testing.T) {
	ev := func(uid string) EventState {
		return EventState{UID: uid, Object: "BucketClass/b", Reason: "TIER_LOW_CAPACITY", Message: "m", Count: 1}
	}
	other := EventState{UID: "z", Object: "Pod/p", Reason: "Unhealthy", Message: "m", Count: 5}
	got := GroupEvents([]EventState{ev("a"), other, ev("b"), ev("c")})
	if len(got) != 2 || got[0].Count != 3 || got[1].Count != 5 {
		t.Fatalf("got %+v", got)
	}
}

func TestCompareGroupsRepeatedWarningEvents(t *testing.T) {
	after := &Snapshot{EventsRead: true, Events: []EventState{
		{UID: "1", Object: "BucketClass/b", Reason: "TIER_LOW_CAPACITY", Message: "m", Count: 1},
		{UID: "2", Object: "BucketClass/b", Reason: "TIER_LOW_CAPACITY", Message: "m", Count: 1},
	}}
	got := Compare(&Snapshot{EventsRead: true}, after)
	for _, f := range got {
		if f.Kind == "k8s-event" {
			if f.Count != 2 || strings.Count(f.Detail, "TIER_LOW_CAPACITY") != 1 {
				t.Fatalf("finding = %+v", f)
			}
			return
		}
	}
	t.Fatalf("no k8s-event finding in %+v", got)
}
