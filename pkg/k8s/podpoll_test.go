package k8s

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"syscall"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

func pod(name string, phase corev1.PodPhase) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"}, Status: corev1.PodStatus{Phase: phase}}
}

// countingClient counts pod GET and LIST calls reaching the API.
func countingClient(objs ...runtime.Object) (*Client, *atomic.Int64, *atomic.Int64) {
	cs := k8sfake.NewSimpleClientset(objs...)
	var gets, lists atomic.Int64
	cs.PrependReactor("get", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		gets.Add(1)
		return false, nil, nil
	})
	cs.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		lists.Add(1)
		return false, nil, nil
	})
	return &Client{Clientset: cs}, &gets, &lists
}

// The point of the change: polling N pods costs one LIST, not N GETs.
func TestGetPodPolledSharesOneListAcrossPods(t *testing.T) {
	var objs []runtime.Object
	names := []string{"p0", "p1", "p2", "p3", "p4", "p5", "p6", "p7"}
	for _, n := range names {
		objs = append(objs, pod(n, corev1.PodRunning))
	}
	c, gets, lists := countingClient(objs...)

	var wg sync.WaitGroup
	for _, n := range names {
		wg.Add(1)
		go func(n string) {
			defer wg.Done()
			got, err := c.GetPodPolled(context.Background(), "ns", n)
			if err != nil || got.Name != n {
				t.Errorf("GetPodPolled(%s) = %v, %v", n, got, err)
			}
		}(n)
	}
	wg.Wait()

	if lists.Load() != 1 || gets.Load() != 0 {
		t.Fatalf("%d pods cost %d LIST and %d GET, want 1 and 0", len(names), lists.Load(), gets.Load())
	}
}

func TestGetPodPolledRefreshesAfterMaxAge(t *testing.T) {
	c, _, lists := countingClient(pod("p", corev1.PodPending))
	old := podSnapshotMaxAge
	podSnapshotMaxAge = 10 * time.Millisecond
	t.Cleanup(func() { podSnapshotMaxAge = old })

	if got, _ := c.GetPodPolled(context.Background(), "ns", "p"); got.Status.Phase != corev1.PodPending {
		t.Fatalf("phase = %s", got.Status.Phase)
	}
	if _, err := c.Clientset.CoreV1().Pods("ns").Update(context.Background(), pod("p", corev1.PodSucceeded), metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	got, err := c.GetPodPolled(context.Background(), "ns", "p")
	if err != nil || got.Status.Phase != corev1.PodSucceeded {
		t.Fatalf("after max age got %v, %v; want the updated phase", got, err)
	}
	if lists.Load() != 2 {
		t.Fatalf("lists = %d, want 2", lists.Load())
	}
}

// A pod created after the snapshot was taken must still be found.
func TestGetPodPolledFallsBackToGetForPodMissingFromSnapshot(t *testing.T) {
	c, gets, _ := countingClient(pod("old", corev1.PodRunning))
	if _, err := c.GetPodPolled(context.Background(), "ns", "old"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Clientset.CoreV1().Pods("ns").Create(context.Background(), pod("new", corev1.PodRunning), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	got, err := c.GetPodPolled(context.Background(), "ns", "new")
	if err != nil || got.Name != "new" {
		t.Fatalf("new pod = %v, %v", got, err)
	}
	if gets.Load() != 1 {
		t.Fatalf("gets = %d, want 1 fallback GET", gets.Load())
	}
}

// A pod that is not there must report NotFound, not a stale success.
func TestGetPodPolledReportsNotFound(t *testing.T) {
	c, _, _ := countingClient()
	_, err := c.GetPodPolled(context.Background(), "ns", "ghost")
	if err == nil {
		t.Fatal("want NotFound")
	}
}

// Replacing a pod under the same name must not be answered from the snapshot
// holding its predecessor.
func TestDeletePodInvalidatesSnapshot(t *testing.T) {
	c, _, lists := countingClient(pod("p", corev1.PodSucceeded))
	if _, err := c.GetPodPolled(context.Background(), "ns", "p"); err != nil {
		t.Fatal(err)
	}
	if err := DeletePod(context.Background(), c, "ns", "p"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Clientset.CoreV1().Pods("ns").Create(context.Background(), pod("p", corev1.PodPending), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	got, err := c.GetPodPolled(context.Background(), "ns", "p")
	if err != nil || got.Status.Phase != corev1.PodPending {
		t.Fatalf("got %v, %v; want the new pod, not its predecessor", got, err)
	}
	if lists.Load() != 2 {
		t.Fatalf("lists = %d, want 2 (snapshot dropped by delete)", lists.Load())
	}
}

// One reset connection must not fail a worker phase that is otherwise fine.
func TestWaitPodFinishedSurvivesTransientAPIErrors(t *testing.T) {
	cs := k8sfake.NewSimpleClientset(pod("p", corev1.PodSucceeded))
	var fails atomic.Int64
	fails.Store(2)
	cs.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		if fails.Add(-1) >= 0 {
			return true, nil, &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
		}
		return false, nil, nil
	})
	old := podSnapshotMaxAge
	podSnapshotMaxAge = 0
	t.Cleanup(func() { podSnapshotMaxAge = old })

	got, err := WaitPodFinished(context.Background(), &Client{Clientset: cs}, "ns", "p", 30*time.Second)
	if err != nil || got.Status.Phase != corev1.PodSucceeded {
		t.Fatalf("got %v, %v; want success after two transient failures", got, err)
	}
}

// A persistent failure still surfaces, after a bounded number of polls.
func TestWaitPodFinishedGivesUpOnPersistentAPIErrors(t *testing.T) {
	cs := k8sfake.NewSimpleClientset()
	var lists atomic.Int64
	cs.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		lists.Add(1)
		return true, nil, apierrors.NewServiceUnavailable("apiserver restarting")
	})
	_, err := WaitPodFinished(context.Background(), &Client{Clientset: cs}, "ns", "p", 60*time.Second)
	if err == nil {
		t.Fatal("want an error")
	}
	if got := lists.Load(); got != maxPollErrors {
		t.Fatalf("polled %d times, want %d", got, maxPollErrors)
	}
}

func TestApplyRateLimits(t *testing.T) {
	cfg := &rest.Config{}
	applyRateLimits(cfg)
	if cfg.QPS != defaultQPS || cfg.Burst != defaultBurst {
		t.Fatalf("qps=%v burst=%v, want %v %v", cfg.QPS, cfg.Burst, float32(defaultQPS), defaultBurst)
	}
	set := &rest.Config{QPS: 7, Burst: 9}
	applyRateLimits(set)
	if set.QPS != 7 || set.Burst != 9 {
		t.Fatalf("explicit limits overridden: qps=%v burst=%v", set.QPS, set.Burst)
	}
}

// Eight callers that find the snapshot expired at the same instant must share
// one LIST while it is in flight, not each start their own.
func TestGetPodPolledSharesInFlightListOnExpiry(t *testing.T) {
	cs := k8sfake.NewSimpleClientset(pod("p", corev1.PodRunning))
	var lists atomic.Int64
	release := make(chan struct{})
	cs.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		lists.Add(1)
		<-release
		return false, nil, nil
	})
	c := &Client{Clientset: cs}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := c.GetPodPolled(context.Background(), "ns", "p"); err != nil {
				t.Error(err)
			}
		}()
	}
	time.Sleep(100 * time.Millisecond) // let every caller reach the shared LIST
	close(release)
	wg.Wait()
	if got := lists.Load(); got != 1 {
		t.Fatalf("lists = %d, want 1 shared by all eight callers", got)
	}
}

// A caller giving up must not fail the callers still waiting on the LIST.
func TestGetPodPolledCancelledCallerDoesNotFailOthers(t *testing.T) {
	cs := k8sfake.NewSimpleClientset(pod("p", corev1.PodRunning))
	release := make(chan struct{})
	cs.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		<-release
		return false, nil, nil
	})
	c := &Client{Clientset: cs}

	quitCtx, quit := context.WithCancel(context.Background())
	first := make(chan error, 1)
	go func() { _, err := c.GetPodPolled(quitCtx, "ns", "p"); first <- err }()
	time.Sleep(50 * time.Millisecond)
	second := make(chan error, 1)
	go func() { _, err := c.GetPodPolled(context.Background(), "ns", "p"); second <- err }()
	time.Sleep(50 * time.Millisecond)

	quit()
	if err := <-first; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled caller err = %v, want context.Canceled", err)
	}
	close(release)
	if err := <-second; err != nil {
		t.Fatalf("surviving caller failed because another gave up: %v", err)
	}
}

// A LIST that started before a pod was replaced must not be stored as the
// current snapshot, or the replaced pod's old state would be served.
func TestGetPodPolledDiscardsListThatRacedAnInvalidation(t *testing.T) {
	cs := k8sfake.NewSimpleClientset(pod("p", corev1.PodSucceeded))
	var lists atomic.Int64
	started, release := make(chan struct{}), make(chan struct{})
	cs.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		if lists.Add(1) == 1 {
			close(started)
			<-release
		}
		return false, nil, nil
	})
	c := &Client{Clientset: cs}

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = c.GetPodPolled(context.Background(), "ns", "p") // returns the pre-replacement pod
	}()
	<-started
	c.snaps.invalidate("ns") // the pod is replaced while that LIST is in flight
	close(release)
	<-done

	if _, err := c.GetPodPolled(context.Background(), "ns", "p"); err != nil {
		t.Fatal(err)
	}
	if got := lists.Load(); got != 2 {
		t.Fatalf("lists = %d, want 2: the raced LIST must not have been cached", got)
	}
}

func TestNamespaceChangesInvalidateSnapshot(t *testing.T) {
	c, _, lists := countingClient(pod("p", corev1.PodRunning))
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		op   func() error
	}{
		{"EnsureNamespace", func() error { return EnsureNamespace(ctx, c, "ns") }},
		{"DeleteNamespace", func() error { return DeleteNamespace(ctx, c, "ns") }},
		{"WaitNamespaceDeleted", func() error { return WaitNamespaceDeleted(ctx, c, "ns", time.Second) }},
	} {
		if _, err := c.GetPodPolled(ctx, "ns", "p"); err != nil { // warm: snapshot is now fresh
			t.Fatal(err)
		}
		_ = tc.op()
		before := lists.Load()
		if _, err := c.GetPodPolled(ctx, "ns", "p"); err != nil {
			t.Fatal(err)
		}
		if got := lists.Load() - before; got != 1 {
			t.Errorf("%s: read after the call made %d LISTs, want 1 (snapshot dropped)", tc.name, got)
		}
	}
}

func TestTransientAPIErrorClassification(t *testing.T) {
	gr := schema.GroupResource{Resource: "pods"}
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"connection reset", &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}, true},
		{"connection refused", &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}, true},
		{"429", apierrors.NewTooManyRequests("slow down", 1), true},
		{"500", apierrors.NewInternalError(errors.New("boom")), true},
		{"503", apierrors.NewServiceUnavailable("down"), true},
		{"server timeout", apierrors.NewServerTimeout(gr, "list", 1), true},
		{"deadline exceeded", context.DeadlineExceeded, true},
		{"401", apierrors.NewUnauthorized("no token"), false},
		{"403", apierrors.NewForbidden(gr, "p", errors.New("denied")), false},
		{"404", apierrors.NewNotFound(gr, "p"), false},
		{"invalid namespace", apierrors.NewBadRequest("invalid namespace"), false},
		{"unknown error", errors.New("something else"), false},
	} {
		if got := transientAPIError(tc.err); got != tc.want {
			t.Errorf("%s: transient = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// A 403 will not fix itself: the wait must fail on the first poll.
func TestWaitPodFinishedFailsImmediatelyOnForbidden(t *testing.T) {
	cs := k8sfake.NewSimpleClientset()
	var lists atomic.Int64
	cs.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		lists.Add(1)
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", errors.New("denied"))
	})
	_, err := WaitPodFinished(context.Background(), &Client{Clientset: cs}, "ns", "p", 60*time.Second)
	if !apierrors.IsForbidden(err) {
		t.Fatalf("err = %v, want Forbidden", err)
	}
	if got := lists.Load(); got != 1 {
		t.Fatalf("polled %d times, want 1", got)
	}
}
