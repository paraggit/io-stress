package workload

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/red-hat-storage/odf-io-stress/pkg/config"
)

func TestDryRunTestSnapshotLifecycle(t *testing.T) {
	cfg := config.NewDefault()
	cfg.Cluster.Depth = 3
	cfg.Cluster.RunLoop = 2
	cfg.Cluster.Prefix = "test-snap"

	out := captureStdout(t, func() {
		if err := DryRunTest(cfg, "snapshot-lifecycle"); err != nil {
			t.Fatalf("DryRunTest snapshot-lifecycle: %v", err)
		}
	})

	// Check loop 1 and loop 2 source PVC and Pod
	if !strings.Contains(out, "test-snap-snap-src-pvc-l1") || !strings.Contains(out, "test-snap-snap-src-pvc-l2") {
		t.Errorf("output missing loop source PVCs:\n%s", out)
	}
	// Check snapshot chain up to depth 3
	if !strings.Contains(out, "test-snap-snap-l1-d1") || !strings.Contains(out, "test-snap-snap-l1-d2") || !strings.Contains(out, "test-snap-snap-l1-d3") {
		t.Errorf("output missing snapshot depth chain:\n%s", out)
	}
	// Check restored PVCs between snapshot levels
	if !strings.Contains(out, "test-snap-snap-pvc-l1-d1") || !strings.Contains(out, "test-snap-snap-pvc-l1-d2") {
		t.Errorf("output missing restored PVCs:\n%s", out)
	}
}

func TestDryRunTestCloneLifecycle(t *testing.T) {
	cfg := config.NewDefault()
	cfg.Cluster.Depth = 4
	cfg.Cluster.RunLoop = 2
	cfg.Cluster.Prefix = "test-clone"

	out := captureStdout(t, func() {
		if err := DryRunTest(cfg, "clone-lifecycle"); err != nil {
			t.Fatalf("DryRunTest clone-lifecycle: %v", err)
		}
	})

	// Check loop 1 and loop 2 source PVC and Pod
	if !strings.Contains(out, "test-clone-clone-src-pvc-l1") || !strings.Contains(out, "test-clone-clone-src-pvc-l2") {
		t.Errorf("output missing clone source PVCs:\n%s", out)
	}
	// Check clone chain up to depth 4
	for d := 1; d <= 4; d++ {
		pvc := "test-clone-clone-pvc-l1-d" + string(rune('0'+d))
		pod := "test-clone-clone-pod-l1-d" + string(rune('0'+d))
		if !strings.Contains(out, pvc) {
			t.Errorf("output missing clone PVC %s:\n%s", pvc, out)
		}
		if !strings.Contains(out, pod) {
			t.Errorf("output missing clone pod %s:\n%s", pod, out)
		}
	}
}

func TestDryRunTestSnapshotLifecycleWithCount(t *testing.T) {
	cfg := config.NewDefault()
	cfg.Cluster.Depth = 2
	cfg.Cluster.RunLoop = 1
	cfg.Cluster.Count = 3
	cfg.Cluster.Prefix = "test-snap-multi"

	out := captureStdout(t, func() {
		if err := DryRunTest(cfg, "snapshot-lifecycle"); err != nil {
			t.Fatalf("DryRunTest snapshot-lifecycle with count: %v", err)
		}
	})

	for c := 1; c <= 3; c++ {
		srcPVC := fmt.Sprintf("test-snap-multi-snap-src-pvc-l1-c%d", c)
		if !strings.Contains(out, srcPVC) {
			t.Errorf("output missing count %d source PVC %s:\n%s", c, srcPVC, out)
		}
		snap1 := fmt.Sprintf("test-snap-multi-snap-l1-c%d-d1", c)
		snap2 := fmt.Sprintf("test-snap-multi-snap-l1-c%d-d2", c)
		if !strings.Contains(out, snap1) || !strings.Contains(out, snap2) {
			t.Errorf("output missing count %d snapshot depth chain (%s, %s):\n%s", c, snap1, snap2, out)
		}
	}
}

func TestDryRunTestCloneLifecycleWithCount(t *testing.T) {
	cfg := config.NewDefault()
	cfg.Cluster.Depth = 2
	cfg.Cluster.RunLoop = 1
	cfg.Cluster.Count = 3
	cfg.Cluster.Prefix = "test-clone-multi"

	out := captureStdout(t, func() {
		if err := DryRunTest(cfg, "clone-lifecycle"); err != nil {
			t.Fatalf("DryRunTest clone-lifecycle with count: %v", err)
		}
	})

	for c := 1; c <= 3; c++ {
		srcPVC := fmt.Sprintf("test-clone-multi-clone-src-pvc-l1-c%d", c)
		if !strings.Contains(out, srcPVC) {
			t.Errorf("output missing count %d source PVC %s:\n%s", c, srcPVC, out)
		}
		clone1 := fmt.Sprintf("test-clone-multi-clone-pvc-l1-c%d-d1", c)
		clone2 := fmt.Sprintf("test-clone-multi-clone-pvc-l1-c%d-d2", c)
		if !strings.Contains(out, clone1) || !strings.Contains(out, clone2) {
			t.Errorf("output missing count %d clone depth chain (%s, %s):\n%s", c, clone1, clone2, out)
		}
	}
}

func captureStdout(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stdout
	os.Stdout = w
	defer func() {
		os.Stdout = old
	}()

	fn()

	_ = w.Close()
	var buf bytes.Buffer
	_, _ = io.Copy(&buf, r)
	_ = r.Close()
	return buf.String()
}
