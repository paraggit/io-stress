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

func TestDryRunTestSnapshotInFlightIO(t *testing.T) {
	cfg := config.NewDefault()
	cfg.Cluster.RunLoop = 1
	cfg.Cluster.Count = 2
	cfg.Cluster.Prefix = "test-inflight"

	out := captureStdout(t, func() {
		if err := DryRunTest(cfg, "snapshot-inflight-io"); err != nil {
			t.Fatalf("DryRunTest snapshot-inflight-io: %v", err)
		}
	})

	if !strings.Contains(out, "test-inflight-inflight-src-pvc-l1-c1") || !strings.Contains(out, "test-inflight-inflight-snap-l1-c1") || !strings.Contains(out, "test-inflight-inflight-restore-pvc-l1-c1") {
		t.Errorf("output missing inflight snapshot manifests:\n%s", out)
	}
}

func TestDryRunTestCloneExpandLifecycle(t *testing.T) {
	cfg := config.NewDefault()
	cfg.Cluster.Depth = 2
	cfg.Cluster.RunLoop = 1
	cfg.Cluster.Count = 2
	cfg.Cluster.ExpandFactor = 2
	cfg.Cluster.Prefix = "test-expand"

	out := captureStdout(t, func() {
		if err := DryRunTest(cfg, "clone-expand-lifecycle"); err != nil {
			t.Fatalf("DryRunTest clone-expand-lifecycle: %v", err)
		}
	})

	if !strings.Contains(out, "test-expand-expand-src-pvc-l1-c1") || !strings.Contains(out, "test-expand-expand-clone-pvc-l1-c1-d1") || !strings.Contains(out, "test-expand-expand-clone-pvc-l1-c1-d2") {
		t.Errorf("output missing clone expand manifests:\n%s", out)
	}
}

func TestDryRunTestCloneFlattenStress(t *testing.T) {
	cfg := config.NewDefault()
	cfg.Cluster.Depth = 3
	cfg.Cluster.RunLoop = 1
	cfg.Cluster.Count = 1
	cfg.Cluster.Prefix = "test-flatten"

	out := captureStdout(t, func() {
		if err := DryRunTest(cfg, "clone-flatten-stress"); err != nil {
			t.Fatalf("DryRunTest clone-flatten-stress: %v", err)
		}
	})

	if !strings.Contains(out, "test-flatten-flat-src-pvc-l1-c1") || !strings.Contains(out, "test-flatten-flat-leaf-pvc-l1-c1") {
		t.Errorf("output missing clone flatten manifests:\n%s", out)
	}
}

func TestDryRunTestSnapshotForkLifecycle(t *testing.T) {
	cfg := config.NewDefault()
	cfg.Cluster.RunLoop = 1
	cfg.Cluster.Count = 2
	cfg.Cluster.Prefix = "test-fork"

	out := captureStdout(t, func() {
		if err := DryRunTest(cfg, "snapshot-fork-lifecycle"); err != nil {
			t.Fatalf("DryRunTest snapshot-fork-lifecycle: %v", err)
		}
	})

	if !strings.Contains(out, "test-fork-fork-snap-a-l1-c1") || !strings.Contains(out, "test-fork-fork-snap-b-l1-c1") || !strings.Contains(out, "test-fork-fork-clone-a-pvc-l1-c1") || !strings.Contains(out, "test-fork-fork-clone-b-pvc-l1-c1") {
		t.Errorf("output missing snapshot fork manifests:\n%s", out)
	}
}

func TestDryRunTestBlockLifecycle(t *testing.T) {
	cfg := config.NewDefault()
	cfg.Cluster.Depth = 2
	cfg.Cluster.RunLoop = 1
	cfg.Cluster.Count = 1
	cfg.Cluster.Prefix = "test-block"

	out := captureStdout(t, func() {
		if err := DryRunTest(cfg, "block-lifecycle"); err != nil {
			t.Fatalf("DryRunTest block-lifecycle: %v", err)
		}
	})

	if !strings.Contains(out, "test-block-block-src-pvc-l1-c1") || !strings.Contains(out, "test-block-block-clone-pvc-l1-c1-d1") || !strings.Contains(out, "volumeMode: Block") {
		t.Errorf("output missing block lifecycle manifests:\n%s", out)
	}
}

func TestDryRunTestSnapshotBurstStorm(t *testing.T) {
	cfg := config.NewDefault()
	cfg.Cluster.RunLoop = 1
	cfg.Cluster.Count = 1
	cfg.Cluster.Prefix = "test-burst"

	out := captureStdout(t, func() {
		if err := DryRunTest(cfg, "snapshot-burst-storm"); err != nil {
			t.Fatalf("DryRunTest snapshot-burst-storm: %v", err)
		}
	})

	if !strings.Contains(out, "test-burst-burst-src-pvc-l1-c1") || !strings.Contains(out, "test-burst-burst-snap-l1-c1-b1") || !strings.Contains(out, "test-burst-burst-snap-l1-c1-b10") || !strings.Contains(out, "test-burst-burst-verify-pvc-l1-c1") {
		t.Errorf("output missing snapshot burst storm manifests:\n%s", out)
	}
}

func TestDryRunTestCephFSRWXLifecycle(t *testing.T) {
	cfg := config.NewDefault()
	cfg.Cluster.RunLoop = 1
	cfg.Cluster.Count = 1
	cfg.Cluster.Prefix = "test-rwx"

	out := captureStdout(t, func() {
		if err := DryRunTest(cfg, "cephfs-rwx-lifecycle"); err != nil {
			t.Fatalf("DryRunTest cephfs-rwx-lifecycle: %v", err)
		}
	})

	if !strings.Contains(out, "test-rwx-rwx-src-pvc-l1-c1") || !strings.Contains(out, "ReadWriteMany") || !strings.Contains(out, "test-rwx-rwx-snap-l1-c1") || !strings.Contains(out, "test-rwx-rwx-clone-pvc-l1-c1") {
		t.Errorf("output missing cephfs rwx manifests:\n%s", out)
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
