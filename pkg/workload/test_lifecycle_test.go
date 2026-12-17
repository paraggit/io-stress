package workload

import (
	"bytes"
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
