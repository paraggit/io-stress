package workload

import (
	"context"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/red-hat-storage/odf-io-stress/pkg/config"
	"github.com/red-hat-storage/odf-io-stress/pkg/health"
	"github.com/red-hat-storage/odf-io-stress/pkg/k8s"
	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

func probeFindingKinds(f []report.Finding) []string {
	out := make([]string, 0, len(f))
	for _, x := range f {
		out = append(out, x.Kind)
	}
	return out
}

// clientWithNoToolboxPod is a cluster where rook-ceph-tools is not deployed.
func clientWithNoToolboxPod(t *testing.T) *k8s.Client {
	t.Helper()
	return &k8s.Client{Clientset: k8sfake.NewSimpleClientset()}
}

func TestStartProbesInertWhenDisabled(t *testing.T) {
	cfg := &config.Config{}
	p := startProbes(context.Background(), cfg, nil)
	if got := p.finish(context.Background()); got != nil {
		t.Errorf("disabled probes must produce no findings, got %v", got)
	}
}

// Review Focus item 1: many clusters do not deploy the Rook toolbox. That must
// cost the check, not the run.
func TestFinishWarnsWhenToolboxMissing(t *testing.T) {
	cfg := &config.Config{}
	cfg.Cluster.Checks.HealthGate = true
	cfg.Cluster.Checks.ToolsNS = "openshift-storage"
	p := startProbes(context.Background(), cfg, clientWithNoToolboxPod(t))
	got := p.finish(context.Background())
	if !slices.Contains(probeFindingKinds(got), "probe-failed") {
		t.Errorf("want a probe-failed warning, got %v", got)
	}
	if report.HasError(got) {
		t.Error("a missing toolbox must not fail the run")
	}
}

func TestFinishLeakCheckWarnsWhenToolboxMissing(t *testing.T) {
	cfg := &config.Config{}
	cfg.Cluster.Checks.LeakCheck = true
	cfg.Cluster.Checks.ToolsNS = "openshift-storage"
	p := startProbes(context.Background(), cfg, clientWithNoToolboxPod(t))
	got := p.finish(context.Background())
	if report.HasError(got) {
		t.Errorf("a missing toolbox must not fail the run, got %v", got)
	}
	if !slices.Contains(probeFindingKinds(got), "leak-probe-failed") {
		t.Errorf("want a leak-probe-failed warning, got %v", got)
	}
}

// inventories returns an exec whose rbd listing changes between calls, so a
// test can simulate the backend gaining an orphan while the workload runs.
func scriptedExec(t *testing.T, rbdListings ...string) (health.ExecFunc, *int) {
	t.Helper()
	calls := 0
	return func(_ context.Context, cmd []string) ([]byte, error) {
		joined := strings.Join(cmd, " ")
		switch {
		case strings.HasPrefix(joined, "rbd ls"):
			i := calls
			calls++
			if i >= len(rbdListings) {
				i = len(rbdListings) - 1
			}
			return []byte(rbdListings[i]), nil
		case strings.HasPrefix(joined, "rbd trash ls"):
			return []byte(`[]`), nil
		case strings.HasPrefix(joined, "ceph fs subvolume ls"):
			return []byte(`[]`), nil
		case strings.HasPrefix(joined, "rados"):
			return []byte(""), nil
		case strings.HasPrefix(joined, "ceph status"):
			return []byte(`{"health":{"status":"HEALTH_OK","checks":{}},"pgmap":{"num_pgs":0,"pgs_by_state":[]},"osdmap":{},"quorum":[0,1,2],"fsmap":{"up":1}}`), nil
		}
		return []byte(""), nil
	}, &calls
}

// The whole point of the leak check: a backend object this run stranded must
// be reported. Both confirmation passes therefore have to happen *after* the
// workload — if one is taken before it, the orphan is absent from it and the
// two-pass rule suppresses the finding.
func TestLeakCheckReportsAnOrphanCreatedDuringTheRun(t *testing.T) {
	exec, _ := scriptedExec(t,
		`[]`,                 // baseline, before the workload
		`["csi-vol-leaked"]`, // confirmation pass 1
		`["csi-vol-leaked"]`, // confirmation pass 2
	)
	p := newProbeSession(testChecksConfig(), emptyKubeClient(t), exec)
	p.baselinePass(context.Background())
	got := p.finish(context.Background())
	if !report.HasError(got) {
		t.Fatalf("an image this run stranded must fail the run, got %+v", got)
	}
	if !slices.Contains(probeFindingKinds(got), "leak-rbd-image") {
		t.Errorf("kinds = %v", probeFindingKinds(got))
	}
}

// The mirror case: an orphan that was already there is the cluster's problem,
// not this run's.
func TestLeakCheckDoesNotFailOnAnInheritedOrphan(t *testing.T) {
	exec, _ := scriptedExec(t, `["csi-vol-old"]`, `["csi-vol-old"]`, `["csi-vol-old"]`)
	p := newProbeSession(testChecksConfig(), emptyKubeClient(t), exec)
	p.baselinePass(context.Background())
	got := p.finish(context.Background())
	if report.HasError(got) {
		t.Fatalf("a pre-existing orphan must not fail the run, got %+v", got)
	}
}

func testChecksConfig() *config.Config {
	cfg := config.NewDefault()
	cfg.Cluster.Checks.HealthGate = true
	cfg.Cluster.Checks.LeakCheck = true
	cfg.Cluster.Checks.ToolsNS = "openshift-storage"
	cfg.Cluster.Checks.ConfirmDelay = config.Duration(0)
	return cfg
}

func emptyKubeClient(t *testing.T) *k8s.Client {
	t.Helper()
	sch := runtime.NewScheme()
	kinds := map[schema.GroupVersionResource]string{
		{Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshotcontents"}: "VolumeSnapshotContentList",
	}
	return &k8s.Client{
		Clientset: k8sfake.NewSimpleClientset(),
		Dynamic:   dynamicfake.NewSimpleDynamicClientWithCustomListKinds(sch, kinds),
	}
}

// With --leak-check on the FIO path the leak passes run after cleanup, so the
// split must be taken exactly when the check has a toolbox to use.
func TestSplitsAtCleanupNeedsLeakCheckAndAToolbox(t *testing.T) {
	exec, _ := scriptedExec(t, `[]`)
	cases := map[string]struct {
		s    *probeSession
		want bool
	}{
		"nil session":            {nil, false},
		"inert":                  {&probeSession{}, false},
		"health gate only":       {&probeSession{healthGate: true, exec: exec}, false},
		"leak check, no toolbox": {&probeSession{leakCheck: true}, false},
		"leak check + toolbox":   {&probeSession{leakCheck: true, exec: exec}, true},
	}
	for name, c := range cases {
		if got := c.s.splitsAtCleanup(); got != c.want {
			t.Errorf("%s: splitsAtCleanup = %v, want %v", name, got, c.want)
		}
	}
}

// An image that only appears after cleanup is a teardown leak. It must be
// invisible to finishHealth and found by finishLeak, which is what lets the
// FIO path catch a PVC or snapshot delete that strands a backend object.
func TestFinishLeakCatchesWhatCleanupStranded(t *testing.T) {
	exec, _ := scriptedExec(t,
		`[]`,                 // baseline, before the workload
		`["csi-vol-leaked"]`, // post-cleanup pass 1
		`["csi-vol-leaked"]`, // post-cleanup pass 2
	)
	p := newProbeSession(testChecksConfig(), emptyKubeClient(t), exec)
	p.baselinePass(context.Background())

	if report.HasError(p.finishHealth(context.Background())) {
		t.Fatal("the health half must not run leak passes")
	}
	got := p.finishLeak(context.Background())
	if !slices.Contains(probeFindingKinds(got), "leak-rbd-image") {
		t.Fatalf("kinds = %v", probeFindingKinds(got))
	}
}
