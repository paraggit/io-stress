package workload

import (
	"context"
	"slices"
	"testing"

	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/red-hat-storage/odf-io-stress/pkg/config"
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
