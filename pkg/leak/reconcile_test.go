package leak

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

func findingKinds(f []report.Finding) []string {
	out := make([]string, 0, len(f))
	for _, x := range f {
		out = append(out, x.Kind)
	}
	return out
}

func kubeInv(names ...string) *KubeInventory {
	m := map[string]string{}
	for _, n := range names {
		m[n] = "pv-" + n
	}
	return &KubeInventory{Images: m, Drivers: map[string]int{}}
}

func cephInv(pool string, images ...string) *CephInventory {
	return &CephInventory{RBDImages: map[string][]string{pool: images}}
}

func TestReconcileCleanClusterHasNoFindings(t *testing.T) {
	p := Pass{Kube: kubeInv("csi-vol-a"), Ceph: cephInv("rbd", "csi-vol-a")}
	if got := Reconcile(p, p); len(got) != 0 {
		t.Errorf("got %v", got)
	}
}

func TestReconcileReportsImageOrphanedInBothPasses(t *testing.T) {
	p := Pass{Kube: kubeInv("csi-vol-a"), Ceph: cephInv("rbd", "csi-vol-a", "csi-vol-orphan")}
	got := Reconcile(p, p)
	if len(got) != 1 || got[0].Kind != "leak-rbd-image" || got[0].Severity != report.SeverityError {
		t.Fatalf("got %+v", got)
	}
	if got[0].Count != 1 {
		t.Errorf("Count = %d, want 1", got[0].Count)
	}
	if !strings.Contains(got[0].Detail, "csi-vol-orphan") {
		t.Errorf("Detail = %q", got[0].Detail)
	}
}

// Review Focus item 4: another run creating a volume between the two passes
// must not be reported as this run's leak.
func TestReconcileSuppressesImageSeenInOnePassOnly(t *testing.T) {
	first := Pass{Kube: kubeInv("csi-vol-a"), Ceph: cephInv("rbd", "csi-vol-a")}
	second := Pass{Kube: kubeInv("csi-vol-a"), Ceph: cephInv("rbd", "csi-vol-a", "csi-vol-new")}
	if got := Reconcile(first, second); len(got) != 0 {
		t.Errorf("one-pass orphan must be suppressed, got %v", got)
	}
}

func TestReconcileSuppressesImageThatGainedAPVBetweenPasses(t *testing.T) {
	first := Pass{Kube: kubeInv(), Ceph: cephInv("rbd", "csi-vol-racing")}
	second := Pass{Kube: kubeInv("csi-vol-racing"), Ceph: cephInv("rbd", "csi-vol-racing")}
	if got := Reconcile(first, second); len(got) != 0 {
		t.Errorf("got %v", got)
	}
}

func TestReconcileReportsSubvolumeAndOmapOrphans(t *testing.T) {
	ceph := &CephInventory{
		Subvolumes: []string{"csi-vol-fs-a", "csi-vol-fs-orphan"},
		OmapKeys:   map[string][]string{"csi.volumes.default": {"csi.volume.csi-vol-fs-a", "csi.volume.ghost"}},
	}
	p := Pass{Kube: kubeInv("csi-vol-fs-a"), Ceph: ceph}
	kinds := findingKinds(Reconcile(p, p))
	if !slices.Contains(kinds, "leak-subvolume") {
		t.Errorf("kinds = %v", kinds)
	}
	if !slices.Contains(kinds, "leak-omap-key") {
		t.Errorf("kinds = %v", kinds)
	}
}

func TestReconcileReportsTrashedImages(t *testing.T) {
	ceph := &CephInventory{Trash: map[string][]string{"rbd": {"csi-vol-trashed"}}}
	p := Pass{Kube: kubeInv(), Ceph: ceph}
	kinds := findingKinds(Reconcile(p, p))
	if !slices.Contains(kinds, "leak-rbd-trash") {
		t.Errorf("kinds = %v", kinds)
	}
}

// Review Focus item 5: a pool that does not exist is a configuration problem,
// not a leak. It must warn so the run still reports its real result.
func TestReconcileTurnsCephErrorsIntoWarnings(t *testing.T) {
	ceph := &CephInventory{Errors: []string{`rbd ls -p nosuchpool: error opening pool`}}
	p := Pass{Kube: kubeInv(), Ceph: ceph}
	got := Reconcile(p, p)
	if len(got) != 1 || got[0].Kind != "leak-probe-failed" || got[0].Severity != report.SeverityWarn {
		t.Fatalf("a bad pool must warn, not fail: %+v", got)
	}
}

func TestReconcileTruncatesLongDetail(t *testing.T) {
	var images []string
	for i := 0; i < 25; i++ {
		images = append(images, fmt.Sprintf("csi-vol-%02d", i))
	}
	p := Pass{Kube: kubeInv(), Ceph: cephInv("rbd", images...)}
	got := Reconcile(p, p)
	if len(got) != 1 {
		t.Fatalf("got %+v", got)
	}
	if got[0].Count != 25 {
		t.Errorf("Count = %d, want 25", got[0].Count)
	}
	if !strings.Contains(got[0].Detail, "+15 more") {
		t.Errorf("Detail = %q", got[0].Detail)
	}
}
