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
	return &KubeInventory{Images: m, Owners: ownersOf(names), Drivers: map[string]int{}}
}

func cephInv(pool string, images ...string) *CephInventory {
	return &CephInventory{RBDImages: map[string][]string{pool: images}}
}

func TestReconcileCleanClusterHasNoFindings(t *testing.T) {
	p := Pass{Kube: kubeInv("csi-vol-a"), Ceph: cephInv("rbd", "csi-vol-a")}
	if got := Reconcile(nil, p, p); len(got) != 0 {
		t.Errorf("got %v", got)
	}
}

func TestReconcileReportsImageOrphanedInBothPasses(t *testing.T) {
	p := Pass{Kube: kubeInv("csi-vol-a"), Ceph: cephInv("rbd", "csi-vol-a", "csi-vol-orphan")}
	got := Reconcile(nil, p, p)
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
	if got := Reconcile(nil, first, second); len(got) != 0 {
		t.Errorf("one-pass orphan must be suppressed, got %v", got)
	}
}

func TestReconcileSuppressesImageThatGainedAPVBetweenPasses(t *testing.T) {
	first := Pass{Kube: kubeInv(), Ceph: cephInv("rbd", "csi-vol-racing")}
	second := Pass{Kube: kubeInv("csi-vol-racing"), Ceph: cephInv("rbd", "csi-vol-racing")}
	if got := Reconcile(nil, first, second); len(got) != 0 {
		t.Errorf("got %v", got)
	}
}

func TestReconcileReportsSubvolumeAndOmapOrphans(t *testing.T) {
	ceph := &CephInventory{
		Subvolumes: []string{"csi-vol-fs-a", "csi-vol-fs-orphan"},
		OmapKeys:   map[string][]string{"csi.volumes.default": {"csi.volume.csi-vol-fs-a", "csi.volume.ghost"}},
	}
	p := Pass{Kube: kubeInv("csi-vol-fs-a"), Ceph: ceph}
	kinds := findingKinds(Reconcile(nil, p, p))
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
	kinds := findingKinds(Reconcile(nil, p, p))
	if !slices.Contains(kinds, "leak-rbd-trash") {
		t.Errorf("kinds = %v", kinds)
	}
}

// Review Focus item 5: a pool that does not exist is a configuration problem,
// not a leak. It must warn so the run still reports its real result.
func TestReconcileTurnsCephErrorsIntoWarnings(t *testing.T) {
	ceph := &CephInventory{Errors: []string{`rbd ls -p nosuchpool: error opening pool`}}
	p := Pass{Kube: kubeInv(), Ceph: ceph}
	got := Reconcile(nil, p, p)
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
	got := Reconcile(nil, p, p)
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

// ceph-csi's journal keys the csi.volumes.default omap by *request name* —
// the PV name, "csi.volume.pvc-<uid>" — not by the backend image name. The
// previous suffix match against csi-vol-<uuid> never matched, so every PVC in
// the cluster was reported as a leaked omap key.
func TestReconcileMatchesRealCephCSIOmapKeys(t *testing.T) {
	kube := &KubeInventory{
		Images:  map[string]string{"csi-vol-ef74f016-eefd-4363-b119-734ee1843795": "pvc-0b4e50e2-aaaa-bbbb-cccc-ddddeeeeffff"},
		Owners:  map[string]bool{"pvc-0b4e50e2-aaaa-bbbb-cccc-ddddeeeeffff": true},
		Drivers: map[string]int{},
	}
	ceph := &CephInventory{
		OmapKeys: map[string][]string{"csi.volumes.default": {"csi.volume.pvc-0b4e50e2-aaaa-bbbb-cccc-ddddeeeeffff"}},
	}
	p := Pass{Kube: kube, Ceph: ceph}
	if got := Reconcile(nil, p, p); len(got) != 0 {
		t.Errorf("a key owned by a live PV is not a leak: %+v", got)
	}
}

func TestReconcileReportsUnownedOmapKey(t *testing.T) {
	kube := &KubeInventory{Images: map[string]string{}, Owners: map[string]bool{}, Drivers: map[string]int{}}
	ceph := &CephInventory{
		OmapKeys: map[string][]string{"csi.volumes.default": {"csi.volume.pvc-ghost"}},
	}
	p := Pass{Kube: kube, Ceph: ceph}
	kinds := findingKinds(Reconcile(nil, p, p))
	if !slices.Contains(kinds, "leak-omap-key") {
		t.Errorf("kinds = %v", kinds)
	}
}

// A CollectKube failure leaves Kube nil. Treating that as "Kubernetes owns
// nothing" would report the entire Ceph backend as leaked.
func TestReconcileWithoutKubeInventoryReportsNoOrphans(t *testing.T) {
	p := Pass{Kube: nil, Ceph: cephInv("rbd", "csi-vol-a", "csi-vol-b")}
	got := Reconcile(nil, p, p)
	if report.HasError(got) {
		t.Fatalf("a missing Kubernetes inventory must not accuse the backend: %+v", got)
	}
	if !slices.Contains(findingKinds(got), "leak-probe-failed") {
		t.Errorf("want a warning explaining the check could not run, got %v", got)
	}
}

// Review Focus item 6 (reviewer): a wrong CSI driver list yields an empty
// Images while Ceph is full. That must warn, not report everything as leaked.
func TestReconcileEmptyImagesAgainstFullBackendWarns(t *testing.T) {
	kube := &KubeInventory{
		Images:  map[string]string{},
		Owners:  map[string]bool{},
		Drivers: map[string]int{"openshift-storage.rbd.csi.ceph.com": 12},
	}
	p := Pass{Kube: kube, Ceph: cephInv("rbd", "csi-vol-a", "csi-vol-b")}
	got := Reconcile(nil, p, p)
	if report.HasError(got) {
		t.Fatalf("12 ceph PVs but no mapped images means the driver list is wrong: %+v", got)
	}
	if !slices.Contains(findingKinds(got), "leak-probe-failed") {
		t.Errorf("want a warning naming the skipped drivers, got %v", got)
	}
}

// An image is in the trash *because* its PV is gone, and ceph-csi purges
// asynchronously, so a trash entry is never an error on its own.
func TestReconcileTrashIsOnlyAWarning(t *testing.T) {
	ceph := &CephInventory{Trash: map[string][]string{"rbd": {"csi-vol-trashed"}}}
	p := Pass{Kube: kubeInv("csi-vol-live"), Ceph: ceph}
	got := Reconcile(nil, p, p)
	if report.HasError(got) {
		t.Errorf("a deferred trash purge must not fail the run: %+v", got)
	}
}

// Orphans the run inherited are reported, but as a warning: the attribution
// rule is the same one the health gate applies to a pre-existing HEALTH_WARN.
func TestReconcileInheritedOrphanIsOnlyAWarning(t *testing.T) {
	baseline := Pass{Kube: kubeInv("csi-vol-a"), Ceph: cephInv("rbd", "csi-vol-a", "csi-vol-old")}
	p := Pass{Kube: kubeInv("csi-vol-a"), Ceph: cephInv("rbd", "csi-vol-a", "csi-vol-old")}
	got := Reconcile(&baseline, p, p)
	if report.HasError(got) {
		t.Fatalf("an orphan that predates the run is not this run's leak: %+v", got)
	}
	if len(got) == 0 {
		t.Error("it should still be visible as a warning")
	}
}

func TestReconcileNewOrphanIsAnErrorEvenWithABaseline(t *testing.T) {
	baseline := Pass{Kube: kubeInv("csi-vol-a"), Ceph: cephInv("rbd", "csi-vol-a")}
	p := Pass{Kube: kubeInv("csi-vol-a"), Ceph: cephInv("rbd", "csi-vol-a", "csi-vol-leaked")}
	got := Reconcile(&baseline, p, p)
	if !report.HasError(got) {
		t.Fatalf("an orphan this run created must fail it: %+v", got)
	}
}

func ownersOf(names []string) map[string]bool {
	m := map[string]bool{}
	for _, n := range names {
		m["pv-"+n] = true
	}
	return m
}

// ceph-csi names a CephFS subvolume snapshot csi-snap-<uuid>, the same name
// CollectKube derives from a VolumeSnapshotContent handle.
func TestReconcileReportsOrphanedSubvolumeSnapshot(t *testing.T) {
	ceph := &CephInventory{
		Subvolumes:         []string{"csi-vol-a"},
		SubvolumeSnapshots: map[string][]string{"csi-vol-a": {"csi-snap-live", "csi-snap-orphan"}},
	}
	kube := &KubeInventory{
		Images:  map[string]string{"csi-vol-a": "pv-a", "csi-snap-live": "snapcontent-live"},
		Owners:  map[string]bool{"pv-a": true, "snapcontent-live": true},
		Drivers: map[string]int{},
	}
	p := Pass{Kube: kube, Ceph: ceph}
	got := Reconcile(nil, p, p)
	if !slices.Contains(findingKinds(got), "leak-subvolume-snapshot") {
		t.Fatalf("kinds = %v", findingKinds(got))
	}
	for _, f := range got {
		if f.Kind == "leak-subvolume-snapshot" && !strings.Contains(f.Detail, "csi-snap-orphan") {
			t.Errorf("Detail must name the orphan and not the live snapshot: %q", f.Detail)
		}
	}
}

// csi-snapshotter calls CreateSnapshot with name "snapshot-<uid>" while the
// VolumeSnapshotContent is named "snapcontent-<uid>", so the journal key and
// the Kubernetes object name differ by prefix only.
func TestReconcileMatchesSnapshotJournalKeyAgainstItsContent(t *testing.T) {
	kube := &KubeInventory{
		Images:  map[string]string{"csi-snap-x": "snapcontent-0b4e50e2-1111-2222-3333-444455556666"},
		Owners:  map[string]bool{"snapcontent-0b4e50e2-1111-2222-3333-444455556666": true},
		Drivers: map[string]int{},
	}
	ceph := &CephInventory{
		OmapKeys: map[string][]string{
			"csi.snaps.default": {"csi.snap.snapshot-0b4e50e2-1111-2222-3333-444455556666"},
		},
	}
	p := Pass{Kube: kube, Ceph: ceph}
	if got := Reconcile(nil, p, p); len(got) != 0 {
		t.Errorf("a journal key owned by a live VolumeSnapshotContent is not a leak: %+v", got)
	}
}

// The csi.snap. journal prefix is inferred, not validated against a live
// cluster, so an unmatched key warns rather than failing the run.
func TestReconcileUnownedSnapshotJournalKeyIsOnlyAWarning(t *testing.T) {
	kube := &KubeInventory{Images: map[string]string{}, Owners: map[string]bool{}, Drivers: map[string]int{}}
	ceph := &CephInventory{
		OmapKeys: map[string][]string{"csi.snaps.default": {"csi.snap.snapshot-ghost"}},
	}
	p := Pass{Kube: kube, Ceph: ceph}
	got := Reconcile(nil, p, p)
	if report.HasError(got) {
		t.Fatalf("an inferred key format must not fail the run: %+v", got)
	}
	if !slices.Contains(findingKinds(got), "leak-snap-omap-key") {
		t.Errorf("kinds = %v", findingKinds(got))
	}
}

// ceph-csi parents every clone and snapshot restore on "<image>-temp". While
// the PV for <image> exists the temp image is accounted for; reporting it as a
// leak was a false accusation (it failed a run whose clone was still live).
func TestReconcileTempImageOfALiveVolumeIsNotALeak(t *testing.T) {
	p := Pass{Kube: kubeInv("csi-vol-a"), Ceph: cephInv("rbd", "csi-vol-a", "csi-vol-a-temp")}
	if got := Reconcile(nil, p, p); len(got) != 0 {
		t.Errorf("a live clone's temp parent must not be reported, got %v", got)
	}
}

// Once the PV is gone nothing owns the temp image, so it is a real leak.
func TestReconcileTempImageOfADeletedVolumeIsALeak(t *testing.T) {
	p := Pass{Kube: kubeInv("csi-vol-other"), Ceph: cephInv("rbd", "csi-vol-a-temp")}
	got := Reconcile(nil, p, p)
	if !slices.Contains(findingKinds(got), "leak-rbd-image") || !report.HasError(got) {
		t.Errorf("an unowned temp image must be a leak, got %v", got)
	}
}
