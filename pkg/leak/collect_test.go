package leak

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/red-hat-storage/odf-io-stress/pkg/health"
)

func fakeExec(responses map[string][]byte) health.ExecFunc {
	return func(_ context.Context, cmd []string) ([]byte, error) {
		key := strings.Join(cmd, " ")
		out, ok := responses[key]
		if !ok {
			return nil, fmt.Errorf("unexpected command %q", key)
		}
		return out, nil
	}
}

func failingExec(msg string) health.ExecFunc {
	return func(_ context.Context, cmd []string) ([]byte, error) {
		return nil, fmt.Errorf("%s: %s", strings.Join(cmd, " "), msg)
	}
}

// journalKey is the fakeExec key for the journal-object discovery command.
func journalKey(pool, ns string) string {
	return strings.Join(listJournalObjectsCmd(pool, ns), " ")
}

func TestCollectCephGathersAllSources(t *testing.T) {
	exec := fakeExec(map[string][]byte{
		"rbd ls -p ocs-storagecluster-cephblockpool --format json":                                                 []byte(`["csi-vol-a"]`),
		"rbd trash ls -p ocs-storagecluster-cephblockpool --format json":                                           []byte(`[]`),
		"ceph fs subvolume ls ocs-storagecluster-cephfilesystem --group_name csi --format json":                    []byte(`[{"name":"csi-vol-b"}]`),
		journalKey("ocs-storagecluster-cephblockpool", ""):                                                         []byte("csi.volumes.default\n"),
		"rados -p ocs-storagecluster-cephblockpool listomapkeys csi.volumes.default":                               []byte("csi.volume.csi-vol-a\n"),
		"ceph fs subvolume snapshot ls ocs-storagecluster-cephfilesystem csi-vol-b --group_name csi --format json": []byte(`[]`),
	})
	got := CollectCeph(context.Background(), exec,
		[]string{"ocs-storagecluster-cephblockpool"}, "ocs-storagecluster-cephfilesystem", "")
	if len(got.Errors) != 0 {
		t.Fatalf("Errors = %v", got.Errors)
	}
	if !slices.Equal(got.RBDImages["ocs-storagecluster-cephblockpool"], []string{"csi-vol-a"}) {
		t.Errorf("%v", got.RBDImages)
	}
	if !slices.Equal(got.Subvolumes, []string{"csi-vol-b"}) {
		t.Errorf("%v", got.Subvolumes)
	}
}

// Review Focus item 5.
func TestCollectCephRecordsPerCommandFailures(t *testing.T) {
	got := CollectCeph(context.Background(), failingExec("error opening pool"), []string{"nosuchpool"}, "nofs", "")
	if len(got.Errors) == 0 {
		t.Error("want the failure recorded")
	}
	if got.RBDImages == nil {
		t.Error("want a usable zero inventory, not nil maps")
	}
}

func TestCollectCephListsSubvolumeSnapshots(t *testing.T) {
	exec := fakeExec(map[string][]byte{
		"rbd ls -p pool --format json":                                               []byte(`[]`),
		"rbd trash ls -p pool --format json":                                         []byte(`[]`),
		journalKey("pool", ""):                                                       []byte("csi.snaps.default\n"),
		"rados -p pool listomapkeys csi.snaps.default":                               []byte("csi.snap.snapshot-abc\n"),
		"ceph fs subvolume ls fs1 --group_name csi --format json":                    []byte(`[{"name":"csi-vol-a"}]`),
		"ceph fs subvolume snapshot ls fs1 csi-vol-a --group_name csi --format json": []byte(`[{"name":"csi-snap-s1"}]`),
	})
	got := CollectCeph(context.Background(), exec, []string{"pool"}, "fs1", "")
	if len(got.Errors) != 0 {
		t.Fatalf("Errors = %v", got.Errors)
	}
	if !slices.Equal(got.SubvolumeSnapshots["csi-vol-a"], []string{"csi-snap-s1"}) {
		t.Errorf("SubvolumeSnapshots = %v", got.SubvolumeSnapshots)
	}
	if !slices.Equal(got.OmapKeys["csi.snaps.default"], []string{"csi.snap.snapshot-abc"}) {
		t.Errorf("snap omap = %v", got.OmapKeys)
	}
}

// A filesystem with no subvolumes must not issue a snapshot listing at all.
func TestCollectCephSkipsSnapshotListingWithoutSubvolumes(t *testing.T) {
	exec := fakeExec(map[string][]byte{
		"rbd ls -p pool --format json":                            []byte(`[]`),
		"rbd trash ls -p pool --format json":                      []byte(`[]`),
		journalKey("pool", ""):                                    []byte(""),
		"ceph fs subvolume ls fs1 --group_name csi --format json": []byte(`[]`),
	})
	got := CollectCeph(context.Background(), exec, []string{"pool"}, "fs1", "")
	if len(got.Errors) != 0 {
		t.Fatalf("an empty filesystem must not error: %v", got.Errors)
	}
}

// This ceph-csi shards its journal (csi.volumes.default.0 ... .N) and never
// creates the unsharded name, so listing the base name failed with ENOENT and
// the omap checks covered nothing. Every shard must be found and merged under
// the base name the reconciler keys on. Verified against a live ODF cluster.
func TestCollectCephMergesShardedJournal(t *testing.T) {
	exec := fakeExec(map[string][]byte{
		"rbd ls -p pool --format json":       []byte(`[]`),
		"rbd trash ls -p pool --format json": []byte(`[]`),
		journalKey("pool", ""): []byte(
			"csi.volumes.default.0\ncsi.volumes.default.2\ncsi.volumes.default.10\ncsi.snaps.default.5\n"),
		"rados -p pool listomapkeys csi.volumes.default.0":  []byte(""),
		"rados -p pool listomapkeys csi.volumes.default.2":  []byte("csi.volume.pvc-a\n"),
		"rados -p pool listomapkeys csi.volumes.default.10": []byte("csi.volume.pvc-b\n"),
		"rados -p pool listomapkeys csi.snaps.default.5":    []byte("csi.snap.snapshot-x\n"),
	})
	got := CollectCeph(context.Background(), exec, []string{"pool"}, "", "")
	if len(got.Errors) != 0 {
		t.Fatalf("Errors = %v", got.Errors)
	}
	vols := slices.Clone(got.OmapKeys["csi.volumes.default"])
	slices.Sort(vols)
	if !slices.Equal(vols, []string{"csi.volume.pvc-a", "csi.volume.pvc-b"}) {
		t.Errorf("volume journal = %v", got.OmapKeys)
	}
	if !slices.Equal(got.OmapKeys["csi.snaps.default"], []string{"csi.snap.snapshot-x"}) {
		t.Errorf("snap journal = %v", got.OmapKeys)
	}
}

// A pool with no journal at all is a normal cluster shape, not a failure.
func TestCollectCephPoolWithoutJournalIsNotAnError(t *testing.T) {
	exec := fakeExec(map[string][]byte{
		"rbd ls -p pool --format json":       []byte(`[]`),
		"rbd trash ls -p pool --format json": []byte(`[]`),
		journalKey("pool", ""):               []byte(""),
	})
	if got := CollectCeph(context.Background(), exec, []string{"pool"}, "", ""); len(got.Errors) != 0 {
		t.Fatalf("Errors = %v", got.Errors)
	}
}

// ceph-csi can also keep its RBD journal in a RADOS namespace; -N must reach
// both the discovery and the per-object listing.
func TestCollectCephPassesRadosNamespace(t *testing.T) {
	exec := fakeExec(map[string][]byte{
		"rbd ls -p pool --format json":                          []byte(`[]`),
		"rbd trash ls -p pool --format json":                    []byte(`[]`),
		journalKey("pool", "csi"):                               []byte("csi.volumes.default\n"),
		"rados -p pool -N csi listomapkeys csi.volumes.default": []byte("csi.volume.pvc-a\n"),
	})
	got := CollectCeph(context.Background(), exec, []string{"pool"}, "", "csi")
	if len(got.Errors) != 0 {
		t.Fatalf("Errors = %v", got.Errors)
	}
	if !slices.Equal(got.OmapKeys["csi.volumes.default"], []string{"csi.volume.pvc-a"}) {
		t.Errorf("omap = %v", got.OmapKeys)
	}
}
