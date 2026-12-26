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

func TestCollectCephGathersAllSources(t *testing.T) {
	exec := fakeExec(map[string][]byte{
		"rbd ls -p ocs-storagecluster-cephblockpool --format json":                              []byte(`["csi-vol-a"]`),
		"rbd trash ls -p ocs-storagecluster-cephblockpool --format json":                        []byte(`[]`),
		"ceph fs subvolume ls ocs-storagecluster-cephfilesystem --group_name csi --format json": []byte(`[{"name":"csi-vol-b"}]`),
		"rados -p ocs-storagecluster-cephblockpool listomapkeys csi.volumes.default":            []byte("csi.volume.csi-vol-a\n"),
	})
	got := CollectCeph(context.Background(), exec,
		[]string{"ocs-storagecluster-cephblockpool"}, "ocs-storagecluster-cephfilesystem")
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
	got := CollectCeph(context.Background(), failingExec("error opening pool"), []string{"nosuchpool"}, "nofs")
	if len(got.Errors) == 0 {
		t.Error("want the failure recorded")
	}
	if got.RBDImages == nil {
		t.Error("want a usable zero inventory, not nil maps")
	}
}
