package leak

import (
	"context"
	"fmt"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/red-hat-storage/odf-io-stress/pkg/k8s"
)

// ceph-csi name prefixes. A volumeHandle's UUID becomes "csi-vol-<uuid>" for
// a volume and "csi-snap-<uuid>" for a snapshot, which is what rbd(1) and
// "ceph fs subvolume ls" report.
const (
	PrefixVolume   = "csi-vol-"
	PrefixSnapshot = "csi-snap-"
)

var snapshotContentGVR = schema.GroupVersionResource{
	Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshotcontents",
}

// CephCSIDriverSuffixes identify the ceph-csi provisioners.
//
// Matching by suffix rather than by "<namespace>.rbd.csi.ceph.com" matters:
// the driver's prefix is the namespace ODF was *installed* into, which is not
// always the namespace the toolbox runs in, and a guess that misses makes
// every Ceph object look orphaned.
var CephCSIDriverSuffixes = []string{".rbd.csi.ceph.com", ".cephfs.csi.ceph.com"}

// KubeInventory is every backend object name Kubernetes believes should exist.
type KubeInventory struct {
	// Images maps an expected backend name to the Kubernetes object that owns
	// it, so a finding can say which PV a name belongs to.
	Images map[string]string
	// Owners is the set of owning object names — PV and VolumeSnapshotContent
	// names. ceph-csi's journal keys its omap by request name (the PV name),
	// not by image name, so this is the side omap keys are matched against.
	Owners map[string]bool
	// Drivers counts PVs per CSI driver, including drivers that were skipped.
	// It is diagnostic: an unexpectedly empty Images with a populated Drivers
	// means the driver list was wrong, not that everything leaked.
	Drivers map[string]int
}

// CollectKube lists every PV in the cluster and every VolumeSnapshotContent,
// and maps the ones belonging to drivers to the backend names they should own.
//
// The scope is deliberately cluster-wide rather than namespace-scoped: an
// image is only an orphan if *no* PV anywhere claims it, and a namespaced view
// would report every other tenant's volumes as leaks.
// driverSuffixes are matched against spec.csi.driver; pass
// CephCSIDriverSuffixes unless you are narrowing the scan deliberately.
func CollectKube(ctx context.Context, c *k8s.Client, driverSuffixes []string) (*KubeInventory, error) {
	if c == nil || c.Clientset == nil {
		return nil, fmt.Errorf("kubernetes client not configured")
	}
	inv := &KubeInventory{
		Images:  map[string]string{},
		Owners:  map[string]bool{},
		Drivers: map[string]int{},
	}

	pvs, err := c.Clientset.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list persistentvolumes: %w", err)
	}
	for i := range pvs.Items {
		pv := &pvs.Items[i]
		csi := pv.Spec.CSI
		if csi == nil {
			continue
		}
		inv.Drivers[csi.Driver]++
		if !matchesDriver(csi.Driver, driverSuffixes) || csi.VolumeHandle == "" {
			continue
		}
		inv.Images[k8s.RBDImageNameFromHandle(csi.VolumeHandle, PrefixVolume)] = pv.Name
		inv.Owners[pv.Name] = true
	}

	// A cluster without the snapshot CRDs still has reconcilable PVs, so a
	// failed listing costs the snapshot side rather than the whole check.
	if c.Dynamic != nil {
		contents, err := c.Dynamic.Resource(snapshotContentGVR).List(ctx, metav1.ListOptions{})
		if err != nil {
			return inv, nil
		}
		for i := range contents.Items {
			name, handle, driver := snapshotContentFields(&contents.Items[i])
			if handle == "" {
				continue
			}
			inv.Drivers[driver]++
			if !matchesDriver(driver, driverSuffixes) {
				continue
			}
			inv.Images[k8s.RBDImageNameFromHandle(handle, PrefixSnapshot)] = name
			inv.Owners[name] = true
		}
	}
	return inv, nil
}

func matchesDriver(driver string, suffixes []string) bool {
	for _, s := range suffixes {
		if driver == s || strings.HasSuffix(driver, s) {
			return true
		}
	}
	return false
}

func snapshotContentFields(u *unstructured.Unstructured) (name, handle, driver string) {
	name = u.GetName()
	driver, _, _ = unstructured.NestedString(u.Object, "spec", "driver")
	handle, _, _ = unstructured.NestedString(u.Object, "status", "snapshotHandle")
	return name, handle, driver
}
