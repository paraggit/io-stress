package leak

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/red-hat-storage/odf-io-stress/pkg/k8s"
)

const rbdDriver = "openshift-storage.rbd.csi.ceph.com"

var leakDriverSuffixes = CephCSIDriverSuffixes

func kubeTestClient(t *testing.T, pvs []*corev1.PersistentVolume, contents []*unstructured.Unstructured) *k8s.Client {
	t.Helper()
	sch := runtime.NewScheme()
	kinds := map[schema.GroupVersionResource]string{
		snapshotContentGVR: "VolumeSnapshotContentList",
	}
	dynArgs := make([]runtime.Object, 0, len(contents))
	for _, c := range contents {
		dynArgs = append(dynArgs, c)
	}
	csArgs := make([]runtime.Object, 0, len(pvs))
	for _, pv := range pvs {
		csArgs = append(csArgs, pv)
	}
	return &k8s.Client{
		Clientset: k8sfake.NewSimpleClientset(csArgs...),
		Dynamic:   dynamicfake.NewSimpleDynamicClientWithCustomListKinds(sch, kinds, dynArgs...),
	}
}

func csiPV(name, driver, handle string) *corev1.PersistentVolume {
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{Driver: driver, VolumeHandle: handle},
			},
		},
	}
}

func hostPathPV(name string) *corev1.PersistentVolume {
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				HostPath: &corev1.HostPathVolumeSource{Path: "/tmp"},
			},
		},
	}
}

func snapContent(name, driver, handle string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "snapshot.storage.k8s.io/v1",
		"kind":       "VolumeSnapshotContent",
		"metadata":   map[string]interface{}{"name": name},
		"spec":       map[string]interface{}{"driver": driver},
		"status":     map[string]interface{}{"snapshotHandle": handle},
	}}
}

func TestCollectKubeMapsHandlesToImageNames(t *testing.T) {
	c := kubeTestClient(t,
		[]*corev1.PersistentVolume{
			csiPV("pv-1", rbdDriver,
				"0001-0011-openshift-storage-0000000000000002-ef74f016-eefd-4363-b119-734ee1843795"),
		},
		[]*unstructured.Unstructured{
			snapContent("snapcontent-1", rbdDriver,
				"0001-0011-openshift-storage-0000000000000002-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"),
		},
	)
	inv, err := CollectKube(context.Background(), c, leakDriverSuffixes)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := inv.Images["csi-vol-ef74f016-eefd-4363-b119-734ee1843795"]; !ok {
		t.Errorf("missing volume image, have %v", inv.Images)
	}
	if _, ok := inv.Images["csi-snap-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"]; !ok {
		t.Errorf("missing snapshot image, have %v", inv.Images)
	}
}

// Review Focus item 3: on a shared cluster the PV list contains other
// drivers' volumes. Treating those as ceph volumes would make every genuine
// ceph image look orphaned.
func TestCollectKubeIgnoresForeignDrivers(t *testing.T) {
	c := kubeTestClient(t,
		[]*corev1.PersistentVolume{csiPV("pv-aws", "ebs.csi.aws.com", "vol-0123456789")}, nil)
	inv, err := CollectKube(context.Background(), c, leakDriverSuffixes)
	if err != nil {
		t.Fatal(err)
	}
	if len(inv.Images) != 0 {
		t.Errorf("foreign driver must be ignored, got %v", inv.Images)
	}
	if inv.Drivers["ebs.csi.aws.com"] != 1 {
		t.Errorf("Drivers = %v", inv.Drivers)
	}
}

func TestCollectKubeSkipsNonCSIVolumes(t *testing.T) {
	c := kubeTestClient(t, []*corev1.PersistentVolume{hostPathPV("pv-host")}, nil)
	inv, err := CollectKube(context.Background(), c, leakDriverSuffixes)
	if err != nil {
		t.Fatal(err)
	}
	if len(inv.Images) != 0 {
		t.Errorf("got %v", inv.Images)
	}
}

// The driver prefix is the namespace ODF was installed into, which need not
// match --ceph-tools-namespace. Suffix matching keeps the inventory correct
// when they differ; a miss would make every Ceph object look orphaned.
func TestCollectKubeMatchesDriverBySuffix(t *testing.T) {
	c := kubeTestClient(t, []*corev1.PersistentVolume{
		csiPV("pv-1", "some-other-ns.rbd.csi.ceph.com",
			"0001-0011-some-other-ns-0000000000000002-ef74f016-eefd-4363-b119-734ee1843795"),
	}, nil)
	inv, err := CollectKube(context.Background(), c, leakDriverSuffixes)
	if err != nil {
		t.Fatal(err)
	}
	if len(inv.Images) != 1 {
		t.Errorf("want the volume mapped regardless of namespace prefix, got %v", inv.Images)
	}
	if !inv.Owners["pv-1"] {
		t.Errorf("want the PV name in Owners for omap matching, got %v", inv.Owners)
	}
}
