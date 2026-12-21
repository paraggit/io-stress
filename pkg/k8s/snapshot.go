package k8s

import (
	"context"
	"fmt"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

var snapshotGVR = schema.GroupVersionResource{
	Group:    "snapshot.storage.k8s.io",
	Version:  "v1",
	Resource: "volumesnapshots",
}

var snapshotContentGVR = schema.GroupVersionResource{
	Group:    "snapshot.storage.k8s.io",
	Version:  "v1",
	Resource: "volumesnapshotcontents",
}

var snapshotClassGVR = schema.GroupVersionResource{
	Group:    "snapshot.storage.k8s.io",
	Version:  "v1",
	Resource: "volumesnapshotclasses",
}

func dynamicClient(c *Client) (dynamic.Interface, error) {
	if c != nil && c.Dynamic != nil {
		return c.Dynamic, nil
	}
	return dynamic.NewForConfig(c.RestConfig)
}

func CreateSnapshot(ctx context.Context, c *Client, namespace, name, pvcName, snapshotClass string) error {
	dc, err := dynamicClient(c)
	if err != nil {
		return err
	}
	snap := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "snapshot.storage.k8s.io/v1",
			"kind":       "VolumeSnapshot",
			"metadata": map[string]interface{}{
				"name":      name,
				"namespace": namespace,
			},
			"spec": map[string]interface{}{
				"volumeSnapshotClassName": snapshotClass,
				"source": map[string]interface{}{
					"persistentVolumeClaimName": pvcName,
				},
			},
		},
	}
	_, err = dc.Resource(snapshotGVR).Namespace(namespace).Create(ctx, snap, metav1.CreateOptions{})
	if err != nil {
		return fmt.Errorf("create snapshot %s: %w", name, err)
	}
	return nil
}

func WaitSnapshotReady(ctx context.Context, c *Client, namespace, name string, timeout time.Duration) error {
	dc, err := dynamicClient(c)
	if err != nil {
		return err
	}
	deadline := time.After(timeout)
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline:
			return fmt.Errorf("snapshot %s not readyToUse within %v", name, timeout)
		case <-ticker.C:
			snap, err := dc.Resource(snapshotGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				continue
			}
			status, _, _ := unstructured.NestedMap(snap.Object, "status")
			if status == nil {
				continue
			}
			ready, found, _ := unstructured.NestedBool(snap.Object, "status", "readyToUse")
			if found && ready {
				return nil
			}
		}
	}
}

func DetectSnapshotClass(ctx context.Context, c *Client, csiDriver string) (string, error) {
	dc, err := dynamicClient(c)
	if err != nil {
		return "", err
	}
	list, err := dc.Resource(snapshotClassGVR).List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", fmt.Errorf("list snapshot classes: %w", err)
	}
	for _, item := range list.Items {
		driver, _, _ := unstructured.NestedString(item.Object, "driver")
		if driver == csiDriver || strings.HasSuffix(driver, "."+csiDriver) || strings.Contains(driver, csiDriver) {
			return item.GetName(), nil
		}
	}
	return "", fmt.Errorf("no VolumeSnapshotClass found for driver %s", csiDriver)
}

func DetectAnySnapshotClass(ctx context.Context, c *Client) (string, error) {
	dc, err := dynamicClient(c)
	if err != nil {
		return "", err
	}
	list, err := dc.Resource(snapshotClassGVR).List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", fmt.Errorf("list snapshot classes: %w", err)
	}
	if len(list.Items) > 0 {
		return list.Items[0].GetName(), nil
	}
	return "", fmt.Errorf("no VolumeSnapshotClass found in cluster")
}

// GetSnapshotImageName returns the RBD image name (e.g. "csi-snap-<uuid>") that
// backs the given VolumeSnapshot.  It follows the chain:
//
//	VolumeSnapshot.status.boundVolumeSnapshotContentName
//	  → VolumeSnapshotContent.status.snapshotHandle
//
// ceph-csi encodes the snapshotHandle as the CSI volumeHandle:
//
//	"<pool>/<image>"                                          (older style)
//	"<clusterID-prefix>-<imageUUID>"                         (current style)
//
// For the current style the image name is "csi-snap-<lastDashSegment>".
// For the older "<pool>/<image>" style the image name is the part after "/".
// Used to locate the intermediate csi-snap-* image for rbd flatten.
func GetSnapshotImageName(ctx context.Context, c *Client, namespace, snapName string) (string, error) {
	dc, err := dynamicClient(c)
	if err != nil {
		return "", err
	}

	snap, err := dc.Resource(snapshotGVR).Namespace(namespace).Get(ctx, snapName, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("get VolumeSnapshot %s: %w", snapName, err)
	}
	contentName, found, _ := unstructured.NestedString(snap.Object, "status", "boundVolumeSnapshotContentName")
	if !found || contentName == "" {
		return "", fmt.Errorf("VolumeSnapshot %s has no boundVolumeSnapshotContentName", snapName)
	}

	content, err := dc.Resource(snapshotContentGVR).Get(ctx, contentName, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("get VolumeSnapshotContent %s: %w", contentName, err)
	}
	handle, found, _ := unstructured.NestedString(content.Object, "status", "snapshotHandle")
	if !found || handle == "" {
		return "", fmt.Errorf("VolumeSnapshotContent %s has no snapshotHandle", contentName)
	}

	return rbdImageNameFromHandle(handle, "csi-snap-"), nil
}

// rbdImageNameFromHandle converts a ceph-csi volumeHandle / snapshotHandle to
// the RBD image name that rbd(1) expects.
//
// Two formats are in the wild:
//
//  1. Legacy "<pool>/<image>" — the image name is after the last "/".
//  2. Current CSI volumeHandle
//     "0001-0011-<clusterID>-0000000000000002-<imageUUID>"
//     The image name is "<prefix><imageUUID>", where prefix is "csi-snap-"
//     for snapshots and "csi-vol-" for volumes.
//
// The heuristic: if the handle contains "/" it is format 1.
// Otherwise split by "-", take the last 5 dash-joined tokens (a UUID), and
// prepend the given prefix.
func rbdImageNameFromHandle(handle, prefix string) string {
	// Format 1: "<pool>/<image>"
	if idx := strings.LastIndex(handle, "/"); idx >= 0 {
		return handle[idx+1:]
	}
	// Format 2: CSI volumeHandle — last 5 dash-delimited tokens form a UUID.
	// e.g. "0001-0011-openshift-storage-0000000000000002-ef74f016-eefd-4363-b119-734ee1843795"
	//       parts[-5:] = "ef74f016-eefd-4363-b119-734ee1843795"
	parts := strings.Split(handle, "-")
	if len(parts) >= 5 {
		uuid := strings.Join(parts[len(parts)-5:], "-")
		return prefix + uuid
	}
	// Fallback: return as-is; rbd will error clearly if wrong.
	return handle
}

// FindRookCephToolsPod returns the name of a Running rook-ceph-tools pod in
// toolsNamespace (typically "openshift-storage").
func FindRookCephToolsPod(ctx context.Context, c *Client, toolsNamespace string) (string, error) {
	pods, err := c.Clientset.CoreV1().Pods(toolsNamespace).List(ctx, metav1.ListOptions{
		LabelSelector: "app=rook-ceph-tools",
	})
	if err != nil {
		return "", fmt.Errorf("list rook-ceph-tools pods in %s: %w", toolsNamespace, err)
	}
	for _, pod := range pods.Items {
		if pod.Status.Phase == "Running" {
			return pod.Name, nil
		}
	}
	if len(pods.Items) > 0 {
		return pods.Items[0].Name, nil
	}
	return "", fmt.Errorf("no rook-ceph-tools pod found in namespace %s", toolsNamespace)
}

func DeleteSnapshot(ctx context.Context, c *Client, namespace, name string) error {
	dc, err := dynamicClient(c)
	if err != nil {
		return err
	}
	err = dc.Resource(snapshotGVR).Namespace(namespace).Delete(ctx, name, metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete snapshot %s: %w", name, err)
	}
	return nil
}
