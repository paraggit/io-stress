package leak

import (
	"context"
	"encoding/json"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/red-hat-storage/odf-io-stress/pkg/k8s"
)

// csiConfigMap is the ConfigMap ceph-csi reads its per-cluster settings from.
const csiConfigMap = "ceph-csi-config"

// RBDRadosNamespace returns the RADOS namespace ceph-csi keeps its RBD journal
// (csi.volumes.default, csi.snaps.default) in for the given cluster ID.
//
// When a namespace is configured the journal objects are not in the pool's
// default namespace, so "rados listomapkeys" without -N fails with ENOENT and
// the omap checks silently cover nothing. An empty result means the default
// namespace, or that the ConfigMap could not be read or has no entry for
// clusterID; callers then keep the default, which is correct for a cluster
// that configures none.
func RBDRadosNamespace(ctx context.Context, c *k8s.Client, ns, clusterID string) string {
	if c == nil || c.Clientset == nil || clusterID == "" {
		return ""
	}
	cm, err := c.Clientset.CoreV1().ConfigMaps(ns).Get(ctx, csiConfigMap, metav1.GetOptions{})
	if err != nil {
		return ""
	}
	return parseRBDRadosNamespace(cm.Data["config.json"], clusterID)
}

func parseRBDRadosNamespace(raw, clusterID string) string {
	var entries []struct {
		ClusterID string `json:"clusterID"`
		RBD       struct {
			RadosNamespace string `json:"radosNamespace"`
		} `json:"rbd"`
	}
	if err := json.Unmarshal([]byte(raw), &entries); err != nil {
		return ""
	}
	for _, e := range entries {
		if e.ClusterID == clusterID {
			return e.RBD.RadosNamespace
		}
	}
	return ""
}
