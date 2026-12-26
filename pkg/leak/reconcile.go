package leak

import (
	"fmt"
	"sort"
	"strings"

	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

// detailLimit is how many names a finding's Detail lists before truncating.
const detailLimit = 10

// CephInventory is what the backend actually holds.
type CephInventory struct {
	RBDImages  map[string][]string `json:"rbdImages,omitempty"`  // pool -> image names
	Trash      map[string][]string `json:"trash,omitempty"`      // pool -> trashed image names
	Subvolumes []string            `json:"subvolumes,omitempty"` // CephFS subvolumes in the csi group
	OmapKeys   map[string][]string `json:"omapKeys,omitempty"`   // omap object -> keys
	// Errors are per-command failures. Collection continues past them, so a
	// pool that cannot be listed costs that pool's coverage rather than the
	// whole check.
	Errors []string `json:"errors,omitempty"`
}

// Pass is one observation of both sides of the comparison.
type Pass struct {
	Kube *KubeInventory
	Ceph *CephInventory
}

// Reconcile reports backend objects with no Kubernetes owner.
//
// A name must be orphaned in *both* passes to be reported. One pass is not
// enough: on a shared cluster another run creates and binds volumes
// continuously, and an image observed between its rbd create and its PV write
// is not a leak. Requiring the orphan to survive the confirmation window
// trades a little sensitivity for a check that does not cry wolf — and a leak
// check nobody trusts is worse than none.
func Reconcile(first, second Pass) []report.Finding {
	var findings []report.Finding

	firstOrphans := orphans(first.Kube, first.Ceph)
	secondOrphans := orphans(second.Kube, second.Ceph)

	confirmed := map[string][]string{} // kind -> names
	for name, info := range secondOrphans {
		if _, alsoFirst := firstOrphans[name]; !alsoFirst {
			continue
		}
		confirmed[info.kind] = append(confirmed[info.kind], info.describe(name))
	}

	for _, kind := range []string{"leak-rbd-image", "leak-rbd-trash", "leak-subvolume", "leak-omap-key"} {
		names := confirmed[kind]
		if len(names) == 0 {
			continue
		}
		sort.Strings(names)
		findings = append(findings, report.Finding{
			Kind:     kind,
			Severity: report.SeverityError,
			Summary:  fmt.Sprintf("%d %s with no Kubernetes object", len(names), noun(kind, len(names))),
			Detail:   truncate(names),
			Count:    len(names),
		})
	}

	if second.Ceph != nil {
		for _, e := range second.Ceph.Errors {
			findings = append(findings, report.Finding{
				Kind:     "leak-probe-failed",
				Severity: report.SeverityWarn,
				Summary:  "could not list part of the Ceph backend",
				Detail:   e,
			})
		}
	}
	return findings
}

// orphanInfo records which check found a name and where it lives.
type orphanInfo struct {
	kind     string
	location string
}

func (o orphanInfo) describe(name string) string {
	if o.location == "" {
		return name
	}
	return o.location + "/" + name
}

// orphans returns every backend name absent from the Kubernetes inventory.
func orphans(kube *KubeInventory, ceph *CephInventory) map[string]orphanInfo {
	out := map[string]orphanInfo{}
	if ceph == nil {
		return out
	}
	known := map[string]string{}
	if kube != nil {
		known = kube.Images
	}

	for pool, images := range ceph.RBDImages {
		for _, img := range images {
			if _, ok := known[img]; !ok {
				out[img] = orphanInfo{kind: "leak-rbd-image", location: pool}
			}
		}
	}
	for pool, images := range ceph.Trash {
		for _, img := range images {
			if _, ok := known[img]; !ok {
				out[img] = orphanInfo{kind: "leak-rbd-trash", location: pool}
			}
		}
	}
	for _, sv := range ceph.Subvolumes {
		if _, ok := known[sv]; !ok {
			out[sv] = orphanInfo{kind: "leak-subvolume"}
		}
	}
	for obj, keys := range ceph.OmapKeys {
		for _, key := range keys {
			if omapKeyOwned(key, known) {
				continue
			}
			out[key] = orphanInfo{kind: "leak-omap-key", location: obj}
		}
	}
	return out
}

// omapKeyOwned reports whether any expected backend name appears in the key.
// ceph-csi writes keys such as "csi.volume.csi-vol-<uuid>", so the owning
// name is a suffix rather than the whole key.
func omapKeyOwned(key string, known map[string]string) bool {
	for name := range known {
		if strings.HasSuffix(key, name) {
			return true
		}
	}
	return false
}

func noun(kind string, n int) string {
	var singular string
	switch kind {
	case "leak-rbd-image":
		singular = "RBD image"
	case "leak-rbd-trash":
		singular = "trashed RBD image"
	case "leak-subvolume":
		singular = "CephFS subvolume"
	default:
		singular = "ceph-csi omap key"
	}
	if n == 1 {
		return singular
	}
	return singular + "s"
}

func truncate(names []string) string {
	if len(names) <= detailLimit {
		return strings.Join(names, " ")
	}
	return fmt.Sprintf("%s (+%d more)",
		strings.Join(names[:detailLimit], " "), len(names)-detailLimit)
}
