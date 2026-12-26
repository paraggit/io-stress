package leak

import (
	"fmt"
	"sort"
	"strings"

	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

// detailLimit is how many names a finding's Detail lists before truncating.
const detailLimit = 10

// omapKeyPrefix is what ceph-csi prepends to a request name in its journal.
// The remainder is the PV name, not the backend image name.
const omapKeyPrefix = "csi.volume."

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

func (c *CephInventory) empty() bool {
	if c == nil {
		return true
	}
	for _, v := range c.RBDImages {
		if len(v) > 0 {
			return false
		}
	}
	for _, v := range c.Trash {
		if len(v) > 0 {
			return false
		}
	}
	for _, v := range c.OmapKeys {
		if len(v) > 0 {
			return false
		}
	}
	return len(c.Subvolumes) == 0
}

// Pass is one observation of both sides of the comparison.
type Pass struct {
	Kube *KubeInventory
	Ceph *CephInventory
}

// Reconcile reports backend objects with no Kubernetes owner.
//
// first and second are two observations taken after the workload, a
// confirmation delay apart. A name must be orphaned in *both* to be reported:
// on a shared cluster another run creates and binds volumes continuously, and
// an image seen between its rbd create and its PV write is not a leak.
// Requiring the orphan to survive the window trades a little sensitivity for a
// check that does not cry wolf — and a leak check nobody trusts is worse than
// none.
//
// baseline, when non-nil, is an observation from before the workload started.
// Orphans already present there are reported as a single warning rather than
// errors: the run is only answerable for what it leaked, which is the same
// attribution rule the health gate applies to a pre-existing HEALTH_WARN.
func Reconcile(baseline *Pass, first, second Pass) []report.Finding {
	var findings []report.Finding
	warn := func(kind, summary, detail string) {
		findings = append(findings, report.Finding{
			Kind: kind, Severity: report.SeverityWarn, Summary: summary, Detail: detail,
		})
	}

	// Without both Kubernetes inventories there is nothing to reconcile
	// against. Proceeding would treat "Kubernetes owns nothing" as fact and
	// accuse the whole backend, so the check reports that it could not run.
	if first.Kube == nil || second.Kube == nil {
		warn("leak-probe-failed",
			"skipped: could not read the Kubernetes volume inventory",
			"no PersistentVolume/VolumeSnapshotContent listing, so backend objects cannot be attributed")
		return append(findings, cephErrors(second)...)
	}

	// CSI PVs exist but none matched the expected drivers, while the backend
	// is populated: the driver list does not fit this cluster, and reporting
	// everything as leaked would be a false accusation. An inventory with no
	// CSI PVs at all is a different case — then the orphans are real.
	if len(second.Kube.Images) == 0 && len(second.Kube.Drivers) > 0 && !second.Ceph.empty() {
		warn("leak-probe-failed",
			"skipped: no Kubernetes volume matched the expected CSI drivers",
			fmt.Sprintf("the backend is not empty but no PV mapped to it; drivers seen: %s",
				driverList(second.Kube.Drivers)))
		return append(findings, cephErrors(second)...)
	}

	firstOrphans := orphans(first.Kube, first.Ceph)
	secondOrphans := orphans(second.Kube, second.Ceph)

	var baseOrphans map[string]orphanInfo
	if baseline != nil && baseline.Kube != nil {
		baseOrphans = orphans(baseline.Kube, baseline.Ceph)
	}

	confirmed := map[string][]string{} // kind -> names
	var inherited []string
	for key, info := range secondOrphans {
		if _, alsoFirst := firstOrphans[key]; !alsoFirst {
			continue
		}
		if _, pre := baseOrphans[key]; pre {
			inherited = append(inherited, info.describe())
			continue
		}
		confirmed[info.kind] = append(confirmed[info.kind], info.describe())
	}

	for _, kind := range []string{"leak-rbd-image", "leak-subvolume", "leak-omap-key", "leak-rbd-trash"} {
		names := confirmed[kind]
		if len(names) == 0 {
			continue
		}
		sort.Strings(names)
		findings = append(findings, report.Finding{
			Kind: kind,
			// A trash entry exists precisely because its PV is gone, and
			// ceph-csi purges asynchronously, so it is never an error on its
			// own — only a hint to look if it persists across runs.
			Severity: severityFor(kind),
			Summary:  fmt.Sprintf("%d %s with no Kubernetes object", len(names), noun(kind, len(names))),
			Detail:   truncate(names),
			Count:    len(names),
		})
	}

	if len(inherited) > 0 {
		sort.Strings(inherited)
		warn("leak-pre-existing",
			fmt.Sprintf("%d backend object(s) were already orphaned before this run", len(inherited)),
			truncate(inherited))
		findings[len(findings)-1].Count = len(inherited)
	}

	return append(findings, cephErrors(second)...)
}

func severityFor(kind string) string {
	if kind == "leak-rbd-trash" {
		return report.SeverityWarn
	}
	return report.SeverityError
}

func cephErrors(p Pass) []report.Finding {
	if p.Ceph == nil {
		return nil
	}
	out := make([]report.Finding, 0, len(p.Ceph.Errors))
	for _, e := range p.Ceph.Errors {
		out = append(out, report.Finding{
			Kind:     "leak-probe-failed",
			Severity: report.SeverityWarn,
			Summary:  "could not list part of the Ceph backend",
			Detail:   e,
		})
	}
	return out
}

func driverList(drivers map[string]int) string {
	parts := make([]string, 0, len(drivers))
	for d, n := range drivers {
		parts = append(parts, fmt.Sprintf("%s=%d", d, n))
	}
	sort.Strings(parts)
	if len(parts) == 0 {
		return "none"
	}
	return strings.Join(parts, " ")
}

// orphanInfo records which check found a name and where it lives.
type orphanInfo struct {
	kind     string
	location string
	name     string
}

func (o orphanInfo) describe() string {
	if o.location == "" {
		return o.name
	}
	return o.location + "/" + o.name
}

// key distinguishes the same name found by different checks or in different
// pools, so neither overwrites the other in the orphan map.
func (o orphanInfo) key() string { return o.kind + "\x00" + o.location + "\x00" + o.name }

// orphans returns every backend object absent from the Kubernetes inventory,
// keyed so that one name found in two places counts twice.
func orphans(kube *KubeInventory, ceph *CephInventory) map[string]orphanInfo {
	out := map[string]orphanInfo{}
	if ceph == nil || kube == nil {
		return out
	}
	add := func(kind, location, name string) {
		o := orphanInfo{kind: kind, location: location, name: name}
		out[o.key()] = o
	}

	for pool, images := range ceph.RBDImages {
		for _, img := range images {
			if _, ok := kube.Images[img]; !ok {
				add("leak-rbd-image", pool, img)
			}
		}
	}
	for pool, images := range ceph.Trash {
		for _, img := range images {
			if _, ok := kube.Images[img]; !ok {
				add("leak-rbd-trash", pool, img)
			}
		}
	}
	for _, sv := range ceph.Subvolumes {
		if _, ok := kube.Images[sv]; !ok {
			add("leak-subvolume", "", sv)
		}
	}
	for obj, keys := range ceph.OmapKeys {
		for _, key := range keys {
			if kube.Owners[strings.TrimPrefix(key, omapKeyPrefix)] {
				continue
			}
			add("leak-omap-key", obj, key)
		}
	}
	return out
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
