// Package leak reconciles what Ceph actually holds against what Kubernetes
// says should exist.
//
// An RBD image, a CephFS subvolume or a ceph-csi omap key with no PV or
// VolumeSnapshotContent owning it is storage the cluster will never reclaim.
// Leaks of this kind are one of the highest-yield ODF bug classes and they do
// not show up in any workload result, because every job can pass while the
// provisioner quietly strands an image on the way out.
//
// As in pkg/health, every parser here is a pure function over command output
// so the reconciliation logic is testable without a cluster.
package leak

import (
	"encoding/json"
	"fmt"
	"strings"
)

// ParseRBDList decodes "rbd ls -p <pool> --format json", a JSON array of image
// names.
func ParseRBDList(raw []byte) ([]string, error) {
	var names []string
	if err := json.Unmarshal(raw, &names); err != nil {
		return nil, fmt.Errorf("parse rbd ls output: %w", err)
	}
	return names, nil
}

// ParseRBDTrash decodes "rbd trash ls -p <pool> --format json". An image in
// the trash has been deleted but not yet purged; entries that outlive a run
// are as much a leak as a live image. Entries whose name is empty are reported
// by id, which is all rbd gives for some trash states.
func ParseRBDTrash(raw []byte) ([]string, error) {
	var entries []struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	}
	if err := json.Unmarshal(raw, &entries); err != nil {
		return nil, fmt.Errorf("parse rbd trash ls output: %w", err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.Name != "" {
			names = append(names, e.Name)
			continue
		}
		names = append(names, e.ID)
	}
	return names, nil
}

// ParseSubvolumeList decodes "ceph fs subvolume ls <fs> --group_name csi
// --format json", a JSON array of {"name": ...}.
func ParseSubvolumeList(raw []byte) ([]string, error) {
	var entries []struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(raw, &entries); err != nil {
		return nil, fmt.Errorf("parse ceph fs subvolume ls output: %w", err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name)
	}
	return names, nil
}

// ParseOmapKeys splits "rados listomapkeys" output, which is one bare key per
// line. It cannot fail: rados prints text, and an unreadable object surfaces
// as a non-zero exit from the exec rather than as unparseable output.
func ParseOmapKeys(raw []byte) []string {
	var keys []string
	for _, line := range strings.Split(string(raw), "\n") {
		if line = strings.TrimSpace(line); line != "" {
			keys = append(keys, line)
		}
	}
	return keys
}

// ParseJournalObjects returns the object names from listJournalObjectsCmd,
// one per line.
func ParseJournalObjects(raw []byte) []string { return ParseOmapKeys(raw) }
