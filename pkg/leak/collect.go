package leak

import (
	"context"
	"fmt"
	"strings"

	"github.com/red-hat-storage/odf-io-stress/pkg/health"
)

// csiVolumesOmap is the ceph-csi journal object that maps request names to
// provisioned volumes. A key here with no volume behind it is a reservation
// the provisioner never cleaned up.
const csiVolumesOmap = "csi.volumes.default"

// CollectCeph lists what the backend actually holds.
//
// radosNS is the RADOS namespace of the ceph-csi RBD journal; empty means the
// pool's default namespace.
//
// Each command failure is recorded and collection continues: a run on a
// cluster where one pool name is wrong should still get the coverage of every
// other source, and the recorded error becomes a warning rather than silently
// narrowing the check.
func CollectCeph(ctx context.Context, exec health.ExecFunc, pools []string, fsName, radosNS string) *CephInventory {
	inv := &CephInventory{
		RBDImages:          map[string][]string{},
		Trash:              map[string][]string{},
		OmapKeys:           map[string][]string{},
		SubvolumeSnapshots: map[string][]string{},
	}
	if exec == nil {
		inv.Errors = append(inv.Errors, "no toolbox exec available")
		return inv
	}

	run := func(cmd []string, parse func([]byte) error) {
		raw, err := exec(ctx, cmd)
		if err != nil {
			inv.Errors = append(inv.Errors, err.Error())
			return
		}
		if err := parse(raw); err != nil {
			inv.Errors = append(inv.Errors, err.Error())
		}
	}

	for _, pool := range pools {
		if pool == "" {
			continue
		}
		run([]string{"rbd", "ls", "-p", pool, "--format", "json"}, func(raw []byte) error {
			names, err := ParseRBDList(raw)
			if err != nil {
				return fmt.Errorf("pool %s: %w", pool, err)
			}
			inv.RBDImages[pool] = names
			return nil
		})
		run([]string{"rbd", "trash", "ls", "-p", pool, "--format", "json"}, func(raw []byte) error {
			names, err := ParseRBDTrash(raw)
			if err != nil {
				return fmt.Errorf("pool %s: %w", pool, err)
			}
			inv.Trash[pool] = names
			return nil
		})
		// This ceph-csi shards its journal directory across objects
		// (csi.volumes.default.0 ... .N), created lazily, so the unsharded
		// name does not exist and listing it fails with ENOENT. Discover
		// what is there instead and merge the shards under the base name the
		// reconciler keys on. A pool with no journal at all is not an error.
		run(listJournalObjectsCmd(pool, radosNS), func(raw []byte) error {
			for _, obj := range ParseJournalObjects(raw) {
				base := journalBase(obj)
				run(listOmapCmd(pool, radosNS, obj), func(raw []byte) error {
					inv.OmapKeys[base] = append(inv.OmapKeys[base], ParseOmapKeys(raw)...)
					return nil
				})
			}
			return nil
		})
	}

	if fsName != "" {
		run([]string{"ceph", "fs", "subvolume", "ls", fsName, "--group_name", "csi", "--format", "json"},
			func(raw []byte) error {
				names, err := ParseSubvolumeList(raw)
				if err != nil {
					return fmt.Errorf("filesystem %s: %w", fsName, err)
				}
				inv.Subvolumes = names
				return nil
			})
		// A CephFS snapshot is not a subvolume, so the listing above cannot
		// see one. There is no bulk form of this command: snapshots are
		// listed per subvolume, which costs one exec each. That is bounded
		// by the subvolume count and worth it, because a leaked CephFS
		// snapshot is otherwise completely invisible.
		for _, sv := range inv.Subvolumes {
			run([]string{"ceph", "fs", "subvolume", "snapshot", "ls", fsName, sv,
				"--group_name", "csi", "--format", "json"},
				func(raw []byte) error {
					names, err := ParseSubvolumeList(raw)
					if err != nil {
						return fmt.Errorf("filesystem %s subvolume %s: %w", fsName, sv, err)
					}
					if len(names) > 0 {
						inv.SubvolumeSnapshots[sv] = names
					}
					return nil
				})
		}
	}
	return inv
}

// journalObjectPattern matches the ceph-csi directory objects: the unsharded
// names older releases use and the numbered shards newer ones use.
const journalObjectPattern = `^csi\.(volumes|snaps)\.default(\.[0-9]+)?$`

// listJournalObjectsCmd lists the pool's journal directory objects. The pool
// and namespace are positional arguments, never spliced into the script. A
// rados failure exits non-zero; an empty grep match does not.
func listJournalObjectsCmd(pool, radosNS string) []string {
	script := `out=$(rados -p "$1" ${2:+-N "$2"} ls) || exit $?; ` +
		`printf '%s\n' "$out" | grep -E '` + journalObjectPattern + `'; exit 0`
	return []string{"bash", "-c", script, "bash", pool, radosNS}
}

// journalBase maps a journal object to the name the inventory keys it under,
// so every shard of the volume journal lands in one list.
func journalBase(obj string) string {
	if strings.HasPrefix(obj, "csi.snaps.") {
		return SnapsOmapObject
	}
	return csiVolumesOmap
}

func listOmapCmd(pool, radosNS, obj string) []string {
	cmd := []string{"rados", "-p", pool}
	if radosNS != "" {
		cmd = append(cmd, "-N", radosNS)
	}
	return append(cmd, "listomapkeys", obj)
}
