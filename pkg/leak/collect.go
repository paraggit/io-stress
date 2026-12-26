package leak

import (
	"context"
	"fmt"

	"github.com/red-hat-storage/odf-io-stress/pkg/health"
)

// csiVolumesOmap is the ceph-csi journal object that maps request names to
// provisioned volumes. A key here with no volume behind it is a reservation
// the provisioner never cleaned up.
const csiVolumesOmap = "csi.volumes.default"

// CollectCeph lists what the backend actually holds.
//
// Each command failure is recorded and collection continues: a run on a
// cluster where one pool name is wrong should still get the coverage of every
// other source, and the recorded error becomes a warning rather than silently
// narrowing the check.
func CollectCeph(ctx context.Context, exec health.ExecFunc, pools []string, fsName string) *CephInventory {
	inv := &CephInventory{
		RBDImages: map[string][]string{},
		Trash:     map[string][]string{},
		OmapKeys:  map[string][]string{},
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
		run([]string{"rados", "-p", pool, "listomapkeys", csiVolumesOmap}, func(raw []byte) error {
			inv.OmapKeys[csiVolumesOmap] = ParseOmapKeys(raw)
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
	}
	return inv
}
