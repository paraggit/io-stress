package config

import "github.com/spf13/pflag"

// FlagInfo is one CLI option, taken from the live flag set.
type FlagInfo struct {
	Name      string `json:"name"`
	Shorthand string `json:"shorthand,omitempty"`
	Default   string `json:"default"`
	Usage     string `json:"usage"`
}

// OptionsDocument is the JSON from `odf-io-stress options`.
type OptionsDocument struct {
	SchemaVersion  int        `json:"schemaVersion"`
	AppTypes       []string   `json:"appTypes"`
	Rules          []string   `json:"rules"`
	Recipes        []Recipe   `json:"recipes"`
	Run            []FlagInfo `json:"run"`
	GenerateConfig []FlagInfo `json:"generateConfig"`
}

// CollectFlags lists flags in stable name order, skipping cobra's help flag.
func CollectFlags(fs *pflag.FlagSet) []FlagInfo {
	if fs == nil {
		return []FlagInfo{}
	}
	out := []FlagInfo{}
	fs.VisitAll(func(f *pflag.Flag) {
		if f.Name == "help" {
			return
		}
		out = append(out, FlagInfo{
			Name:      f.Name,
			Shorthand: f.Shorthand,
			Default:   f.DefValue,
			Usage:     f.Usage,
		})
	})
	return out
}

// OptionRules are the flag interactions an agent cannot learn from flag help alone.
func OptionRules() []string {
	return []string{
		"Merge order: built-in defaults, then --config, then --recipe, then only flags explicitly set on the command line. sustain-runtime is recomputed as runtime×3 only when it is still 0; the built-in default is 180.",
		"--recipe applies a named run (smoke, write-verify, app-vm, app-database, full) after --config and before explicit flags, so flags you set override the recipe. odf-io-stress options lists each recipe's argv, PVC counts, namespace deletion, and approximate durationSeconds.",
		"--rbd-num-pvc alone (without --cephfs-num-pvc and without -n/--num-pvc) sets the CephFS count to 0. --cephfs-num-pvc alone sets the RBD count to 0.",
		"-n/--num-pvc sets both RBD and CephFS counts. A per-backend flag set in the same command overrides that side.",
		"--sequential sets parallel FIO off. --sequential=false turns parallel back on.",
		"--app-type is a comma-separated list of tools.fio.app_suites profiles. Built-ins are nfs, vm, database, messaging, and ai. The selected suites run on every PVC; standard suites and CephFS RWX are skipped.",
		"--write-verify runs one sequential write that crc32c-verifies each block and skips lifecycle. --setup-only creates PVCs and pods, then exits without FIO. If both are set, setup-only wins and also sets --no-cleanup.",
		"A run does not clean up before it starts. Pass --initial-cleanup to delete and recreate the namespace first. --no-cleanup skips cleanup on exit.",
		"Every run gets a run id: --run-id, or a random 8 hex characters. It is appended to the resource prefix (PVCs, pods, snapshots, clones, worker pods), to object bucket and OBC names, to the results directory, and to the result files (report-<run-id>.json, summary-<run-id>.json). It is also appended to the namespace, unless --namespace is set. summary.json fields runId and options.run-id carry it.",
		"--dry-run prints YAML manifests on stdout and does not write summary.json.",
		"--results-dir empty means results/<timestamp>. Pass it so the output path is known before the run.",
		"--kubeconfig empty uses KUBECONFIG or ~/.kube/config.",
		"--max-parallel 0 means unlimited concurrent pods. --snapshot-class empty auto-selects the VolumeSnapshotClass.",
		"--format is the FIO output format: json or normal.",
		"tools.vdbench and tools.smallfiles in a config file are ignored.",
		"generate-config writes a sample config. -o - writes it to stdout. --force overwrites an existing file. It does not run a workload.",
		"run fio runs the FIO suite. run object runs only the object workload: it sets RBD and CephFS PVC counts to 0, skips FIO stress and lifecycle, and is the only case where zero PVCs is valid. The backend word on run object is noobaa or rgw and defaults to noobaa when omitted. run fio --object runs the object workload in the same namespace as FIO, and --object-backend on that command selects noobaa or rgw. A bare run with no workload name still runs FIO, and --object / --object-only on a bare run still select the object workload. On run object, --object-backend must match the backend word when both are set. --object-resume requires an object-only run, --object-seed, and the --run-id of the run being resumed, and does not delete the namespace. --object-profile (smoke, standard, scale, large) applies before other explicit object flags. delete_mode both empties even-ordinal buckets and deletes odd-ordinal OBCs while they are still full; a single bucket uses obc-only. S3 calls run only in worker pods. A capability probe answer of NotImplemented, MethodNotAllowed, AccessDenied, HTTP 403, HTTP 405, or HTTP 501 skips that capability instead of failing the run. rgw discovers the StorageClass whose provisioner is openshift-storage.ceph.rook.io/bucket unless --object-storage-class is set; --object-provisioning=s3 is rejected for rgw; --object-obc-delete-timeout defaults to 10m.",
	}
}
