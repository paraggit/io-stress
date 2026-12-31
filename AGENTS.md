# Agent guide

Before choosing how to run the tool, use the option list below. `odf-io-stress options` prints the same options as JSON, including each flag's default and help text, plus the rules in this file. If this guide and the command disagree, trust `odf-io-stress options`.

After a run, `summary.json` field `options` is the effective set that was used. Its keys are the long flag names.

## Commands

- `odf-io-stress run fio` runs the FIO suite. Stdout is one JSON summary. Logs go to stderr.
- `odf-io-stress run object [noobaa|rgw]` runs only the object workload. Omitting the backend means noobaa.
- `odf-io-stress run fio --object` also runs the object workload in that namespace. `--object-backend` selects noobaa or rgw.
- `odf-io-stress run` with no workload name still runs FIO. `--object` and `--object-only` on that form still select the object workload.
- `odf-io-stress run test check-sensitive-info-leak` scans the logs of every pod and container (init, sidecar, ephemeral, and the previous log of restarted ones) in `--namespace` (default `openshift-storage`) for passwords, tokens, API keys and private keys. It is read-only and creates no resources. Matched values are never printed or written, only a pattern name, location and masked length. `--sensitive-patterns-file` adds or disables patterns and `--sensitive-max-log-bytes` caps bytes read per log. Exit 0 is a clean scan, 1 is a potential leak (`summary.json` `sensitiveScan.leaks` and `failures` with classification `sensitive-leak`), 2 is a bad pattern or flag, 3 is a scan that could read no log. It is a `run test` command, so it is not listed by `odf-io-stress options`.
- `odf-io-stress options` prints every option. It does not touch the cluster.
- `odf-io-stress example workload` prints FIO and object run examples. `example workload fio` and `example workload object` print one catalog. `example fio` and `example object` do the same. None of these touch the cluster. An unknown workload name exits 2 with a human message, not an agent JSON summary.
- `odf-io-stress generate-config` writes a sample config. It does not run a workload.
- `odf-io-stress --help`, `odf-io-stress run --help`, `odf-io-stress run fio --help`, and `odf-io-stress run object --help` print human help.

## Option rules

- Merge order: built-in defaults, then --config, then --recipe, then only flags explicitly set on the command line. sustain-runtime is recomputed as runtime×3 only when it is still 0; the built-in default is 180.
- --recipe applies a named run (smoke, write-verify, app-vm, app-database, full) after --config and before explicit flags, so flags you set override the recipe. odf-io-stress options lists each recipe's argv, PVC counts, namespace deletion, and approximate durationSeconds.
- --rbd-num-pvc alone (without --cephfs-num-pvc and without -n/--num-pvc) sets the CephFS count to 0. --cephfs-num-pvc alone sets the RBD count to 0.
- -n/--num-pvc sets both RBD and CephFS counts. A per-backend flag set in the same command overrides that side.
- --sequential sets parallel FIO off. --sequential=false turns parallel back on.
- --app-type is a comma-separated list of tools.fio.app_suites profiles. Built-ins are nfs, vm, database, messaging, and ai. The selected suites run on every PVC; standard suites and CephFS RWX are skipped.
- On filesystem volumes, phase 1 first writes the shared target file to the largest `offset + size` its jobs need (a `file-layout` write, then `truncate` to the exact size), so no job pays fio's file-growing cost inside an untimed pre-run step. It is not a counted job and appears in no report; a failure only logs a warning.
- --write-verify runs one sequential write that crc32c-verifies each block and skips lifecycle. --setup-only creates PVCs and pods, then exits without FIO. If both are set, setup-only wins and also sets --no-cleanup.
- A run does not clean up before it starts. Pass --initial-cleanup to delete and recreate the namespace first. --no-cleanup skips cleanup on exit.
- Every run gets a run id: --run-id, or a random 8 hex characters. It is appended to the resource prefix (PVCs, pods, snapshots, clones, worker pods), to object bucket and OBC names, to the results directory, and to the result files (report-<run-id>.json, summary-<run-id>.json). It is also appended to the namespace, unless --namespace is set. summary.json fields runId and options.run-id carry it.
- --dry-run prints YAML manifests on stdout and does not write summary.json.
- --results-dir empty means results/<timestamp>. Pass it so the output path is known before the run.
- --kubeconfig empty uses KUBECONFIG or ~/.kube/config.
- --max-parallel 0 means unlimited concurrent pods. --snapshot-class empty auto-selects the VolumeSnapshotClass.
- --format is the FIO output format: json or normal.
- tools.vdbench and tools.smallfiles in a config file are ignored.
- --health-gate, --leak-check, and --resource-check are off by default and apply to both `run` and `run test`. Health gate and leak check need the `rook-ceph-tools` pod in --ceph-tools-namespace; when it is absent each enabled check emits one `warn` finding and the run proceeds. Every toolbox command is bounded by a 2m timeout, so a cluster with no MON quorum produces a `probe-failed` warning rather than hanging the run.
- --resource-check analyzes node-level and namespace-level CPU and memory consumption during and after the run to detect potential ODF product bugs (continuous memory leaks, runaway controller CPU spin, daemon resource skew, OOM risk) and provides diagnostic evidence for QE.
- --health-gate compares Ceph, ODF pod and Warning-event state from before the workload with after. Every rule is comparative: a HEALTH_WARN or a slow op that was already there is a `warn`, one that appeared during the run is an `error`. Pods in a terminal phase (Completed `rook-ceph-osd-prepare` and the like) are ignored, and a pod with no baseline entry is skipped. A new Warning event in the tools namespace is an `error` when its reason is `OOMKilling`, `Evicted` or `BackOff` and a `warn` otherwise; events are matched by UID and count, identical ones are grouped, the count is occurrences during the run, and the rule is skipped when the baseline event list could not be read. Error lines logged since the baseline by the `rook-ceph-operator`, `ocs-operator`, `odf-operator` and `noobaa-operator` pods are one `operator-errors` `warn`, never an `error` (reconcile UUIDs are normalised so repeats group); with no baseline nothing is scraped. A baseline that could not be read emits a `probe-failed` warn and disables every comparative rule.
- --leak-check reconciles `rbd ls`, `rbd trash ls`, `ceph fs subvolume ls`, `ceph fs subvolume snapshot ls` per subvolume, and the `csi.volumes.default` and `csi.snaps.default` omaps against every PV and VolumeSnapshotContent in the cluster. RBD snapshots need no separate listing: ceph-csi backs each VolumeSnapshot with a `csi-snap-<uuid>` image that `rbd ls` already returns. CephFS snapshots do, because a snapshot is not a subvolume. Omap keys are matched by request name (the PV name), which is what ceph-csi writes. PVs are selected by CSI driver *suffix* (`.rbd.csi.ceph.com`, `.cephfs.csi.ceph.com`), and the pool and filesystem come from the StorageClass `pool`/`fsName` parameters with the ODF naming convention as fallback. Both confirmation passes run after the workload, --leak-confirm-delay apart, and only an orphan present in both is reported; a third pass before the workload is the attribution baseline, and orphans already in it become one `leak-pre-existing` warn. When either Kubernetes inventory is unreadable, or CSI PVs exist but none match the expected drivers, the check reports `leak-probe-failed` and no orphans rather than accusing the whole backend.
- On an object run both checks run after cleanup. On a FIO run --health-gate runs before cleanup and --leak-check runs after it, so the leak passes see what teardown stranded; with --no-cleanup both run before the results are written. --leak-check passes the ceph-csi RBD journal's RADOS namespace to `rados -N` when `ceph-csi-config` names one for the StorageClass clusterID.
- --leak-check lists the ceph-csi journal by discovering the pool's `csi.volumes.default[.N]` and `csi.snaps.default[.N]` objects (current ceph-csi shards them and never creates the unsharded name) and merges the shards. An RBD image named `<image>-temp` is owned when `<image>` has a PV, because ceph-csi parents every clone on it.
- Verify jobs (any `--verify=` other than 0) get `--aux-path=/tmp` so fio can write its state and verify_dump files as a non-root user.
- generate-config writes a sample config. -o - writes it to stdout. --force overwrites an existing file. It does not run a workload.
- run fio runs the FIO suite. run object runs only the object workload: it sets RBD and CephFS PVC counts to 0, skips FIO stress and lifecycle, and is the only case where zero PVCs is valid. The backend word on run object is noobaa or rgw and defaults to noobaa when omitted. run fio --object runs the object workload in the same namespace as FIO, and --object-backend on that command selects noobaa or rgw. A bare run with no workload name still runs FIO, and --object / --object-only on a bare run still select the object workload. On run object, --object-backend must match the backend word when both are set. --object-resume requires an object-only run, --object-seed, and the --run-id of the run being resumed, and does not delete the namespace. --object-profile (smoke, standard, scale, large) applies before other explicit object flags. delete_mode both empties even-ordinal buckets and deletes odd-ordinal OBCs while they are still full; a single bucket uses obc-only. S3 calls run only in worker pods. A capability probe answer of NotImplemented, MethodNotAllowed, AccessDenied, HTTP 403, HTTP 405, or HTTP 501 skips that capability instead of failing the run. rgw discovers the StorageClass whose provisioner is openshift-storage.ceph.rook.io/bucket unless --object-storage-class is set; --object-provisioning=s3 is rejected for rgw; --object-obc-delete-timeout defaults to 10m.

## run options

| Flag | Default | Purpose |
|------|---------|---------|
| `--config` | empty | YAML (`.yaml`/`.yml`) or JSON (`.json`) config file |
| `--recipe` | empty | Named run: `smoke`, `write-verify`, `app-vm`, `app-database`, `full`. Flags set on the command override it |
| `--kubeconfig` | empty | Kubeconfig path; empty uses `KUBECONFIG` or `~/.kube/config` |
| `-n, --num-pvc` | `4` | Set both RBD and CephFS PVC counts |
| `--rbd-num-pvc` | `4` | RBD PVC/pod pairs. Alone, CephFS becomes 0 |
| `--cephfs-num-pvc` | `4` | CephFS PVC/pod pairs. Alone, RBD becomes 0 |
| `-N, --namespace` | `odf-io-stress` | Namespace created and deleted for the run. When not set, the run id is appended (`odf-io-stress-<run-id>`) |
| `--run-id` | random 8 hex | Run id appended to resource names, the namespace (unless `--namespace` is set), the results directory, and the result files |
| `--initial-cleanup` | `false` | Delete and recreate the namespace before the run starts |
| `--rbd-storage-class` | `ocs-storagecluster-ceph-rbd` | RBD StorageClass |
| `--cephfs-storage-class` | `ocs-storagecluster-cephfs` | CephFS StorageClass |
| `--pvc-size` | `10Gi` | PVC size |
| `-i, --image` | `quay.io/ocsci/nginx:fio` | FIO container image |
| `-r, --runtime` | `60` | FIO runtime in seconds |
| `-b, --bs` | `512` | FIO block size |
| `--offset` | `512` | FIO offset |
| `--fio-size` | `1G` | FIO file or device size |
| `--seed-size` | `512m` | Block integrity seed/verify extent |
| `-p, --prefix` | `odf-io` | Resource name prefix |
| `--results-dir` | `results/<timestamp>` | Directory for `report-<run-id>.json` and `summary-<run-id>.json`; the run id is appended to the directory name |
| `-t, --timeout` | `5m` | Wait for PVC/pod readiness. Also the RBD clone/restore wait |
| `--clone-timeout` | `20m` | CephFS clone/restore Bound wait |
| `-f, --format` | `json` | FIO output format: `json` or `normal` |
| `--no-cleanup` | `false` | Skip resource cleanup on exit |
| `--dry-run` | `false` | Print YAML manifests and do not create resources |
| `--lifecycle-interval` | `4` | Run lifecycle ops on every Nth pod |
| `--skip-lifecycle` | `false` | Skip lifecycle storm and verify phases |
| `--skip-fio-stress` | `false` | Skip the FIO stress phase |
| `--write-verify` | `false` | One sequential write that crc32c-verifies each block; skips lifecycle |
| `--setup-only` | `false` | Create PVCs and pods, then exit without FIO. Implies `--no-cleanup`. Wins over `--write-verify` |
| `--expand-factor` | `2` | PVC expand size multiplier |
| `--snapshot-class` | empty | VolumeSnapshotClass override; empty auto-selects |
| `--sustain-runtime` | `180` | Sustain workload seconds. Recomputed as runtime×3 only when still 0 |
| `--max-parallel` | `0` | Max concurrent pods; 0 is unlimited |
| `--max-parallel-provision` | `4` | Max in-flight PVC create, bind, pod create, clone, restore, and expand operations |
| `--sequential` | `false` | Run FIO jobs one at a time |
| `--app-type` | empty | Comma-separated profiles: `nfs`, `vm`, `database`, `messaging`, `ai` |
| `--object` | `false` | On `run fio` or a bare `run`, also run the object workload in the same namespace |
| `--object-only` | `false` | On a bare `run`, run only the object workload (no PVCs or FIO). `run object` does this without the flag |
| `--object-backend` | `noobaa` | Backend for `run fio --object` and a bare `run`: `noobaa` or `rgw`. On `run object`, the word `noobaa` or `rgw` selects it |
| `--object-profile` | `standard` | Object profile: `smoke`, `standard`, `scale`, or `large` |
| `--object-image` | `ghcr.io/paraggit/odf-io-stress:latest` | Custom object worker image. Overrides the profile and the config file |
| `--object-buckets` | `10` | Number of object buckets |
| `--object-count` | `5000` | Objects per bucket |
| `--object-size-mix` | `4KB:60,1MB:30,16MB:10` | Weighted object sizes |
| `--object-workers` | `4` | Worker pods per object phase |
| `--object-concurrency` | `32` | Concurrent S3 operations inside each worker pod |
| `--object-track-inflight` | `false` | Flag and count uploads that overlap another upload of the same key; never serialises uploads |
| `--object-key-layout` | `hashed` | Object key layout: `hashed`, `flat`, or `deep` |
| `--object-verify` | `full` | Object verify mode: `full`, `etag`, or `sample` |
| `--object-versioned` | `2` | How many buckets have versioning enabled |
| `--object-phases` | `create,write,read,verify,list,copy,delete,teardown` | Comma-separated object phases |
| `--object-delete-mode` | `both` | Object delete mode: `recursive`, `obc-only`, or `both` |
| `--object-storage-class` | `openshift-storage.noobaa.io` | ObjectBucketClaim StorageClass |
| `--object-obc-delete-timeout` | `10m` | Wait for ObjectBucketClaim deletion |
| `--object-provisioning` | `obc` | Bucket provisioning: `obc` or `s3` |
| `--object-seed` | empty | Hex seed; reproduces a prior object run |
| `--object-resume` | `false` | Reuse buckets from `--object-seed`. Requires an object-only run (`run object` or `--object-only`) and the `--run-id` of the run being resumed. Does not delete the namespace |
| `--object-insecure-tls` | `false` | Skip S3 TLS verification (logged) |
| `--object-force` | `false` | Run the object workload even when the capacity preflight fails |
| `--object-duration` | `0s` | Hold the write and read phases under load for this long; `0` walks the objects once. Must be less than `--object-phase-timeout`. Verify and delete never sustain, so the run still ends with one quiescent verification |
| `--object-events` | `false` | Record every S3 call as NDJSON in `<results-dir>/object-events/<pod>.ndjson` |
| `--object-event-sample` | `0` | Record 1 in N successful S3 calls; errors and retries are always recorded |
| `--health-gate` | `false` | Snapshot Ceph, ODF pod and Warning-event state before and after the run, and scrape operator errors; fail a passing run that degraded the cluster |
| `--leak-check` | `false` | Reconcile RBD images, CephFS subvolumes and ceph-csi omap keys against Kubernetes; fail a passing run that leaked one |
| `--resource-check` | `false` | Analyze node and namespace CPU and memory consumption to detect ODF product bugs (memory leaks, excessive CPU, OOM risk) |
| `--ceph-tools-namespace` | `openshift-storage` | Namespace holding the `rook-ceph-tools` pod and the ODF components |
| `--leak-confirm-delay` | `30s` | Gap between the leak check's two passes; an orphan must survive it to be reported |

## Recipes

`odf-io-stress options` prints `recipes[]` with `argv`, PVC counts, `deletesNamespace`, and `durationSeconds`. No recipe cleans up before it starts; add `--initial-cleanup` for that. The default namespace gets the run id appended. `durationSeconds` is a rough wall-clock budget: pods run together, jobs on one pod run one after another.

| Recipe | Run |
|--------|-----|
| `smoke` | 1 RBD volume, 30s FIO, no lifecycle |
| `write-verify` | 1 RBD volume, one crc32c write-and-verify, no lifecycle |
| `app-vm` | `vm` profile on 1 RBD volume, lifecycle skipped |
| `app-database` | `database` profile on 1 RBD volume, lifecycle skipped |
| `full` | 4 RBD and 4 CephFS, stress, lifecycle, and verify |

```bash
odf-io-stress run fio --recipe app-vm --results-dir results/app-vm
odf-io-stress run fio --recipe smoke --runtime 15 --results-dir results/smoke
```

## generate-config options

| Flag | Default | Purpose |
|------|---------|---------|
| `-o, --output` | `odf-io-stress.yaml` | Output path. `-` writes to stdout |
| `--force` | `false` | Overwrite an existing file |

## Read the result

Stdout of `run` is one JSON object. The same bytes are `summary.json` in the results directory. Logs and the human `=== RESULTS ===` block go to stderr.

`options` on that object is the effective flag set for the run. `num-pvc` is present only when the RBD and CephFS counts are equal. `rbd-num-pvc` and `cephfs-num-pvc` are always the counts that were used. An object-only run (`run object`, or `--object-only` on a bare `run`) omits `phase1`, `lifecycle`, and the FIO and volume flags. Its human results block has the object lines only, and the log does not say phase 1 was skipped.

| Exit | Meaning | What to read |
|------|---------|----------------|
| 0 | Pass | `summary.json` |
| 1 | Run finished, one or more jobs failed | `summary.json` `failures`, then those jobs in `report.json` |
| 2 | Bad config or usage | `error` in the JSON. No report. |
| 3 | Cluster step failed before the run finished cleanly | `error` in the JSON. `summary.json` is written when the results directory exists. |
| 4 | Workload passed but a cluster health or leak check failed | `findings` in `summary.json` |

An object run uses the same numbers for two more outcomes. Exit 2 is also a cleanup failure after the object workload itself passed (stuck OBC finalizers or a namespace left behind); `summary.json` is written in that case. Exit 3 is also an infrastructure failure (`infra-fail`: the worker was OOMKilled, evicted, or exited without a final result). A skipped capability does not fail the run. A hidden `s3-worker` subcommand runs inside the worker pod; it is not part of `odf-io-stress options`. A FIO job whose exec exits 0 with no output is an `infra-fail` and exits 3 the same way, unless a job also failed (exit 1).

`failures[]` fields: `pod`, `job`, `storage`, `volumeMode`, `exitCode`, `durationSeconds`, `error`, `classification`.

`findings[]` is present only when `--health-gate`, `--leak-check`, or `--resource-check` ran. Fields: `kind`, `severity`, `summary`, `detail`, `count`. `severity` is `error` or `warn`. A finding never downgrades a failure: exit 4 is reached only from exit 0, so a run with failed jobs still exits 1 and still carries its findings. Only `severity: error` escalates; every probe failure (no `rook-ceph-tools` pod, an unreadable pool) is `warn`.

`kind` values: `ceph-health`, `pg-not-clean`, `slow-ops`, `blocklist`, `osd-down`, `mon-quorum`, `pod-restart`, `pod-not-ready`, `k8s-event`, `operator-errors`, `probe-failed` (health gate); `leak-rbd-image`, `leak-subvolume`, `leak-subvolume-snapshot`, `leak-omap-key`, `leak-rbd-trash`, `leak-snap-omap-key`, `leak-pre-existing`, `leak-probe-failed` (leak check); `resource-memory-leak`, `resource-cpu-hog`, `resource-abnormal-usage`, `node-memory-pressure`, `node-cpu-hog`, `odf-process-cpu-spin`, `odf-process-memory-hog`, `odf-daemon-skew` (resource check). `leak-rbd-trash`, `leak-snap-omap-key`, `leak-pre-existing` and both `*probe-failed` kinds are always `warn`; the rest are `error` when attributable to this run.

`classification`:

- `harness` — likely a verify false positive: `bad magic header`, `bad header length`, or `crc32c` verify failed on a Block volume
- `storage` — the job failed for another reason
- `unknown` — the failure text was empty
- `infra` — object worker was OOMKilled, evicted, or exited without a final result; or a FIO job's exec session exited 0 with no output, meaning the stream ended before fio finished (the harness lost its connection, not a storage verdict). Exit 3, counted under `summary.phase1.infra` and `summary.infra`, never as a pass
- `cleanup` — object cleanup left an OBC, ObjectBucket, or namespace behind

`durationSeconds` is seconds. In `report.json`, `duration` is a Go `time.Duration` in nanoseconds.

Per-job files in the same directory are named `<pod>-<job>.json`. Full FIO output is on those records and in `report.json`, not in `summary.json`.
