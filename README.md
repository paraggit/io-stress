# odf-io-stress

ODF IO stress testing tool for RBD, CephFS, and object storage on NooBaa or Ceph RGW. It creates PVC/pod pairs on an OpenShift Data Foundation cluster, runs FIO workloads, exercises volume lifecycle operations (expand, clone, snapshot/restore), and verifies data integrity. `run object` runs an S3 object workload. `run fio --object` runs that workload in the same namespace as FIO.

## Prerequisites

- Go 1.26+
- Access to an OpenShift/Kubernetes cluster with ODF (RBD and CephFS StorageClasses)
- Cluster access via kubeconfig (`--kubeconfig`, `cluster.kubeconfig`, `KUBECONFIG`, or `~/.kube/config`)

## Build

```bash
make build
# or
go build -o odf-io-stress ./cmd/odf-io-stress
```

The object workload runs from a container image. Build and push it before a cluster run:

```bash
make image          # IMAGE defaults to quay.io/paraggit/odf-io-stress:$(VERSION)
make image-push
```

How to tag, push, and pass your own image is in [docs/object-image.md](docs/object-image.md).

## Release

Every merge (push) to `main` triggers GitHub Actions to test, cross-compile binaries, publish a GitHub Release, and push the worker image to GitHub Container Registry.

Version format: `v0.0.<run_number>-<short_sha>` (for example `v0.0.12-a1b2c3d`).

The image tags are `ghcr.io/paraggit/odf-io-stress:<version>` and `ghcr.io/paraggit/odf-io-stress:latest`. A run uses `ghcr.io/paraggit/odf-io-stress:latest` unless `--object-image` is set. The same build is also pushed to `quay.io/paraggit/odf-io-stress` when the `QUAY_USERNAME` and `QUAY_PASSWORD` secrets are set. Details are in [docs/object-image.md](docs/object-image.md).

Artifacts (linux/darwin × amd64/arm64) and SHA256 checksums are attached to the release. Locally you can build the same set with:

```bash
make release-binaries
```

## Usage

```bash
./odf-io-stress run fio [flags]
./odf-io-stress run object [noobaa|rgw] [flags]
./odf-io-stress run test snapshot-lifecycle [flags]
./odf-io-stress run test clone-lifecycle [flags]
./odf-io-stress options
./odf-io-stress example workload
./odf-io-stress example workload fio
./odf-io-stress example workload object
./odf-io-stress example test
./odf-io-stress example test snapshot-lifecycle
./odf-io-stress example test clone-lifecycle
```

`run fio` is the volume suite. `run object` is the object suite, and the backend word defaults to `noobaa`. `run test snapshot-lifecycle` and `run test clone-lifecycle` execute snapshot and clone chain depth and loop tests. `run fio --object` runs both in one namespace; `--object-backend` selects `noobaa` or `rgw` for that combined run. A bare `run` with no workload name still runs FIO, and `--object` / `--object-only` on that form still work.

`options` prints every `run` and `generate-config` flag as JSON, including defaults and the flag interactions an agent needs. `AGENTS.md` lists the same options. `example workload` prints the FIO and object run examples and does not touch the cluster. `example workload fio` and `example workload object` print one catalog. Run without `--config` uses built-in defaults. Pass `--config` to load a YAML or JSON file; explicitly set CLI flags override matching config fields.

### Merge order

1. Built-in defaults (`NewDefault()`)
2. Config file (when `--config` is set)
3. `--recipe`, when set (`smoke`, `write-verify`, `app-vm`, `app-database`, `full`)
4. Explicitly set CLI flags only (`Changed()`), which override the recipe
5. Derived defaults (e.g. `sustain_runtime = runtime*3` when unset)
6. Validation

### Examples

```bash
# Default run (4 PVC/pod pairs per backend)
./odf-io-stress run fio

# Smaller / faster smoke run
./odf-io-stress run fio --recipe smoke --results-dir results/smoke

# App workload on one RBD volume
./odf-io-stress run fio --recipe app-vm --results-dir results/app-vm

# Recipe plus an override
./odf-io-stress run fio --recipe smoke --runtime 15

# 4KiB FIO block size
./odf-io-stress run fio --bs 4k --recipe smoke

# FIO container image. The built-in image is quay.io/ocsci/nginx:fio
./odf-io-stress run fio --image quay.io/my-org/nginx:fio --recipe smoke

# Machine-readable FIO output
./odf-io-stress run fio --format json --recipe smoke

# Human-readable FIO output
./odf-io-stress run fio --format normal --recipe smoke

# Per-backend PVC counts
./odf-io-stress run fio --rbd-num-pvc 2 --cephfs-num-pvc 6

# Name the StorageClass for each backend
./odf-io-stress run fio --rbd-storage-class ocs-storagecluster-ceph-rbd --rbd-num-pvc 1
./odf-io-stress run fio --cephfs-storage-class ocs-storagecluster-cephfs --cephfs-num-pvc 1

# 20Gi volumes
./odf-io-stress run fio --pvc-size 20Gi --recipe smoke

# Run from config; flags override file values
./odf-io-stress run fio --config odf-io-stress.yaml
./odf-io-stress run fio --config config.json --rbd-num-pvc 2 --runtime 30

# Target a specific cluster
./odf-io-stress run fio --kubeconfig ~/.kube/my-odf.kubeconfig

# Create and delete this namespace for the run
./odf-io-stress run fio --namespace io-stress-lab --recipe smoke

# PVC and pod names start with lab-io
./odf-io-stress run fio --prefix lab-io --recipe smoke

# Preview manifests without creating resources
./odf-io-stress run fio --dry-run

# Create PVCs and pods only (no FIO; resources kept)
./odf-io-stress run fio --setup-only --num-pvc 4

# FIO stress only (skip lifecycle clone/snapshot and phase-3 verify_only)
./odf-io-stress run fio --skip-lifecycle

# Skip FIO stress. Lifecycle and the verify phase still run
./odf-io-stress run fio --skip-fio-stress --num-pvc 1

# Data verification: write then crc32c-verify immediately (no stress suite, no lifecycle)
./odf-io-stress run fio --write-verify
./odf-io-stress run fio --write-verify --fio-size 2G
./odf-io-stress run fio --write-verify --rbd-num-pvc 2 --cephfs-num-pvc 0
./odf-io-stress run fio --write-verify --num-pvc 4 --no-cleanup

# Lifecycle integrity verify (default): seed then verify_only on clone/restore
./odf-io-stress run fio --seed-size 256m

# Run expand, clone, and snapshot on every pod
./odf-io-stress run fio --lifecycle-interval 1 --num-pvc 2

# Grow each lifecycle PVC to 3 times its size
./odf-io-stress run fio --expand-factor 3 --lifecycle-interval 1 --num-pvc 1

# Use this VolumeSnapshotClass for snapshot and restore
./odf-io-stress run fio --snapshot-class ocs-storagecluster-rbdplugin-snapclass --rbd-num-pvc 1

# Background randrw during lifecycle, for 60 seconds
./odf-io-stress run fio --sustain-runtime 60 --lifecycle-interval 1 --num-pvc 1

# Wait up to 10 minutes for PVCs and pods. RBD clone and restore use this wait
./odf-io-stress run fio --timeout 10m --recipe smoke

# Wait up to 30 minutes for a CephFS clone or restore to bind
./odf-io-stress run fio --clone-timeout 30m --cephfs-num-pvc 1

# Keep resources after the run
./odf-io-stress run fio --no-cleanup

# Run with application workload profiles
./odf-io-stress run fio --app-type nfs
./odf-io-stress run fio --app-type vm,database
./odf-io-stress run fio --app-type nfs,vm,database --runtime 120

# Run FIO jobs one at a time
./odf-io-stress run fio --sequential --recipe smoke

# Parallel FIO, including when a config file set sequential
./odf-io-stress run fio --config odf-io-stress.yaml --sequential=false

# At most two pods run FIO at once. 0 is unlimited
./odf-io-stress run fio --max-parallel 2 --num-pvc 4

# Create, bind, and expand one volume at a time
./odf-io-stress run fio --max-parallel-provision 1 --num-pvc 4

# Start each FIO job at a byte offset
./odf-io-stress run fio --offset 1M --recipe smoke

# Object workload only (no PVCs). See "Object workload" below.
./odf-io-stress run object noobaa --object-profile smoke --results-dir results/object-smoke

# Snapshot lifecycle test with depth 4 and 10 iterations
./odf-io-stress run test snapshot-lifecycle --depth 4 --run-loop 10

# Clone lifecycle test with depth 4 and 10 iterations
./odf-io-stress run test clone-lifecycle --depth 4 --run-loop 10

# Same phases against Ceph RGW (OBC provisioning)
./odf-io-stress run object rgw --object-profile smoke --results-dir results/object-rgw-smoke
```

### Generate config

Write a sample YAML config with current defaults:

```bash
./odf-io-stress generate-config                    # writes odf-io-stress.yaml
./odf-io-stress generate-config -o my.yaml
./odf-io-stress generate-config -o -               # stdout
./odf-io-stress generate-config -o my.yaml --force # overwrite existing file
```

Format is detected by file extension (`.yaml`, `.yml`, or `.json`).

### Config schema (abbreviated)

```yaml
cluster:
  namespace: odf-io-stress
  kubeconfig: ""   # empty → KUBECONFIG env or ~/.kube/config
  rbd:
    num_pvc: 4
    storage_class: ocs-storagecluster-ceph-rbd
  cephfs:
    num_pvc: 4
    storage_class: ocs-storagecluster-cephfs
  pvc_size: 10Gi
  prefix: odf-io
  results_dir: ""    # empty → results/<timestamp> ; CLI: --results-dir
  wait_timeout: 5m
  clone_timeout: 20m           # CephFS clone/restore Bound wait (RBD uses wait_timeout)
  max_parallel_provision: 4    # in-flight PVC create/bind/pod create and clone/restore/expand
  seed_size: 512m              # Block integrity seed/verify extent (see Data integrity verify)
  write_verify: false          # true → single write+immediate crc32c job; skips stress suite and lifecycle
  setup_only: false            # true → create PVCs/pods and exit (implies no_cleanup)
  app_types: [nfs, vm, database]  # optional, comma-separated in CLI
  # ... lifecycle, cleanup, sustain, etc.

tools:
  fio:
    image: quay.io/ocsci/nginx:fio
    runtime: 60
    size: 1G
    block_size: "512"
    offset: "512"
    output_format: json
    parallel: true
    suites:
      common: []       # all volumes
      filesystem: []   # Filesystem volumeMode
      block: []        # Block volumeMode
      cephfs_rwx: []   # CephFS RWX shared tests
      lifecycle: []    # reduced suite for phase 2/3

  # Reserved for future IO engines — ignored in v1 (warning if non-empty)
  vdbench: {}
  smallfiles: {}

  object:
    enabled: false                 # true via `run object` or `run fio --object`
    profile: standard              # smoke | standard | scale | large
    image: ghcr.io/paraggit/odf-io-stress:latest
    buckets: 10
    objects_per_bucket: 5000
    key_layout: hashed             # hashed | flat | deep
    verify_mode: full              # full | etag | sample
    phases: [create, write, read, verify, list, copy, delete, teardown]
    delete_mode: both              # recursive | obc-only | both
    seed: ""                       # empty → random; printed and stored in summary.json
```

Each suite entry is a pattern with `name`, optional `category`/`size`/`runtime`, and FIO-native `params` (e.g. `rw`, `bs`, `ioengine`). Run `generate-config` for a full sample including default suites.

### Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--config` | _(none)_ | Path to YAML (`.yaml`/`.yml`) or JSON (`.json`) config file |
| `--recipe` | _(none)_ | Named run: `smoke`, `write-verify`, `app-vm`, `app-database`, `full`. Other flags override it. `odf-io-stress options` lists each recipe |
| `--kubeconfig` | _(default loading)_ | Path to kubeconfig (else `KUBECONFIG` or `~/.kube/config`) |
| `-n, --num-pvc` | `4` | Set both RBD and CephFS PVC/pod counts |
| `--rbd-num-pvc` | `4` | RBD PVC/pod pairs. If set alone (without `--cephfs-num-pvc` / `-n`), CephFS is set to `0` |
| `--cephfs-num-pvc` | `4` | CephFS PVC/pod pairs. If set alone (without `--rbd-num-pvc` / `-n`), RBD is set to `0` |
| `-N, --namespace` | `odf-io-stress` | Kubernetes namespace. When not set, the run id is appended (`odf-io-stress-<run-id>`) |
| `--run-id` | random 8 hex | Run id appended to resource names, the namespace (unless `--namespace` is set), the results directory, and the result files |
| `--initial-cleanup` | `false` | Delete and recreate the namespace before the run starts |
| `--rbd-storage-class` | `ocs-storagecluster-ceph-rbd` | RBD StorageClass |
| `--cephfs-storage-class` | `ocs-storagecluster-cephfs` | CephFS StorageClass |
| `--pvc-size` | `10Gi` | PVC size |
| `-i, --image` | `quay.io/ocsci/nginx:fio` | FIO container image |
| `-r, --runtime` | `60` | FIO runtime (seconds) |
| `-b, --bs` | `512` | FIO block size |
| `--offset` | `512` | FIO offset |
| `--fio-size` | `1G` | FIO file/device size |
| `--seed-size` | `512m` | Block integrity seed/verify extent (sequential, not time-based) |
| `-p, --prefix` | `odf-io` | Resource name prefix |
| `--results-dir` | `results/<timestamp>` | Directory for `report-<run-id>.json` and `summary-<run-id>.json`; the run id is appended to the directory name |
| `-t, --timeout` | `5m` | Wait timeout for PVC/pod readiness |
| `--clone-timeout` | `20m` | Bound wait for clone/restore PVCs on CephFS (RBD uses `--timeout`) |
| `-f, --format` | `json` | FIO output format (`json`, `normal`) |
| `--sequential` | `false` | Run FIO jobs sequentially (`tools.fio.parallel=false`) |
| `--max-parallel` | `0` | Max concurrent pods (`0` = unlimited) |
| `--max-parallel-provision` | `4` | Max in-flight PVC create, bind, pod create, clone, restore, and expand operations |
| `--no-cleanup` | `false` | Skip resource cleanup on exit |
| `--dry-run` | `false` | Emit YAML manifests only |
| `--lifecycle-interval` | `4` | Run lifecycle ops on every Nth pod |
| `--skip-lifecycle` | `false` | Skip lifecycle storm and verify phases |
| `--skip-fio-stress` | `false` | Skip FIO stress phase |
| `--write-verify` | `false` | Write then crc32c-verify in the same FIO job (`--do_verify=1 --verify_backlog=1`); skips the stress suite and lifecycle |
| `--setup-only` | `false` | Create PVCs and pods, wait until Ready, then exit (no FIO/lifecycle; implies `--no-cleanup`) |
| `--expand-factor` | `2` | PVC expand size multiplier |
| `--snapshot-class` | _(auto)_ | Override VolumeSnapshotClass |
| `--depth` | `1` | Number of snapshot/clone levels in the chain. Each new snapshot or clone is created from the previous one |
| `--run-loop` | `10` | Number of times the complete lifecycle operation should be repeated |
| `--sustain-runtime` | `runtime*3` | Sustain workload duration (seconds) |
| `--app-type` | _(none)_ | Comma-separated app profiles from `tools.fio.app_suites` (built-ins: `nfs`, `vm`, `database`, `messaging`, `ai`) |
| `--object` | `false` | On `run fio` or a bare `run`, also run the object workload in the same namespace |
| `--object-only` | `false` | On a bare `run`, run only the object workload. Sets RBD and CephFS PVC counts to 0 and skips FIO. `run object` does this without the flag |
| `--object-backend` | `noobaa` | Backend for `run fio --object` and a bare `run`: `noobaa` or `rgw`. On `run object`, pass `noobaa` or `rgw` as a word |
| `--object-profile` | `standard` | `smoke`, `standard`, `scale`, or `large`. Applied before the other object flags |
| `--object-image` | `ghcr.io/paraggit/odf-io-stress:latest` | Custom worker image. Overrides the profile and the config file. The image must contain this binary |
| `--object-buckets` | `10` | Number of buckets |
| `--object-count` | `5000` | Objects per bucket |
| `--object-size-mix` | `4KB:60,1MB:30,16MB:10` | Weighted sizes, for example `4KB:80,1MB:20` |
| `--object-workers` | `4` | Worker pods per phase |
| `--object-key-layout` | `hashed` | `hashed`, `flat`, or `deep` |
| `--object-verify` | `full` | `full` (every byte), `etag`, or `sample` |
| `--object-versioned` | `2` | How many buckets have versioning enabled |
| `--object-phases` | all eight | Comma-separated subset. Order is always create, write, read, verify, list, copy, delete, teardown |
| `--object-delete-mode` | `both` | `recursive`, `obc-only`, or `both` |
| `--object-storage-class` | `openshift-storage.noobaa.io` | ObjectBucketClaim StorageClass |
| `--object-obc-delete-timeout` | `10m` | Wait for ObjectBucketClaim deletion |
| `--object-provisioning` | `obc` | `obc` or `s3` (direct `CreateBucket` with the `noobaa-admin` secret; rejected for `rgw`) |
| `--object-seed` | random | 64 hex characters. Reproduces bucket names and object bytes |
| `--object-resume` | `false` | Reuse buckets from `--object-seed`. Requires an object-only run (`run object` or `--object-only`) and the `--run-id` of the run being resumed. Does not delete the namespace |
| `--object-insecure-tls` | `false` | Skip S3 TLS verification. Logged on the control plane and in the worker |
| `--object-force` | `false` | Start the write phase even when the capacity preflight fails |
| `--object-duration` | `0s` | Hold the write and read phases under load for this long. `0` walks the objects once. Must be less than `--object-phase-timeout` |
| `--object-concurrency` | `32` | Concurrent S3 operations inside each worker pod. The profile sets the default |
| `--object-track-inflight` | `false` | Flag and count uploads that overlap another upload of the same key. Observes only; never serialises uploads |
| `--object-events` | `false` | Record every S3 call as NDJSON under `<results-dir>/object-events/` |
| `--object-event-sample` | `0` | Record 1 in N successful S3 calls. Errors and retries are always recorded |
| `--health-gate` | `false` | Snapshot Ceph, ODF pod and Warning-event state before and after the run, and scrape operator errors; fail a passing run that degraded the cluster |
| `--leak-check` | `false` | Reconcile RBD images, CephFS subvolumes and ceph-csi omap keys against Kubernetes; fail a passing run that leaked one |
| `--resource-check` | `false` | Analyze node and namespace CPU and memory consumption to detect ODF product bugs (memory leaks, excessive CPU, OOM risk) |
| `--ceph-tools-namespace` | `openshift-storage` | Namespace holding the `rook-ceph-tools` pod and the ODF components |
| `--leak-confirm-delay` | `30s` | Gap between the leak check's two passes; an orphan must survive it to be reported |

`generate-config` flags:

| Flag | Default | Description |
|------|---------|-------------|
| `-o, --output` | `odf-io-stress.yaml` | Output path (`-` for stdout) |
| `--force` | `false` | Overwrite existing output file |

## Object workload

`run object` runs an S3 object workload by itself: PVC counts become 0 and FIO is skipped. The backend word is `noobaa` (the default) or `rgw`. `run fio --object` runs that workload in the same namespace as FIO, and `--object-backend` selects the backend for that combined run. A bare `run` is unchanged unless you pass `--object` or `--object-only`. The same phase engine, worker image, and profiles apply to both backends.

`run object rgw` reuses the object workload through ObjectBucketClaims: it discovers the StorageClass whose provisioner is `openshift-storage.ceph.rook.io/bucket` unless you set `--object-storage-class`, and validation rejects `--object-provisioning=s3` (OBC is the supported path for RGW). Scale and large profiles are unchanged.

The control plane uses only the Kubernetes API. Worker pods run this binary's `s3-worker` command and make every S3 call, including bucket creation when `--object-provisioning s3`. Build an image with `make image` and pass it on the command line with `--object-image`. The default is `ghcr.io/paraggit/odf-io-stress:latest`. [docs/object-image.md](docs/object-image.md) is the build and push walkthrough.

Bucket names come from the seed: `<key-prefix>-<first 8 hex chars>-<ordinal>`, for example `objstress-4f2a9c1d-007`. The seed is random when unset, printed on stderr, and stored in `summary.json` as `options.object-seed`. Object bytes are derived from that seed, so a later verify does not need a saved object list. Repeat the same profile, bucket count, object count, size mix, and key layout when you resume.

### Breaking the cluster while the workload runs

The workload is both the load generator and the correctness oracle. It does not inject faults itself: you break the cluster with a separate tool (krkn, a node drain, deleting a NooBaa pod) while the workload holds sustained object IO, and then it tells you whether NooBaa lost or corrupted anything. Everything below exists to make the answer trustworthy.

**Sustained load.** `--object-duration` keeps the write and read phases re-walking their objects for that long instead of passing over them once, so there is a window to break something in. Rewrites are byte-identical — the payload is a pure function of the seed, bucket, key and version — so repeated writes do not change what a later verify expects. Verify and delete never sustain: verify is the quiescent check that runs once the load has stopped, and a concurrent delete would make an object's existence underivable from the seed. Keep the duration below `--object-phase-timeout`, which is the worker pod's deadline.

```bash
# 30 minutes of object IO, then one full verification of every object
./odf-io-stress run object noobaa --object-duration 30m --results-dir results/sustained
```

**The event stream.** A run summary tells you how many operations failed, but not *when*, and a fault injected by another tool happened on its own clock. `--object-events` records every attempted S3 call as one line of NDJSON — timestamp, bucket, key, operation, `ok`/`retry`/`error`, S3 code, HTTP status, request id, latency — so a run can be lined up against the fault timeline afterwards. Workers write it to their stdout and the control plane collects it into `<results-dir>/object-events/<pod>.ndjson`.

On a long run the volume matters, so `--object-event-sample N` records only 1 in N successful operations. Errors and retries are never sampled out: a failure is the evidence the run exists to produce.

```bash
# Which bucket was failing, and when
jq -r 'select(.status=="error") | "\(.ts) \(.bucket) \(.op) \(.code)"' \
  results/sustained/object-events/*.ndjson

# Retries per minute, to find the edges of a fault window
jq -r 'select(.status=="retry") | .ts[0:16]' \
  results/sustained/object-events/*.ndjson | sort | uniq -c
```

**Telling "never written" from "lost".** A verify pass sees only a bucket's final state, so a missing object is ambiguous: either a fault killed its write during the run, or NooBaa dropped an object it had already acknowledged. Only the second is a bug. The write phase therefore records the objects it knows it never wrote and passes them to verify as an exclusion list, so a missing object inside the list is reported as expected and a missing object outside it still fails the run. The list is kept as merged index ranges, so its size tracks the number of fault windows rather than the number of objects. It appears in the per-bucket results as `unwrittenRanges`, `unwrittenCount` and, on the verify side, `skippedUnwritten`.

**Isolating NooBaa concurrency problems.** The workload's concurrency model is the thing under test, so none of the diagnostics below change it: keys stay deterministic, workers keep disjoint shards, buckets stay shared, and sustained mode still overwrites byte-identical objects. They only record what happened, so a failure can be placed on the server or on the harness.

- **Run id.** Every event and per-bucket result carries `runId`, and the run id is already part of the namespace, bucket names and results directory, so two runs never share an object namespace. Pass `--run-id` to choose it.
- **Concurrency matrix.** `--object-workers` sets the worker pods and `--object-concurrency` sets the concurrent S3 operations inside each one. Each result records `concurrency`, and `summary.json` records both under `options`.
- **Per-attempt record.** Each event carries `start` and `ts`, so the attempt's window is known, plus `attempt`, `requestId` (on success as well as failure), the S3 error text in `error`, and `iteration`, the sustained pass the call belongs to (1 is the first walk of the shard).
- **Same-key overlap.** `--object-track-inflight` registers every upload. When a key is already being uploaded, both uploads get `overlap: true` and an `inFlight` count on their events, the first few are logged, and the result's `concurrentSameKey` counts them. Uploads are never delayed. `concurrentSameKey: 0` means the harness never collided with itself, which points a failure at the server.
- **Failures by operation.** Results carry `s3OpErrors` and `s3OpRetries` keyed `<op>/<code>`, such as `PutObject/InternalError`, and the run summary prints the top few.

```bash
# The four matrix cells; compare the same workload at each
./odf-io-stress run object noobaa --object-duration 10m --object-events --object-track-inflight \
  --object-workers 1 --object-concurrency 1  --results-dir results/w1-c1
./odf-io-stress run object noobaa --object-duration 10m --object-events --object-track-inflight \
  --object-workers 4 --object-concurrency 1  --results-dir results/w4-c1
./odf-io-stress run object noobaa --object-duration 10m --object-events --object-track-inflight \
  --object-workers 1 --object-concurrency 10 --results-dir results/w1-c10
./odf-io-stress run object noobaa --object-duration 10m --object-events --object-track-inflight \
  --object-workers 4 --object-concurrency 10 --results-dir results/w4-c10

# Uploads that failed, with the request id to look up in the NooBaa logs
jq -r 'select(.op=="PutObject" and .status!="ok") | "\(.ts) it=\(.iteration) \(.key) \(.code) \(.requestId) \(.error)"' \
  results/w4-c10/object-events/*.ndjson

# Failures that happened while the same key was being uploaded twice
jq -r 'select(.overlap==true and .status!="ok") | "\(.key) \(.status) \(.code)"' \
  results/w4-c10/object-events/*.ndjson
```

A run that never sets `--object-duration` or `--object-events` behaves exactly as it did before: a single pass, no event stream, and an empty exclusion list.

### Examples

```bash
# Short run: 2 buckets, 500 objects, full verify, no PVCs
./odf-io-stress run object noobaa --object-profile smoke --results-dir results/object-smoke

# Same phases against Ceph RGW (OBC provisioning)
./odf-io-stress run object rgw --object-profile smoke --results-dir results/object-rgw-smoke

# Default shape: 10 buckets, 5000 objects each
./odf-io-stress run object --object-profile standard --results-dir results/object-standard

# One million small objects across 50 buckets (sampled verify)
./odf-io-stress run object --object-profile scale --results-dir results/object-scale

# Large multipart objects
./odf-io-stress run object --object-profile large --results-dir results/object-large

# Large multipart objects on Ceph RGW
./odf-io-stress run object rgw --object-profile large --results-dir results/object-rgw-large

# Shrink a profile. Explicit flags override the profile
./odf-io-stress run object --object-profile smoke --object-buckets 1 --object-count 20

# Use your own worker image instead of ghcr.io/paraggit/odf-io-stress:latest
./odf-io-stress run object --object-profile smoke \
  --object-image quay.io/my-org/odf-io-stress:dev \
  --results-dir results/object-smoke

# Object workload and a FIO smoke recipe in the same namespace
./odf-io-stress run fio --recipe smoke --object --object-profile smoke --results-dir results/both

# Hold NooBaa under object IO for 30 minutes, then verify every object.
# Inject faults from another terminal while this runs
./odf-io-stress run object noobaa --object-duration 30m \
  --results-dir results/noobaa-sustained

# The same run, recording every S3 call so failures can be matched against
# when the faults were injected
./odf-io-stress run object noobaa --object-duration 30m --object-events \
  --results-dir results/noobaa-fault-window

# A four-hour scale run. Every error and retry is recorded, but only 1 in
# 100 successes, so the stream stays a manageable size
./odf-io-stress run object noobaa --object-profile scale \
  --object-duration 4h --object-events --object-event-sample 100 \
  --results-dir results/noobaa-scale

# Load now, verify later: keep the buckets, then check them in a second run.
# Copy object-seed from the first summary
./odf-io-stress run object noobaa --object-duration 10m \
  --object-phases create,write,read --no-cleanup \
  --results-dir results/noobaa-load
./odf-io-stress run object --object-resume --object-seed <seed> \
  --object-phases verify --results-dir results/noobaa-check

# Print ObjectBucketClaim and worker-pod YAML. Creates nothing
./odf-io-stress run object --object-profile smoke --dry-run

# Name the RGW bucket StorageClass instead of discovering it
./odf-io-stress run object rgw --object-profile smoke \
  --object-storage-class ocs-storagecluster-ceph-rgw --dry-run

# Flat keys (one prefix) and ETag checks
./odf-io-stress run object --object-profile smoke --object-key-layout flat --object-verify etag

# Deep key layout
./odf-io-stress run object --object-profile smoke --object-key-layout deep

# Hashed key prefixes and a full read of every object
./odf-io-stress run object --object-profile smoke --object-key-layout hashed --object-verify full

# Verify a 1% sample of objects
./odf-io-stress run object --object-profile smoke --object-verify sample

# Half the objects are 4KB and half are 64KB
./odf-io-stress run object --object-profile smoke --object-size-mix 4KB:50,64KB:50

# One worker pod per object phase
./odf-io-stress run object --object-profile smoke --object-workers 1

# Version both smoke buckets. The smoke profile itself versions one
./odf-io-stress run object --object-profile smoke --object-versioned 2

# Keep the buckets, then verify them later. Copy object-seed from the first summary
./odf-io-stress run object --object-profile smoke --no-cleanup --results-dir results/object-keep
./odf-io-stress run object --object-resume --object-seed <seed> \
  --object-profile smoke --object-phases verify --results-dir results/object-verify

# Write, then stop before delete, using a seed you choose
./odf-io-stress run object --object-profile smoke \
  --object-seed 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef \
  --object-phases create,write,verify --no-cleanup

# Empty every bucket before deleting its claim
./odf-io-stress run object --object-profile smoke --object-delete-mode recursive

# Delete claims while the buckets are still full (finalizer case)
./odf-io-stress run object --object-profile smoke --object-delete-mode obc-only

# Empty even-ordinal buckets and delete odd-ordinal claims while they are still full
./odf-io-stress run object --object-profile smoke --object-delete-mode both

# Wait 20 minutes for ObjectBucketClaim deletion
./odf-io-stress run object --object-profile smoke --object-obc-delete-timeout 20m

# NooBaa buckets provisioned by ObjectBucketClaims
./odf-io-stress run object noobaa --object-provisioning obc --object-profile smoke

# Create buckets with the noobaa-admin secret instead of ObjectBucketClaims
./odf-io-stress run object --object-profile smoke --object-provisioning s3

# Start the write phase even when the capacity preflight fails
./odf-io-stress run object --object-profile large --object-force

# Skip S3 TLS verification. The skip is logged
./odf-io-stress run object --object-profile smoke --object-insecure-tls

# From a config file; flags still override
./odf-io-stress run object --config odf-io-stress.yaml --object-profile smoke
./odf-io-stress run object --config odf-io-stress.yaml \
  --object-image quay.io/my-org/odf-io-stress:dev
```

A phase list that omits `create` has to be a resume (`run object --object-resume --object-seed`, or `--object-resume --object-only --object-seed` on a bare `run`). Otherwise a run with `--initial-cleanup` would delete the buckets the later phases need. Pass the same `--run-id` as the run you resume. `--object-resume` also skips deleting the namespace at the end. `--no-cleanup` on the first run is what leaves the buckets in place.

`--setup-only` still wins when both are set: the command provisions (nothing, on an object-only run) and exits before the object phases.

### Profiles

| Profile | Buckets | Objects each | Sizes | Workers | Verify |
|---------|---------|--------------|-------|---------|--------|
| `smoke` | 2 | 500 | 4KB, 1MB | 2 | full |
| `standard` | 10 | 5,000 | 4KB, 1MB, 16MB | 4 | full |
| `scale` | 50 | 20,000 | 4KB–64KB | 16 | sample, 1% |
| `large` | 4 | 50 | 100MB–5GB | 4 | full, multipart |

### Phases

Phases always run in this order. `--object-phases` selects a subset.

| Phase | What it does |
|-------|----------------|
| `create` | Create ObjectBucketClaims (or S3 buckets), probe capabilities, enable versioning |
| `write` | PUT every object. Multipart above 16MB. A 1% sample is read back immediately |
| `read` | GET and HEAD, with some range reads |
| `verify` | `full`, `etag`, or `sample`. A mismatch names the key, both SHA-256 values, and the first bad byte |
| `list` | Paginated listing, prefix/delimiter, and version listing on versioned buckets |
| `copy` | Server-side copy of a sample under `copies/` |
| `delete` | Empty buckets and/or leave them full, depending on `--object-delete-mode` |
| `teardown` | Confirm recursive buckets are empty, then delete the claims |

`delete_mode: both` (the default) empties even-numbered buckets and deletes odd-numbered claims while they are still full. A single bucket uses `obc-only`, so the finalizer path is the one that runs.

Versioning, multipart, version listing, copy, and batch delete are probed first. `NotImplemented`, `MethodNotAllowed`, `AccessDenied`, HTTP 403, HTTP 405, and HTTP 501 skip that operation. A supported operation that then fails fails the run.

### Config

`generate-config` writes `tools.object` with the standard profile and `enabled: false`.

```yaml
tools:
  object:
    enabled: true
    profile: smoke
    image: ghcr.io/paraggit/odf-io-stress:latest
    provisioning: obc          # obc | s3
    storage_class: openshift-storage.noobaa.io
    noobaa_namespace: openshift-storage
    buckets: 2
    objects_per_bucket: 500
    versioned_buckets: 1
    versions_per_key: 3
    key_prefix: objstress
    key_layout: hashed         # hashed | flat | deep
    verify_mode: full          # full | etag | sample
    verify_sample_pct: 1
    delete_mode: both          # recursive | obc-only | both
    insecure_tls: false
    capacity_preflight: true
    seed: ""
```

```bash
./odf-io-stress generate-config -o odf-io-stress.yaml
./odf-io-stress run object --config odf-io-stress.yaml
# A flag still wins over tools.object.image in the file
./odf-io-stress run object --config odf-io-stress.yaml \
  --object-image quay.io/my-org/odf-io-stress:dev
```

Before `write`, the tool runs a capacity preflight. On NooBaa it compares projected bytes with free capacity on the NooBaa CR. On RGW it compares projected logical bytes with raw `bytesAvailable` from the Ceph cluster (optimistic under replication). If the projection is larger, the run stops. `--object-force` continues. If free capacity cannot be read, the run continues and logs a warning.

Transport errors, including a short HTTP read failure, are retried in the worker (`max_retries` defaults to 5, about six seconds of backoff across the attempts). A disruption longer than that retry budget still fails the phase on the first exhausted operation. The summary records operation counts, not a time-series latency chart.

## App-type workload profiles

`--app-type` / `cluster.app_types` selects which FIO **profile suite(s)** to run. When set, those suites run on **every** RBD/CephFS PVC/pod created by `num_pvc` (standard suites and CephFS RWX are skipped). No extra dedicated app PVC is created.

```bash
# VM-like IO on all default PVCs (4 RBD + 4 CephFS)
./odf-io-stress run fio --app-type vm --runtime 60

# Same, but only 2 RBD volumes (no CephFS)
./odf-io-stress run fio --app-type vm --rbd-num-pvc 2 --runtime 60

# Multiple profiles: each pod runs nfs then database suites
./odf-io-stress run fio --app-type nfs,database --rbd-num-pvc 2 --cephfs-num-pvc 2
```

| App type | Simulates | Suggested volume shape | IO patterns |
|----------|-----------|------------------------|-------------|
| `nfs` | NFS file server | Filesystem | Small-file metadata (4k fsync), large transfers, mixed sizes, sequential append |
| `vm` | OpenShift Virtualization (CNV) | Block-oriented | virtio random IO, guest boot storm, live-migration pre-copy, snapshot commit, high QD |
| `database` | PostgreSQL/MySQL-like | Filesystem | WAL fsync, random page reads, OLTP mixed, tablespace seq write, checkpoint flush |
| `messaging` | Kafka/AMQ-like log IO | Filesystem | Append log writes, consumer random reads, burst mixed |
| `ai` | Training checkpoint / dataset | Filesystem | Large seq checkpoint write, dataset seq read, shuffle random read |

`volume_mode` on a profile is metadata for authors; runtime always applies the selected suite(s) to whatever PVCs you provisioned.

### Onboarding a new FIO app profile (no code change)

Add under `tools.fio.app_suites` in your config (or extend the sample from `generate-config`):

```yaml
cluster:
  rbd:
    num_pvc: 2
  cephfs:
    num_pvc: 0
  app_types: [backup]
tools:
  fio:
    app_suites:
      backup:
        volume_mode: Filesystem   # documentation hint; suite runs on all PVCs
        patterns:
          - name: backup-stream-seq-write
            category: backup
            params:
              rw: write
              bs: 1m
              ioengine: libaio
              direct: "1"
              iodepth: "16"
              time_based: "1"
              group_reporting: "1"
```

Then:

```bash
./odf-io-stress run fio --config my.yaml
```

Built-in profiles remain available unless you override the same key. Pattern `params` are FIO-native flags (same model as `tools.fio.suites`).

### Still missing for real ODF coverage (need more than FIO profiles)

| Gap | Why FIO-only is insufficient |
|-----|------------------------------|
| Real NFS-Ganesha / CSI NFS | Needs NFS mount + metadata tools (e.g. smallfiles) |
| Real CNV VMs | Needs KubeVirt guests, not only block FIO |
| Real databases / brokers | Needs pgbench/sysbench/kafka tools |
| Encrypted StorageClass / KMS | Mostly SC + cluster setup; FIO can run on encrypted SC once provisioned |
| Multi-attach beyond CephFS RWX | Needs CSI multi-attach orchestration |

Those belong as future `tools.*` runners, not as `app_suites` entries.

## Test phases

1. **FIO stress** — Unaligned IO, object-boundary writes, mixed block sizes, integrity checks, and backend-specific jobs (RBD block / CephFS filesystem, including RWX where applicable). With `--write-verify`, this phase is a single sequential write that verifies crc32c immediately after each IO (see below).

   On filesystem volumes (CephFS, RBD-fs) a one-time `file-layout` write runs first, so the file is already `offset + size` bytes (`1G + 512` with the defaults) when the jobs start. Without it, the first read job found the file short and fio wrote the missing part before its timed run, which took 1 to 11 minutes on CephFS and was not counted in the job's runtime. The layout is logged as `File layout complete`, is not a counted job, and a failure only logs a warning.
2. **Lifecycle storm** — PVC expand, clone, and snapshot/restore on a subset of pods (controlled by `--lifecycle-interval`). Before clone/snapshot, the source is sequentially seeded for later verify.
3. **Data integrity verify** — FIO `verify_only` against clone and restored volumes, covering **exactly** the seeded extent.

`--setup-only` stops after PVC/pod provisioning (none of the phases above run). `--write-verify` runs only a write+immediate-verify job in phase 1 and skips lifecycle/phase 3.

### Data verification options

There are two integrity paths. `--write-verify` writes and checks crc32c in the same FIO job; the default run seeds in phase 2 and uses fio `--verify_only` on clone/restore in phase 3.

| What you want | Flag / config | What FIO does | Lifecycle / phase 3 |
|---------------|---------------|---------------|---------------------|
| Write data and verify it immediately | `--write-verify` / `cluster.write_verify: true` | Sequential `--rw=write` of `--fio-size`, `--verify=crc32c`, `--do_verify=1`, `--verify_backlog=1` (same job) | Skipped |
| Check clone/restore after lifecycle | default run (no `--write-verify`) | Phase 2 `integrity-seed` (`--do_verify=0`), then phase 3 `--rw=read --verify_only=1` on the seeded extent | Runs |
| Stress only, no integrity check | `--skip-lifecycle` | Full FIO stress suite | Skipped |

### Setup-only mode (`--setup-only`)

`--setup-only` / `cluster.setup_only` creates the namespace, PVCs, and FIO pods, waits until they are Bound/Ready, then exits. FIO, lifecycle, and phase-3 verify are not run. Cleanup is skipped (`--no-cleanup`) so the resources stay in the cluster (for example a manual `fio` exec). A new `run` gets its own run id and namespace unless `--namespace` is set; pass `--initial-cleanup` to reset the namespace first.

```bash
./odf-io-stress run fio --setup-only --num-pvc 4
./odf-io-stress run fio --setup-only --rbd-num-pvc 2 --cephfs-num-pvc 0
```

`--dry-run --setup-only` still only prints manifests.

### Write-verify mode (`--write-verify`)

Use this when you only care that the storage can **write and read back crc32c correctly**, without the stress suite or clone/snapshot.

`--write-verify` / `cluster.write_verify` replaces phase 1 with one FIO job (`write-verify`): sequential `--rw=write` of `--fio-size`, `--verify=crc32c`, `--do_verify=1`, `--verify_backlog=1`. FIO writes a block and verifies it before moving on. The job is not `--time_based`, so the full size is written and verified. Size follows `--fio-size` / `tools.fio.size` (default `1G`).

```bash
# All default PVCs (4 RBD + 4 CephFS), 1G write+verify each
./odf-io-stress run fio --write-verify

# Larger region
./odf-io-stress run fio --write-verify --fio-size 2G

# RBD only (Filesystem + Block pods)
./odf-io-stress run fio --write-verify --rbd-num-pvc 2 --cephfs-num-pvc 0

# Leave pods up after verify
./odf-io-stress run fio --write-verify --num-pvc 4 --no-cleanup

# From config
./odf-io-stress run fio --config odf-io-stress.yaml
```

```yaml
cluster:
  write_verify: true
  rbd:
    num_pvc: 2
  cephfs:
    num_pvc: 2
tools:
  fio:
    size: 2G   # region written and verified
```

This is **not** phase-3 `verify_only` (read-only check of a previously seeded clone/restore). If both `--write-verify` and `--setup-only` are set, setup-only wins (provision and exit).

### Lifecycle verify (default: seed + `verify_only`)

A normal `run` (without `--write-verify`) still verifies data, but later: phase 2 sequentially seeds a known extent, then phase 3 runs `--verify_only=1` against clone and restored volumes.

```bash
# Full suite including clone/restore integrity
./odf-io-stress run fio

# Smaller Block seed/verify extent (default 512m)
./odf-io-stress run fio --seed-size 256m

# Skip that path entirely
./odf-io-stress run fio --skip-lifecycle
```

```yaml
cluster:
  write_verify: false
  skip_lifecycle: false
  seed_size: 512m   # Block seed/verify extent; Filesystem uses tools.fio.size
```

### Block vs Filesystem data-integrity

On **Filesystem** volumes the seed and verify target a dedicated file (`/mnt/data/fio.dat`) sized to `tools.fio.size` / `--fio-size`. Fio creates that file, writes it sequentially, and verify cannot see leftover phase-1 IO.

On **Block** volumes (raw RBD, `/dev/rbdblock`) there is no private file: the clone inherits the entire device, including phase-1 4 KiB verify headers, non-verify writes, and unwritten zeros. The harness therefore:

- Sequentially seeds a **bounded region** from offset 0 (`cluster.seed_size` / `--seed-size`, default `512m`) with a single block size (`256k`), `--rw=write`, `--verify=crc32c`, **no** `--time_based` / `--runtime`.
- Runs `phase3-verify` as `--rw=read --verify_only=1` with the **same** `--bs` and `--size`.
- Confines the concurrent **`expand-verify`** write to the region the volume *grew into* (`--offset=max(pvc_size, seed_size)`, `--size=expanded−offset`). On Block the expand runs on the raw device *while a clone is being COW-copied*, so an unconstrained 4k randwrite over `[0, seed_size)` would clobber the seeded blocks the clone captures and make `phase3-verify` fail on the clone. Filesystem volumes keep writing a dedicated headroom-sized file (`/mnt/data/expand-verify.dat`) instead.

**Invariant:** the integrity verify never reads a region or block size the seed did not deterministically write, and no concurrent writer (sustain, expand-verify) touches the seeded `[0, seed_size)` extent on Block. Violating that produces false-positive `bad magic header` / `bad header length` / `crc32c verify failed` errors that are **not** storage-product faults.

### Snapshot and clone lifecycle testing (`run test`)

You can test deep snapshot chains, clone chains, in-flight I/O crash-consistency, volume expansion, asynchronous flattening, and fork divergence over multiple iterations:

```bash
# Snapshot lifecycle test: chain of 4 snapshots, repeated 10 times
./odf-io-stress run test snapshot-lifecycle --depth 4 --run-loop 10

# Clone lifecycle test: chain of 4 clones with data verification, repeated 10 times
./odf-io-stress run test clone-lifecycle --depth 4 --run-loop 10

# Snapshot during active in-flight I/O (Critical Scenario - P0)
./odf-io-stress run test snapshot-inflight-io --count 4 --run-loop 10

# Clone with online volume expansion at each level (High Scenario - P1)
./odf-io-stress run test clone-expand-lifecycle --depth 3 --expand-factor 2 --run-loop 5

# Parent deletion & asynchronous COW flattening stress (High Scenario - P1)
./odf-io-stress run test clone-flatten-stress --depth 4 --count 3 --run-loop 5

# Snapshot rollback & fork divergence isolation (High Scenario - P1)
./odf-io-stress run test snapshot-fork-lifecycle --count 4 --run-loop 10

# Raw block volume snapshot & clone lifecycle (Medium Scenario - P2)
./odf-io-stress run test block-lifecycle --depth 4 --run-loop 10

# Snapshot burst storm & CSI rate-limiting (Medium Scenario - P2)
./odf-io-stress run test snapshot-burst-storm --count 4 --run-loop 5

# CephFS ReadWriteMany (RWX) multi-pod snapshot & clone (Medium Scenario - P2)
./odf-io-stress run test cephfs-rwx-lifecycle --count 4 --run-loop 10

# Raw block snapshot -> clone byte-level data integrity with post-flatten verify (Critical Scenario - P0)
./odf-io-stress run test block-snap-clone-integrity --count 2 --run-loop 5

# Raw block snapshot restore byte-level data integrity (Critical Scenario - P0)
./odf-io-stress run test block-snapshot-integrity --count 2 --run-loop 5

# Raw block PVC clone byte-level data integrity (Critical Scenario - P0)
./odf-io-stress run test block-clone-integrity --count 2 --run-loop 5

# Scan every pod/container log in openshift-storage for leaked secrets (Critical Scenario - P0)
./odf-io-stress run test check-sensitive-info-leak
```

| Parameter | Default | Description |
|-----------|---------|-------------|
| `--depth` | `1` | Number of snapshot/clone levels in the chain. Each new snapshot or clone is created from the previous one. |
| `--run-loop` | `10` | Number of times the complete lifecycle operation should be repeated. |
| `-c, --count` | `1` | Number of parallel snapshot or clone operations configured. |
| `--expand-factor` | `2` | Multiplier for clone expansion testing (`clone-expand-lifecycle`). |

- **Snapshot Lifecycle (`snapshot-lifecycle`)**:
  1. Creates a source PVC and seeds it with data.
  2. Creates a snapshot from the source PVC.
  3. If `--depth` > 1, creates subsequent snapshots by restoring intermediate PVCs in a chain.
  4. Validates snapshot creation at each level.
  5. Repeats the full cycle based on `--run-loop`.
  6. Cleans up all created resources upon completion.

- **Clone Lifecycle (`clone-lifecycle`)**:
  1. Creates a source PVC and seeds it with data.
  2. Creates a clone from the source PVC.
  3. If `--depth` > 1, creates subsequent clones from the previously created clone.
  4. Mounts each cloned PVC in a pod and performs read verification and write operations to verify data integrity.
  5. Repeats the full cycle based on `--run-loop`.
  6. Cleans up all created resources upon completion.

- **In-Flight Active I/O Snapshot (`snapshot-inflight-io`) - [Critical P0]**:
  1. Seeds base data on source PVC.
  2. Starts continuous in-flight direct random writes on the source volume.
  3. Triggers `VolumeSnapshot` creation while I/O is actively streaming.
  4. Validates CSI snapshot creation completes without gRPC timeout or lock deadlock.
  5. Restores snapshot to a new PVC and verifies crash-consistent data integrity.

- **Clone with Volume Expansion (`clone-expand-lifecycle`) - [High P1]**:
  1. Creates source volume and seeds initial data.
  2. Creates clone PVC requesting capacity multiplied by `--expand-factor`.
  3. Validates container sees online expanded filesystem size.
  4. Verifies parent data retention and writes/verifies new data in the expanded headroom.

- **Parent Deletion & Asynchronous Flattening (`clone-flatten-stress`) - [High P1]**:
  1. Builds a deep clone chain.
  2. Starts active read/write integrity verification on the leaf volume.
  3. Concurrently deletes all parent volumes during active I/O.
  4. Validates zero I/O errors (`EIO`), clean CSI background `rbd flatten`, and orderly termination of finalizers.

- **Snapshot Fork Divergence & Isolation (`snapshot-fork-lifecycle`) - [High P1]**:
  1. Takes point-in-time snapshots of different volume revisions (Dataset A vs Dataset B).
  2. Restores independent clones from each snapshot branch.
  3. Writes divergent data to each clone and validates zero cross-branch data bleeding or COW leakage.

- **Raw Block Volume Lifecycle (`block-lifecycle`) - [Medium P2]**:
  1. Creates raw block mode (`volumeMode: Block`, `/dev/rbdblock`) source PVC and seeds data.
  2. Builds snapshot and clone chains across levels.
  3. Validates direct block integrity, sparse extent maps, and discard/alignment verification.

- **Snapshot Burst Storm & Rate-Limiting (`snapshot-burst-storm`) - [Medium P2]**:
  1. Fires rapid bursts of simultaneous snapshots against active volumes.
  2. Stresses CSI controller worker pool, gRPC rate-limiting, and queue saturation.
  3. Restores and validates sample snapshots, then verifies batch concurrent deletion.

- **CephFS RWX Multi-Pod Lifecycle (`cephfs-rwx-lifecycle`) - [Medium P2]**:
  1. Creates shared CephFS `ReadWriteMany` (RWX) volume mounted across multiple concurrent pods.
  2. Snapshots and clones the active RWX filesystem.
  3. Verifies MDS capability coherency, multi-node lock release, and file parity.

- **Block Snapshot-to-Clone Integrity (`block-snap-clone-integrity`) - [Critical P0]**:
  1. Writes known byte patterns (1 MiB at 64/128/256/512 MiB) on a raw Block PVC and records per-region and full-device SHA-256.
  2. Snapshots the PVC, deletes the source, and restores a clone from the snapshot.
  3. Takes a second snapshot while the clone is mounted, then forces `rbd flatten` on the intermediate snapshot image while the clone is still open.
  4. Verifies every region and the full-device SHA-256 on the still-mounted clone. On failure, collects diagnostics and re-verifies after a remount to tell stale krbd state from data lost on the image.

- **Block Snapshot Integrity (`block-snapshot-integrity`) - [Critical P0]**:
  1. Writes the same marker regions on a raw Block PVC and records the SHA-256 hashes.
  2. Snapshots the PVC and restores a new Block PVC from the snapshot.
  3. Deletes the source PVC, mounts the restored PVC, and verifies every region and the full-device SHA-256.

- **Block Clone Integrity (`block-clone-integrity`) - [Critical P0]**:
  1. Writes the same marker regions on a raw Block PVC and records the SHA-256 hashes.
  2. Clones the PVC directly (no snapshot), deletes the source PVC, and mounts the clone.
  3. Verifies every region and the full-device SHA-256 on the clone.

- **Sensitive Information Leak Check (`check-sensitive-info-leak`) - [Critical P0]**: see [below](#sensitive-information-leak-check-check-sensitive-info-leak).

### Sensitive information leak check (`check-sensitive-info-leak`)

Scans pod logs for passwords, tokens, API keys, private keys and similar credentials that ODF components should never print. It is **read-only**: it only lists pods and reads their logs. It creates no namespace, PVC, pod or snapshot, changes no ODF resource, and ignores the PVC and lifecycle flags of the other `run test` suites.

```bash
./odf-io-stress run test check-sensitive-info-leak                              # openshift-storage
./odf-io-stress run test check-sensitive-info-leak -N my-namespace
./odf-io-stress run test check-sensitive-info-leak --sensitive-patterns-file my-patterns.yaml
./odf-io-stress run test check-sensitive-info-leak --sensitive-max-log-bytes 8388608
```

| Parameter | Default | Description |
|-----------|---------|-------------|
| `-N, --namespace` | `openshift-storage` | Namespace to scan. The run id is never appended to it. |
| `--sensitive-patterns-file` | empty | YAML or JSON file of extra patterns and `disable_patterns`, merged over the built-in ones. |
| `--sensitive-max-log-bytes` | `33554432` | Bytes read from the start of each container log. `0` reads everything. |

What is scanned:

1. Every pod in the namespace, whatever its phase.
2. Every container of each pod: init containers, regular containers and sidecars, and ephemeral containers.
3. The current log, plus the previous log of any container that restarted. A secret in both is one finding.
4. A container that has not started, or whose log is missing or unreadable, is listed as skipped with the reason and does not stop the scan. If **no** log at all can be read the test fails with exit 3 rather than passing.

Reporting:

- Human output goes to stderr (`=== SENSITIVE INFO LEAK SCAN ===`): pods, containers, log streams and log entries scanned, number of potential leaks, each leak by pod, container and pattern, skipped containers, and `Overall: PASS|FAIL`.
- `summary-<run-id>.json` and `report-<run-id>.json` carry the same data under `sensitiveScan`. Each container with a leak is also one failed job (`classification: sensitive-leak`), so the exit code is 1 on a leak and 0 on a clean scan.
- The same value logged many times by the same pattern in the same container is reported once, with an `occurrences` count.
- **Matched values are never printed or written.** A leak shows only the pattern, location (`current` or `previous` log, line number) and a mask such as `****(14 chars)`.

Built-in patterns: PEM private keys (plain and base64), JWTs, AWS access key ids, cephx keys, GitHub, Slack and Google tokens, credentials in URLs, Bearer and Basic credentials, and `password`, `passphrase`, `secret key`, `access key`, `api key`, `token` and `Authorization` assignments. Placeholders such as `<redacted>`, `********`, `$(VAR)` and words like `required` are ignored. Treat every hit as *potential*: confirm it in the container log before filing a bug.

Add or change patterns without touching code:

```yaml
# my-patterns.yaml
patterns:
  - name: acme-token            # a name that exists replaces the built-in rule
    regex: 'acme_[a-z0-9]{12}'  # Go (RE2) syntax, applied to each log line
    value_group: 0              # capture group holding the secret; 0 = whole match
    keywords: [acme_]           # optional cheap pre-filter, case-insensitive
disable_patterns: [ceph-auth-key]
```

The same `patterns` and `disable_patterns` keys can sit under `cluster.sensitive` in a `--config` file. A bad regex, an unknown key, or a name in `disable_patterns` that does not exist exits 2 before the cluster is contacted. The scan needs `get`/`list` on pods and `get` on `pods/log` in the target namespace.

### Troubleshooting false-positive verify errors

| Symptom | Likely harness cause |
|---------|----------------------|
| `verify: bad magic header 0, wanted acca` at offset 0 | Seed was random/`time_based` (or truncated) so the start of the device was never written |
| `verify: bad header length 4096, wanted 262144` | Verify `--size`/`--bs` larger than the sequential seed; leftover phase-1 4 KiB headers |
| `crc32c: verify failed` on Block only | Verify walked past the seeded extent into mixed phase-1 data |
| `open state file: Permission denied` / `open verify buf file: Permission denied` after a verify failure | Not the cause of the failure. fio writes its state and `verify_dump` files to its working directory, which the non-root pod cannot write. Verify jobs now pass `--aux-path=/tmp`, so the bad blocks are dumped and the state file is written |

If `integrity-seed` reports pass but `phase3-verify` fails on Block, check that seed `write.io_bytes >= seed_size` and that both jobs share `bs`/`size`.

## Cluster health and leak checks

Every suite above answers "did the workload succeed?". Neither answers "and what did it do to the cluster?" — a run can pass while leaving Ceph in `HEALTH_WARN`, while a CSI pod crash-looped, or while the provisioner stranded an RBD image that nothing will ever reclaim.

Three optional checks close that gap. All are off by default, need cluster read access, and do not alter workload behavior.

```bash
# Fail the run if the suite damaged the cluster, leaked a backend resource, or exhibited ODF CPU/memory bugs
./odf-io-stress run test block-snap-clone-integrity --health-gate --leak-check --resource-check

# Resource analysis only
./odf-io-stress run fio --resource-check

# Longer confirmation window on a busy shared cluster
./odf-io-stress run fio --leak-check --leak-confirm-delay 2m

# The toolbox lives somewhere other than openshift-storage
./odf-io-stress run fio --health-gate --ceph-tools-namespace rook-ceph
```

### `--health-gate`

Takes a snapshot of `ceph status`, `ceph osd blocklist ls`, every pod in the tools namespace, and its Warning events before the workload starts, takes another when it finishes, and reports the difference.

The comparison is deliberately asymmetric, because the run is only answerable for damage it caused:

| Observation | Result |
|---|---|
| `HEALTH_OK` → `HEALTH_WARN` during the run | error |
| `HEALTH_WARN` before *and* after | warning — pre-existing, not this run's doing |
| `HEALTH_ERR` after | error, regardless of the baseline |
| More PGs not `active+clean` than at the start | error |
| More `slow ops` than at the start | error |
| More blocklisted clients, fewer OSDs up, or fewer MONs in quorum | error |
| An ODF pod's restart count went up during the run | error |
| An ODF pod went from Ready to not-Ready during the run | error |
| A new `Warning` event in the tools namespace with reason `OOMKilling`, `Evicted` or `BackOff` | error |
| Any other new `Warning` event in the tools namespace | warning |
| An ODF operator (`rook-ceph-operator`, `ocs-operator`, `odf-operator`, `noobaa-operator`) logged error lines during the run | warning |
| The baseline could not be read | warning, and every comparative rule above is skipped |

**Events** are compared by UID and count: an event is the run's if it did not exist at the baseline or its count went up. The rule is skipped when the baseline event list could not be read, so a failed read never attributes the cluster's existing events to the run.

**Operator logs** are read from the baseline snapshot time forward, capped at 8 MiB per container, with `kube-rbac-proxy` sidecars skipped. Repeats are grouped into one line with a count, and optimistic-concurrency conflicts (`the object has been modified`) are dropped. Operators log transient errors while they converge, so these are always a warning — a lead to read, never a reason to fail the run. No baseline means no scrape.

Every rule is comparative, and a pod with no baseline entry is skipped entirely. An ODF cluster that has been up for weeks has pods with large lifetime restart counts and components that were already unhealthy; none of that is the run's doing. Pods in a terminal phase are ignored for the same reason — `openshift-storage` always holds Completed `rook-ceph-osd-prepare` Job pods, and a Succeeded pod reports `Ready=False` forever.

### `--leak-check`

Lists what Ceph actually holds — `rbd ls` and `rbd trash ls` per pool, `ceph fs subvolume ls` in the `csi` group, `ceph fs subvolume snapshot ls` for each subvolume, and the `csi.volumes.default` and `csi.snaps.default` omaps — and reconciles it against every PV and VolumeSnapshotContent in the cluster. A backend object with no Kubernetes object owning it is storage nobody will reclaim.

**Sharded journal.** Current ceph-csi shards its RBD journal across numbered objects (`csi.volumes.default.0` … `.N`, `csi.snaps.default.2`, created lazily) and never creates the unsharded name, so listing `csi.volumes.default` fails with `No such file or directory` and the omap checks cover nothing. The check lists the pool's `csi.(volumes|snaps).default[.N]` objects, reads each, and merges the shards. A pool with no journal objects is not an error; a pool that cannot be listed is a `leak-probe-failed` warning. Confirmed on an ODF 5 cluster, where the journal had 11 volume shards and 2 snapshot shards.

**`-temp` images.** ceph-csi parents every clone and snapshot restore on a `<image>-temp` image, which lives as long as that clone does. A `-temp` image whose `<image>` still has a PV is accounted for. One whose `<image>` has no PV is a real leak.

**RADOS namespace.** ceph-csi can keep its RBD journal in a RADOS namespace rather than the pool's default one. The check reads `clusterID` from the RBD StorageClass, looks up `rbd.radosNamespace` for it in the `ceph-csi-config` ConfigMap, and passes it to `rados` as `-N`. It logs `leak check: ceph-csi RBD journal is in RADOS namespace "<ns>"` when it finds one. Without it `rados listomapkeys` fails with `No such file or directory`, which shows as two `leak-probe-failed` warnings and means the omap checks covered nothing. If the ConfigMap is unreadable or names no namespace, the default is used.

**When it runs.** On `run test` and `run object` the check runs after the workload as before. On `run fio` with `--leak-check` it runs **after cleanup**, so it sees what deleting the PVCs, snapshots and clones left behind. That is the classic leak, and it is invisible while those objects still exist. `--health-gate` still runs before cleanup, while the workload's pods exist to compare. With `--leak-check`, `summary.json` is therefore written after cleanup plus two leak passes. With `--no-cleanup` there is no teardown to inspect, so the leak passes run before the results are written.

The scope is cluster-wide on purpose: an image is only an orphan if *no* PV anywhere claims it, and a namespace-scoped view would report every other tenant's volumes as leaks. For the same reason PVs belonging to other CSI drivers are counted and skipped, never reconciled.

**Why two passes.** On a shared cluster another run is creating and binding volumes continuously, and an image observed between its `rbd create` and its PV write is not a leak. An orphan therefore has to appear in both passes, `--leak-confirm-delay` apart, before it is reported. That trades a little sensitivity for a check that does not cry wolf — and a leak check nobody trusts is worse than no leak check. Raise the delay on a busy cluster.

**Both confirmation passes run after the workload.** A pass taken before it cannot contain an object the run went on to strand, so pairing a pre-run pass with a post-run one would suppress exactly the leaks the check exists to find.

**A third pass runs before the workload, as a baseline.** Orphans already present there are reported as one `leak-pre-existing` **warning** rather than errors — the same attribution rule the health gate applies to a pre-existing `HEALTH_WARN`. Only an orphan this run created fails it.

**What never fails the run on its own:** an `rbd trash` entry, because an image is in the trash precisely *because* its PV is gone and ceph-csi purges asynchronously; those are `warn`. Neither does a probe that could not run — a missing toolbox, an unreadable pool, a PV list the run lacks RBAC for, or a CSI driver set that matched nothing. In every one of those cases the check reports that it could not run rather than guessing, because an absent Kubernetes inventory would otherwise read as "Kubernetes owns nothing" and accuse the entire backend.

**Snapshots.** RBD needs no separate listing: ceph-csi backs every VolumeSnapshot with a `csi-snap-<uuid>` image, which `rbd ls` already returns, so an orphaned one is caught alongside volumes. CephFS does need one — a snapshot is not a subvolume, so `ceph fs subvolume ls` cannot see it. There is no bulk form of that command, so snapshots are listed per subvolume at one exec each; the cost is bounded by the subvolume count.

Keys in the `csi.snaps.default` journal are matched against VolumeSnapshotContents by uid, since csi-snapshotter names the CSI request `snapshot-<uid>` while the content object is `snapcontent-<uid>`. That prefix pairing is inferred from ceph-csi's layout rather than confirmed against a live cluster, so an unmatched journal key is reported as a **warning** — a lead to follow, not a reason to fail a run. The other snapshot kinds are errors.

The pool and filesystem come from the StorageClass's own `pool` / `fsName` parameters, falling back to the ODF default naming when they cannot be read.

### `--resource-check`

Analyzes node-level and namespace-level CPU and memory consumption during and after the run to identify, isolate, and prove potential ODF product bugs rather than simply reporting resource numbers.

**1. Node-Level Resource Analysis:**
- Analyzes node utilization using `oc adm top nodes` (CPU millicores, CPU%, memory bytes, memory%).
- Identifies unusual memory pressure (>= 85%) and excessive CPU saturation (>= 85%).
- Analyzes node process lists (`ps aux`), isolating ODF daemons (`ceph-osd`, `ceph-mon`, `ceph-mgr`, `ceph-mds`, `ceph-rgw`, `csi-rbdplugin`, `csi-cephfsplugin`) from non-ODF system/application workloads.
- Flags abnormal ODF resource consumption: runaway daemon CPU spins (>= 50%), memory runaway (>= 35%), and cross-node daemon resource skews (e.g. 1 OSD consuming 95% CPU while peer OSDs consume <5%).

**2. Namespace-Level Resource Analysis (`openshift-storage`):**
- Periodically samples pod and container CPU and memory metrics (`oc adm top pods`) throughout workload phases.
- **Memory Leak Detection:** Evaluates multi-sample time-series data for continuous monotonic memory growth (>25% and >40 MiB increase without garbage collection/stabilization).
- **Abnormal Controller CPU:** Detects continuous CPU spin loops and excessive CPU consumption in ODF controllers, operators, and CSI provisioners.
- **Component Limits:** Verifies that individual ODF components stay within expected operational resource boundaries.

**3. Health, Event & Log Correlation (QE Diagnostics):**
- Correlates resource anomalies with pod restarts, unready pod states, Kubernetes Warning events (`OOMKilling`, `Evicted`, `BackOff`), and error logs (`runtime: out of memory`, `goroutine stack exceeds`, `mds_cache_memory_limit exceeded`, `heartbeat timeout`).
- Produces structured QE diagnostic evidence with suspected root cause, exact pod/node names, metric progressions, reproduction steps, and diagnostic inspection commands (`oc adm top`, `oc debug node`, `oc logs`).

### Reading the result

Findings appear as `findings[]` in `summary.json` and as a `=== FINDINGS ===` block on stderr. Each has `kind`, `severity`, `summary`, and usually `detail` and `count`.

A finding never downgrades a failure: a run with failed jobs still exits 1. Only `severity: error` on an otherwise-passing run produces the new exit code 4. A missing toolbox, an unreadable pool, or any other probe failure is a `warning` — losing the oracle must not cost you the workload result.

```bash
# Just the errors
jq -r '.findings[]? | select(.severity=="error") | "\(.kind)\t\(.summary)"' results/run/summary-*.json

# New Warning events and operator error lines seen during the run
jq -r '.findings[]? | select(.kind=="k8s-event" or .kind=="operator-errors") | "\(.severity)\t\(.summary)\t\(.detail)"' results/run/summary-*.json

# What leaked, with names
jq -r '.findings[]? | select(.kind|startswith("leak-")) | .detail' results/run/summary-*.json
```

## Results

Per-run output is written under `results/<timestamp>/`, or under `--results-dir` when that flag is set:

- Individual FIO job JSON files
- Aggregated `report.json` with every job, including full FIO output
- `summary.json`, the small document to read first

Stdout is that same `summary.json` object. Logs and the human `=== RESULTS ===` block go to stderr. `--dry-run` still prints YAML manifests on stdout and does not write a summary.

Exit status: `0` pass, `1` the run finished and at least one job failed, `2` bad config or usage, `3` the cluster step failed before jobs finished, `4` the workload passed but `--health-gate` or `--leak-check` found something. A non-zero exit sets the JSON `error` field (`N job(s) failed` on exit 1). `failures[].classification` is `harness` (known verify false positive), `storage`, or `unknown`. `failures[].durationSeconds` is seconds; `report.json` `duration` remains a Go duration in nanoseconds.

On an object run, exit 2 is also a cleanup failure after the workload passed (stuck OBC finalizers; the report is still written) and exit 3 is also an infrastructure failure (`infra-fail`, classification `infra`). Those two classifications are `cleanup` and `infra`. A capability the cluster does not implement is `skip`, not a failure. An object-only run leaves `phase1`, `lifecycle`, and the FIO and volume flags out of `summary.json`. The human results block for that run is the object lines only. On a FIO run a job whose exec session exits 0 with no output is also an `infra-fail` (classification `infra`, exit 3, shown as `Infra: N` in the results block). fio always prints a report, so empty output means the connection to the pod ended before fio finished, and counting it as a pass would hide a job that never completed.

The `results/` directory is gitignored.

## Project layout

```
cmd/odf-io-stress/   # CLI entrypoint (run, options, example, generate-config, hidden s3-worker)
pkg/config/          # Config types, load/merge, flags, defaults, object profiles
pkg/fio/             # FIO job definitions (pattern → job)
pkg/health/          # Ceph status, pod health, operator logs, warning events
pkg/leak/            # Backend orphan reconciliation (RBD, CephFS, omap)
pkg/resource/        # Node & namespace CPU/memory analysis, leak detection, QE diagnostics
pkg/objstore/        # Deterministic keys/payloads and the S3 client used by s3-worker
pkg/worker/          # In-cluster object phases
pkg/k8s/             # Kubernetes helpers (PVC, pod, snapshot, ObjectBucketClaim)
pkg/workload/        # Orchestration (phases, dry-run, object run)
pkg/report/          # Result collection and summary
build/Dockerfile     # Worker image
docs/object-image.md # How to build and pass a custom worker image
```
