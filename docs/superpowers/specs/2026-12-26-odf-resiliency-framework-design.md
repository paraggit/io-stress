# Evolving `io-stress` into an ODF stress and resiliency framework

Date: 2026-12-26
Status: design, awaiting approval
Repo: https://github.com/paraggit/io-stress

---

## 1. Intent and why

`odf-io-stress` today is a very good **load generator with a correctness oracle**. The
goal is to turn it into a framework that *finds ODF product bugs* — specifically the
class of bug that is hard to reproduce: races between a storage operation and a
component failure, resource leaks that only appear after thousands of cycles, and
data-integrity violations that only surface when a fault lands inside a narrow window.

The thing that distinguishes a bug-finding framework from a load generator is not the
load. It is:

1. **A fault that lands at a chosen instant**, not at a random one.
2. **An oracle that can tell "broken" from "slow"**, including at the Ceph layer.
3. **Evidence captured at the moment of failure**, not after the cluster has recovered.

The current repo has (1) only as an external manual step, (2) only inside the namespace
under test, and (3) not at all. Everything in this document follows from closing those
three gaps and then widening the API surface the framework exercises.

### Goals

- Land faults at named points inside a storage operation, deterministically and repeatably.
- Detect Ceph-level and CSI-level damage, not just workload-level failure.
- Produce a reproducible artifact for every failure: seed, run id, fault timeline, must-gather.
- Cover the ODF/Kubernetes API surfaces the tool does not touch today.
- Keep every failure attributable: harness bug vs product bug must never be ambiguous.

### Non-goals

- Replacing ocs-ci. This is a stress/resiliency framework, not a functional conformance suite.
- Performance benchmarking with publishable numbers. Latency is collected as a *signal*
  (regression, stall, slow-op), not as a benchmark result.
- Multi-cluster Regional DR orchestration (Ramen/ODR). Noted as P2 and scoped narrowly.
- Being a chaos engine. krkn/chaos-mesh remain usable; the in-tree layer exists for the
  timing-coupled cases an external tool cannot hit.

### Anti-goals (what would make this a failure even if it works)

- **Flaky-by-design.** A suite that reports failures a human has to triage as "probably
  the harness" destroys trust faster than it finds bugs. Every new scenario must state its
  oracle precisely enough that a failure is a filable bug.
- **Unreproducible findings.** A failure with no seed, no fault timeline, and no
  must-gather is a story, not a bug report.
- **A disruption layer that damages clusters it was not pointed at.** Cluster-admin
  privilege plus a bug in the harness is a cluster-destroying combination.

### Constraints

- Go 1.x, cobra CLI, client-go + dynamic client. No new language or test framework.
- Worker pods run the same binary (`s3-worker` pattern). Keep that model for new workers.
- Existing summary.json / report.json contract must stay backward compatible; new fields
  are additive.
- The disruption layer needs cluster-admin. It must be opt-in, gated, and fenced.

---

## 2. Approaches considered

**A. Stay a load generator; pair with krkn.** Keep the namespace-scoped, no-privilege
design the README commits to. Add a fault-timeline correlation tool and widen the API
surface. *Trade-off:* safe and cheap, but the timing-coupled races — which is where the
hard ODF bugs live — stay out of reach. A human in another terminal cannot reliably hit
the 200 ms window between `CreateSnapshot` returning and the COW copy starting.

**B. Adopt krkn as a library and drive it in-process.** Reuse an existing chaos engine.
*Trade-off:* krkn is Python and scenario-file driven; embedding it means shelling out and
losing the precise in-operation hooks, which is the whole point. Rejected.

**C. Build a thin in-tree disruption layer (chosen).** A `pkg/disrupt` package with a
small set of primitives (pod delete, deployment scale, node cordon/drain, network
partition, Ceph-level faults via the Rook toolbox) that the scenario engine can fire at a
**named trigger point** inside a storage operation. Paired with a `pkg/health` Ceph/CSI
oracle and `pkg/evidence` capture. *Trade-off:* requires cluster-admin and a real safety
fence; larger blast radius; more code to own. Chosen because the precise-timing capability
is the only one that unlocks the target bug class, and because owning the oracle and the
fault in one process is what makes a finding reproducible.

**Decision: C**, with the safety fence in §3.4 as a hard requirement of the first milestone.

---

## 3. What exists today, and what has to be built

### 3.1 Current state (verified by reading the tree)

| Area | State |
|---|---|
| FIO suite | `run fio`: RBD + CephFS, Block + Filesystem, 5 app profiles, 3 phases (stress → lifecycle storm → `verify_only`) |
| Lifecycle suites | `run test <12 suites>`: snapshot/clone chains, in-flight-IO snapshot, clone+expand, flatten stress, fork divergence, block lifecycle, burst storm, CephFS RWX, 3 block byte-level integrity suites |
| Object | `run object [noobaa\|rgw]`: 8 phases, 4 profiles, OBC and S3 provisioning, versioning, multipart, capability probing |
| Object oracle | Seed-derived deterministic payloads (verify needs no manifest), NDJSON event stream with request ids, unwritten-range exclusion lists, same-key overlap tracking, per-op error/retry histograms |
| Integrity | fio `crc32c` (`--write-verify`, phase-3 `verify_only`) and SHA-256 region+full-device hashing on raw Block |
| Failure taxonomy | `harness` / `storage` / `infra` / `cleanup` / `unknown` |
| Reproducibility | run id on every resource, object seed, `--object-resume` |

The object workload's determinism-as-oracle design and the `harness` classification are
genuinely strong — stronger than most QE frameworks. The plan below extends that
philosophy (a precise oracle, an explicit exclusion list for legitimately-missing data)
to the block and file paths.

### 3.2 Structural gaps

- **No fault injection in-tree.** `pkg/objstore/events.go:5` documents the external-tool
  contract. No code cordons, drains, kills, or partitions anything.
- **No cluster-level oracle.** Nothing reads `ceph status`, PG state, slow ops, the OSD
  blocklist, MDS health, CSI sidecar restart counts, or operator reconcile errors. A run
  can pass while leaving the cluster in `HEALTH_WARN`.
- **No metrics.** No Prometheus query, no latency time-series. The README admits:
  *"The summary records operation counts, not a time-series latency chart."*
- **No evidence capture.** No must-gather, no `ceph status` snapshot, no pod-log capture
  on failure. A failure found at 03:00 is usually unfilable by 09:00.
- **No leak detection.** Nothing compares `rbd ls <pool>` / `ceph fs subvolume ls` /
  `rados listomapkeys csi.volumes.default` against the Kubernetes PV list. Orphaned RBD
  images and stale omap entries are one of the highest-yield ODF bug classes and the
  framework is blind to them.
- **Namespace-scoped only.** The tool never touches `openshift-storage`, nodes, or CSI pods.

### 3.3 Missing API surface

Confirmed absent from the Go tree: `VolumeGroupSnapshot`, `ReadWriteOncePod`, encrypted
StorageClass / KMS, csi-addons (`ReclaimSpaceJob`, `NetworkFence`), `VolumeReplication` /
Regional-DR, `StatefulSet` / `Deployment` driven workloads, `Retain` reclaim policy and
static PV import, `ResourceQuota` / `StorageQuota` / `LimitRange`, topology and zone
constraints, generic ephemeral volumes and CSI inline volumes, `VolumeAttachment`
inspection, pod affinity/anti-affinity placement control.

### 3.4 New packages

```
pkg/disrupt/     Fault primitives + the safety fence
pkg/health/      Ceph / CSI / operator / Kubernetes-event oracle
pkg/evidence/    must-gather, ceph status snapshots, log capture, resource dumps
pkg/leak/        Backend-vs-Kubernetes reconciliation (orphan images, omap, subvolumes)
pkg/metrics/     Prometheus (thanos-querier) client for latency and ODF alerts
pkg/scenario/    Trigger-point engine that sequences workload phases against faults
pkg/apiworkload/ StatefulSet/Deployment drivers, VGS, RWOP, quota, static PV
```

**The trigger-point engine is the keystone.** Storage operations get named hooks the
scenario engine can attach a fault to:

```
pvc.create.submitted        pvc.bound
snap.create.submitted       snap.readyToUse        snap.content.created
clone.create.submitted      clone.copy.inprogress  clone.bound
expand.requested            expand.controller.done expand.node.pending  expand.filesystem.resized
pod.scheduled               volume.staged          volume.published     pod.ready
obc.create.submitted        obc.bound              mpu.initiated        mpu.part.uploaded
```

A scenario is then declarative:

```yaml
name: snapshot-mid-cow-osd-restart
workload: { type: block-snap-clone-integrity, count: 4 }
disrupt:
  - at: clone.copy.inprogress
    action: pod.delete
    target: { label: "app=rook-ceph-osd", select: random }
    delay: 2s
expect:
  data: intact
  cephHealth: recoversWithin(10m)
  leaks: none
```

**Safety fence (hard requirement, milestone 1).** Before `pkg/disrupt` can act:
`--i-understand-this-disrupts-the-cluster` must be set; the target cluster's
infrastructure name must match `--allow-cluster <name>`; a `DISRUPT_ALLOWED=true`
annotation must exist on the StorageCluster CR; node-level actions require
`--allow-node-disruption` separately. Every action is logged to the event stream before
it fires, and every scenario registers an idempotent undo that runs on `SIGINT` and on
`defer`.

---

## 4. Scenario catalog

Each entry: **Test** (what) · **Workload** (how to generate) · **Fault/edge** (what to
introduce) · **Validate** (oracle and expected result) · **Suspects** (components likely
to expose a bug). Priority in brackets.

### 4.1 Storage operation and lifecycle gaps

**LC-01 — Orphaned backend resource reconciliation `[P0]`**
*Test:* every Kubernetes PV/snapshot has exactly one backend object, and nothing else
exists in the pool. The single highest-yield leak detector available.
*Workload:* `pkg/leak`: after any run, exec the Rook toolbox for `rbd ls -p <pool>`,
`rbd snap ls` per image, `ceph fs subvolume ls <fs> csi`, `ceph fs subvolume snapshot ls`,
`rados -p <pool> listomapkeys csi.volumes.default` and `csi.snaps.default`. Diff against
PV/VolumeSnapshotContent handles. Run as a background sweep every N minutes during long runs.
*Fault/edge:* force-delete PVCs mid-provision; kill `csi-provisioner` between the Ceph
create and the omap write; delete a namespace with PVCs still Bound; `kubectl delete pv
--force --grace-period=0`; delete a VolumeSnapshotContent with `Delete` policy while its
snapshot is being restored.
*Validate:* zero RBD images without a PV; zero subvolumes without a PV; zero omap keys
without a corresponding object; zero `trash ls` entries older than the run; pool `USED`
returns to baseline ±tolerance after full teardown.
*Suspects:* `csi-rbdplugin-provisioner`, `csi-cephfsplugin-provisioner`, ceph-csi omap
journaling, `rook-ceph-operator` cleanup, external-provisioner sidecar idempotency.

**LC-02 — CreateVolume / CreateSnapshot idempotency under duplicate gRPC `[P0]`**
*Test:* CSI spec requires a repeated create with the same name and same parameters to
return the existing volume, and the same name with *different* capacity to fail
`ALREADY_EXISTS`. Sidecar retries make this a live path, not a theoretical one.
*Workload:* new `run test csi-idempotency`. Create a PVC, then create a second PVC whose
`volumeName`/content source collides; drive provisioner retries by killing
`csi-provisioner` immediately after the Ceph object appears but before the PV is written
(use the `pvc.create.submitted` hook plus an omap watch).
*Fault/edge:* kill the provisioner in a tight loop during a 200-PVC create storm; restart
the API server connection mid-create; `--retry-interval-start` pressure.
*Validate:* PV count == PVC count exactly; no duplicate RBD images for one PVC; no two PVs
sharing a `volumeHandle`; LC-01 sweep clean.
*Suspects:* ceph-csi `rbd_journal`/omap reservation, external-provisioner leader election
and retry logic.

**LC-03 — Reclaim policy `Retain` and static PV re-import `[P1]`**
*Test:* `Retain` leaves the backend image intact and the released PV can be re-imported as
a static PV with data intact. Entirely untested today.
*Workload:* new `run test retain-reimport`: SC with `reclaimPolicy: Retain`, write SHA-256
marker regions (reuse the `bsci` write shell from `test_lifecycle.go`), delete PVC, assert
PV `Released` and image present, clear `claimRef`, bind a new PVC, verify hashes.
*Fault/edge:* delete the PV while `Released`; re-import into a different namespace;
re-import with a mismatched size; delete the SC before re-import.
*Validate:* byte-identical region and full-device SHA-256 after re-import; no second image
created; image not in `trash`.
*Suspects:* ceph-csi static-volume path, PV controller, Rook pool policy.

**LC-04 — Generic ephemeral and CSI inline volumes `[P2]`**
*Test:* ephemeral volume lifecycle is tied to the pod; deleting the pod must delete the
volume and the backend image.
*Workload:* pods with `ephemeral.volumeClaimTemplate`; a churn loop creating/deleting 50
pods with ephemeral volumes.
*Fault/edge:* delete the pod while the volume is still staging; node drain with ephemeral
volumes attached; OOMKill the pod mid-write.
*Validate:* no orphan PVCs after pod GC; LC-01 sweep clean; owner references correct.
*Suspects:* ephemeral-volume controller, kubelet volume manager, ceph-csi node plugin.

**LC-05 — StorageClass parameter matrix `[P1]`**
*Test:* the parameter combinations ODF ships but the tool never varies.
*Workload:* generate SCs across the matrix — RBD: `imageFeatures`
(`layering`, `+exclusive-lock,object-map,fast-diff,deep-flatten`), `mounter` (`krbd`,
`rbd-nbd`), `mapOptions`, `encrypted: true`, `thickProvision`; CephFS: `fsName`,
`pool`, `kernelMountOptions`, `fuseMountOptions`. Run the existing FIO suite plus
`block-snap-clone-integrity` on each cell.
*Fault/edge:* clone an image whose features the clone target cannot support
(`deep-flatten` absent → clone must flatten); `rbd-nbd` + node plugin restart;
`fuse` mount + MDS failover.
*Validate:* every cell provisions, passes integrity, and cleans up; feature set on the
created image matches the SC; `rbd-nbd` device survives a plugin restart (see RBD-04).
*Suspects:* ceph-csi `rbd` driver, krbd vs rbd-nbd mounters, ceph-fuse, Rook SC defaults.

### 4.2 Concurrent and parallel operations

**CONC-01 — Mixed-operation storm on one pool `[P0]`**
*Test:* the real-world case the tool never produces — create, delete, snapshot, clone,
expand, attach, and detach all in flight against the same pool simultaneously. Lock
ordering and queue-starvation bugs only appear here.
*Workload:* new `run storm` command: N independent goroutine fleets each driving one
operation class at a configured rate against a shared pool, for a configured duration.
Reuse `pkg/workload` provisioning and the `--max-parallel-provision` gate, but per-class.
*Fault/edge:* ratios biased to starve one class (e.g. 90% deletes); delete a PVC that a
clone is sourcing from; expand a PVC while snapshotting it; snapshot a PVC while it is
being deleted.
*Validate:* no operation exceeds a per-class p99 deadline; no deadlock (all classes make
progress every 60 s); LC-01 sweep clean; `ceph status` returns HEALTH_OK; CSI sidecar
restart count unchanged.
*Suspects:* ceph-csi per-volume locks (`VolumeLocks`), `csi-snapshotter`/`csi-resizer`
worker pools, Rook operator reconcile serialization, Ceph OSD op queue.

**CONC-02 — Same-volume concurrent operation conflicts `[P0]`**
*Test:* two mutating operations on *one* volume at once. CSI uses in-memory per-volume
locks; the second caller should get `Aborted`, not corruption.
*Workload:* `run test same-volume-race --ops snapshot,expand,clone,delete`: fire pairs
within a 50 ms window using the trigger-point engine.
*Fault/edge:* the full pair matrix — expand∥snapshot, expand∥clone, snapshot∥delete,
clone∥delete, clone∥expand-of-parent, snapshot∥snapshot. Then restart the CSI
controller between the two calls so the in-memory lock is lost.
*Validate:* exactly one succeeds or both succeed with a consistent result; never a
corrupted image; SHA-256 oracle intact; after a controller restart the lock loss does not
produce two backend objects.
*Suspects:* ceph-csi `VolumeLocks`/`SnapshotLocks` (in-memory, lost on restart — a known
weak point), `csi-resizer` and `csi-snapshotter` running independently.

**CONC-03 — Multi-tenant namespace fan-out `[P1]`**
*Test:* N namespaces each running a full workload, so the shared control plane (one CSI
driver, one operator, one Ceph cluster) is the contended resource.
*Workload:* orchestrator mode: launch 20–50 concurrent `run fio` / `run object` instances
across namespaces, each with its own run id, aggregating into one report.
*Fault/edge:* delete one namespace while others run; apply a `ResourceQuota` that one
tenant exhausts; one tenant fills the pool (see SCALE-03).
*Validate:* no cross-tenant data visibility; one tenant's failure does not fail others;
provisioning latency degrades gracefully, not cliff-edge; RBAC isolation holds.
*Suspects:* ceph-csi provisioner worker pool sizing, operator reconcile queue, Ceph client
caps per-namespace.

**CONC-04 — Concurrent same-key object mutation semantics `[P1]`**
*Test:* the existing `--object-track-inflight` *detects* overlap but the suite never
asserts last-writer-wins semantics with distinguishable payloads.
*Workload:* extend the object worker with a `contend` phase: K workers PUT *different*
deterministic payloads to one key, each recording its request id and completion time;
then GET and match the returned ETag/SHA against exactly one writer's payload.
*Fault/edge:* add concurrent DELETE and concurrent multipart to the same key; versioned
and unversioned buckets; restart `noobaa-core` mid-contention.
*Validate:* the GET result matches exactly one writer's payload byte-for-byte — never a
blend; on a versioned bucket, version count == successful PUT count; no partial object.
*Suspects:* NooBaa core object-put path and MD store, `noobaa-db-pg` transaction
isolation, RGW index versioning.

**CONC-05 — Parallel attach/detach of one RWX volume across many nodes `[P1]`**
*Test:* `cephfs-rwx-lifecycle` exists but uses a small pod count and no churn. Scale it.
*Workload:* 50 pods across all nodes mounting one RWX PVC, each appending to its own file
plus a shared contended file, with pods being deleted and recreated continuously.
*Fault/edge:* delete 25 pods simultaneously; drain a node holding 10 of them; MDS failover
during the churn; a pod writing while its node is partitioned (see CFS-02).
*Validate:* every file's content equals the deterministic expectation; no `ESTALE`/`EIO`;
MDS session count returns to the pod count; no stuck `VolumeAttachment`; `ceph fs status`
shows no laggy clients.
*Suspects:* CephFS MDS cap recall, ceph-csi node plugin mount reference counting, kubelet
volume manager.

### 4.3 Stress and scalability

**SCALE-01 — PVC density to the provisioner's knee `[P0]`**
*Test:* find where provisioning latency goes non-linear and whether anything leaks there.
*Workload:* `run scale --pvcs 2000 --create-rate 20/s --backend rbd,cephfs`, PVCs only (no
pods) to isolate the control plane; record per-PVC bind latency as a distribution.
*Fault/edge:* ramp to the point of timeout; delete 50% mid-ramp; restart the provisioner
at 1000 PVCs; exhaust the CephFS `max_concurrent_clones` queue.
*Validate:* bind-latency p50/p99 curve recorded and compared against a stored baseline for
regression; zero PVCs stuck `Pending` beyond timeout; LC-01 sweep clean after teardown;
`csi-provisioner` memory does not grow unbounded (Prometheus `container_memory_working_set_bytes`).
*Suspects:* external-provisioner worker count and rate limiter, ceph-csi omap contention
on `csi.volumes.default` (single-object hot spot), MON op load, Ceph `mgr` module latency.

**SCALE-02 — Snapshot and clone depth to the ceph-csi limits `[P0]`**
*Test:* ceph-csi enforces `rbdSoftMaxCloneDepth` (default 4) and `rbdHardMaxCloneDepth`
(default 8), auto-flattening past the soft limit. The current `--depth` default is 4 and
the suites rarely exceed it, so the auto-flatten path is barely exercised.
*Workload:* `run test clone-lifecycle --depth 20 --run-loop 5` and the same for
snapshot chains; also 256 snapshots of a *single* image (Ceph's practical limit) and 512
clones of one parent.
*Fault/edge:* exceed the hard limit and assert a clean error, not a hang; delete a
mid-chain parent during auto-flatten; restart the provisioner while 10 flattens are in
flight; snapshot an image that is mid-flatten.
*Validate:* leaf data SHA-256 intact at every depth; flatten completes (poll
`rbd info` for absent parent); the hard-limit rejection is a clear error within the
timeout; no `EIO` on the mounted leaf during flatten; `rbd task list` drains.
*Suspects:* ceph-csi clone-depth logic, `rbd task add flatten` via mgr, Ceph OSD
backfill/COW load, `rbd_support` mgr module.

**SCALE-03 — Pool-full and near-full behaviour `[P0]`**
*Test:* the most consequential untested state. At `full_ratio` a Ceph pool goes
read-only; the question is whether ODF degrades correctly and recovers after capacity
is restored.
*Workload:* `run test pool-fill`: provision thin PVCs totalling far more than raw
capacity, then write until Ceph reports `nearfull` → `backfillfull` → `full`. Keep a
separate verified-data PVC writing throughout.
*Fault/edge:* cross each threshold under active IO; attempt a snapshot, clone, expand, and
new PVC create while full; delete data to recover; trigger `osd_full_ratio` via
`ceph osd set-full-ratio` for a faster, reversible test.
*Validate:* writes fail with a clean error (`ENOSPC`), never silently; already-written
data verifies byte-identical after recovery; new provisioning fails fast rather than
hanging; `CephClusterNearFull`/`CephOSDNearFull` alerts fire; after deletion and GC the
pool returns to writable and IO resumes without a pod restart.
*Suspects:* Ceph OSD full handling, ceph-csi error propagation, Rook capacity reporting,
NooBaa capacity preflight (already partially implemented), kubelet on a stuck write.

**SCALE-04 — Object scale to the index-sharding boundary `[P1]`**
*Test:* RGW dynamic bucket resharding, and NooBaa DB growth, at object counts the `scale`
profile (1M) only just reaches.
*Workload:* `run object rgw --object-profile scale --object-count 200000 --object-buckets 50`
(10M objects); sustain listing throughout with `--object-duration`.
*Fault/edge:* list a bucket *during* a dynamic reshard; delete 50% of objects then list;
restart RGW mid-reshard; let the index pool produce a large-omap warning.
*Validate:* listing returns every object exactly once across pagination, before/during/
after reshard (the classic resharding bug is duplicated or skipped keys); verify phase
passes; no large-omap health warning left; `radosgw-admin bucket stats` object count
matches.
*Suspects:* RGW dynamic resharding, bucket index pool, RGW GC, NooBaa `noobaa-db-pg`
index/table growth and query plans.

**SCALE-05 — Node-level pod density and volume attach limits `[P1]`**
*Test:* the per-node CSI attach limit (`CSINode.spec.drivers[].allocatable.count`) and what
happens at it.
*Workload:* schedule pods with RWO PVCs onto one node until the limit, via node selector.
*Fault/edge:* exceed the limit; drain that node so all volumes must migrate at once;
reboot it with all volumes attached.
*Validate:* pods past the limit stay `Pending` with a clear scheduler message, never
`ContainerCreating` forever; after drain all volumes detach and reattach elsewhere within
the deadline; no stale `VolumeAttachment`; no stale krbd device on the drained node
(`rbd showmapped` empty).
*Suspects:* csi-attacher, `CSINode` allocatable reporting, kubelet volume manager,
ceph-csi node plugin unstage.

### 4.4 Failure injection and recovery

**FI-01 — OSD restart and loss during active IO `[P0]`**
*Test:* the foundational resiliency case, with integrity as the oracle rather than just
"did IO continue".
*Workload:* `run fio --write-verify` plus `block-snap-clone-integrity` under sustained load;
`pkg/disrupt` kills OSDs on a schedule.
*Fault/edge:* ladder of severity — restart 1 OSD; kill 1 OSD and keep it down past
`mon_osd_down_out_interval` so backfill starts; kill 2 OSDs in the same failure domain
(expect `PG undersized`, IO continues at `min_size`); kill 3 (expect IO pause, then
recovery when they return); `ceph osd out` a full node's OSDs forcing a rebalance under load.
*Validate:* crc32c/SHA-256 intact throughout and after recovery; IO pauses but does not
error for restarts within `min_size`; cluster returns to HEALTH_OK and
`active+clean` within a deadline; no `slow ops` persisting after recovery; no pod
restarts caused by IO hangs.
*Suspects:* Ceph OSD recovery/backfill, `min_size` handling, krbd/libceph client
reconnect, ceph-csi node plugin timeout handling, kubelet liveness on a blocked write.

**FI-02 — MON quorum loss and recovery `[P0]`**
*Test:* losing quorum stalls all Ceph metadata; the question is whether ODF recovers
cleanly or leaves wedged clients and half-finished CSI operations.
*Workload:* sustained FIO + object load; `pkg/disrupt` scales the MON deployments.
*Fault/edge:* kill 1 of 3 MONs (quorum holds); kill 2 (quorum lost) for 2 min, then 10 min;
kill all 3; lose quorum *during* a clone and *during* an OBC create (trigger-point coupled).
*Validate:* existing IO on already-mapped images continues during a short quorum loss
(it should); provisioning fails with a clear error and *retries successfully* after
recovery, leaving no orphan (LC-01); quorum reforms; the CSI operation in flight at the
moment of loss either completes or fails cleanly, never half.
*Suspects:* MON quorum/election, Rook MON failover, ceph-csi gRPC timeouts and retries,
external-provisioner backoff, operator reconcile after quorum return.

**FI-03 — MDS failover under CephFS load `[P0]`**
*Test:* active MDS failover to standby-replay with many clients and open files.
*Workload:* CephFS RWX + RWO workload with 50 pods and many open files (small-file
metadata pattern from the `nfs` app suite); `ceph mds fail` or delete the active MDS pod.
*Fault/edge:* fail the active MDS; fail it repeatedly (flapping); fail during a subvolume
clone; fail while a snapshot is being created; fill the MDS cache first
(`mds_cache_memory_limit`) so recall is in progress.
*Validate:* clients reconnect within `mds_reconnect_timeout`; no `ESTALE`; file contents
and sizes correct after failover; no client ends up blocklisted (if one does, that is the
bug — see CFS-02); in-flight clone resumes or fails cleanly; `ceph fs status` healthy.
*Suspects:* MDS failover and standby-replay, CephFS kernel client reconnect, client cap
recovery, ceph-csi CephFS node plugin, `openshift-storage` MDS resource limits.

**FI-04 — CSI plugin pod disruption at trigger points `[P0]`**
*Test:* the highest-yield use of the trigger-point engine. Kill the exact CSI component
responsible for the step currently in flight.
*Workload:* any lifecycle suite; `pkg/disrupt` deletes a specific pod at a specific hook.
*Fault/edge:* the matrix — kill `csi-provisioner` at `pvc.create.submitted`; kill
`csi-snapshotter` at `snap.create.submitted`; kill `csi-resizer` at `expand.requested`
and again at `expand.node.pending`; kill `csi-rbdplugin` (node) at `volume.staged` and at
`volume.published`; kill `csi-attacher` at attach; kill the whole provisioner
StatefulSet so leader election must re-run; kill the *leader* specifically.
*Validate:* every operation completes after the restart or fails with a retryable error;
exactly-once backend effect (LC-01); no PVC stuck `Pending`; no pod stuck
`ContainerCreating`; no stale mount in `/var/lib/kubelet/plugins/kubernetes.io/csi/`;
expansion completes end-to-end including the node-side filesystem resize.
*Suspects:* all ceph-csi sidecars, leader election, in-memory `VolumeLocks` lost on
restart, kubelet–plugin socket reconnection, `NodeStageVolume` idempotency.

**FI-05 — Node failure classes `[P0]`**
*Test:* graceful drain, ungraceful power-off, and kubelet death are three different code
paths with three different bug profiles.
*Workload:* RWO PVCs with active FIO on a target node, plus RWX pods, plus an object
worker pod.
*Fault/edge:* (a) `kubectl drain --delete-emptydir-data --ignore-daemonsets`; (b) node
NotReady via kubelet stop, then `kubectl delete pod --force --grace-period=0` — the
classic 6-minute `maxWaitForUnmountDuration` multi-attach window; (c) hard power-off /
instance stop; (d) kubelet restart only (volume reconstruction from `/var/lib/kubelet`);
(e) node returns after the pod was rescheduled elsewhere (split-brain attach).
*Validate:* RWO volume detaches and reattaches on the new node within the deadline;
**no two pods ever have the volume writable at once** — assert with a shared-file mutual-
exclusion marker, since silent dual-attach is a data-destroying ODF/CSI bug; data intact;
no orphan `VolumeAttachment`; after kubelet restart, reconstructed mounts are correct and
no spurious unmount occurs; the returning node has no stale krbd map.
*Suspects:* csi-attacher, kubelet volume reconstruction (a historically bug-dense area),
`VolumeAttachment` GC, ceph-csi `NodeUnstageVolume`, Ceph client blocklisting of the dead
node, RBD exclusive-lock handover.

**FI-06 — Network partition and the blocklist-recovery path `[P0]`**
*Test:* a partitioned node gets its Ceph client blocklisted; ODF must recover the mount
rather than leave it permanently `EIO`. This is a known hard problem and a rich bug source.
*Workload:* RBD and CephFS pods with active IO on a target node.
*Fault/edge:* partition the node from the Ceph public network only (NetworkPolicy or a
privileged DaemonSet applying iptables rules to MON/OSD/MDS ports) for 30 s, 5 min, and
30 min; partition only from MONs; partition only from MDS; partition the node from the
API server but not Ceph (and the reverse); restore and observe.
*Validate:* during the partition IO blocks (acceptable); after restore the mount recovers
and IO resumes **without manual intervention**, or the pod is restarted and recovers;
data intact; `ceph osd blocklist ls` is empty after the recovery window; CephFS mount is
not left permanently `ESTALE`.
*Suspects:* CephFS kernel-client blocklist recovery (`recover_session=clean`), RBD
exclusive-lock blocklist, ceph-csi node plugin remount logic, kubelet pod restart policy.

**FI-07 — Rook operator and ODF operator disruption `[P0]`**
*Test:* the operator is the reconciliation brain; killing it during a reconcile is an
under-tested path.
*Workload:* steady load; delete `rook-ceph-operator` / `ocs-operator` /
`odf-operator-controller-manager` pods repeatedly; also scale to 0 for 10 minutes then back.
*Fault/edge:* kill during a CephCluster reconcile triggered by a StorageCluster edit; kill
while an OSD is being created; kill while a CephBlockPool is being created; run with the
operator at 0 replicas for an hour under load.
*Validate:* running IO is unaffected by operator absence (it must be); on return the
operator converges to the desired state with no duplicate resources; no CR left with a
stale status; no reconcile error loop in the logs; `ceph status` HEALTH_OK.
*Suspects:* `rook-ceph-operator` reconcile idempotency, `ocs-operator` StorageCluster
controller, CSI driver DaemonSet management by the operator.

**FI-08 — NooBaa and RGW component disruption `[P0]`**
*Test:* the object path's own components, using the existing event-stream correlation.
*Workload:* `run object noobaa --object-duration 30m --object-events --object-track-inflight`,
with `pkg/disrupt` killing components on a schedule recorded in the same event stream.
*Fault/edge:* kill `noobaa-core`; kill `noobaa-endpoint` (one of several, then all); kill
`noobaa-db-pg` (the highest-value target — it is the metadata store); restart the RGW
pod; kill `noobaa-operator`; kill a component *during* a multipart upload between parts;
fill the `noobaa-db-pg` PVC.
*Validate:* every object the workload believes it wrote is readable and byte-correct (the
unwritten-range exclusion list already makes this precise); no acknowledged PUT is lost —
this is the bug if it happens; MPU either completes or leaves no orphan parts
(`ListMultipartUploads` clean after abort); versioning counts correct; DB survives restart
with no metadata loss.
*Suspects:* `noobaa-core` and its MD store, `noobaa-db-pg` (PostgreSQL) durability and
reconnection, `noobaa-endpoint` S3 request handling, RGW restart handling, OBC provisioner.

**FI-09 — Slow/degraded device simulation `[P1]`**
*Test:* a slow OSD is worse than a dead one — it is the classic cause of cluster-wide
stalls that never trigger failover.
*Workload:* steady IO; inject latency into one OSD.
*Fault/edge:* `ceph osd set-group noup`; cgroup CPU throttling on one OSD pod;
`tc netem delay 500ms` on one OSD's traffic via a privileged helper; fill one OSD's
device to 95%.
*Validate:* cluster-wide p99 latency degrades but IO does not stop; `slow ops` warnings
appear and clear; no client timeout cascade; after the OSD is marked out, performance
recovers (Prometheus comparison before/during/after).
*Suspects:* Ceph OSD op queue and `osd_op_complaint_time`, MON `slow ops` detection,
PG peering, client-side retry behaviour.

### 4.5 Data integrity and consistency

**DI-01 — End-to-end checksum ledger across every operation `[P0]`**
*Test:* today integrity is checked per-suite with suite-local oracles. Generalise to one
ledger: every byte written anywhere is recorded as `(volume, offset, length, sha256)` and
re-verifiable after any sequence of operations.
*Workload:* `pkg/integrity`: a content-ledger package the FIO and block suites both write
to; a `verify-ledger` command that re-checks everything on demand.
*Fault/edge:* verify after every lifecycle operation, not only at the end; verify after a
fault; verify after a pod reschedule; verify after a flatten; verify after expand.
*Validate:* no mismatch, with a mismatch report naming volume, offset, expected/actual
hash and the first differing byte (the object path already does this well — mirror it).
*Suspects:* everything; this is the cross-cutting oracle that makes other scenarios filable.

**DI-02 — Crash-consistency semantics for in-flight-IO snapshots `[P0]`**
*Test:* `snapshot-inflight-io` exists but validates "crash-consistent data integrity"
loosely. Make the contract precise: a snapshot must contain a *prefix-consistent* state —
every acknowledged, fsync'd write before the snapshot must be present.
*Workload:* writer that appends monotonically numbered, self-describing, fsync'd records
and reports the last durably-acknowledged sequence number through a side channel
(annotation or file on a second volume). Snapshot during the write; restore; read.
*Fault/edge:* snapshot at high write rate; with `direct=1` and with buffered+fsync; on
Block and on Filesystem; with the writer killed at the snapshot instant; snapshot during
an OSD restart.
*Validate:* records `1..N` present with no holes, where `N >= lastAcknowledged`; no record
beyond the snapshot instant that was never written; no torn record. A hole below
`lastAcknowledged` is a **data-loss bug**.
*Suspects:* RBD snapshot atomicity, kernel page cache vs `fsync` through krbd, CephFS
subvolume snapshot consistency, ceph-csi snapshot ordering (quiesce or lack of it).

**DI-03 — Torn-write and partial-write detection at failure boundaries `[P1]`**
*Test:* whether a fault mid-write can produce a partially-updated block.
*Workload:* writer alternating two distinguishable full-block patterns (all-`0xAA` /
all-`0x55`) with a sequence header and trailing checksum; kill the OSD / node / pod mid-write.
*Fault/edge:* kill at every stage; vary block size across the RBD object boundary
(4 MiB default) so a write spans two RADOS objects — a cross-object torn write is the
specific bug being hunted.
*Validate:* every block is entirely the old pattern or entirely the new one; never a mix;
header/trailer checksums agree.
*Suspects:* RADOS write atomicity at object boundaries, RBD striping, krbd request
splitting, filesystem journal on Filesystem volumes.

**DI-04 — Sparse-region and discard/TRIM correctness `[P1]`**
*Test:* `block-lifecycle` mentions "sparse extent maps and discard/alignment verification"
but it is not a first-class oracle. Discarded regions must read as zeros and must actually
free space.
*Workload:* write a known pattern across a Block device, `blkdiscard` selected ranges,
read back; snapshot and clone afterwards; also run csi-addons `ReclaimSpaceJob`.
*Fault/edge:* unaligned discard ranges; discard the whole device; discard while
snapshotting; discard on a clone whose parent still has the data (the clone must read
zeros, the parent must not be affected); `ReclaimSpaceJob` during active IO.
*Validate:* discarded ranges read as zeros on the device, the clone, and the snapshot
restore; non-discarded ranges byte-identical; pool `USED` actually decreases; the parent's
data is untouched.
*Suspects:* RBD discard and `rbd sparsify`, csi-addons reclaim-space controller,
`fstrim` path on Filesystem volumes, COW interaction between discard and clones.

**DI-05 — Filesystem metadata consistency after disruption `[P1]`**
*Test:* integrity today is file *contents*. Metadata is unchecked.
*Workload:* create a deterministic tree (depth, fanout, mixed sizes, xattrs, hardlinks,
symlinks, sparse files, permissions, timestamps); snapshot/clone/fault; walk and compare.
*Fault/edge:* fault during tree creation; `fsck` a restored RBD Filesystem volume and
assert it is clean; rename storms during a snapshot; many small files (1M) on CephFS.
*Validate:* tree walk matches exactly — names, sizes, modes, xattrs, link counts, sparse
maps; `fsck -n` reports clean on restored volumes (a dirty fsck on a restored snapshot is
a real bug); CephFS `stat` consistency across RWX clients.
*Suspects:* CephFS MDS metadata journaling and snapshot semantics, ext4/xfs journal replay
on RBD snapshot restore, ceph-csi snapshot quiesce.

**DI-06 — Object ETag, checksum, and conditional-request correctness `[P1]`**
*Test:* the object suite verifies payloads; it does not systematically verify S3 metadata
contracts.
*Workload:* extend the object phases: assert multipart ETag format
(`<md5-of-md5s>-<partcount>`), `x-amz-checksum-*` (CRC32C/SHA256) round-trip,
`If-Match`/`If-None-Match`/`If-Modified-Since` semantics, `Content-MD5` rejection on
mismatch, user metadata and tagging round-trip, `CopyObject` with
`x-amz-metadata-directive: REPLACE`.
*Fault/edge:* conditional request racing a concurrent overwrite; copy a multipart object
(the ETag must be recomputed, not copied — a classic bug); corrupt `Content-MD5`
deliberately and require a 400.
*Validate:* ETag matches the computed value for single and multipart; conditional requests
return 412/304 correctly; a bad `Content-MD5` is rejected; copied object bytes and
metadata correct.
*Suspects:* NooBaa S3 compatibility layer, NooBaa multipart ETag computation, RGW
conditional-request handling.

### 4.6 Snapshot, clone, and expansion edge cases

**SNAP-01 — VolumeGroupSnapshot `[P1]`**
*Test:* entirely absent. Group snapshots must be point-in-time consistent *across*
volumes — the whole reason the feature exists.
*Workload:* new `run test volume-group-snapshot`: N PVCs with a cross-volume consistency
invariant (a distributed counter where each volume records the same monotonic tick, or a
two-phase marker written to A then B); create a `VolumeGroupSnapshot`; restore all.
*Fault/edge:* group snapshot under active cross-volume IO; mixed RBD and CephFS in one
group (must be rejected or handled); delete one member PVC after the group snapshot;
partial failure (one member fails) — the group must not be half-created; group snapshot
during a node failure.
*Validate:* restored volumes are mutually consistent — no volume shows tick N while
another shows N-2; `VolumeGroupSnapshotContent` references exactly the member contents;
partial failure leaves no orphan members.
*Suspects:* `csi-snapshotter` group controller, ceph-csi group-snapshot implementation,
Ceph RBD group snapshots / CephFS quiesce protocol.

**SNAP-02 — Expansion edge-case matrix `[P0]`**
*Test:* `--expand-factor` exists but expansion is tested in one happy shape. Expansion is
a two-stage operation (controller resize, then node filesystem resize) and the seam
between them is bug-dense.
*Workload:* new `run test expand-matrix` covering: offline expand (pod deleted) vs online;
Block vs Filesystem; expand a clone; expand a snapshot-restored PVC; expand a volume that
has snapshots; expand a CephFS subvolume (quota change); shrink attempt (must be rejected);
expand to exactly the pool capacity; many expansions in sequence (1Gi → 2 → 4 → 8 → 16);
expand 100 PVCs at once.
*Fault/edge:* kill `csi-resizer` between controller and node stages; delete the pod during
node-stage resize; expand while snapshotting; expand while the parent is being flattened;
expand with insufficient pool capacity; node reboot with `resizeStatus` pending.
*Validate:* `pvc.status.capacity` matches the request; the container actually sees the new
size (`df` / `blockdev --getsize64`) — a controller-only resize that the node never applies
is the classic bug; data below the old size byte-identical; new headroom writable and
verifiable; `ResizeStarted`/`FileSystemResizePending` conditions clear.
*Suspects:* `csi-resizer`, ceph-csi `NodeExpandVolume`, kubelet filesystem-resize path,
Ceph `rbd resize` and CephFS quota update, krbd size refresh (a stale
`blockdev --getsize64` after `rbd resize` is a real kernel-client bug class).

**SNAP-03 — Snapshot/source deletion ordering and finalizers `[P0]`**
*Test:* the full deletion-ordering matrix, which `clone-flatten-stress` only partly covers.
*Workload:* new `run test deletion-order`: build source → snapshot → restored PVC → clone
→ snapshot-of-clone, then delete in every order.
*Fault/edge:* delete the source PVC while its snapshot exists; delete the snapshot while a
restore from it is in progress; delete the `VolumeSnapshotContent` directly; delete the
`VolumeSnapshotClass` while snapshots exist; delete a PVC whose pod is running
(pvc-protection finalizer); delete everything simultaneously; force-remove finalizers.
*Validate:* protection finalizers hold deletion exactly as specified; nothing is deleted
while in use; after all deletions the backend is empty (LC-01); no resource stuck
`Terminating` past the timeout — a stuck finalizer is the bug; restore-in-progress either
completes or fails cleanly.
*Suspects:* `csi-snapshotter` and snapshot-controller finalizers, PV/PVC protection
controllers, ceph-csi delete idempotency, RBD `trash` and child-image handling.

**SNAP-04 — Restore to a different size, class, and mode `[P1]`**
*Test:* restore-time parameter changes, none of which are covered.
*Workload:* restore a snapshot into a PVC with: a larger size (must work, with headroom
verified); a smaller size (must be rejected); a different StorageClass in the same pool;
a different pool; `volumeMode` changed Block↔Filesystem (must be rejected); a different
access mode (RWO snapshot → RWX restore).
*Fault/edge:* restore while the source is being written; restore the same snapshot into 20
PVCs at once (COW fan-out storm); restore into a namespace with a quota that is too small.
*Validate:* allowed combinations restore with intact data and usable headroom; disallowed
combinations fail with a clear message, not a hang or a corrupt volume; 20-way fan-out all
verify identical content.
*Suspects:* ceph-csi restore path, snapshot-controller validation, Rook pool/SC mapping.

**SNAP-05 — Snapshot of a snapshot-restored volume, pre-flatten `[P1]`**
*Test:* chained snapshot lineage where the intermediate has not flattened — the exact
shape that produces COW-chain bugs.
*Workload:* extend `block-snap-clone-integrity` to depth: source → snap1 → restore1 →
snap2 → restore2 → snap3 … to depth 10, without waiting for flatten between levels.
*Fault/edge:* delete an intermediate restore while a deeper snapshot depends on it; force
`rbd flatten` on an intermediate while a descendant is mounted (the suite already does
this once — generalise it); restart the OSD hosting the parent during the chain.
*Validate:* SHA-256 regions and full-device hash intact at every level; deleting an
intermediate triggers flatten and descendants stay readable with zero `EIO`; `rbd children`
is consistent.
*Suspects:* RBD COW chain, `deep-flatten` image feature, ceph-csi flatten scheduling,
`rbd_support` mgr module task queue.

### 4.7 RBD-specific

**RBD-01 — Multi-attach prevention and RWX block for VMs `[P0]`**
*Test:* RWO must be genuinely single-writer; RWX Block (supported for CNV live migration)
must allow two attachers without corruption.
*Workload:* deliberately attempt dual-attach of an RWO PVC (force-delete pod on a NotReady
node and let it reschedule); for RWX Block, two pods writing to disjoint LBA ranges with
SHA-256 oracles per range.
*Fault/edge:* dual-attach across a network partition (the split-brain case); exclusive-lock
handover under contention; kill one attacher mid-write.
*Validate:* RWO: never two writable attachments — assert via an on-device mutual-exclusion
marker, not just by reading Kubernetes objects; RWX Block: both ranges byte-correct, no
cross-range damage; exclusive-lock transfers cleanly.
*Suspects:* RBD exclusive-lock, csi-attacher, `VolumeAttachment` controller, Ceph
blocklisting of the evicted writer.

**RBD-02 — ReadWriteOncePod enforcement `[P1]`**
*Test:* RWOP must prevent a second pod on the *same* node, which RWO does not.
*Workload:* RWOP PVC; attempt a second pod on the same node and on a different node.
*Fault/edge:* second pod created while the first is terminating; node drain with an RWOP
volume; the first pod force-deleted.
*Validate:* the second pod stays `Pending` with a clear message; after the first fully
terminates the second binds; never two mounts.
*Suspects:* kubelet RWOP enforcement, csi-attacher, scheduler volume-binding plugin.

**RBD-03 — Encrypted StorageClass and KMS `[P1]`**
*Test:* LUKS-encrypted RBD with Vault/KMS — completely absent.
*Workload:* provision an encrypted SC (`encrypted: true`, `encryptionKMSID`); run the full
FIO suite, snapshot, clone, expand, and the block integrity suites on it.
*Fault/edge:* KMS unreachable during provision; KMS unreachable during node-stage (mount
must fail cleanly, not mount unencrypted); rotate the key; clone an encrypted volume
(the clone must be encrypted with its own passphrase); expand an encrypted volume (the
LUKS header plus filesystem must both grow); snapshot-restore an encrypted volume; delete
a PVC and assert the KMS key is removed.
*Validate:* data readable in the pod; raw RADOS object content is **not** the plaintext
pattern (assert via the toolbox `rados get` — proving encryption actually happened);
clone/restore/expand all preserve readability; no key left in KMS after delete.
*Suspects:* ceph-csi LUKS integration, `cryptsetup` in the node plugin, KMS provider
plugins, expand-on-encrypted path (historically fragile).

**RBD-04 — `rbd-nbd` mounter and plugin-restart survival `[P1]`**
*Test:* with `mounter: rbd-nbd`, the `rbd-nbd` process runs in the node plugin pod;
restarting the plugin has historically killed live devices. ceph-csi added
`cephLogDir`/attach-detach handling for this; it needs stress.
*Workload:* SC with `mounter: rbd-nbd`; pods with active IO; restart the
`csi-rbdplugin` DaemonSet pod repeatedly.
*Fault/edge:* restart the plugin during IO; delete the plugin pod with 20 nbd devices
mapped; node reboot with nbd devices; `rbd-nbd` process OOMKilled.
*Validate:* IO resumes after the plugin returns (possibly after a reconnect pause) with
**no `EIO` and no data loss**; `rbd-nbd list-mapped` consistent; no orphan nbd devices;
data verifies.
*Suspects:* ceph-csi `rbd-nbd` mounter, nbd kernel module, node-plugin restart handling,
`rbd-nbd` reattach logic.

**RBD-05 — Image feature matrix and mirroring-adjacent paths `[P2]`**
*Test:* `imageFeatures` combinations and `journaling` (the mirroring prerequisite).
*Workload:* provision across feature sets; run integrity suites on each.
*Fault/edge:* clone an image lacking `deep-flatten` (forces eager flatten); enable
`journaling` and measure the write-amplification cost under load; `object-map` rebuild
after an unclean shutdown (`rbd object-map check`).
*Validate:* every feature set is usable; `object-map` is consistent after OSD kills;
`fast-diff` reports accurate diffs post-snapshot.
*Suspects:* RBD image features, `object-map`/`fast-diff` invalidation, ceph-csi feature
negotiation.

### 4.8 CephFS-specific

**CFS-01 — Subvolume clone queue saturation `[P0]`**
*Test:* CephFS clones are asynchronous and serialized by
`mgr/volumes/max_concurrent_clones` (default 4). The `--clone-timeout 20m` default hints
this already bites. Saturate it deliberately.
*Workload:* request 100 CephFS clones simultaneously from snapshots of a volume holding
substantial data.
*Fault/edge:* saturate the queue, then delete a PVC whose clone is `in-progress`; restart
the MGR with clones queued (the queue is MGR-resident state); cancel a clone; snapshot a
subvolume that is the source of an in-progress clone; fill the pool during cloning.
*Validate:* every clone eventually reaches `complete` or fails with a clear status — never
stuck in `pending` forever; `ceph fs clone status` matches PVC state; deleting a pending
clone cancels it and leaves no orphan subvolume (LC-01); MGR restart does not lose the
queue.
*Suspects:* `mgr/volumes` clone scheduler, MGR restart state recovery, ceph-csi CephFS
clone polling, `csi-cephfsplugin-provisioner` timeouts.

**CFS-02 — Client eviction and blocklist recovery `[P0]`**
*Test:* the single most impactful CephFS bug class — a blocklisted client leaves the mount
permanently unusable.
*Workload:* CephFS pods under load; evict the client via `ceph tell mds.<x> client evict
id=<n>` or by blocklisting the node's client address directly.
*Fault/edge:* evict during a write; evict during a read; evict all clients of one
subvolume; blocklist for longer than the recovery window; evict a client with many dirty caps.
*Validate:* the mount recovers automatically (ODF uses `recover_session=clean`) or the pod
restarts and recovers; **no permanently-`ESTALE` mount**; previously-fsync'd data intact;
unflushed data loss is acceptable but must not be silent corruption; the blocklist entry
expires.
*Suspects:* CephFS kernel client blocklist recovery, `recover_session` mount option
handling in ceph-csi, MDS session management, kubelet mount health checks.

**CFS-03 — Quota enforcement and overshoot `[P1]`**
*Test:* a CephFS PVC size is a *quota*, not an allocation, and Ceph quota enforcement is
eventual — clients can overshoot. How far, and does it corrupt anything?
*Workload:* write past the PVC size with many parallel writers (quota checks are
per-client and lazy, so parallelism maximises overshoot).
*Fault/edge:* many clients on an RWX volume writing simultaneously; write a single file
larger than the quota; expand the quota while over it; shrink attempt; snapshot while over
quota.
*Validate:* measure and record the overshoot (an unbounded overshoot is a reportable
issue); writes eventually fail with `EDQUOT`, not a hang; after expansion writes resume;
already-written data intact; `getfattr -n ceph.quota.max_bytes` matches the PVC size.
*Suspects:* CephFS quota implementation, MDS quota propagation, ceph-csi quota setting on
subvolume create and expand.

**CFS-04 — Metadata-heavy and large-directory workloads `[P1]`**
*Test:* MDS behaviour at scale — not an IO problem, a metadata problem, and FIO cannot
generate it.
*Workload:* new `tools.smallfiles` runner (the README already flags this gap): create 1M
files in one directory and across a deep tree; `stat`/`readdir` storms; rename storms;
concurrent `create`/`unlink` of the same names from RWX clients.
*Fault/edge:* exceed `mds_cache_memory_limit` so recall begins; MDS failover mid-storm;
`ls` a 1M-entry directory during a snapshot; hardlink/rename across subvolume boundaries.
*Validate:* every operation succeeds or returns a correct POSIX error; directory listings
are complete and duplicate-free; no MDS OOM; `MDS_CLIENT_RECALL`/`MDS_CACHE_OVERSIZED`
warnings clear after the storm; readdir is consistent under concurrent mutation.
*Suspects:* MDS cache management and recall, MDS memory limits set by ODF, CephFS kernel
client dentry cache, `mds_max_caps_per_client`.

**CFS-05 — Snapshot semantics in the `.snap` directory `[P2]`**
*Test:* CephFS snapshots are visible as `.snap` and have semantics distinct from RBD.
*Workload:* create snapshots, read through `.snap`, compare against the live tree.
*Fault/edge:* snapshot a directory being actively modified; nested snapshots; delete a
file that exists only in a snapshot; snapshot retention when the subvolume is deleted
(must land in the trash, not vanish or leak).
*Validate:* `.snap` contents match the point-in-time tree; deletion ordering correct;
subvolume deletion with snapshots is refused or trashed correctly, and LC-01 stays clean.
*Suspects:* MDS snapshot implementation, `mgr/volumes` subvolume snapshot handling,
subvolume trash/purge queue.

### 4.9 NooBaa and RGW

**OBJ-01 — Multipart upload lifecycle and orphan parts `[P0]`**
*Test:* MPU is the most state-heavy S3 path and the easiest place to leak storage.
*Workload:* extend the object worker with an `mpu` phase: initiate many MPUs, upload parts
out of order, abort some, complete some, leave some dangling.
*Fault/edge:* kill `noobaa-core`/RGW between parts; complete an MPU with a wrong part
ETag (must 400); complete with parts out of order; upload a part smaller than 5 MiB in a
non-final position (must 400); re-upload a part; abort while a part upload is in flight;
complete the same MPU twice; 10,000 parts.
*Validate:* completed objects byte-correct and their ETag matches `<md5-of-md5s>-<n>`;
aborted MPUs leave **zero** storage consumed (compare pool/DB usage before and after) and
`ListMultipartUploads` is empty; invalid completes are rejected cleanly; no partial object
is ever readable.
*Suspects:* NooBaa MPU state in `noobaa-db-pg`, NooBaa part reclamation, RGW MPU and GC,
RGW `radosgw-admin gc list` growth.

**OBJ-02 — Versioning, delete markers, and lifecycle rules `[P0]`**
*Test:* versioning exists (`--object-versioned`) but delete markers, version-specific
operations, and lifecycle expiration are not exercised.
*Workload:* new phases: write K versions per key; delete (creating a delete marker);
`GET` without a version (must 404); `GET` by version id (must succeed); delete a specific
version; restore by copying an old version over the key; apply a lifecycle rule
(expiration, noncurrent-version expiration, abort-incomplete-MPU) and wait for it.
*Fault/edge:* suspend versioning mid-run and continue writing; concurrent delete and PUT
of the same key; delete marker on a key with 100 versions; lifecycle expiration racing
active writes; component restart during lifecycle processing.
*Validate:* version count exactly matches writes; each version's bytes match its
deterministic payload; delete markers behave per S3 spec; `ListObjectVersions` complete
and correctly ordered; lifecycle actually expires objects within the window and reclaims
space — NooBaa lifecycle is a known weak area and is likely to yield bugs.
*Suspects:* NooBaa versioning and MD store, NooBaa lifecycle processor, RGW versioning and
lifecycle, `noobaa-db-pg`.

**OBJ-03 — Bucket quota, policy, and OBC parameter handling `[P1]`**
*Test:* OBC supports `maxObjects` and `maxSize`; bucket policies and ACLs are untested.
*Workload:* OBCs with quotas set; write past them; apply bucket policies and verify
enforcement with a second credential.
*Fault/edge:* exceed `maxObjects` and `maxSize`; raise the quota while over it; delete
objects to get back under; a policy denying the owner; a malformed policy.
*Validate:* writes past the quota fail with the correct S3 error, not silently; the count
is accurate (off-by-one and lazy-enforcement bugs are common); policies are enforced for
both allow and deny; quota changes take effect.
*Suspects:* NooBaa quota accounting, OBC provisioner parameter plumbing, NooBaa/RGW policy
evaluation.

**OBJ-04 — NooBaa backing store and bucket class topology `[P1]`**
*Test:* NooBaa's defining feature — backing stores, mirroring, spread, and namespace
buckets — is entirely untested.
*Workload:* create backing stores (PV-pool and cloud-compatible pointing at RGW); bucket
classes with `spread` and `mirror` placement; run the full object workload on each.
*Fault/edge:* delete a backing store with data on it; take one mirror leg offline and
verify reads still succeed; fill a PV-pool backing store; scale a PV-pool up and down
during IO; delete the bucket class while buckets reference it.
*Validate:* data readable with one mirror leg down; after the leg returns, both legs
reconcile; spread placement distributes; a backing store cannot be deleted while
referenced, or deletion is handled safely; rebuild completes.
*Suspects:* NooBaa placement engine, backing-store rebuild/resync, PV-pool statefulset
management, `noobaa-operator`.

**OBJ-05 — S3 protocol edge cases and key-space hostility `[P1]`**
*Test:* protocol-level inputs the deterministic key generator never produces.
*Workload:* new `hostile-keys` phase: keys with unicode, spaces, `+`, `%`, `#`, `?`,
emoji, 1024-byte names, deep `/` nesting, keys differing only by trailing slash, names
that look like directories; zero-byte objects; exactly-5MiB objects; range reads with
`bytes=0-0`, suffix ranges, out-of-range (must 416), multi-range.
*Fault/edge:* list with prefixes/delimiters matching these keys; copy them; delete-objects
in batches of 1000; presigned URLs for them; SigV4 signing with special characters.
*Validate:* every key round-trips byte-identically and appears exactly once in listings;
URL encoding is correct in list responses; ranges return exactly the right bytes;
out-of-range returns 416.
*Suspects:* NooBaa S3 parser and URL encoding, RGW key handling, SigV4 canonicalisation,
list-response XML encoding.

**OBJ-06 — RGW garbage collection and space reclamation `[P1]`**
*Test:* deleting objects does not immediately free space; GC must drain.
*Workload:* write a large dataset, delete all of it, monitor pool usage and
`radosgw-admin gc list`.
*Fault/edge:* delete 1M objects at once; delete during active writes; restart RGW with a
large GC backlog; delete multipart objects (each part is a separate GC entry).
*Validate:* pool usage returns to baseline within the GC window; the GC queue drains and
does not grow monotonically across runs; no `large omap` warning on the GC pool.
*Suspects:* RGW GC, RADOS object deletion, RGW index pool.

### 4.10 Kubernetes and ODF component failures

**K8S-01 — API server and etcd disruption during storage operations `[P1]`**
*Test:* CSI components depend on a healthy API server; what they do when it is not.
*Workload:* steady provisioning load; disrupt the API server (on managed clusters simulate
with NetworkPolicy on the CSI pods rather than touching the control plane).
*Fault/edge:* API unreachable from the CSI pods for 1 min and 10 min; etcd slow (high
latency injected); API server rolling restart; a webhook timing out.
*Validate:* operations resume and complete after recovery; no duplicate backend objects
(LC-01); no PVC stuck; leader election recovers without split-brain.
*Suspects:* client-go retry/backoff in the sidecars, leader election lease handling,
ceph-csi informer resync.

**K8S-02 — Resource pressure on ODF components `[P1]`**
*Test:* ODF components have resource limits; hitting them changes behaviour.
*Workload:* drive load while tightening limits on `csi-provisioner`, `noobaa-core`,
`rook-ceph-operator`, MDS, and OSDs.
*Fault/edge:* OOMKill each component under load; CPU-throttle each; set memory limits just
below the working set so restarts loop; node memory pressure causing eviction.
*Validate:* no data loss from any OOMKill; operations retry and complete; no orphan
resources; the component does not crashloop permanently; eviction of a CSI node plugin
does not break existing mounts.
*Suspects:* all ODF components' resource requests/limits as shipped, ceph-csi memory
growth under load, MDS cache limit vs container limit mismatch.

**K8S-03 — Scheduling constraints, topology, and zone failure `[P2]`**
*Test:* `volumeBindingMode: WaitForFirstConsumer`, topology-aware provisioning, and
stretch-cluster/zone behaviour.
*Workload:* SCs with WFFC and topology constraints; pods with node affinity and
anti-affinity; a stretch cluster if available.
*Fault/edge:* pod unschedulable after PVC bind; a zone loss in a stretch cluster; node
labels changed after binding; a PV bound to a zone whose nodes are all gone.
*Validate:* WFFC defers binding until scheduling; the PV lands in the right topology
segment; after a zone loss, surviving-zone IO continues and recovers on return.
*Suspects:* scheduler volume-binding plugin, ceph-csi topology support, Rook stretch-cluster
configuration, CRUSH rules.

**K8S-04 — Namespace deletion with live storage `[P1]`**
*Test:* namespace deletion with active PVCs, OBCs, and running pods — a very common real
operation and a common source of stuck terminating namespaces.
*Workload:* delete the namespace while a full workload is mid-flight.
*Fault/edge:* delete while a clone is in progress; while an OBC is binding; while a
snapshot is being created; with a stuck OBC finalizer (the repo already handles this case
on the object side — generalise to volumes).
*Validate:* the namespace reaches `Terminating` and then fully deletes within a deadline
— a permanently-stuck namespace is the bug; all backend resources released (LC-01); no
orphan PV.
*Suspects:* namespace controller, PVC/PV protection finalizers, OBC lib-bucket-provisioner
finalizers, ceph-csi delete under concurrent deletion.

**K8S-05 — csi-addons: ReclaimSpace and NetworkFence `[P2]`**
*Test:* ODF ships csi-addons; the repo has no coverage.
*Workload:* `ReclaimSpaceJob`/`ReclaimSpaceCronJob` on volumes with freed space;
`NetworkFence` against a node.
*Fault/edge:* reclaim-space during active IO; on a mounted Block volume; on a clone;
NetworkFence a node that still has mounted volumes, then unfence.
*Validate:* reclaim actually reduces pool usage and does not corrupt data (SHA-256 oracle
before/after); fencing blocklists the node and IO stops; unfencing restores access.
*Suspects:* csi-addons controller and sidecar, `rbd sparsify`, `fstrim`, Ceph blocklist
management.

### 4.11 Upgrade, restart, and recovery

**UPG-01 — ODF operator upgrade under load `[P0]`**
*Test:* the highest-business-impact scenario. Upgrades restart every CSI component and
reconcile every CR while customer IO is running.
*Workload:* start sustained FIO + object + lifecycle load, then drive the upgrade
(change the Subscription channel / approve the InstallPlan) and hold load through it.
*Fault/edge:* upgrade during active clone and snapshot operations; upgrade with 500 PVCs
present; interrupt the upgrade halfway (delete the new operator pod); upgrade with one
node down; immediately run a lifecycle suite after upgrade completes.
*Validate:* **zero data loss and zero IO errors** on existing volumes throughout; IO pause
duration measured and bounded; operations in flight at the start complete or fail
retryably; after upgrade all CSI components are at the new version, `ceph status` is
HEALTH_OK, and new provisioning/snapshot/clone/expand all work; pre-upgrade volumes remain
fully functional (including expand, which exercises cross-version compatibility).
*Suspects:* OLM, `odf-operator`/`ocs-operator` upgrade reconcile, CSI DaemonSet rolling
update, Ceph daemon upgrade ordering, NooBaa DB schema migration.

**UPG-02 — Ceph version upgrade and daemon restart ordering `[P1]`**
*Test:* MON → MGR → OSD → MDS → RGW rolling restart under load.
*Workload:* sustained load across all three backends during the Ceph upgrade.
*Fault/edge:* upgrade with a PG in a degraded state; interrupt mid-OSD-rollout; upgrade
with `noout` not set.
*Validate:* IO continues (possibly degraded) throughout; no data loss; HEALTH_OK after;
all daemons at the new version; no PG left `incomplete`.
*Suspects:* Rook upgrade orchestration, Ceph daemon compatibility across versions, PG
peering during rolling restart.

**UPG-03 — Full cluster restart and cold start `[P0]`**
*Test:* graceful shutdown and power-on of the whole cluster, and ungraceful power loss.
*Workload:* write a verified dataset across RBD, CephFS, and object; shut down; restart;
verify everything.
*Fault/edge:* graceful (cordon, drain, shutdown) vs simultaneous hard power-off of all
nodes with IO in flight; restart nodes in a different order; restart with one node left
permanently off.
*Validate:* every byte of the pre-shutdown fsync'd dataset verifies after restart —
this is the single most important assertion in the framework; the cluster reaches
HEALTH_OK without manual intervention; all pods return to Running; all PVCs remount; no
MON needs manual recovery.
*Suspects:* Ceph recovery after unclean shutdown, MON store integrity, OSD journal replay,
Rook startup ordering, `noobaa-db-pg` crash recovery, kubelet volume reconstruction.

**UPG-04 — Capacity addition and removal under load `[P1]`**
*Test:* adding OSDs triggers backfill; removing them triggers recovery. Both under load.
*Workload:* steady verified IO; add a storage device set; later remove an OSD.
*Fault/edge:* add capacity while the pool is near-full (SCALE-03 interaction); remove an
OSD without waiting for rebalance; add and remove in quick succession; add capacity during
an upgrade.
*Validate:* data intact throughout and after rebalance; cluster reaches `active+clean`;
client IO degrades but does not error; PG autoscaler behaves; no PG stuck `backfill_toofull`.
*Suspects:* Ceph backfill throttling (`osd_max_backfills`), PG autoscaler, Rook OSD
provisioning, `ocs-operator` storage-device-set handling.

### 4.12 Long-running and resource exhaustion

**LONG-01 — Multi-day soak with periodic reconciliation `[P0]`**
*Test:* leaks and slow degradation that no short run reveals. This is where the
highest-value, hardest-to-reproduce bugs actually live.
*Workload:* `run soak --duration 168h`: continuous mixed workload (CONC-01 storm + object
sustained + lifecycle loops) with an LC-01 leak sweep, a `pkg/health` check, and a
Prometheus snapshot every 15 minutes, writing a time-series to the results directory.
*Fault/edge:* a scheduled random disruption from `pkg/disrupt` every hour; a scheduled
upgrade at the 72-hour mark; nightly cluster restart.
*Validate:* **no monotonic growth** in — pool `USED` with a constant dataset, CSI/
NooBaa/MDS/MGR memory, Ceph OSD map epoch churn, omap key count, `rbd trash` entries,
`VolumeAttachment` count, Kubernetes event volume, `noobaa-db-pg` size, RGW GC queue depth.
No latency regression beyond a threshold across the run. Zero integrity failures. This set
of growth curves is the deliverable — a leak shows as a line with positive slope.
*Suspects:* everything; memory leaks in ceph-csi and the operator, MDS cache growth, NooBaa
DB bloat, Ceph OSD map/omap accumulation.

**LONG-02 — Create/delete churn cycles `[P0]`**
*Test:* thousands of full lifecycle cycles, looking for leaks per cycle that are invisible
at N=10.
*Workload:* `run churn --cycles 5000`: create PVC → write+verify → snapshot → clone →
expand → delete all, repeatedly; LC-01 sweep every 50 cycles.
*Fault/edge:* vary the deletion order each cycle; inject a random CSI pod restart every
100 cycles; mix RBD and CephFS; mix Block and Filesystem.
*Validate:* per-cycle leak delta is exactly zero in images, subvolumes, omap keys, trash
entries, and PVs; cycle duration does not grow (a rising curve means an O(n) scan
somewhere — a real and common bug); no accumulating Kubernetes events or finalizers.
*Suspects:* ceph-csi omap cleanup, RBD trash purge, CephFS subvolume purge queue,
snapshot-controller GC, Kubernetes PV controller.

**LONG-03 — Inode, FD, and PID exhaustion `[P2]`**
*Test:* resource exhaustion at the node level caused by storage workloads.
*Workload:* millions of small files on CephFS (inode pressure); thousands of open file
handles per pod; many mounts per node.
*Fault/edge:* exhaust inodes on a Filesystem RBD volume (write many small files until
`ENOSPC` with space free — a distinct error path); exhaust node FDs; `rbd-nbd` process
count at the node limit.
*Validate:* correct errors (`ENOSPC` on inodes is reported distinctly), no node
destabilisation, recovery after cleanup.
*Suspects:* filesystem inode allocation on RBD, CephFS MDS inode handling, node plugin FD
management.

### 4.13 Interaction between simultaneous operations

**MIX-01 — Cross-backend contention matrix `[P1]`**
*Test:* RBD, CephFS, and object all share OSDs. Saturating one must not break the others.
*Workload:* run all three workloads simultaneously at high intensity, each with its own
integrity oracle, with per-backend latency recorded.
*Fault/edge:* saturate one backend (e.g. object scale profile) and measure the others;
near-fill the pool from one backend; run the CephFS clone queue at saturation while RBD
snapshots storm.
*Validate:* no backend errors out because of another's load; integrity intact across all
three; latency degradation is proportionate, not cliff-edge; no priority inversion.
*Suspects:* Ceph OSD op queue and `mclock` QoS scheduling, shared pool contention, MGR
load from all three provisioners.

**MIX-02 — Fault during a multi-step operation, full cross-product `[P0]`**
*Test:* the systematic version of FI-04 — a generated matrix of
(operation × trigger point × fault) rather than hand-picked cases. This is the framework's
main engine for finding races.
*Workload:* `run matrix --operations snapshot,clone,expand,provision,attach
--faults osd-kill,mon-kill,mds-fail,csi-kill,node-drain,netpart
--trigger-points all --iterations 3`. The scenario engine enumerates and runs the
cross-product, with per-cell pass/fail and auto-captured evidence on failure.
*Fault/edge:* the cross-product itself; plus randomised jitter around each trigger point to
widen the window being probed.
*Validate:* per-cell: operation completes or fails retryably; integrity intact; LC-01
clean; cluster recovers to HEALTH_OK. Output is a matrix heatmap of failing cells with a
reproduction command per cell (`--run-id`, `--seed`, `--scenario`).
*Suspects:* by construction, whichever component owns the failing cell — the matrix
localises the bug rather than just reporting one.

**MIX-03 — Operation storm during a component restart `[P1]`**
*Test:* the inverse coupling — maximum operation rate while a component cycles.
*Workload:* CONC-01 storm at full rate while `pkg/disrupt` restarts one component every 30 s.
*Fault/edge:* rotate through every ODF component; two components at once; a component that
never comes back.
*Validate:* no operation is silently lost — every submitted operation reaches a terminal
state; no orphan (LC-01); error rate returns to zero once restarts stop.
*Suspects:* sidecar retry queues, operation deduplication, ceph-csi in-memory state.

---

## 5. Prioritised roadmap

Timeline assumes **one full-time engineer**, with a dedicated ODF cluster available. Two
engineers roughly halves calendar time for P1 and P2; P0's foundation work is mostly
serial. Milestones are deliberately ordered so the foundation lands before the scenarios
that depend on it.

### P0 — foundation and the highest-yield scenarios (weeks 1–10)

The premise: without the oracle and the evidence capture, every scenario below produces
unfilable findings. Build the platform first, then the scenarios that need nothing else.

| Wk | Deliverable |
|----|-------------|
| 1–2 | `pkg/health` — Ceph status/PG/slow-ops/blocklist oracle via the Rook toolbox, CSI pod and restart-count checks, operator reconcile-error scraping, Kubernetes event collection. Wire a health gate into **every** existing suite so runs can no longer pass while the cluster is unhealthy. |
| 2–3 | `pkg/leak` (**LC-01**) + `pkg/evidence` — backend-vs-Kubernetes reconciliation and must-gather/`ceph status`/pod-log capture on failure. These two alone will likely find bugs before any new scenario is written. |
| 3–5 | `pkg/disrupt` with the §3.4 safety fence, plus the trigger-point hooks in `pkg/k8s` and `pkg/workload`. Primitives: pod delete, deployment scale, node cordon/drain, Ceph-level faults, network partition. |
| 5–6 | `pkg/scenario` — the declarative engine, `run scenario <file>`, and `run matrix`. |
| 6–7 | **FI-01, FI-02, FI-03, FI-04** (OSD / MON / MDS / CSI disruption at trigger points) and **FI-05** (node failure classes, including the dual-attach assertion). |
| 7–8 | **DI-01** content ledger, **DI-02** crash-consistency contract, **SNAP-02** expansion matrix, **SNAP-03** deletion ordering. |
| 8–9 | **SCALE-03** pool-full, **CONC-01** mixed storm, **CONC-02** same-volume races, **CFS-01** clone-queue saturation, **CFS-02** blocklist recovery. |
| 9–10 | **OBJ-01** MPU, **OBJ-02** versioning/lifecycle, **FI-08** NooBaa/RGW disruption, **RBD-01** multi-attach, **LC-02** idempotency. Then **LONG-01** soak and **LONG-02** churn start running continuously in the background from here on. **UPG-01** and **UPG-03** as the capstone. |

**P0 exit criteria:** no suite can pass while the cluster is unhealthy or leaking; every
failure auto-captures a must-gather and prints a one-line reproduction command; the
(operation × trigger × fault) matrix runs unattended; a 7-day soak produces growth curves
for every leak indicator.

### P1 — surface expansion and systematic coverage (weeks 11–22)

`pkg/metrics` (Prometheus/thanos-querier for latency and ODF alerts) and `pkg/apiworkload`
(StatefulSet/Deployment drivers) land first, then:

SNAP-01 VolumeGroupSnapshot · SNAP-04 restore parameter changes · SNAP-05 chained lineage ·
RBD-02 RWOP · RBD-03 encryption/KMS · RBD-04 rbd-nbd · LC-03 Retain/static PV ·
LC-05 StorageClass matrix · CFS-03 quota overshoot · CFS-04 metadata workloads
(the `smallfiles` runner the README already identifies as missing) ·
OBJ-03 quotas/policies · OBJ-04 backing stores · OBJ-05 hostile keys · OBJ-06 RGW GC ·
SCALE-01 PVC density · SCALE-02 clone depth · SCALE-04 object scale · SCALE-05 attach
limits · CONC-03 multi-tenant · CONC-04 same-key semantics · CONC-05 RWX churn ·
DI-03 torn writes · DI-04 discard · DI-05 filesystem metadata · DI-06 S3 metadata ·
FI-09 slow device · K8S-01 API disruption · K8S-02 resource pressure ·
K8S-04 namespace deletion · UPG-02 Ceph upgrade · UPG-04 capacity change ·
MIX-01 cross-backend · MIX-03 storm during restart.

### P2 — specialised and lower-yield (weeks 23–32)

LC-04 ephemeral volumes · RBD-05 image features/journaling · CFS-05 `.snap` semantics ·
K8S-03 topology and zone failure · K8S-05 csi-addons · LONG-03 resource exhaustion ·
real CNV VM workloads (KubeVirt guests) · real database/broker runners (pgbench, sysbench,
Kafka) · NFS-Ganesha/CSI-NFS · a narrowly-scoped Regional-DR scenario
(VolumeReplication, RBD mirroring, failover/relocate under load).

### Sequencing rationale

The ordering is by **expected bugs per engineer-week**, not by topic. LC-01 and the health
gate come first because they retroactively upgrade every test that already exists — the
12 lifecycle suites currently run blind to cluster health and backend leaks, so turning
those on is the cheapest coverage increase available. The trigger-point engine comes next
because it is the one capability nothing else can substitute for. The soak and churn
suites start as early as possible because they need wall-clock time, not engineering time.
Upgrade scenarios are last in P0 because they need every other oracle to be trustworthy
before their results mean anything.

---

## 6. Calls I made that you should check

These were not in your request and I decided them; each is reversible.

1. **A hard safety fence on `pkg/disrupt`** (four independent gates, §3.4). It will feel
   bureaucratic. I think a harness with cluster-admin that can drain nodes needs it.
2. **A health gate wired into existing suites**, which will cause currently-passing runs
   to start failing on pre-existing cluster warnings. That is the point, but it changes the
   meaning of a green run, so it should probably be behind `--health-gate` for one release.
3. **`run matrix` as a first-class command** rather than a script over `run scenario`. It
   is the framework's main bug-finding engine and deserves its own output format.
4. **Latency as a signal, not a benchmark** — Prometheus data is collected for regression
   and stall detection only. If you want publishable performance numbers that is a
   different project.
5. **Regional DR scoped to P2 and narrow.** Full ODR testing needs two clusters and a
   Ramen deployment; it is arguably its own repo.

## 7. What is left to the builder

- The exact trigger-point implementation (informer watch vs polling vs a CSI call
  interceptor). An interceptor would be the most precise but needs a proxy sidecar; start
  with informer watches on PVC/VolumeSnapshot/PV conditions and tighten where the window
  proves too wide.
- Whether network partition uses NetworkPolicy (portable, coarse) or a privileged
  DaemonSet applying iptables (precise, needs privilege). Suggest starting with
  NetworkPolicy and adding the DaemonSet only for FI-06.
- The on-disk scenario file schema. The YAML in §3.4 is illustrative.
- Whether `pkg/health` talks to Ceph via the Rook toolbox pod exec (simple, matches the
  existing `FindRookCephToolsPod` helper) or via the MGR REST API (cleaner, more setup).
  The toolbox matches what the repo already does.
