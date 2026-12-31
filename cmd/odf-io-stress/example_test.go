package main

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

// Removing or swapping a printed example is the break: fio and object
// each have their own catalog, and an unknown name is usage, not a run.
func TestExampleWorkloadPrintsCatalog(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "fio", args: []string{"example", "fio"}, want: fioExamples},
		{name: "object", args: []string{"example", "object"}, want: objectExamples},
		{name: "workload fio", args: []string{"example", "workload", "fio"}, want: fioExamples},
		{name: "workload object", args: []string{"example", "workload", "object"}, want: objectExamples},
		{name: "snapshot-lifecycle", args: []string{"example", "snapshot-lifecycle"}, want: snapshotLifecycleExamples},
		{name: "clone-lifecycle", args: []string{"example", "clone-lifecycle"}, want: cloneLifecycleExamples},
		{name: "test snapshot-lifecycle", args: []string{"example", "test", "snapshot-lifecycle"}, want: snapshotLifecycleExamples},
		{name: "test clone-lifecycle", args: []string{"example", "test", "clone-lifecycle"}, want: cloneLifecycleExamples},
		{name: "snapshot-inflight-io", args: []string{"example", "snapshot-inflight-io"}, want: snapshotInflightExamples},
		{name: "clone-expand-lifecycle", args: []string{"example", "clone-expand-lifecycle"}, want: cloneExpandExamples},
		{name: "clone-flatten-stress", args: []string{"example", "clone-flatten-stress"}, want: cloneFlattenExamples},
		{name: "snapshot-fork-lifecycle", args: []string{"example", "snapshot-fork-lifecycle"}, want: snapshotForkExamples},
		{name: "block-lifecycle", args: []string{"example", "block-lifecycle"}, want: blockLifecycleExamples},
		{name: "snapshot-burst-storm", args: []string{"example", "snapshot-burst-storm"}, want: snapshotBurstExamples},
		{name: "cephfs-rwx-lifecycle", args: []string{"example", "cephfs-rwx-lifecycle"}, want: cephfsRWXExamples},
		{name: "test block-lifecycle", args: []string{"example", "test", "block-lifecycle"}, want: blockLifecycleExamples},
		{name: "test snapshot-burst-storm", args: []string{"example", "test", "snapshot-burst-storm"}, want: snapshotBurstExamples},
		{name: "test cephfs-rwx-lifecycle", args: []string{"example", "test", "cephfs-rwx-lifecycle"}, want: cephfsRWXExamples},
		{name: "block-snap-clone-integrity", args: []string{"example", "block-snap-clone-integrity"}, want: blockSnapCloneIntegrityExamples},
		{name: "test block-snap-clone-integrity", args: []string{"example", "test", "block-snap-clone-integrity"}, want: blockSnapCloneIntegrityExamples},
		{name: "block-snapshot-integrity", args: []string{"example", "block-snapshot-integrity"}, want: blockSnapshotIntegrityExamples},
		{name: "test block-snapshot-integrity", args: []string{"example", "test", "block-snapshot-integrity"}, want: blockSnapshotIntegrityExamples},
		{name: "block-clone-integrity", args: []string{"example", "block-clone-integrity"}, want: blockCloneIntegrityExamples},
		{name: "test block-clone-integrity", args: []string{"example", "test", "block-clone-integrity"}, want: blockCloneIntegrityExamples},
		{name: "check-sensitive-info-leak", args: []string{"example", "check-sensitive-info-leak"}, want: sensitiveInfoLeakExamples},
		{name: "test check-sensitive-info-leak", args: []string{"example", "test", "check-sensitive-info-leak"}, want: sensitiveInfoLeakExamples},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := runExample(t, tt.args)
			if got != tt.want {
				t.Fatalf("stdout:\n%s\nwant:\n%s", got, tt.want)
			}
		})
	}
}

func TestExampleWorkloadWithNoNamePrintsBoth(t *testing.T) {
	got := runExample(t, []string{"example", "workload"})
	want := "# fio\n" + fioExamples + "# object\n" + objectExamples
	if got != want {
		t.Fatalf("stdout:\n%s\nwant:\n%s", got, want)
	}
	if strings.Contains(got, "schemaVersion") || strings.Contains(got, "accepts 1 arg") {
		t.Fatalf("missing workload name returned an agent error:\n%s", got)
	}
}

func TestExampleTestWithNoNamePrintsBoth(t *testing.T) {
	got := runExample(t, []string{"example", "test"})
	want := "# snapshot-lifecycle\n" + snapshotLifecycleExamples + "# clone-lifecycle\n" + cloneLifecycleExamples + "# snapshot-inflight-io\n" + snapshotInflightExamples + "# clone-expand-lifecycle\n" + cloneExpandExamples + "# clone-flatten-stress\n" + cloneFlattenExamples + "# snapshot-fork-lifecycle\n" + snapshotForkExamples + "# block-lifecycle\n" + blockLifecycleExamples + "# snapshot-burst-storm\n" + snapshotBurstExamples + "# cephfs-rwx-lifecycle\n" + cephfsRWXExamples + "# block-snap-clone-integrity\n" + blockSnapCloneIntegrityExamples + "# block-snapshot-integrity\n" + blockSnapshotIntegrityExamples + "# block-clone-integrity\n" + blockCloneIntegrityExamples + "# check-sensitive-info-leak\n" + sensitiveInfoLeakExamples
	if got != want {
		t.Fatalf("stdout:\n%s\nwant:\n%s", got, want)
	}
	if strings.Contains(got, "schemaVersion") || strings.Contains(got, "accepts 1 arg") {
		t.Fatalf("missing test name returned an agent error:\n%s", got)
	}
}

func TestExampleWorkloadRejectsUnknownName(t *testing.T) {
	root := newRootCmd()
	var stdout, stderr bytes.Buffer
	root.SetOut(&stdout)
	root.SetErr(&stderr)
	root.SetArgs([]string{"example", "workload", "vdbench"})
	err := root.Execute()
	var plain *plainUsageError
	if !errors.As(err, &plain) || !strings.Contains(err.Error(), "vdbench") {
		t.Fatalf("error = %v, want a plain usage error naming vdbench", err)
	}
	if strings.Contains(stdout.String(), "schemaVersion") {
		t.Fatalf("stdout has agent JSON: %s", stdout.String())
	}

	var out, errOut bytes.Buffer
	if code := writeExit(&out, &errOut, err); code != 2 {
		t.Fatalf("exit = %d, want 2", code)
	}
	if strings.Contains(out.String(), "schemaVersion") || out.Len() != 0 {
		t.Fatalf("stdout = %q, want no agent JSON", out.String())
	}
	if !strings.Contains(errOut.String(), "odf-io-stress example workload fio") {
		t.Fatalf("stderr = %q", errOut.String())
	}
}

func TestExampleHelpNamesTheCommand(t *testing.T) {
	parent := runExample(t, []string{"example", "workload", "-h"})
	for _, want := range []string{
		"odf-io-stress example workload",
		"odf-io-stress example workload fio",
		"odf-io-stress example workload object",
	} {
		if !strings.Contains(parent, want) {
			t.Errorf("example workload -h missing %q\n%s", want, parent)
		}
	}
	if strings.Contains(parent, "accepts 1 arg") || strings.Contains(parent, "schemaVersion") {
		t.Fatalf("example workload -h:\n%s", parent)
	}

	fio := runExample(t, []string{"example", "fio", "-h"})
	if !strings.Contains(fio, "Usage:\n  odf-io-stress example fio\n") {
		t.Fatalf("example fio -h:\n%s", fio)
	}
	if strings.Contains(fio, "Available Commands:") {
		t.Fatalf("example fio -h shows the parent command list:\n%s", fio)
	}
}

func runExample(t *testing.T, args []string) string {
	t.Helper()
	root := newRootCmd()
	var stdout, stderr bytes.Buffer
	root.SetOut(&stdout)
	root.SetErr(&stderr)
	root.SetArgs(args)
	if err := root.Execute(); err != nil {
		t.Fatalf("execute %v: %v\nstderr: %s", args, err, stderr.String())
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr: %s", stderr.String())
	}
	return stdout.String()
}

const fioExamples = `# Default run (4 PVC/pod pairs per backend)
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

# Database profile on one RBD volume, lifecycle skipped
./odf-io-stress run fio --recipe app-database --results-dir results/app-database

# One crc32c write-and-verify on one RBD volume
./odf-io-stress run fio --recipe write-verify --results-dir results/write-verify

# Default coverage: 4 RBD and 4 CephFS, stress, lifecycle, and verify
./odf-io-stress run fio --recipe full --results-dir results/full

# One RBD volume and no CephFS. A lone per-backend count zeros the other side
./odf-io-stress run fio --rbd-num-pvc 1

# One CephFS volume and no RBD
./odf-io-stress run fio --cephfs-num-pvc 1

# Create RBD PVCs and pods only
./odf-io-stress run fio --setup-only --rbd-num-pvc 2 --cephfs-num-pvc 0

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

# VM-like IO on the default PVCs (4 RBD and 4 CephFS)
./odf-io-stress run fio --app-type vm --runtime 60

# VM-like IO on 2 RBD volumes and no CephFS
./odf-io-stress run fio --app-type vm --rbd-num-pvc 2 --runtime 60

# Each pod runs the nfs suite, then the database suite
./odf-io-stress run fio --app-type nfs,database --rbd-num-pvc 2 --cephfs-num-pvc 2

# Messaging (append log) and AI (checkpoint and dataset) profiles
./odf-io-stress run fio --app-type messaging --runtime 120
./odf-io-stress run fio --app-type ai --runtime 120

# Fail the run if it degraded Ceph, restarted an ODF pod or caused an OOM/eviction event (operator errors warn)
./odf-io-stress run fio --health-gate

# Fail the run if it stranded an RBD image, CephFS subvolume or omap key
./odf-io-stress run fio --leak-check

# Fail the run if it caused node/namespace CPU spin, memory leaks, or abnormal resource consumption
./odf-io-stress run fio --resource-check

# All checks (health gate, backend leak check, and resource consumption analysis)
./odf-io-stress run fio --health-gate --leak-check --resource-check --leak-confirm-delay 2m
`

const objectExamples = `# Short run: 2 buckets, 500 objects, full verify, no PVCs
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

# Hold NooBaa under object IO for 30 minutes, then verify every object.
# Break the cluster from another terminal while this runs; verify is
# quiescent and runs after the load stops
./odf-io-stress run object noobaa --object-duration 30m \
  --results-dir results/noobaa-sustained

# The same run, recording every S3 call so the failures can be lined up
# against when the faults were injected
./odf-io-stress run object noobaa --object-duration 30m --object-events \
  --results-dir results/noobaa-fault-window

# A long scale run: record every error and retry, but only 1 in 100
# successes, so the stream stays a manageable size
./odf-io-stress run object noobaa --object-profile scale \
  --object-duration 4h --object-events --object-event-sample 100 \
  --results-dir results/noobaa-scale

# Load only, keeping the buckets, then verify them in a separate run.
# Copy object-seed from the first summary
./odf-io-stress run object noobaa --object-duration 10m \
  --object-phases create,write,read --no-cleanup \
  --results-dir results/noobaa-load
./odf-io-stress run object --object-resume --object-seed <seed> \
  --object-phases verify --results-dir results/noobaa-check

# Concurrency matrix. Run the four cells under one load and compare them.
# --object-track-inflight only reports same-key overlaps; it never serialises
# Single worker, one upload at a time
./odf-io-stress run object noobaa --object-duration 10m --object-events \
  --object-workers 1 --object-concurrency 1 --object-track-inflight \
  --results-dir results/matrix-w1-c1
# Four workers, one upload at a time each
./odf-io-stress run object noobaa --object-duration 10m --object-events \
  --object-workers 4 --object-concurrency 1 --object-track-inflight \
  --results-dir results/matrix-w4-c1
# One worker, ten concurrent uploads
./odf-io-stress run object noobaa --object-duration 10m --object-events \
  --object-workers 1 --object-concurrency 10 --object-track-inflight \
  --results-dir results/matrix-w1-c10
# Four workers, ten concurrent uploads each
./odf-io-stress run object noobaa --object-duration 10m --object-events \
  --object-workers 4 --object-concurrency 10 --object-track-inflight \
  --results-dir results/matrix-w4-c10

# From a config file; flags still override
./odf-io-stress run object --config odf-io-stress.yaml --object-profile smoke
./odf-io-stress run object --config odf-io-stress.yaml \
  --object-image quay.io/my-org/odf-io-stress:dev

# Fail the run if it degraded Ceph, restarted an ODF pod or caused an OOM/eviction event (operator errors warn)
./odf-io-stress run object --health-gate

# Fail the run if it stranded an RBD image, CephFS subvolume or omap key
./odf-io-stress run object --leak-check

# Both checks, with a longer confirmation window on a busy shared cluster
./odf-io-stress run object --health-gate --leak-check --leak-confirm-delay 2m
`

const snapshotLifecycleExamples = `# Default snapshot lifecycle run (depth 1, 10 iterations)
./odf-io-stress run test snapshot-lifecycle

# Configure snapshot chain depth
./odf-io-stress run test snapshot-lifecycle --depth 4

# Configure the number of iterations
./odf-io-stress run test snapshot-lifecycle --run-loop 10

# Configure both depth and iterations
./odf-io-stress run test snapshot-lifecycle --depth 4 --run-loop 10

# Configure parallel snapshot operations
./odf-io-stress run test snapshot-lifecycle --depth 4 --run-loop 10 --count 4

# Preview manifests without creating resources
./odf-io-stress run test snapshot-lifecycle --depth 4 --run-loop 2 --dry-run

# Custom VolumeSnapshotClass
./odf-io-stress run test snapshot-lifecycle --snapshot-class ocs-storagecluster-rbdplugin-snapclass --depth 2

# Custom StorageClass and PVC size
./odf-io-stress run test snapshot-lifecycle --rbd-storage-class ocs-storagecluster-ceph-rbd --pvc-size 20Gi --depth 2

# Keep resources after the run (no cleanup)
./odf-io-stress run test snapshot-lifecycle --no-cleanup --depth 2 --run-loop 1

# Custom namespace and prefix
./odf-io-stress run test snapshot-lifecycle --namespace io-stress-lab --prefix lab-snap --depth 2

# Specify results directory
./odf-io-stress run test snapshot-lifecycle --depth 4 --run-loop 10 --results-dir results/snapshot-lifecycle

# Fail the run if it degraded Ceph, restarted an ODF pod or caused an OOM/eviction event (operator errors warn)
./odf-io-stress run test snapshot-lifecycle --health-gate

# Fail the run if it stranded an RBD image, CephFS subvolume or omap key
./odf-io-stress run test snapshot-lifecycle --leak-check

# Both checks, with a longer confirmation window on a busy shared cluster
./odf-io-stress run test snapshot-lifecycle --health-gate --leak-check --leak-confirm-delay 2m
`

const cloneLifecycleExamples = `# Default clone lifecycle run (depth 1, 10 iterations)
./odf-io-stress run test clone-lifecycle

# Configure clone chain depth
./odf-io-stress run test clone-lifecycle --depth 4

# Configure the number of iterations
./odf-io-stress run test clone-lifecycle --run-loop 10

# Configure both depth and iterations
./odf-io-stress run test clone-lifecycle --depth 4 --run-loop 10

# Configure parallel clone operations
./odf-io-stress run test clone-lifecycle --depth 4 --run-loop 10 --count 4

# Preview manifests without creating resources
./odf-io-stress run test clone-lifecycle --depth 4 --run-loop 2 --dry-run

# Custom StorageClass and PVC size
./odf-io-stress run test clone-lifecycle --rbd-storage-class ocs-storagecluster-ceph-rbd --pvc-size 20Gi --depth 2

# Keep resources after the run (no cleanup)
./odf-io-stress run test clone-lifecycle --no-cleanup --depth 2 --run-loop 1

# Custom namespace and prefix
./odf-io-stress run test clone-lifecycle --namespace io-stress-lab --prefix lab-clone --depth 2

# Custom timeouts for clone Bound and pod Ready waits
./odf-io-stress run test clone-lifecycle --timeout 10m --clone-timeout 30m --depth 3

# Specify results directory
./odf-io-stress run test clone-lifecycle --depth 4 --run-loop 10 --results-dir results/clone-lifecycle

# Fail the run if it degraded Ceph, restarted an ODF pod or caused an OOM/eviction event (operator errors warn)
./odf-io-stress run test clone-lifecycle --health-gate

# Fail the run if it stranded an RBD image, CephFS subvolume or omap key
./odf-io-stress run test clone-lifecycle --leak-check

# Both checks, with a longer confirmation window on a busy shared cluster
./odf-io-stress run test clone-lifecycle --health-gate --leak-check --leak-confirm-delay 2m
`

const snapshotInflightExamples = `# Default in-flight I/O snapshot test (Critical scenario)
./odf-io-stress run test snapshot-inflight-io

# Run 4 parallel in-flight snapshot operations across 10 loops
./odf-io-stress run test snapshot-inflight-io --count 4 --run-loop 10

# Preview manifests without creating resources
./odf-io-stress run test snapshot-inflight-io --count 2 --run-loop 1 --dry-run

# Fail the run if it degraded Ceph, restarted an ODF pod or caused an OOM/eviction event (operator errors warn)
./odf-io-stress run test snapshot-inflight-io --health-gate

# Fail the run if it stranded an RBD image, CephFS subvolume or omap key
./odf-io-stress run test snapshot-inflight-io --leak-check

# Both checks, with a longer confirmation window on a busy shared cluster
./odf-io-stress run test snapshot-inflight-io --health-gate --leak-check --leak-confirm-delay 2m
`

const cloneExpandExamples = `# Default clone with volume expansion test (High scenario)
./odf-io-stress run test clone-expand-lifecycle

# Configure depth and expand factor (2x size multiplier at each level)
./odf-io-stress run test clone-expand-lifecycle --depth 3 --expand-factor 2 --run-loop 5

# Preview manifests with expansion
./odf-io-stress run test clone-expand-lifecycle --depth 3 --expand-factor 2 --dry-run

# Fail the run if it degraded Ceph, restarted an ODF pod or caused an OOM/eviction event (operator errors warn)
./odf-io-stress run test clone-expand-lifecycle --health-gate

# Fail the run if it stranded an RBD image, CephFS subvolume or omap key
./odf-io-stress run test clone-expand-lifecycle --leak-check

# Both checks, with a longer confirmation window on a busy shared cluster
./odf-io-stress run test clone-expand-lifecycle --health-gate --leak-check --leak-confirm-delay 2m
`

const cloneFlattenExamples = `# Default parent deletion and asynchronous flattening stress (High scenario)
./odf-io-stress run test clone-flatten-stress

# Configure depth and parallel operations
./odf-io-stress run test clone-flatten-stress --depth 4 --count 3 --run-loop 5

# Preview manifests
./odf-io-stress run test clone-flatten-stress --depth 3 --count 2 --dry-run

# Fail the run if it degraded Ceph, restarted an ODF pod or caused an OOM/eviction event (operator errors warn)
./odf-io-stress run test clone-flatten-stress --health-gate

# Fail the run if it stranded an RBD image, CephFS subvolume or omap key
./odf-io-stress run test clone-flatten-stress --leak-check

# Both checks, with a longer confirmation window on a busy shared cluster
./odf-io-stress run test clone-flatten-stress --health-gate --leak-check --leak-confirm-delay 2m
`

const snapshotForkExamples = `# Default snapshot fork divergence and branch isolation test (High scenario)
./odf-io-stress run test snapshot-fork-lifecycle

# Configure iterations and parallel branches
./odf-io-stress run test snapshot-fork-lifecycle --count 4 --run-loop 10

# Preview manifests
./odf-io-stress run test snapshot-fork-lifecycle --count 2 --run-loop 1 --dry-run

# Fail the run if it degraded Ceph, restarted an ODF pod or caused an OOM/eviction event (operator errors warn)
./odf-io-stress run test snapshot-fork-lifecycle --health-gate

# Fail the run if it stranded an RBD image, CephFS subvolume or omap key
./odf-io-stress run test snapshot-fork-lifecycle --leak-check

# Both checks, with a longer confirmation window on a busy shared cluster
./odf-io-stress run test snapshot-fork-lifecycle --health-gate --leak-check --leak-confirm-delay 2m
`

const blockLifecycleExamples = `# Default raw block mode snapshot and clone lifecycle test (Medium scenario)
./odf-io-stress run test block-lifecycle

# Configure depth and iterations for raw block volumes
./odf-io-stress run test block-lifecycle --depth 4 --run-loop 10

# Configure parallel block clone operations
./odf-io-stress run test block-lifecycle --depth 3 --count 4 --run-loop 5

# Preview manifests
./odf-io-stress run test block-lifecycle --depth 2 --count 2 --dry-run

# Fail the run if it degraded Ceph, restarted an ODF pod or caused an OOM/eviction event (operator errors warn)
./odf-io-stress run test block-lifecycle --health-gate

# Fail the run if it stranded an RBD image, CephFS subvolume or omap key
./odf-io-stress run test block-lifecycle --leak-check

# Both checks, with a longer confirmation window on a busy shared cluster
./odf-io-stress run test block-lifecycle --health-gate --leak-check --leak-confirm-delay 2m
`

const snapshotBurstExamples = `# Default snapshot burst and rate-limiting storm test (Medium scenario)
./odf-io-stress run test snapshot-burst-storm

# Run 4 parallel burst storms of 10 simultaneous snapshots
./odf-io-stress run test snapshot-burst-storm --count 4 --run-loop 5

# Preview manifests
./odf-io-stress run test snapshot-burst-storm --count 2 --dry-run

# Fail the run if it degraded Ceph, restarted an ODF pod or caused an OOM/eviction event (operator errors warn)
./odf-io-stress run test snapshot-burst-storm --health-gate

# Fail the run if it stranded an RBD image, CephFS subvolume or omap key
./odf-io-stress run test snapshot-burst-storm --leak-check

# Both checks, with a longer confirmation window on a busy shared cluster
./odf-io-stress run test snapshot-burst-storm --health-gate --leak-check --leak-confirm-delay 2m
`

const cephfsRWXExamples = `# Default CephFS ReadWriteMany multi-pod snapshot and clone test (Medium scenario)
./odf-io-stress run test cephfs-rwx-lifecycle

# Configure iterations and parallel RWX volumes
./odf-io-stress run test cephfs-rwx-lifecycle --count 4 --run-loop 10

# Custom CephFS StorageClass
./odf-io-stress run test cephfs-rwx-lifecycle --cephfs-storage-class ocs-storagecluster-cephfs --count 2

# Preview manifests
./odf-io-stress run test cephfs-rwx-lifecycle --count 2 --dry-run

# Fail the run if it degraded Ceph, restarted an ODF pod or caused an OOM/eviction event (operator errors warn)
./odf-io-stress run test cephfs-rwx-lifecycle --health-gate

# Fail the run if it stranded an RBD image, CephFS subvolume or omap key
./odf-io-stress run test cephfs-rwx-lifecycle --leak-check

# Both checks, with a longer confirmation window on a busy shared cluster
./odf-io-stress run test cephfs-rwx-lifecycle --health-gate --leak-check --leak-confirm-delay 2m
`

const blockSnapCloneIntegrityExamples = `# Default Block PVC snapshot-to-clone byte-level data integrity test with post-flatten verification (Critical scenario)
./odf-io-stress run test block-snap-clone-integrity

# Configure iterations and parallel volumes
./odf-io-stress run test block-snap-clone-integrity --count 4 --run-loop 10

# Larger PVC
./odf-io-stress run test block-snap-clone-integrity --pvc-size 20Gi --count 2

# Preview manifests
./odf-io-stress run test block-snap-clone-integrity --count 2 --run-loop 1 --dry-run

# Fail the run if it degraded Ceph, restarted an ODF pod or caused an OOM/eviction event (operator errors warn)
./odf-io-stress run test block-snap-clone-integrity --health-gate

# Fail the run if it stranded an RBD image, CephFS subvolume or omap key
./odf-io-stress run test block-snap-clone-integrity --leak-check

# Both checks, with a longer confirmation window on a busy shared cluster
./odf-io-stress run test block-snap-clone-integrity --health-gate --leak-check --leak-confirm-delay 2m
`

const blockSnapshotIntegrityExamples = `# Default Block PVC snapshot byte-level data integrity test (Critical scenario)
./odf-io-stress run test block-snapshot-integrity

# Configure iterations and parallel volumes
./odf-io-stress run test block-snapshot-integrity --count 4 --run-loop 10

# Larger PVC
./odf-io-stress run test block-snapshot-integrity --pvc-size 20Gi --count 2

# Preview manifests
./odf-io-stress run test block-snapshot-integrity --count 2 --run-loop 1 --dry-run

# Fail the run if it degraded Ceph, restarted an ODF pod or caused an OOM/eviction event (operator errors warn)
./odf-io-stress run test block-snapshot-integrity --health-gate

# Fail the run if it stranded an RBD image, CephFS subvolume or omap key
./odf-io-stress run test block-snapshot-integrity --leak-check

# Both checks, with a longer confirmation window on a busy shared cluster
./odf-io-stress run test block-snapshot-integrity --health-gate --leak-check --leak-confirm-delay 2m
`

const blockCloneIntegrityExamples = `# Default Block PVC clone byte-level data integrity test (Critical scenario)
./odf-io-stress run test block-clone-integrity

# Configure iterations and parallel volumes
./odf-io-stress run test block-clone-integrity --count 4 --run-loop 10

# Larger PVC
./odf-io-stress run test block-clone-integrity --pvc-size 20Gi --count 2

# Preview manifests
./odf-io-stress run test block-clone-integrity --count 2 --run-loop 1 --dry-run

# Fail the run if it degraded Ceph, restarted an ODF pod or caused an OOM/eviction event (operator errors warn)
./odf-io-stress run test block-clone-integrity --health-gate

# Fail the run if it stranded an RBD image, CephFS subvolume or omap key
./odf-io-stress run test block-clone-integrity --leak-check

# Both checks, with a longer confirmation window on a busy shared cluster
./odf-io-stress run test block-clone-integrity --health-gate --leak-check --leak-confirm-delay 2m
`

const sensitiveInfoLeakExamples = `# Scan every pod and container in openshift-storage for sensitive information in logs (Critical scenario)
./odf-io-stress run test check-sensitive-info-leak

# Scan another namespace
./odf-io-stress run test check-sensitive-info-leak --namespace my-namespace

# Add or override detection patterns (YAML or JSON), e.g. a site-specific token format
./odf-io-stress run test check-sensitive-info-leak --sensitive-patterns-file my-patterns.yaml

# Read at most 8 MiB from the start of each container log; 0 reads everything
./odf-io-stress run test check-sensitive-info-leak --sensitive-max-log-bytes 8388608

# Choose where report-<run-id>.json and summary-<run-id>.json go
./odf-io-stress run test check-sensitive-info-leak --results-dir results/sensitive

# Show what would be scanned without reading any log
./odf-io-stress run test check-sensitive-info-leak --dry-run
`
