package workload

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/red-hat-storage/odf-io-stress/pkg/config"
	"github.com/red-hat-storage/odf-io-stress/pkg/k8s"
	"github.com/red-hat-storage/odf-io-stress/pkg/report"
	"golang.org/x/sync/errgroup"
)

func Run(ctx context.Context, cfg *config.Config, configPath, recipe string) error {
	config.ApplyWriteVerify(cfg)
	config.ApplySetupOnly(cfg)
	config.ApplyObjectOnly(cfg)
	if err := config.ApplyRunID(cfg); err != nil {
		return finalize(os.Stdout, "", nil, &UsageError{Err: err}, finalizeOpts{})
	}
	if err := EnsureObjectSeed(cfg); err != nil {
		return finalize(os.Stdout, "", nil, err, finalizeOpts{})
	}

	base := finalizeOpts{hasOptions: true, options: usedRunOptions(cfg, configPath, recipe)}
	if err := os.MkdirAll(cfg.Cluster.ResultsDir, 0755); err != nil {
		return finalize(os.Stdout, "", nil, fmt.Errorf("create results dir: %w", err), base)
	}

	client, err := k8s.NewClient(cfg.Cluster.Kubeconfig)
	if err != nil {
		return finalize(os.Stdout, cfg.Cluster.ResultsDir, nil, fmt.Errorf("create k8s client: %w", err), base)
	}

	// The probes bracket the workload so their findings describe what this
	// run did to the cluster, not what it inherited.
	probes := startProbes(ctx, cfg, client)

	results, runErr, opts := execute(ctx, cfg, client, base)
	if cfg.Tools.Object.Enabled {
		if !cfg.Cluster.NoCleanup {
			if cerr := cleanup(client, cfg); cerr != nil {
				log.Printf("Cleanup: %v", cerr)
				runErr = joinCleanup(runErr, cerr)
			}
		}
		// Run the checks after cleanup so a teardown that strands a backend
		// resource is caught.
		opts.findings = probes.finish(ctx)
		return finalize(os.Stdout, cfg.Cluster.ResultsDir, results, runErr, opts)
	}

	// With --leak-check the FIO path cleans up first, so the leak passes see
	// what teardown stranded. The health gate still runs before cleanup, while
	// the workload's pods exist to be compared. The results are written after
	// cleanup in that case, so they appear a cleanup plus two leak passes later.
	if !cfg.Cluster.NoCleanup && probes.splitsAtCleanup() {
		opts.findings = probes.finishHealth(ctx)
		_ = cleanup(client, cfg)
		opts.findings = append(opts.findings, probes.finishLeak(ctx)...)
		return finalize(os.Stdout, cfg.Cluster.ResultsDir, results, runErr, opts)
	}

	// Otherwise the FIO path reports before cleaning up, so the checks run
	// first and see the state the workload actually left.
	opts.findings = probes.finish(ctx)
	err = finalize(os.Stdout, cfg.Cluster.ResultsDir, results, runErr, opts)
	if !cfg.Cluster.NoCleanup {
		_ = cleanup(client, cfg)
	}
	return err
}

// execute runs the workload and returns results without writing the report.
// FIO-only failures before any job keep writeReport false, matching the
// previous exit path. Object runs write the report once work has started.
func execute(ctx context.Context, cfg *config.Config, client *k8s.Client, base finalizeOpts) ([]report.JobResult, error, finalizeOpts) {
	opts := base
	log.Printf("Run %s: namespace %s, results %s", cfg.Cluster.RunID, cfg.Cluster.Namespace, cfg.Cluster.ResultsDir)
	if resetNamespace(cfg) {
		log.Printf("Initial cleanup: resetting namespace %s (clearing leftovers)", cfg.Cluster.Namespace)
		cleanupObjectResources(ctx, client, cfg)
		if err := k8s.ResetNamespace(ctx, client, cfg.Cluster.Namespace, cfg.Cluster.WaitTimeout.Duration()); err != nil {
			return nil, fmt.Errorf("reset namespace: %w", err), opts
		}
	} else {
		if cfg.Tools.Object.Resume {
			log.Printf("object resume: not deleting namespace %s", cfg.Cluster.Namespace)
		}
		if err := k8s.EnsureNamespace(ctx, client, cfg.Cluster.Namespace); err != nil {
			return nil, err, opts
		}
	}

	var readyPods []PodInfo
	if pods := plannedPods(cfg); len(pods) > 0 {
		allPods, err := setupResources(ctx, cfg, client)
		if err != nil {
			return nil, err, opts
		}
		readyPods, err = waitForPods(ctx, cfg, client, allPods)
		if err != nil {
			return nil, err, opts
		}
	}

	if cfg.Cluster.SetupOnly {
		log.Printf("Setup-only: %d PVC/pod(s) ready in namespace %s (no FIO/lifecycle; resources kept)", len(readyPods), cfg.Cluster.Namespace)
		return nil, nil, opts
	}

	if cfg.Cluster.WriteVerify {
		log.Println("Write-verify mode: skipping lifecycle (crc32c verify runs with each write)")
	}

	collector := report.NewCollector()
	startTime := time.Now()
	opts.writeReport = true
	opts.printHuman = true
	opts.start = startTime

	if !cfg.Cluster.SkipFIOStress {
		if len(readyPods) == 0 {
			return collector.Results(), fmt.Errorf("no pods became Ready"), opts
		}
		if err := runPhase1(ctx, cfg, client, readyPods, collector); err != nil {
			return collector.Results(), err, opts
		}
	} else if notice := phase1SkipNotice(cfg); notice != "" {
		log.Println(notice)
	}

	if !cfg.Cluster.SkipLifecycle {
		if err := runPhase2(ctx, cfg, client, readyPods, collector); err != nil {
			log.Printf("Phase 2 completed with errors: %v", err)
		}
		if err := runPhase3(ctx, cfg, client, readyPods, collector); err != nil {
			log.Printf("Phase 3 completed with errors: %v", err)
		}
	}

	if cfg.Tools.Object.Enabled {
		err := runObject(ctx, cfg, client, collector)
		opts = refreshRunOptions(opts, cfg)
		if err != nil {
			return collector.Results(), err, opts
		}
	}
	return collector.Results(), nil, opts
}

// phase1SkipNotice is the log line for a FIO run that skipped stress.
// An object-only run never ran FIO, so it stays quiet.
func phase1SkipNotice(cfg *config.Config) string {
	if cfg != nil && cfg.Cluster.SkipFIOStress && !cfg.Tools.Object.Only {
		return "Phase 1 skipped (--skip-fio-stress)"
	}
	return ""
}

// resetNamespace reports whether this run deletes and recreates the namespace
// before doing any work. That happens only when --initial-cleanup is set. An
// object resume reuses the claims that live there, so it never resets.
func resetNamespace(cfg *config.Config) bool {
	return cfg != nil && cfg.Cluster.InitialCleanup && !cfg.Tools.Object.Resume
}

func joinCleanup(runErr, cerr error) error {
	if runErr == nil {
		return &CleanupError{Err: cerr}
	}
	return fmt.Errorf("%w; cleanup: %v", runErr, cerr)
}

func setupResources(ctx context.Context, cfg *config.Config, client *k8s.Client) ([]PodInfo, error) {
	allPods := plannedPods(cfg)
	if err := ensurePodCapacity(ctx, client, podsNeeded(cfg)); err != nil {
		return nil, err
	}
	log.Printf("Creating %d PVCs (%d RBD + %d CephFS), %d at a time",
		len(allPods), cfg.Cluster.RBD.NumPVC, cfg.Cluster.CephFS.NumPVC, cfg.Cluster.ProvisionLimit())
	if len(cfg.Cluster.AppTypes) > 0 {
		log.Printf("App-type mode enabled: %v (same suite(s) on every PVC/pod)", cfg.Cluster.AppTypes)
	}

	// Hold each volume until it is Bound and its pod exists before starting
	// another past the provision limit. Creating every PVC first opens one
	// watch per claim and gives the Ceph provisioner the whole set at once.
	g, gCtx := newProvisionGroup(ctx, cfg)
	for _, pod := range allPods {
		pod := pod
		g.Go(func() error {
			if err := k8s.RetryContext(gCtx, func() error {
				return k8s.CreatePVC(gCtx, client, pvcSpec(cfg, pod))
			}); err != nil {
				return fmt.Errorf("create PVC %s: %w", pod.PVCName, err)
			}
			if err := k8s.WaitPVCBound(gCtx, client, cfg.Cluster.Namespace, pod.PVCName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
				return fmt.Errorf("wait PVC %s bound: %w", pod.PVCName, err)
			}
			if err := k8s.RetryContext(gCtx, func() error {
				return k8s.CreatePod(gCtx, client, podSpec(cfg, pod))
			}); err != nil {
				return fmt.Errorf("create pod %s: %w", pod.Name, err)
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, fmt.Errorf("provision volumes: %w", err)
	}
	log.Printf("PVCs Bound and pods created: %d/%d", len(allPods), len(allPods))
	return allPods, nil
}

func plannedPods(cfg *config.Config) []PodInfo {
	allPods := make([]PodInfo, 0, cfg.Cluster.RBD.NumPVC+cfg.Cluster.CephFS.NumPVC)
	for i := 1; i <= cfg.Cluster.RBD.NumPVC; i++ {
		volumeMode := corev1.PersistentVolumeFilesystem
		target := "/mnt/data/fio.dat"
		if i%2 == 0 {
			volumeMode = corev1.PersistentVolumeBlock
			target = "/dev/rbdblock"
		}
		allPods = append(allPods, PodInfo{
			Index:       i,
			Name:        fmt.Sprintf("%s-rbd-pod-%d", cfg.Cluster.Prefix, i),
			StorageType: "rbd",
			VolumeMode:  volumeMode,
			Target:      target,
			PVCName:     fmt.Sprintf("%s-rbd-pvc-%d", cfg.Cluster.Prefix, i),
		})
	}
	for i := 1; i <= cfg.Cluster.CephFS.NumPVC; i++ {
		allPods = append(allPods, PodInfo{
			Index:       i,
			Name:        fmt.Sprintf("%s-cephfs-pod-%d", cfg.Cluster.Prefix, i),
			StorageType: "cephfs",
			VolumeMode:  corev1.PersistentVolumeFilesystem,
			Target:      "/mnt/data/fio.dat",
			PVCName:     fmt.Sprintf("%s-cephfs-pvc-%d", cfg.Cluster.Prefix, i),
		})
	}
	return allPods
}

func pvcSpec(cfg *config.Config, pod PodInfo) k8s.PVCSpec {
	spec := k8s.PVCSpec{
		Name:        pod.PVCName,
		Namespace:   cfg.Cluster.Namespace,
		Size:        cfg.Cluster.PVCSize,
		VolumeMode:  pod.VolumeMode,
		AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		Labels:      map[string]string{"app": cfg.Cluster.Prefix, "index": strconv.Itoa(pod.Index), "backend": pod.StorageType},
	}
	if pod.StorageType == "cephfs" {
		spec.StorageClass = cfg.Cluster.CephFS.StorageClass
		spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}
	} else {
		spec.StorageClass = cfg.Cluster.RBD.StorageClass
	}
	return spec
}

func podSpec(cfg *config.Config, pod PodInfo) k8s.PodSpec {
	labels := map[string]string{"app": cfg.Cluster.Prefix, "index": strconv.Itoa(pod.Index), "backend": pod.StorageType}
	if len(cfg.Cluster.AppTypes) > 0 {
		labels["app-types"] = strings.Join(cfg.Cluster.AppTypes, ",")
	}
	return k8s.PodSpec{
		Name:       pod.Name,
		Namespace:  cfg.Cluster.Namespace,
		Image:      cfg.Tools.FIO.Image,
		PVCName:    pod.PVCName,
		VolumeMode: pod.VolumeMode,
		Labels:     labels,
		Privileged: pod.VolumeMode == corev1.PersistentVolumeBlock,
	}
}

// newProvisionGroup caps in-flight PVC create, bind, pod create, and pod ready waits.
func newProvisionGroup(ctx context.Context, cfg *config.Config) (*errgroup.Group, context.Context) {
	g, gctx := errgroup.WithContext(ctx)
	if n := int(cfg.Cluster.ProvisionLimit()); n > 0 {
		g.SetLimit(n)
	}
	return g, gctx
}

func ensurePodCapacity(ctx context.Context, client *k8s.Client, need int) error {
	nodes, free, err := k8s.SchedulablePodSlots(ctx, client)
	if err != nil {
		return fmt.Errorf("check pod capacity: %w", err)
	}
	log.Printf("Pod slots: %d free on %d schedulable nodes, requesting %d", free, nodes, need)
	if free < need {
		return fmt.Errorf("not enough pod slots: requested %d, %d free on %d schedulable nodes (workers are at max pods; masters are unschedulable)", need, free, nodes)
	}
	return nil
}

// podsNeeded is the peak pod count for the run. CephFS RWX adds one companion
// pod per CephFS volume when the standard suite runs.
func podsNeeded(cfg *config.Config) int {
	n := cfg.Cluster.RBD.NumPVC + cfg.Cluster.CephFS.NumPVC
	if cfg.Cluster.CephFS.NumPVC > 0 && !cfg.Cluster.SkipFIOStress && !cfg.Cluster.WriteVerify && len(cfg.Cluster.AppTypes) == 0 {
		n += cfg.Cluster.CephFS.NumPVC
	}
	if cfg.Tools.Object.Enabled {
		peak := cfg.Tools.Object.Workers
		if peak < 1 {
			peak = 1
		}
		if cfg.Tools.Object.HasPhase("list") && cfg.Tools.Object.Buckets > peak {
			peak = cfg.Tools.Object.Buckets
		}
		n += peak
	}
	return n
}

func waitForPods(ctx context.Context, cfg *config.Config, client *k8s.Client, allPods []PodInfo) ([]PodInfo, error) {
	if len(allPods) == 0 {
		return nil, nil
	}
	log.Printf("Waiting for pods to be Ready")
	g, gCtx := newProvisionGroup(ctx, cfg)
	ready := make([]PodInfo, len(allPods))
	for i, pod := range allPods {
		i, pod := i, pod
		g.Go(func() error {
			if err := k8s.WaitPodReady(gCtx, client, cfg.Cluster.Namespace, pod.Name, cfg.Cluster.WaitTimeout.Duration()); err != nil {
				var unsched *k8s.UnschedulableError
				if errors.As(err, &unsched) {
					return err
				}
				if gCtx.Err() != nil {
					return nil
				}
				log.Printf("WARNING: pod %s did not become Ready - skipping: %v", pod.Name, err)
				return nil
			}
			ready[i] = pod
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	var readyPods []PodInfo
	for _, pod := range ready {
		if pod.Name != "" {
			readyPods = append(readyPods, pod)
		}
	}
	if len(readyPods) == 0 {
		return nil, fmt.Errorf("no pods became Ready")
	}
	log.Printf("Pods Ready: %d/%d", len(readyPods), len(allPods))
	return readyPods, nil
}

func cleanup(client *k8s.Client, cfg *config.Config) error {
	if cfg.Tools.Object.Resume {
		log.Printf("object resume: not deleting namespace %s", cfg.Cluster.Namespace)
		return nil
	}
	log.Printf("Cleaning up resources in namespace %s", cfg.Cluster.Namespace)

	// OBC deletion can outlast the namespace wait, so it gets its own context.
	cleanupObjectResources(context.Background(), client, cfg)

	// Fresh context per cleanup so a prior timeout cannot poison every API call.
	ctx, cancel := context.WithTimeout(context.Background(), cfg.Cluster.WaitTimeout.Duration())
	defer cancel()

	// Namespace delete cascades pods/PVCs/snapshots; much more reliable than per-object deletes.
	log.Printf("Cleanup: deleting namespace %s", cfg.Cluster.Namespace)
	if err := k8s.DeleteNamespace(ctx, client, cfg.Cluster.Namespace); err != nil {
		log.Printf("Cleanup: delete namespace: %v", err)
		return err
	}
	if err := k8s.WaitNamespaceDeleted(ctx, client, cfg.Cluster.Namespace, cfg.Cluster.WaitTimeout.Duration()); err != nil {
		log.Printf("Cleanup: wait namespace deleted: %v (may still be terminating)", err)
		return err
	}
	log.Printf("Cleanup complete")
	return nil
}

// cleanupObjectResources runs the object-run cleanup sequence before the namespace is
// deleted, so a claim whose finalizer never clears cannot hold the namespace
// in Terminating:
//
//	T+0 stop the workload (worker pods and their spec ConfigMaps)
//	T+1 delete the ObjectBucketClaims
//	T+2 wait for the ObjectBuckets they were bound to to be cleaned up
//	T+3 verify the per-claim Secret and ConfigMap are gone
//	T+4 confirm no workload resources remain in the namespace
//
// Every step logs and carries on: a failure must not stop the namespace delete
// that follows.
func cleanupObjectResources(ctx context.Context, client *k8s.Client, cfg *config.Config) {
	if !cfg.Tools.Object.Enabled {
		return
	}
	ns := cfg.Cluster.Namespace
	timeout := cfg.Tools.Object.OBCDeleteTimeout.Duration()
	if timeout <= 0 {
		timeout = 10 * time.Minute
	}
	ctx, cancel := context.WithTimeout(ctx, 3*timeout+time.Minute)
	defer cancel()

	log.Printf("Cleanup T+0: stopping object workload pods in %s", ns)
	if left, err := k8s.StopObjectWorkers(ctx, client, ns, time.Minute); err != nil {
		log.Printf("Cleanup T+0: stop workload: %v", err)
	} else if len(left) > 0 {
		log.Printf("WARNING: Cleanup T+0: worker pods still present after 1m: %v", left)
	}

	log.Printf("Cleanup T+1: deleting ObjectBucketClaims in %s", ns)
	claims, buckets, err := k8s.PurgeOBCs(ctx, client, ns, timeout)
	if err != nil {
		log.Printf("Cleanup T+1: purge OBCs: %v", err)
	}
	log.Printf("Cleanup T+1: %d ObjectBucketClaim(s) deleted", len(claims))

	log.Printf("Cleanup T+2: waiting for %d ObjectBucket(s) to be cleaned up", len(buckets))
	if left, err := k8s.WaitObjectBucketsGone(ctx, client, buckets, timeout); err != nil {
		log.Printf("Cleanup T+2: wait ObjectBuckets: %v", err)
	} else if len(left) > 0 {
		log.Printf("WARNING: Cleanup T+2: ObjectBucket(s) still present after %s, left behind: %v", timeout, left)
	}

	log.Printf("Cleanup T+3: verifying Secret and ConfigMap cleanup for %d claim(s)", len(claims))
	if left, err := k8s.VerifyClaimDataGone(ctx, client, ns, claims, time.Minute); err != nil {
		log.Printf("Cleanup T+3: verify claim data: %v", err)
	} else if len(left) > 0 {
		log.Printf("WARNING: Cleanup T+3: not garbage-collected after 1m, deleted by hand: %v", left)
	}

	residual, err := k8s.NamespaceResiduals(ctx, client, ns)
	switch {
	case err != nil:
		log.Printf("Cleanup T+4: list namespace resources: %v", err)
	case len(residual) > 0:
		log.Printf("WARNING: Cleanup T+4: namespace %s not clean, the namespace delete will remove: %v", ns, residual)
	default:
		log.Printf("Cleanup T+4: namespace %s is clean", ns)
	}
}
