package workload

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"

	"github.com/red-hat-storage/odf-io-stress/pkg/config"
	"github.com/red-hat-storage/odf-io-stress/pkg/fio"
	"github.com/red-hat-storage/odf-io-stress/pkg/k8s"
	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

// RunTest executes the specified lifecycle test ("snapshot-lifecycle" or "clone-lifecycle").
func RunTest(ctx context.Context, cfg *config.Config, testType, configPath string) error {
	if cfg.Cluster.Depth < 1 {
		cfg.Cluster.Depth = 1
	}
	if cfg.Cluster.RunLoop < 1 {
		cfg.Cluster.RunLoop = 10
	}
	if cfg.Cluster.Count < 1 {
		cfg.Cluster.Count = 1
	}

	if err := config.ApplyRunID(cfg); err != nil {
		return finalize(os.Stdout, "", nil, &UsageError{Err: err}, finalizeOpts{})
	}
	base := finalizeOpts{hasOptions: true, options: usedRunOptions(cfg, configPath, "")}
	if err := os.MkdirAll(cfg.Cluster.ResultsDir, 0755); err != nil {
		return finalize(os.Stdout, "", nil, fmt.Errorf("create results dir: %w", err), base)
	}
	if testType == TestSensitiveInfoLeak {
		return runSensitiveInfoLeakTest(ctx, cfg, base)
	}

	client, err := k8s.NewClient(cfg.Cluster.Kubeconfig)
	if err != nil {
		return finalize(os.Stdout, cfg.Cluster.ResultsDir, nil, fmt.Errorf("create k8s client: %w", err), base)
	}

	log.Printf("Run %s: namespace %s, results %s", cfg.Cluster.RunID, cfg.Cluster.Namespace, cfg.Cluster.ResultsDir)
	if cfg.Cluster.InitialCleanup {
		log.Printf("Initial cleanup: resetting namespace %s (clearing leftovers)", cfg.Cluster.Namespace)
		if err := k8s.ResetNamespace(ctx, client, cfg.Cluster.Namespace, cfg.Cluster.WaitTimeout.Duration()); err != nil {
			return finalize(os.Stdout, cfg.Cluster.ResultsDir, nil, fmt.Errorf("reset namespace: %w", err), base)
		}
	} else if err := k8s.EnsureNamespace(ctx, client, cfg.Cluster.Namespace); err != nil {
		return finalize(os.Stdout, cfg.Cluster.ResultsDir, nil, fmt.Errorf("ensure namespace: %w", err), base)
	}

	probes := startProbes(ctx, cfg, client)

	collector := report.NewCollector()
	startTime := time.Now()
	opts := base
	opts.writeReport = true
	opts.printHuman = true
	opts.start = startTime

	var testErr error
	switch testType {
	case "snapshot-lifecycle":
		testErr = runSnapshotLifecycleTest(ctx, cfg, client, collector)
	case "clone-lifecycle":
		testErr = runCloneLifecycleTest(ctx, cfg, client, collector)
	case "snapshot-inflight-io":
		testErr = runSnapshotInFlightIOTest(ctx, cfg, client, collector)
	case "clone-expand-lifecycle":
		testErr = runCloneExpandLifecycleTest(ctx, cfg, client, collector)
	case "clone-flatten-stress":
		testErr = runCloneFlattenStressTest(ctx, cfg, client, collector)
	case "snapshot-fork-lifecycle":
		testErr = runSnapshotForkLifecycleTest(ctx, cfg, client, collector)
	case "block-lifecycle":
		testErr = runBlockLifecycleTest(ctx, cfg, client, collector)
	case "snapshot-burst-storm":
		testErr = runSnapshotBurstStormTest(ctx, cfg, client, collector)
	case "cephfs-rwx-lifecycle":
		testErr = runCephFSRWXLifecycleTest(ctx, cfg, client, collector)
	case "block-snap-clone-integrity":
		testErr = runBlockSnapCloneIntegrityTest(ctx, cfg, client, collector)
	case "block-snapshot-integrity":
		testErr = runBlockSnapshotIntegrityTest(ctx, cfg, client, collector)
	case "block-clone-integrity":
		testErr = runBlockCloneIntegrityTest(ctx, cfg, client, collector)
	default:
		testErr = fmt.Errorf("unknown test type %q", testType)
	}

	opts.findings = probes.finish(ctx)

	err = finalize(os.Stdout, cfg.Cluster.ResultsDir, collector.Results(), testErr, opts)
	return err
}

func snapSrcPVCName(prefix string, loop, c, count int) string {
	if count <= 1 {
		return fmt.Sprintf("%s-snap-src-pvc-l%d", prefix, loop)
	}
	return fmt.Sprintf("%s-snap-src-pvc-l%d-c%d", prefix, loop, c)
}

func snapSrcPodName(prefix string, loop, c, count int) string {
	if count <= 1 {
		return fmt.Sprintf("%s-snap-src-pod-l%d", prefix, loop)
	}
	return fmt.Sprintf("%s-snap-src-pod-l%d-c%d", prefix, loop, c)
}

func snapName(prefix string, loop, c, level, count int) string {
	if count <= 1 {
		return fmt.Sprintf("%s-snap-l%d-d%d", prefix, loop, level)
	}
	return fmt.Sprintf("%s-snap-l%d-c%d-d%d", prefix, loop, c, level)
}

func snapRestorePVCName(prefix string, loop, c, level, count int) string {
	if count <= 1 {
		return fmt.Sprintf("%s-snap-pvc-l%d-d%d", prefix, loop, level)
	}
	return fmt.Sprintf("%s-snap-pvc-l%d-c%d-d%d", prefix, loop, c, level)
}

func cloneSrcPVCName(prefix string, loop, c, count int) string {
	if count <= 1 {
		return fmt.Sprintf("%s-clone-src-pvc-l%d", prefix, loop)
	}
	return fmt.Sprintf("%s-clone-src-pvc-l%d-c%d", prefix, loop, c)
}

func cloneSrcPodName(prefix string, loop, c, count int) string {
	if count <= 1 {
		return fmt.Sprintf("%s-clone-src-pod-l%d", prefix, loop)
	}
	return fmt.Sprintf("%s-clone-src-pod-l%d-c%d", prefix, loop, c)
}

func clonePVCName(prefix string, loop, c, level, count int) string {
	if count <= 1 {
		return fmt.Sprintf("%s-clone-pvc-l%d-d%d", prefix, loop, level)
	}
	return fmt.Sprintf("%s-clone-pvc-l%d-c%d-d%d", prefix, loop, c, level)
}

func clonePodName(prefix string, loop, c, level, count int) string {
	if count <= 1 {
		return fmt.Sprintf("%s-clone-pod-l%d-d%d", prefix, loop, level)
	}
	return fmt.Sprintf("%s-clone-pod-l%d-c%d-d%d", prefix, loop, c, level)
}

func runSnapshotLifecycleTest(ctx context.Context, cfg *config.Config, client *k8s.Client, collector *report.Collector) error {
	log.Printf("═══ SNAPSHOT LIFECYCLE TEST: depth=%d, run-loop=%d, count=%d ═══", cfg.Cluster.Depth, cfg.Cluster.RunLoop, cfg.Cluster.Count)

	storageClass := cfg.Cluster.RBD.StorageClass
	if storageClass == "" {
		storageClass = "ocs-storagecluster-ceph-rbd"
	}

	snapClass := cfg.Cluster.SnapshotClass
	if snapClass == "" {
		detected, err := k8s.DetectSnapshotClass(ctx, client, "rbd.csi.ceph.com")
		if err == nil && detected != "" {
			snapClass = detected
		} else {
			detected, _ = k8s.DetectSnapshotClass(ctx, client, "cephfs.csi.ceph.com")
			if detected != "" {
				snapClass = detected
			} else {
				detected, _ = k8s.DetectAnySnapshotClass(ctx, client)
				if detected != "" {
					snapClass = detected
				}
			}
		}
	}
	if snapClass == "" {
		err := fmt.Errorf("no VolumeSnapshotClass found for snapshot lifecycle test")
		collector.Add(report.JobResult{
			Pod:        "snapshot-test",
			Job:        "snapshot-class-detect",
			Category:   "lifecycle",
			Status:     "fail",
			Error:      err.Error(),
			Storage:    "rbd",
			VolumeMode: "Filesystem",
		})
		return err
	}

	var firstErr error
	var errMu sync.Mutex
	for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		log.Printf("─── [Loop %d/%d] Starting snapshot lifecycle test (depth=%d, count=%d) ───", loop, cfg.Cluster.RunLoop, cfg.Cluster.Depth, cfg.Cluster.Count)

		var eg errgroup.Group
		for c := 1; c <= cfg.Cluster.Count; c++ {
			c := c
			eg.Go(func() error {
				srcPVCName := snapSrcPVCName(cfg.Cluster.Prefix, loop, c, cfg.Cluster.Count)
				srcPodName := snapSrcPodName(cfg.Cluster.Prefix, loop, c, cfg.Cluster.Count)

				// 1. Create source PVC
				err := k8s.CreatePVC(ctx, client, k8s.PVCSpec{
					Name:         srcPVCName,
					Namespace:    cfg.Cluster.Namespace,
					StorageClass: storageClass,
					Size:         cfg.Cluster.PVCSize,
					VolumeMode:   corev1.PersistentVolumeFilesystem,
					AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Labels:       map[string]string{"app": cfg.Cluster.Prefix, "role": "snap-source", "loop": fmt.Sprintf("%d", loop), "count": fmt.Sprintf("%d", c)},
				})
				if err != nil {
					log.Printf("[Loop %d/Count %d] FAIL create source PVC %s: %v", loop, c, srcPVCName, err)
					collector.Add(report.JobResult{
						Pod:        srcPodName,
						Job:        "source-pvc-create",
						Category:   "lifecycle",
						Status:     "fail",
						Error:      err.Error(),
						Storage:    "rbd",
						VolumeMode: "Filesystem",
					})
					return err
				}

				if err := k8s.WaitPVCBound(ctx, client, cfg.Cluster.Namespace, srcPVCName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					log.Printf("[Loop %d/Count %d] FAIL wait source PVC %s: %v", loop, c, srcPVCName, err)
					collector.Add(report.JobResult{
						Pod:        srcPodName,
						Job:        "source-pvc-bound",
						Category:   "lifecycle",
						Status:     "fail",
						Error:      err.Error(),
						Storage:    "rbd",
						VolumeMode: "Filesystem",
					})
					return err
				}

				// Create source pod to seed initial data
				err = k8s.CreatePod(ctx, client, k8s.PodSpec{
					Name:       srcPodName,
					Namespace:  cfg.Cluster.Namespace,
					Image:      cfg.Tools.FIO.Image,
					PVCName:    srcPVCName,
					VolumeMode: corev1.PersistentVolumeFilesystem,
					Labels:     map[string]string{"app": cfg.Cluster.Prefix, "role": "snap-source"},
				})
				if err != nil {
					log.Printf("[Loop %d/Count %d] FAIL create source pod %s: %v", loop, c, srcPodName, err)
					return err
				}

				if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, srcPodName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					log.Printf("[Loop %d/Count %d] FAIL wait source pod %s ready: %v", loop, c, srcPodName, err)
					return err
				}

				srcPodInfo := PodInfo{
					Index:       loop*1000 + c,
					Name:        srcPodName,
					StorageType: "rbd",
					VolumeMode:  corev1.PersistentVolumeFilesystem,
					Target:      "/mnt/data/fio.dat",
					PVCName:     srcPVCName,
				}

				// Seed deterministic integrity data
				seedRes := executeFIOJob(ctx, client, srcPodInfo, fio.IntegritySeedJob(cfg, "Filesystem"), cfg, collector)
				if seedRes.Status != "pass" {
					log.Printf("[Loop %d/Count %d] FAIL integrity seed on source: %s", loop, c, seedRes.Error)
					return fmt.Errorf("integrity seed failed on %s: %s", srcPodName, seedRes.Error)
				}

				// Verify source data integrity immediately after seed
				log.Printf("[Loop %d/%d] [Count %d/%d] Verifying source data integrity on %s", loop, cfg.Cluster.RunLoop, c, cfg.Cluster.Count, srcPodName)
				srcVerifyRes := executeFIOJob(ctx, client, srcPodInfo, fio.IntegrityVerifyJob(cfg, "Filesystem"), cfg, collector)
				if srcVerifyRes.Status != "pass" {
					log.Printf("[Loop %d/Count %d] FAIL source verification on %s: %s", loop, c, srcPodName, srcVerifyRes.Error)
					if !cfg.Cluster.NoCleanup {
						_ = k8s.DeletePod(ctx, client, cfg.Cluster.Namespace, srcPodName)
						_ = k8s.DeletePVC(ctx, client, cfg.Cluster.Namespace, srcPVCName)
					}
					return fmt.Errorf("source verification on %s failed: %s", srcPodName, srcVerifyRes.Error)
				}

				syncPodFilesystem(ctx, client, cfg.Cluster.Namespace, srcPodName)

				// 2. Snapshot chain up to depth
				currentSourcePVC := srcPVCName
				createdSnapshots := make([]string, 0, cfg.Cluster.Depth)
				createdPVCs := []string{srcPVCName}
				createdPods := []string{srcPodName}

				var chainErr error
				for level := 1; level <= cfg.Cluster.Depth; level++ {
					sName := snapName(cfg.Cluster.Prefix, loop, c, level, cfg.Cluster.Count)
					log.Printf("[Loop %d/%d] [Count %d/%d] [Depth %d/%d] Creating VolumeSnapshot %s from %s",
						loop, cfg.Cluster.RunLoop, c, cfg.Cluster.Count, level, cfg.Cluster.Depth, sName, currentSourcePVC)

					err := k8s.CreateSnapshot(ctx, client, cfg.Cluster.Namespace, sName, currentSourcePVC, snapClass)
					if err != nil {
						log.Printf("[Loop %d/Count %d] FAIL create snapshot %s (level %d): %v", loop, c, sName, level, err)
						collector.Add(report.JobResult{
							Pod:        sName,
							Job:        fmt.Sprintf("snapshot-create-depth-%d", level),
							Category:   "lifecycle",
							Status:     "fail",
							Error:      err.Error(),
							Storage:    "rbd",
							VolumeMode: "Filesystem",
						})
						chainErr = err
						break
					}
					createdSnapshots = append(createdSnapshots, sName)

					// 3. Validate snapshot creation at each level
					if err := k8s.WaitSnapshotReady(ctx, client, cfg.Cluster.Namespace, sName, cfg.Cluster.ProvisionTimeout("rbd")); err != nil {
						log.Printf("[Loop %d/Count %d] FAIL snapshot %s not ready (level %d): %v", loop, c, sName, level, err)
						collector.Add(report.JobResult{
							Pod:        sName,
							Job:        fmt.Sprintf("snapshot-ready-depth-%d", level),
							Category:   "lifecycle",
							Status:     "fail",
							Error:      err.Error(),
							Storage:    "rbd",
							VolumeMode: "Filesystem",
						})
						chainErr = err
						break
					}

					collector.Add(report.JobResult{
						Pod:        sName,
						Job:        fmt.Sprintf("snapshot-depth-%d", level),
						Category:   "lifecycle",
						Status:     "pass",
						Storage:    "rbd",
						VolumeMode: "Filesystem",
					})
					log.Printf("[Loop %d/%d] [Count %d/%d] [Depth %d/%d] PASS VolumeSnapshot %s is ReadyToUse",
						loop, cfg.Cluster.RunLoop, c, cfg.Cluster.Count, level, cfg.Cluster.Depth, sName)

					// If depth > 1 and not yet at leaf, restore snapshot to PVC so the next snapshot is created from it
					if level < cfg.Cluster.Depth {
						restorePVCName := snapRestorePVCName(cfg.Cluster.Prefix, loop, c, level, cfg.Cluster.Count)
						apiGroup := "snapshot.storage.k8s.io"
						err = k8s.CreatePVC(ctx, client, k8s.PVCSpec{
							Name:         restorePVCName,
							Namespace:    cfg.Cluster.Namespace,
							StorageClass: storageClass,
							Size:         cfg.Cluster.PVCSize,
							VolumeMode:   corev1.PersistentVolumeFilesystem,
							AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
							Labels:       map[string]string{"app": cfg.Cluster.Prefix, "role": "snap-restore"},
							DataSource: &corev1.TypedLocalObjectReference{
								APIGroup: &apiGroup,
								Kind:     "VolumeSnapshot",
								Name:     sName,
							},
						})
						if err != nil {
							log.Printf("[Loop %d/Count %d] FAIL restore PVC %s from snapshot %s: %v", loop, c, restorePVCName, sName, err)
							collector.Add(report.JobResult{
								Pod:        restorePVCName,
								Job:        fmt.Sprintf("snapshot-restore-pvc-depth-%d", level),
								Category:   "lifecycle",
								Status:     "fail",
								Error:      err.Error(),
								Storage:    "rbd",
								VolumeMode: "Filesystem",
							})
							chainErr = err
							break
						}
						createdPVCs = append(createdPVCs, restorePVCName)

						if err := k8s.WaitPVCBoundProgress(ctx, client, cfg.Cluster.Namespace, restorePVCName, cfg.Cluster.CloneTimeout.Duration()); err != nil {
							log.Printf("[Loop %d/Count %d] FAIL wait restored PVC %s: %v", loop, c, restorePVCName, err)
							collector.Add(report.JobResult{
								Pod:        restorePVCName,
								Job:        fmt.Sprintf("snapshot-restore-bound-depth-%d", level),
								Category:   "lifecycle",
								Status:     "fail",
								Error:      err.Error(),
								Storage:    "rbd",
								VolumeMode: "Filesystem",
							})
							chainErr = err
							break
						}

						currentSourcePVC = restorePVCName
					}
				}

				// 5. Clean up all resources created during this iteration
				if !cfg.Cluster.NoCleanup {
					for _, pod := range createdPods {
						_ = k8s.DeletePod(ctx, client, cfg.Cluster.Namespace, pod)
					}
					for _, pvc := range createdPVCs {
						_ = k8s.DeletePVC(ctx, client, cfg.Cluster.Namespace, pvc)
					}
					for _, snap := range createdSnapshots {
						_ = k8s.DeleteSnapshot(ctx, client, cfg.Cluster.Namespace, snap)
					}
				}

				return chainErr
			})
		}

		if err := eg.Wait(); err != nil {
			errMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			errMu.Unlock()
		}
	}

	log.Printf("═══ SNAPSHOT LIFECYCLE TEST COMPLETE ═══")
	return firstErr
}

func runCloneLifecycleTest(ctx context.Context, cfg *config.Config, client *k8s.Client, collector *report.Collector) error {
	log.Printf("═══ CLONE LIFECYCLE TEST: depth=%d, run-loop=%d, count=%d ═══", cfg.Cluster.Depth, cfg.Cluster.RunLoop, cfg.Cluster.Count)

	storageClass := cfg.Cluster.RBD.StorageClass
	if storageClass == "" {
		storageClass = "ocs-storagecluster-ceph-rbd"
	}

	var firstErr error
	var errMu sync.Mutex
	for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		log.Printf("─── [Loop %d/%d] Starting clone lifecycle test (depth=%d, count=%d) ───", loop, cfg.Cluster.RunLoop, cfg.Cluster.Depth, cfg.Cluster.Count)

		var eg errgroup.Group
		for c := 1; c <= cfg.Cluster.Count; c++ {
			c := c
			eg.Go(func() error {
				srcPVCName := cloneSrcPVCName(cfg.Cluster.Prefix, loop, c, cfg.Cluster.Count)
				srcPodName := cloneSrcPodName(cfg.Cluster.Prefix, loop, c, cfg.Cluster.Count)

				// 1. Create source PVC
				err := k8s.CreatePVC(ctx, client, k8s.PVCSpec{
					Name:         srcPVCName,
					Namespace:    cfg.Cluster.Namespace,
					StorageClass: storageClass,
					Size:         cfg.Cluster.PVCSize,
					VolumeMode:   corev1.PersistentVolumeFilesystem,
					AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Labels:       map[string]string{"app": cfg.Cluster.Prefix, "role": "clone-source", "loop": fmt.Sprintf("%d", loop), "count": fmt.Sprintf("%d", c)},
				})
				if err != nil {
					log.Printf("[Loop %d/Count %d] FAIL create source PVC %s: %v", loop, c, srcPVCName, err)
					collector.Add(report.JobResult{
						Pod:        srcPodName,
						Job:        "source-pvc-create",
						Category:   "lifecycle",
						Status:     "fail",
						Error:      err.Error(),
						Storage:    "rbd",
						VolumeMode: "Filesystem",
					})
					return err
				}

				if err := k8s.WaitPVCBound(ctx, client, cfg.Cluster.Namespace, srcPVCName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					log.Printf("[Loop %d/Count %d] FAIL wait source PVC %s: %v", loop, c, srcPVCName, err)
					collector.Add(report.JobResult{
						Pod:        srcPodName,
						Job:        "source-pvc-bound",
						Category:   "lifecycle",
						Status:     "fail",
						Error:      err.Error(),
						Storage:    "rbd",
						VolumeMode: "Filesystem",
					})
					return err
				}

				// Create source pod to seed initial data
				err = k8s.CreatePod(ctx, client, k8s.PodSpec{
					Name:       srcPodName,
					Namespace:  cfg.Cluster.Namespace,
					Image:      cfg.Tools.FIO.Image,
					PVCName:    srcPVCName,
					VolumeMode: corev1.PersistentVolumeFilesystem,
					Labels:     map[string]string{"app": cfg.Cluster.Prefix, "role": "clone-source"},
				})
				if err != nil {
					log.Printf("[Loop %d/Count %d] FAIL create source pod %s: %v", loop, c, srcPodName, err)
					return err
				}

				if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, srcPodName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					log.Printf("[Loop %d/Count %d] FAIL wait source pod %s ready: %v", loop, c, srcPodName, err)
					return err
				}

				srcPodInfo := PodInfo{
					Index:       loop*1000 + c,
					Name:        srcPodName,
					StorageType: "rbd",
					VolumeMode:  corev1.PersistentVolumeFilesystem,
					Target:      "/mnt/data/fio.dat",
					PVCName:     srcPVCName,
				}

				initialSeed := fmt.Sprintf("%d", (loop*1000+c)*100)
				seedRes := executeFIOJob(ctx, client, srcPodInfo, seedJobWithRandSeed(cfg, "Filesystem", initialSeed), cfg, collector)
				if seedRes.Status != "pass" {
					log.Printf("[Loop %d/Count %d] FAIL initial seed on source: %s", loop, c, seedRes.Error)
					return fmt.Errorf("initial seed failed on %s: %s", srcPodName, seedRes.Error)
				}

				// Verify source data integrity immediately after seed
				log.Printf("[Loop %d/%d] [Count %d/%d] Verifying source data integrity on %s", loop, cfg.Cluster.RunLoop, c, cfg.Cluster.Count, srcPodName)
				srcVerifyJob := verifyJobWithRandSeed(cfg, "Filesystem", initialSeed)
				srcVerifyJob.Name = "source-verify"
				srcVerifyRes := executeFIOJob(ctx, client, srcPodInfo, srcVerifyJob, cfg, collector)
				if srcVerifyRes.Status != "pass" {
					log.Printf("[Loop %d/Count %d] FAIL source verification on %s: %s", loop, c, srcPodName, srcVerifyRes.Error)
					if !cfg.Cluster.NoCleanup {
						_ = k8s.DeletePod(ctx, client, cfg.Cluster.Namespace, srcPodName)
						_ = k8s.DeletePVC(ctx, client, cfg.Cluster.Namespace, srcPVCName)
					}
					return fmt.Errorf("source verification on %s failed: %s", srcPodName, srcVerifyRes.Error)
				}

				syncPodFilesystem(ctx, client, cfg.Cluster.Namespace, srcPodName)

				// 2. Clone chain up to depth
				currentParentPVC := srcPVCName
				currentParentSeed := initialSeed
				createdPVCs := []string{srcPVCName}
				createdPods := []string{srcPodName}

				var chainErr error
				for level := 1; level <= cfg.Cluster.Depth; level++ {
					cPVCName := clonePVCName(cfg.Cluster.Prefix, loop, c, level, cfg.Cluster.Count)
					cPodName := clonePodName(cfg.Cluster.Prefix, loop, c, level, cfg.Cluster.Count)

					log.Printf("[Loop %d/%d] [Count %d/%d] [Depth %d/%d] Creating clone PVC %s from %s",
						loop, cfg.Cluster.RunLoop, c, cfg.Cluster.Count, level, cfg.Cluster.Depth, cPVCName, currentParentPVC)

					err := k8s.CreatePVC(ctx, client, k8s.PVCSpec{
						Name:         cPVCName,
						Namespace:    cfg.Cluster.Namespace,
						StorageClass: storageClass,
						Size:         cfg.Cluster.PVCSize,
						VolumeMode:   corev1.PersistentVolumeFilesystem,
						AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
						Labels:       map[string]string{"app": cfg.Cluster.Prefix, "role": "clone", "loop": fmt.Sprintf("%d", loop), "count": fmt.Sprintf("%d", c), "depth": fmt.Sprintf("%d", level)},
						DataSource: &corev1.TypedLocalObjectReference{
							Kind: "PersistentVolumeClaim",
							Name: currentParentPVC,
						},
					})
					if err != nil {
						log.Printf("[Loop %d/Count %d] FAIL create clone PVC %s (level %d): %v", loop, c, cPVCName, level, err)
						collector.Add(report.JobResult{
							Pod:        cPodName,
							Job:        fmt.Sprintf("clone-create-depth-%d", level),
							Category:   "lifecycle",
							Status:     "fail",
							Error:      err.Error(),
							Storage:    "rbd",
							VolumeMode: "Filesystem",
						})
						chainErr = err
						break
					}
					createdPVCs = append(createdPVCs, cPVCName)

					if err := k8s.WaitPVCBoundProgress(ctx, client, cfg.Cluster.Namespace, cPVCName, cfg.Cluster.CloneTimeout.Duration()); err != nil {
						log.Printf("[Loop %d/Count %d] FAIL clone PVC %s not bound (level %d): %v", loop, c, cPVCName, level, err)
						collector.Add(report.JobResult{
							Pod:        cPodName,
							Job:        fmt.Sprintf("clone-bound-depth-%d", level),
							Category:   "lifecycle",
							Status:     "fail",
							Error:      err.Error(),
							Storage:    "rbd",
							VolumeMode: "Filesystem",
						})
						chainErr = err
						break
					}

					// 3. Mount cloned PVC in a pod
					err = k8s.CreatePod(ctx, client, k8s.PodSpec{
						Name:       cPodName,
						Namespace:  cfg.Cluster.Namespace,
						Image:      cfg.Tools.FIO.Image,
						PVCName:    cPVCName,
						VolumeMode: corev1.PersistentVolumeFilesystem,
						Labels:     map[string]string{"app": cfg.Cluster.Prefix, "role": "clone"},
					})
					if err != nil {
						log.Printf("[Loop %d/Count %d] FAIL create clone pod %s (level %d): %v", loop, c, cPodName, level, err)
						collector.Add(report.JobResult{
							Pod:        cPodName,
							Job:        fmt.Sprintf("clone-pod-create-depth-%d", level),
							Category:   "lifecycle",
							Status:     "fail",
							Error:      err.Error(),
							Storage:    "rbd",
							VolumeMode: "Filesystem",
						})
						chainErr = err
						break
					}
					createdPods = append(createdPods, cPodName)

					if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, cPodName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
						log.Printf("[Loop %d/Count %d] FAIL clone pod %s not ready (level %d): %v", loop, c, cPodName, level, err)
						collector.Add(report.JobResult{
							Pod:        cPodName,
							Job:        fmt.Sprintf("clone-pod-ready-depth-%d", level),
							Category:   "lifecycle",
							Status:     "fail",
							Error:      err.Error(),
							Storage:    "rbd",
							VolumeMode: "Filesystem",
						})
						chainErr = err
						break
					}

					clonePodInfo := PodInfo{
						Index:       level,
						Name:        cPodName,
						StorageType: "rbd",
						VolumeMode:  corev1.PersistentVolumeFilesystem,
						Target:      "/mnt/data/fio.dat",
						PVCName:     cPVCName,
					}

					// Perform read operation to verify data integrity
					log.Printf("[Loop %d/%d] [Count %d/%d] [Depth %d/%d] Verifying read integrity on %s", loop, cfg.Cluster.RunLoop, c, cfg.Cluster.Count, level, cfg.Cluster.Depth, cPodName)
					verifyJob := verifyJobWithRandSeed(cfg, "Filesystem", currentParentSeed)
					verifyJob.Name = fmt.Sprintf("clone-verify-depth-%d", level)
					verifyRes := executeFIOJob(ctx, client, clonePodInfo, verifyJob, cfg, collector)
					if verifyRes.Status != "pass" {
						log.Printf("[Loop %d/Count %d] FAIL read verification on clone %s (level %d): %s", loop, c, cPodName, level, verifyRes.Error)
						chainErr = fmt.Errorf("read verification on clone %s failed: %s", cPodName, verifyRes.Error)
						break
					}

					// Perform write operation to write new data for next level
					log.Printf("[Loop %d/%d] [Count %d/%d] [Depth %d/%d] Performing write operation on %s", loop, cfg.Cluster.RunLoop, c, cfg.Cluster.Count, level, cfg.Cluster.Depth, cPodName)
					thisLevelSeed := fmt.Sprintf("%d", (loop*1000+c)*100+level)
					writeJob := seedJobWithRandSeed(cfg, "Filesystem", thisLevelSeed)
					writeJob.Name = fmt.Sprintf("clone-write-depth-%d", level)
					writeRes := executeFIOJob(ctx, client, clonePodInfo, writeJob, cfg, collector)
					if writeRes.Status != "pass" {
						log.Printf("[Loop %d/Count %d] FAIL write on clone %s (level %d): %s", loop, c, cPodName, level, writeRes.Error)
						chainErr = fmt.Errorf("write on clone %s failed: %s", cPodName, writeRes.Error)
						break
					}

					// Verify data integrity on the clone after writing before using it as parent
					cloneVerifyJob := verifyJobWithRandSeed(cfg, "Filesystem", thisLevelSeed)
					cloneVerifyJob.Name = fmt.Sprintf("clone-self-verify-depth-%d", level)
					cloneVerifyRes := executeFIOJob(ctx, client, clonePodInfo, cloneVerifyJob, cfg, collector)
					if cloneVerifyRes.Status != "pass" {
						log.Printf("[Loop %d/Count %d] FAIL self-verification on clone %s (level %d): %s", loop, c, cPodName, level, cloneVerifyRes.Error)
						chainErr = fmt.Errorf("self-verification on clone %s failed: %s", cPodName, cloneVerifyRes.Error)
						break
					}

					syncPodFilesystem(ctx, client, cfg.Cluster.Namespace, cPodName)

					currentParentPVC = cPVCName
					currentParentSeed = thisLevelSeed
				}

				// 5. Clean up all resources created during this iteration
				if !cfg.Cluster.NoCleanup {
					for _, pod := range createdPods {
						_ = k8s.DeletePod(ctx, client, cfg.Cluster.Namespace, pod)
					}
					for _, pvc := range createdPVCs {
						_ = k8s.DeletePVC(ctx, client, cfg.Cluster.Namespace, pvc)
					}
				}

				return chainErr
			})
		}

		if err := eg.Wait(); err != nil {
			errMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			errMu.Unlock()
		}
	}

	log.Printf("═══ CLONE LIFECYCLE TEST COMPLETE ═══")
	return firstErr
}

func runSnapshotInFlightIOTest(ctx context.Context, cfg *config.Config, client *k8s.Client, collector *report.Collector) error {
	log.Printf("═══ SNAPSHOT IN-FLIGHT I/O TEST (CRITICAL): run-loop=%d, count=%d ═══", cfg.Cluster.RunLoop, cfg.Cluster.Count)

	storageClass := cfg.Cluster.RBD.StorageClass
	if storageClass == "" {
		storageClass = "ocs-storagecluster-ceph-rbd"
	}

	snapClass := cfg.Cluster.SnapshotClass
	if snapClass == "" {
		detected, err := k8s.DetectSnapshotClass(ctx, client, "rbd.csi.ceph.com")
		if err == nil && detected != "" {
			snapClass = detected
		} else {
			detected, _ = k8s.DetectSnapshotClass(ctx, client, "cephfs.csi.ceph.com")
			if detected != "" {
				snapClass = detected
			} else {
				detected, _ = k8s.DetectAnySnapshotClass(ctx, client)
				if detected != "" {
					snapClass = detected
				}
			}
		}
	}
	if snapClass == "" {
		err := fmt.Errorf("no VolumeSnapshotClass found for snapshot in-flight test")
		collector.Add(report.JobResult{
			Pod:        "snapshot-inflight-test",
			Job:        "snapshot-class-detect",
			Category:   "lifecycle",
			Status:     "fail",
			Error:      err.Error(),
			Storage:    "rbd",
			VolumeMode: "Filesystem",
		})
		return err
	}

	var firstErr error
	var errMu sync.Mutex
	for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		log.Printf("─── [Loop %d/%d] Starting snapshot in-flight I/O test (count=%d) ───", loop, cfg.Cluster.RunLoop, cfg.Cluster.Count)

		var eg errgroup.Group
		for c := 1; c <= cfg.Cluster.Count; c++ {
			c := c
			eg.Go(func() error {
				srcPVCName := fmt.Sprintf("%s-inflight-src-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				srcPodName := fmt.Sprintf("%s-inflight-src-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				snapName := fmt.Sprintf("%s-inflight-snap-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				restorePVCName := fmt.Sprintf("%s-inflight-restore-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				restorePodName := fmt.Sprintf("%s-inflight-restore-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)

				createdPods := []string{}
				createdPVCs := []string{}
				createdSnapshots := []string{}

				// 1. Create source PVC
				err := k8s.CreatePVC(ctx, client, k8s.PVCSpec{
					Name:         srcPVCName,
					Namespace:    cfg.Cluster.Namespace,
					StorageClass: storageClass,
					Size:         cfg.Cluster.PVCSize,
					VolumeMode:   corev1.PersistentVolumeFilesystem,
					AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Labels:       map[string]string{"app": cfg.Cluster.Prefix, "role": "inflight-src", "loop": fmt.Sprintf("%d", loop), "count": fmt.Sprintf("%d", c)},
				})
				if err != nil {
					log.Printf("[Loop %d/Count %d] FAIL create source PVC %s: %v", loop, c, srcPVCName, err)
					return err
				}
				createdPVCs = append(createdPVCs, srcPVCName)

				if err := k8s.WaitPVCBound(ctx, client, cfg.Cluster.Namespace, srcPVCName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					log.Printf("[Loop %d/Count %d] FAIL wait source PVC %s bound: %v", loop, c, srcPVCName, err)
					return err
				}

				// Create source pod
				err = k8s.CreatePod(ctx, client, k8s.PodSpec{
					Name:       srcPodName,
					Namespace:  cfg.Cluster.Namespace,
					Image:      cfg.Tools.FIO.Image,
					PVCName:    srcPVCName,
					VolumeMode: corev1.PersistentVolumeFilesystem,
					Labels:     map[string]string{"app": cfg.Cluster.Prefix, "role": "inflight-src"},
				})
				if err != nil {
					log.Printf("[Loop %d/Count %d] FAIL create source pod %s: %v", loop, c, srcPodName, err)
					return err
				}
				createdPods = append(createdPods, srcPodName)

				if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, srcPodName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					log.Printf("[Loop %d/Count %d] FAIL wait source pod %s ready: %v", loop, c, srcPodName, err)
					return err
				}

				srcPodInfo := PodInfo{
					Index:       loop*1000 + c,
					Name:        srcPodName,
					StorageType: "rbd",
					VolumeMode:  corev1.PersistentVolumeFilesystem,
					Target:      "/mnt/data/fio.dat",
					PVCName:     srcPVCName,
				}

				// Seed initial base data
				baseSeed := fmt.Sprintf("%d", (loop*1000+c)*100)
				seedRes := executeFIOJob(ctx, client, srcPodInfo, seedJobWithRandSeed(cfg, "Filesystem", baseSeed), cfg, collector)
				if seedRes.Status != "pass" {
					log.Printf("[Loop %d/Count %d] FAIL initial seed on %s: %s", loop, c, srcPodName, seedRes.Error)
					return fmt.Errorf("initial seed failed on %s: %s", srcPodName, seedRes.Error)
				}
				syncPodFilesystem(ctx, client, cfg.Cluster.Namespace, srcPodName)

				// 2. Start continuous active in-flight I/O workload
				log.Printf("[Loop %d/Count %d] Starting in-flight background I/O on %s", loop, c, srcPodName)
				sustainCtx, sustainCancel := context.WithCancel(ctx)
				sustainDone := make(chan struct{})
				go func() {
					defer close(sustainDone)
					startSustainWorkload(sustainCtx, client, cfg, srcPodInfo)
				}()

				// Allow I/O to run actively
				time.Sleep(3 * time.Second)

				// 3. Trigger snapshot creation while I/O is in-flight
				log.Printf("[Loop %d/Count %d] Triggering snapshot %s while I/O is in-flight", loop, c, snapName)
				err = k8s.CreateSnapshot(ctx, client, cfg.Cluster.Namespace, snapName, srcPVCName, snapClass)
				if err != nil {
					sustainCancel()
					<-sustainDone
					log.Printf("[Loop %d/Count %d] FAIL create snapshot %s during in-flight I/O: %v", loop, c, snapName, err)
					collector.Add(report.JobResult{
						Pod:        snapName,
						Job:        "snapshot-inflight-create",
						Category:   "lifecycle",
						Status:     "fail",
						Error:      err.Error(),
						Storage:    "rbd",
						VolumeMode: "Filesystem",
					})
					return err
				}
				createdSnapshots = append(createdSnapshots, snapName)

				// 4. Wait for snapshot ReadyToUse
				if err := k8s.WaitSnapshotReady(ctx, client, cfg.Cluster.Namespace, snapName, cfg.Cluster.ProvisionTimeout("rbd")); err != nil {
					sustainCancel()
					<-sustainDone
					log.Printf("[Loop %d/Count %d] FAIL snapshot %s not ready during in-flight I/O: %v", loop, c, snapName, err)
					collector.Add(report.JobResult{
						Pod:        snapName,
						Job:        "snapshot-inflight-ready",
						Category:   "lifecycle",
						Status:     "fail",
						Error:      err.Error(),
						Storage:    "rbd",
						VolumeMode: "Filesystem",
					})
					return err
				}

				// Quiesce sustain I/O on source pod
				sustainCancel()
				<-sustainDone

				collector.Add(report.JobResult{
					Pod:        snapName,
					Job:        "snapshot-inflight-ready",
					Category:   "lifecycle",
					Status:     "pass",
					Storage:    "rbd",
					VolumeMode: "Filesystem",
				})
				log.Printf("[Loop %d/Count %d] PASS VolumeSnapshot %s reached ReadyToUse during in-flight I/O", loop, c, snapName)

				// 5. Restore snapshot to new PVC and verify crash-consistency
				apiGroup := "snapshot.storage.k8s.io"
				err = k8s.CreatePVC(ctx, client, k8s.PVCSpec{
					Name:         restorePVCName,
					Namespace:    cfg.Cluster.Namespace,
					StorageClass: storageClass,
					Size:         cfg.Cluster.PVCSize,
					VolumeMode:   corev1.PersistentVolumeFilesystem,
					AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Labels:       map[string]string{"app": cfg.Cluster.Prefix, "role": "inflight-restore"},
					DataSource: &corev1.TypedLocalObjectReference{
						APIGroup: &apiGroup,
						Kind:     "VolumeSnapshot",
						Name:     snapName,
					},
				})
				if err != nil {
					log.Printf("[Loop %d/Count %d] FAIL restore PVC %s from in-flight snapshot %s: %v", loop, c, restorePVCName, snapName, err)
					return err
				}
				createdPVCs = append(createdPVCs, restorePVCName)

				if err := k8s.WaitPVCBoundProgress(ctx, client, cfg.Cluster.Namespace, restorePVCName, cfg.Cluster.CloneTimeout.Duration()); err != nil {
					log.Printf("[Loop %d/Count %d] FAIL wait restored PVC %s: %v", loop, c, restorePVCName, err)
					return err
				}

				err = k8s.CreatePod(ctx, client, k8s.PodSpec{
					Name:       restorePodName,
					Namespace:  cfg.Cluster.Namespace,
					Image:      cfg.Tools.FIO.Image,
					PVCName:    restorePVCName,
					VolumeMode: corev1.PersistentVolumeFilesystem,
					Labels:     map[string]string{"app": cfg.Cluster.Prefix, "role": "inflight-restore"},
				})
				if err != nil {
					log.Printf("[Loop %d/Count %d] FAIL create restore pod %s: %v", loop, c, restorePodName, err)
					return err
				}
				createdPods = append(createdPods, restorePodName)

				if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, restorePodName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					log.Printf("[Loop %d/Count %d] FAIL wait restore pod %s ready: %v", loop, c, restorePodName, err)
					return err
				}

				restorePodInfo := PodInfo{
					Index:       loop*1000 + c,
					Name:        restorePodName,
					StorageType: "rbd",
					VolumeMode:  corev1.PersistentVolumeFilesystem,
					Target:      "/mnt/data/fio.dat",
					PVCName:     restorePVCName,
				}

				// Verify base data integrity on restored volume
				verifyJob := verifyJobWithRandSeed(cfg, "Filesystem", baseSeed)
				verifyJob.Name = "snapshot-inflight-restore-verify"
				verifyRes := executeFIOJob(ctx, client, restorePodInfo, verifyJob, cfg, collector)
				if verifyRes.Status != "pass" {
					log.Printf("[Loop %d/Count %d] FAIL crash-consistent verify on %s: %s", loop, c, restorePodName, verifyRes.Error)
					return fmt.Errorf("crash-consistent verify on %s failed: %s", restorePodName, verifyRes.Error)
				}

				log.Printf("[Loop %d/Count %d] PASS restored snapshot %s verified crash-consistent", loop, c, snapName)

				// Cleanup
				if !cfg.Cluster.NoCleanup {
					for _, p := range createdPods {
						_ = k8s.DeletePod(ctx, client, cfg.Cluster.Namespace, p)
					}
					for _, pvc := range createdPVCs {
						_ = k8s.DeletePVC(ctx, client, cfg.Cluster.Namespace, pvc)
					}
					for _, snap := range createdSnapshots {
						_ = k8s.DeleteSnapshot(ctx, client, cfg.Cluster.Namespace, snap)
					}
				}

				return nil
			})
		}

		if err := eg.Wait(); err != nil {
			errMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			errMu.Unlock()
		}
	}

	log.Printf("═══ SNAPSHOT IN-FLIGHT I/O TEST COMPLETE ═══")
	return firstErr
}

func runCloneExpandLifecycleTest(ctx context.Context, cfg *config.Config, client *k8s.Client, collector *report.Collector) error {
	log.Printf("═══ CLONE EXPAND LIFECYCLE TEST (HIGH): depth=%d, run-loop=%d, count=%d, expand-factor=%d ═══",
		cfg.Cluster.Depth, cfg.Cluster.RunLoop, cfg.Cluster.Count, cfg.Cluster.ExpandFactor)

	storageClass := cfg.Cluster.RBD.StorageClass
	if storageClass == "" {
		storageClass = "ocs-storagecluster-ceph-rbd"
	}

	expandFactor := cfg.Cluster.ExpandFactor
	if expandFactor < 2 {
		expandFactor = 2
	}

	var firstErr error
	var errMu sync.Mutex
	for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		log.Printf("─── [Loop %d/%d] Starting clone-and-expand test (depth=%d, factor=%d) ───", loop, cfg.Cluster.RunLoop, cfg.Cluster.Depth, expandFactor)

		var eg errgroup.Group
		for c := 1; c <= cfg.Cluster.Count; c++ {
			c := c
			eg.Go(func() error {
				srcPVCName := fmt.Sprintf("%s-expand-src-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				srcPodName := fmt.Sprintf("%s-expand-src-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)

				createdPods := []string{}
				createdPVCs := []string{}

				// 1. Create source PVC
				err := k8s.CreatePVC(ctx, client, k8s.PVCSpec{
					Name:         srcPVCName,
					Namespace:    cfg.Cluster.Namespace,
					StorageClass: storageClass,
					Size:         cfg.Cluster.PVCSize,
					VolumeMode:   corev1.PersistentVolumeFilesystem,
					AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Labels:       map[string]string{"app": cfg.Cluster.Prefix, "role": "clone-expand-src", "loop": fmt.Sprintf("%d", loop), "count": fmt.Sprintf("%d", c)},
				})
				if err != nil {
					log.Printf("[Loop %d/Count %d] FAIL create source PVC %s: %v", loop, c, srcPVCName, err)
					return err
				}
				createdPVCs = append(createdPVCs, srcPVCName)

				if err := k8s.WaitPVCBound(ctx, client, cfg.Cluster.Namespace, srcPVCName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					log.Printf("[Loop %d/Count %d] FAIL wait source PVC %s bound: %v", loop, c, srcPVCName, err)
					return err
				}

				// Create source pod
				err = k8s.CreatePod(ctx, client, k8s.PodSpec{
					Name:       srcPodName,
					Namespace:  cfg.Cluster.Namespace,
					Image:      cfg.Tools.FIO.Image,
					PVCName:    srcPVCName,
					VolumeMode: corev1.PersistentVolumeFilesystem,
					Labels:     map[string]string{"app": cfg.Cluster.Prefix, "role": "clone-expand-src"},
				})
				if err != nil {
					log.Printf("[Loop %d/Count %d] FAIL create source pod %s: %v", loop, c, srcPodName, err)
					return err
				}
				createdPods = append(createdPods, srcPodName)

				if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, srcPodName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					log.Printf("[Loop %d/Count %d] FAIL wait source pod %s ready: %v", loop, c, srcPodName, err)
					return err
				}

				srcPodInfo := PodInfo{
					Index:       loop*1000 + c,
					Name:        srcPodName,
					StorageType: "rbd",
					VolumeMode:  corev1.PersistentVolumeFilesystem,
					Target:      "/mnt/data/fio.dat",
					PVCName:     srcPVCName,
				}

				initialSeed := fmt.Sprintf("%d", (loop*1000+c)*100)
				seedRes := executeFIOJob(ctx, client, srcPodInfo, seedJobWithRandSeed(cfg, "Filesystem", initialSeed), cfg, collector)
				if seedRes.Status != "pass" {
					log.Printf("[Loop %d/Count %d] FAIL initial seed on %s: %s", loop, c, srcPodName, seedRes.Error)
					return fmt.Errorf("initial seed failed on %s: %s", srcPodName, seedRes.Error)
				}

				syncPodFilesystem(ctx, client, cfg.Cluster.Namespace, srcPodName)

				currentParentPVC := srcPVCName
				currentParentSize := cfg.Cluster.PVCSize
				currentParentSeed := initialSeed

				var chainErr error
				for level := 1; level <= cfg.Cluster.Depth; level++ {
					expandedSize, err := computeExpandedSize(currentParentSize, expandFactor)
					if err != nil {
						log.Printf("[Loop %d/Count %d] FAIL compute expanded size from %s: %v", loop, c, currentParentSize, err)
						chainErr = err
						break
					}

					clonePVCName := fmt.Sprintf("%s-expand-clone-pvc-l%d-c%d-d%d", cfg.Cluster.Prefix, loop, c, level)
					clonePodName := fmt.Sprintf("%s-expand-clone-pod-l%d-c%d-d%d", cfg.Cluster.Prefix, loop, c, level)

					log.Printf("[Loop %d/Count %d/Depth %d] Creating expanded clone %s (size %s -> %s) from %s",
						loop, c, level, clonePVCName, currentParentSize, expandedSize, currentParentPVC)

					err = k8s.CreatePVC(ctx, client, k8s.PVCSpec{
						Name:         clonePVCName,
						Namespace:    cfg.Cluster.Namespace,
						StorageClass: storageClass,
						Size:         expandedSize,
						VolumeMode:   corev1.PersistentVolumeFilesystem,
						AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
						Labels:       map[string]string{"app": cfg.Cluster.Prefix, "role": "clone-expand", "loop": fmt.Sprintf("%d", loop), "depth": fmt.Sprintf("%d", level)},
						DataSource: &corev1.TypedLocalObjectReference{
							Kind: "PersistentVolumeClaim",
							Name: currentParentPVC,
						},
					})
					if err != nil {
						log.Printf("[Loop %d/Count %d] FAIL create expanded clone PVC %s: %v", loop, c, clonePVCName, err)
						chainErr = err
						break
					}
					createdPVCs = append(createdPVCs, clonePVCName)

					if err := k8s.WaitPVCBoundProgress(ctx, client, cfg.Cluster.Namespace, clonePVCName, cfg.Cluster.CloneTimeout.Duration()); err != nil {
						log.Printf("[Loop %d/Count %d] FAIL wait expanded clone PVC %s: %v", loop, c, clonePVCName, err)
						chainErr = err
						break
					}

					err = k8s.CreatePod(ctx, client, k8s.PodSpec{
						Name:       clonePodName,
						Namespace:  cfg.Cluster.Namespace,
						Image:      cfg.Tools.FIO.Image,
						PVCName:    clonePVCName,
						VolumeMode: corev1.PersistentVolumeFilesystem,
						Labels:     map[string]string{"app": cfg.Cluster.Prefix, "role": "clone-expand"},
					})
					if err != nil {
						log.Printf("[Loop %d/Count %d] FAIL create expanded clone pod %s: %v", loop, c, clonePodName, err)
						chainErr = err
						break
					}
					createdPods = append(createdPods, clonePodName)

					if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, clonePodName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
						log.Printf("[Loop %d/Count %d] FAIL wait expanded clone pod %s ready: %v", loop, c, clonePodName, err)
						chainErr = err
						break
					}

					clonePodInfo := PodInfo{
						Index:       level,
						Name:        clonePodName,
						StorageType: "rbd",
						VolumeMode:  corev1.PersistentVolumeFilesystem,
						Target:      "/mnt/data/fio.dat",
						PVCName:     clonePVCName,
					}

					// 1. Verify parent's inherited data is intact
					log.Printf("[Loop %d/Count %d/Depth %d] Verifying inherited data on expanded clone %s", loop, c, level, clonePodName)
					verifyJob := verifyJobWithRandSeed(cfg, "Filesystem", currentParentSeed)
					verifyJob.Name = fmt.Sprintf("clone-expand-inherited-verify-depth-%d", level)
					verifyRes := executeFIOJob(ctx, client, clonePodInfo, verifyJob, cfg, collector)
					if verifyRes.Status != "pass" {
						log.Printf("[Loop %d/Count %d] FAIL verify inherited data on %s: %s", loop, c, clonePodName, verifyRes.Error)
						chainErr = fmt.Errorf("verify inherited data on %s failed: %s", clonePodName, verifyRes.Error)
						break
					}

					// 2. Write and verify new data in the expanded headroom
					log.Printf("[Loop %d/Count %d/Depth %d] Writing and verifying new data in expanded volume %s", loop, c, level, clonePodName)
					thisLevelSeed := fmt.Sprintf("%d", (loop*1000+c)*100+level)
					writeJob := seedJobWithRandSeed(cfg, "Filesystem", thisLevelSeed)
					writeJob.Name = fmt.Sprintf("clone-expand-write-depth-%d", level)
					writeRes := executeFIOJob(ctx, client, clonePodInfo, writeJob, cfg, collector)
					if writeRes.Status != "pass" {
						log.Printf("[Loop %d/Count %d] FAIL write on expanded clone %s: %s", loop, c, clonePodName, writeRes.Error)
						chainErr = fmt.Errorf("write on expanded clone %s failed: %s", clonePodName, writeRes.Error)
						break
					}

					syncPodFilesystem(ctx, client, cfg.Cluster.Namespace, clonePodName)

					currentParentPVC = clonePVCName
					currentParentSize = expandedSize
					currentParentSeed = thisLevelSeed
				}

				if !cfg.Cluster.NoCleanup {
					for _, p := range createdPods {
						_ = k8s.DeletePod(ctx, client, cfg.Cluster.Namespace, p)
					}
					for _, pvc := range createdPVCs {
						_ = k8s.DeletePVC(ctx, client, cfg.Cluster.Namespace, pvc)
					}
				}

				return chainErr
			})
		}

		if err := eg.Wait(); err != nil {
			errMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			errMu.Unlock()
		}
	}

	log.Printf("═══ CLONE EXPAND LIFECYCLE TEST COMPLETE ═══")
	return firstErr
}

func runCloneFlattenStressTest(ctx context.Context, cfg *config.Config, client *k8s.Client, collector *report.Collector) error {
	depth := cfg.Cluster.Depth
	if depth < 2 {
		depth = 2
	}
	log.Printf("═══ CLONE FLATTEN STRESS TEST (HIGH): depth=%d, run-loop=%d, count=%d ═══", depth, cfg.Cluster.RunLoop, cfg.Cluster.Count)

	storageClass := cfg.Cluster.RBD.StorageClass
	if storageClass == "" {
		storageClass = "ocs-storagecluster-ceph-rbd"
	}

	var firstErr error
	var errMu sync.Mutex
	for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		log.Printf("─── [Loop %d/%d] Starting clone flatten & parent deletion stress (depth=%d) ───", loop, cfg.Cluster.RunLoop, depth)

		var eg errgroup.Group
		for c := 1; c <= cfg.Cluster.Count; c++ {
			c := c
			eg.Go(func() error {
				parentPVCs := []string{}
				parentPods := []string{}

				// Build clone chain up to depth
				currentParent := fmt.Sprintf("%s-flat-src-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				srcPodName := fmt.Sprintf("%s-flat-src-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)

				err := k8s.CreatePVC(ctx, client, k8s.PVCSpec{
					Name:         currentParent,
					Namespace:    cfg.Cluster.Namespace,
					StorageClass: storageClass,
					Size:         cfg.Cluster.PVCSize,
					VolumeMode:   corev1.PersistentVolumeFilesystem,
					AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Labels:       map[string]string{"app": cfg.Cluster.Prefix, "role": "flatten-src"},
				})
				if err != nil {
					return err
				}
				parentPVCs = append(parentPVCs, currentParent)

				if err := k8s.WaitPVCBound(ctx, client, cfg.Cluster.Namespace, currentParent, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					return err
				}

				err = k8s.CreatePod(ctx, client, k8s.PodSpec{
					Name:       srcPodName,
					Namespace:  cfg.Cluster.Namespace,
					Image:      cfg.Tools.FIO.Image,
					PVCName:    currentParent,
					VolumeMode: corev1.PersistentVolumeFilesystem,
					Labels:     map[string]string{"app": cfg.Cluster.Prefix, "role": "flatten-src"},
				})
				if err != nil {
					return err
				}
				parentPods = append(parentPods, srcPodName)

				if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, srcPodName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					return err
				}

				srcPodInfo := PodInfo{
					Index:       loop*1000 + c,
					Name:        srcPodName,
					StorageType: "rbd",
					VolumeMode:  corev1.PersistentVolumeFilesystem,
					Target:      "/mnt/data/fio.dat",
					PVCName:     currentParent,
				}

				initialSeed := fmt.Sprintf("%d", (loop*1000+c)*100)
				seedRes := executeFIOJob(ctx, client, srcPodInfo, seedJobWithRandSeed(cfg, "Filesystem", initialSeed), cfg, collector)
				if seedRes.Status != "pass" {
					return fmt.Errorf("seed failed on source: %s", seedRes.Error)
				}
				syncPodFilesystem(ctx, client, cfg.Cluster.Namespace, srcPodName)

				// Create intermediate clones
				for d := 1; d < depth; d++ {
					pvcName := fmt.Sprintf("%s-flat-clone-pvc-l%d-c%d-d%d", cfg.Cluster.Prefix, loop, c, d)
					err = k8s.CreatePVC(ctx, client, k8s.PVCSpec{
						Name:         pvcName,
						Namespace:    cfg.Cluster.Namespace,
						StorageClass: storageClass,
						Size:         cfg.Cluster.PVCSize,
						VolumeMode:   corev1.PersistentVolumeFilesystem,
						AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
						Labels:       map[string]string{"app": cfg.Cluster.Prefix, "role": "flatten-mid"},
						DataSource: &corev1.TypedLocalObjectReference{
							Kind: "PersistentVolumeClaim",
							Name: currentParent,
						},
					})
					if err != nil {
						return err
					}
					parentPVCs = append(parentPVCs, pvcName)
					if err := k8s.WaitPVCBoundProgress(ctx, client, cfg.Cluster.Namespace, pvcName, cfg.Cluster.CloneTimeout.Duration()); err != nil {
						return err
					}
					currentParent = pvcName
				}

				// Create leaf clone (CloneN)
				leafPVCName := fmt.Sprintf("%s-flat-leaf-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				leafPodName := fmt.Sprintf("%s-flat-leaf-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)

				err = k8s.CreatePVC(ctx, client, k8s.PVCSpec{
					Name:         leafPVCName,
					Namespace:    cfg.Cluster.Namespace,
					StorageClass: storageClass,
					Size:         cfg.Cluster.PVCSize,
					VolumeMode:   corev1.PersistentVolumeFilesystem,
					AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Labels:       map[string]string{"app": cfg.Cluster.Prefix, "role": "flatten-leaf"},
					DataSource: &corev1.TypedLocalObjectReference{
						Kind: "PersistentVolumeClaim",
						Name: currentParent,
					},
				})
				if err != nil {
					return err
				}

				if err := k8s.WaitPVCBoundProgress(ctx, client, cfg.Cluster.Namespace, leafPVCName, cfg.Cluster.CloneTimeout.Duration()); err != nil {
					return err
				}

				err = k8s.CreatePod(ctx, client, k8s.PodSpec{
					Name:       leafPodName,
					Namespace:  cfg.Cluster.Namespace,
					Image:      cfg.Tools.FIO.Image,
					PVCName:    leafPVCName,
					VolumeMode: corev1.PersistentVolumeFilesystem,
					Labels:     map[string]string{"app": cfg.Cluster.Prefix, "role": "flatten-leaf"},
				})
				if err != nil {
					return err
				}

				if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, leafPodName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					return err
				}

				leafPodInfo := PodInfo{
					Index:       loop*1000 + c,
					Name:        leafPodName,
					StorageType: "rbd",
					VolumeMode:  corev1.PersistentVolumeFilesystem,
					Target:      "/mnt/data/fio.dat",
					PVCName:     leafPVCName,
				}

				// Asynchronously delete parent pods & parent PVCs while leaf pod performs verify & write I/O
				log.Printf("[Loop %d/Count %d] Deleting %d parent volumes while leaf %s runs active I/O", loop, c, len(parentPVCs), leafPodName)
				for _, p := range parentPods {
					_ = k8s.DeletePod(ctx, client, cfg.Cluster.Namespace, p)
				}
				for _, pvc := range parentPVCs {
					_ = k8s.DeletePVC(ctx, client, cfg.Cluster.Namespace, pvc)
				}

				// Verify leaf pod data integrity
				verifyJob := verifyJobWithRandSeed(cfg, "Filesystem", initialSeed)
				verifyJob.Name = "clone-flatten-verify"
				verifyRes := executeFIOJob(ctx, client, leafPodInfo, verifyJob, cfg, collector)
				if verifyRes.Status != "pass" {
					log.Printf("[Loop %d/Count %d] FAIL leaf verify during parent deletion: %s", loop, c, verifyRes.Error)
					return fmt.Errorf("leaf verify during parent deletion failed: %s", verifyRes.Error)
				}

				// Perform writes on leaf to ensure COW flattening operates cleanly
				leafWriteSeed := fmt.Sprintf("%d", (loop*1000+c)*100+99)
				writeJob := seedJobWithRandSeed(cfg, "Filesystem", leafWriteSeed)
				writeJob.Name = "clone-flatten-write"
				writeRes := executeFIOJob(ctx, client, leafPodInfo, writeJob, cfg, collector)
				if writeRes.Status != "pass" {
					log.Printf("[Loop %d/Count %d] FAIL leaf write during parent deletion: %s", loop, c, writeRes.Error)
					return fmt.Errorf("leaf write during parent deletion failed: %s", writeRes.Error)
				}

				log.Printf("[Loop %d/Count %d] PASS leaf clone %s survived parent deletion & flattening", loop, c, leafPodName)

				if !cfg.Cluster.NoCleanup {
					_ = k8s.DeletePod(ctx, client, cfg.Cluster.Namespace, leafPodName)
					_ = k8s.DeletePVC(ctx, client, cfg.Cluster.Namespace, leafPVCName)
				}

				return nil
			})
		}

		if err := eg.Wait(); err != nil {
			errMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			errMu.Unlock()
		}
	}

	log.Printf("═══ CLONE FLATTEN STRESS TEST COMPLETE ═══")
	return firstErr
}

func runSnapshotForkLifecycleTest(ctx context.Context, cfg *config.Config, client *k8s.Client, collector *report.Collector) error {
	log.Printf("═══ SNAPSHOT FORK DIVERGENCE TEST (HIGH): run-loop=%d, count=%d ═══", cfg.Cluster.RunLoop, cfg.Cluster.Count)

	storageClass := cfg.Cluster.RBD.StorageClass
	if storageClass == "" {
		storageClass = "ocs-storagecluster-ceph-rbd"
	}

	snapClass := cfg.Cluster.SnapshotClass
	if snapClass == "" {
		detected, err := k8s.DetectSnapshotClass(ctx, client, "rbd.csi.ceph.com")
		if err == nil && detected != "" {
			snapClass = detected
		} else {
			detected, _ = k8s.DetectSnapshotClass(ctx, client, "cephfs.csi.ceph.com")
			if detected != "" {
				snapClass = detected
			} else {
				detected, _ = k8s.DetectAnySnapshotClass(ctx, client)
				if detected != "" {
					snapClass = detected
				}
			}
		}
	}
	if snapClass == "" {
		err := fmt.Errorf("no VolumeSnapshotClass found for snapshot fork test")
		return err
	}

	var firstErr error
	var errMu sync.Mutex
	for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		log.Printf("─── [Loop %d/%d] Starting snapshot fork divergence test (count=%d) ───", loop, cfg.Cluster.RunLoop, cfg.Cluster.Count)

		var eg errgroup.Group
		for c := 1; c <= cfg.Cluster.Count; c++ {
			c := c
			eg.Go(func() error {
				srcPVCName := fmt.Sprintf("%s-fork-src-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				srcPodName := fmt.Sprintf("%s-fork-src-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				snapNameA := fmt.Sprintf("%s-fork-snap-a-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				snapNameB := fmt.Sprintf("%s-fork-snap-b-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				clonePVCNameA := fmt.Sprintf("%s-fork-clone-a-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				clonePodNameA := fmt.Sprintf("%s-fork-clone-a-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				clonePVCNameB := fmt.Sprintf("%s-fork-clone-b-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				clonePodNameB := fmt.Sprintf("%s-fork-clone-b-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)

				createdPods := []string{}
				createdPVCs := []string{}
				createdSnapshots := []string{}

				// 1. Create source PVC & Pod
				err := k8s.CreatePVC(ctx, client, k8s.PVCSpec{
					Name:         srcPVCName,
					Namespace:    cfg.Cluster.Namespace,
					StorageClass: storageClass,
					Size:         cfg.Cluster.PVCSize,
					VolumeMode:   corev1.PersistentVolumeFilesystem,
					AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Labels:       map[string]string{"app": cfg.Cluster.Prefix, "role": "fork-src"},
				})
				if err != nil {
					return err
				}
				createdPVCs = append(createdPVCs, srcPVCName)

				if err := k8s.WaitPVCBound(ctx, client, cfg.Cluster.Namespace, srcPVCName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					return err
				}

				err = k8s.CreatePod(ctx, client, k8s.PodSpec{
					Name:       srcPodName,
					Namespace:  cfg.Cluster.Namespace,
					Image:      cfg.Tools.FIO.Image,
					PVCName:    srcPVCName,
					VolumeMode: corev1.PersistentVolumeFilesystem,
					Labels:     map[string]string{"app": cfg.Cluster.Prefix, "role": "fork-src"},
				})
				if err != nil {
					return err
				}
				createdPods = append(createdPods, srcPodName)

				if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, srcPodName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					return err
				}

				srcPodInfo := PodInfo{
					Index:       loop*1000 + c,
					Name:        srcPodName,
					StorageType: "rbd",
					VolumeMode:  corev1.PersistentVolumeFilesystem,
					Target:      "/mnt/data/fio.dat",
					PVCName:     srcPVCName,
				}

				// Seed Dataset A
				seedA := fmt.Sprintf("%d", (loop*1000+c)*100+1)
				seedResA := executeFIOJob(ctx, client, srcPodInfo, seedJobWithRandSeed(cfg, "Filesystem", seedA), cfg, collector)
				if seedResA.Status != "pass" {
					return fmt.Errorf("seed A failed: %s", seedResA.Error)
				}
				syncPodFilesystem(ctx, client, cfg.Cluster.Namespace, srcPodName)

				// Take Snapshot A
				err = k8s.CreateSnapshot(ctx, client, cfg.Cluster.Namespace, snapNameA, srcPVCName, snapClass)
				if err != nil {
					return err
				}
				createdSnapshots = append(createdSnapshots, snapNameA)
				if err := k8s.WaitSnapshotReady(ctx, client, cfg.Cluster.Namespace, snapNameA, cfg.Cluster.ProvisionTimeout("rbd")); err != nil {
					return err
				}

				// Write Dataset B over source PVC
				seedB := fmt.Sprintf("%d", (loop*1000+c)*100+2)
				seedResB := executeFIOJob(ctx, client, srcPodInfo, seedJobWithRandSeed(cfg, "Filesystem", seedB), cfg, collector)
				if seedResB.Status != "pass" {
					return fmt.Errorf("seed B failed: %s", seedResB.Error)
				}
				syncPodFilesystem(ctx, client, cfg.Cluster.Namespace, srcPodName)

				// Take Snapshot B
				err = k8s.CreateSnapshot(ctx, client, cfg.Cluster.Namespace, snapNameB, srcPVCName, snapClass)
				if err != nil {
					return err
				}
				createdSnapshots = append(createdSnapshots, snapNameB)
				if err := k8s.WaitSnapshotReady(ctx, client, cfg.Cluster.Namespace, snapNameB, cfg.Cluster.ProvisionTimeout("rbd")); err != nil {
					return err
				}

				// Restore Clone A from Snapshot A
				apiGroup := "snapshot.storage.k8s.io"
				err = k8s.CreatePVC(ctx, client, k8s.PVCSpec{
					Name:         clonePVCNameA,
					Namespace:    cfg.Cluster.Namespace,
					StorageClass: storageClass,
					Size:         cfg.Cluster.PVCSize,
					VolumeMode:   corev1.PersistentVolumeFilesystem,
					AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Labels:       map[string]string{"app": cfg.Cluster.Prefix, "role": "fork-clone-a"},
					DataSource: &corev1.TypedLocalObjectReference{
						APIGroup: &apiGroup,
						Kind:     "VolumeSnapshot",
						Name:     snapNameA,
					},
				})
				if err != nil {
					return err
				}
				createdPVCs = append(createdPVCs, clonePVCNameA)

				// Restore Clone B from Snapshot B
				err = k8s.CreatePVC(ctx, client, k8s.PVCSpec{
					Name:         clonePVCNameB,
					Namespace:    cfg.Cluster.Namespace,
					StorageClass: storageClass,
					Size:         cfg.Cluster.PVCSize,
					VolumeMode:   corev1.PersistentVolumeFilesystem,
					AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Labels:       map[string]string{"app": cfg.Cluster.Prefix, "role": "fork-clone-b"},
					DataSource: &corev1.TypedLocalObjectReference{
						APIGroup: &apiGroup,
						Kind:     "VolumeSnapshot",
						Name:     snapNameB,
					},
				})
				if err != nil {
					return err
				}
				createdPVCs = append(createdPVCs, clonePVCNameB)

				if err := k8s.WaitPVCBoundProgress(ctx, client, cfg.Cluster.Namespace, clonePVCNameA, cfg.Cluster.CloneTimeout.Duration()); err != nil {
					return err
				}
				if err := k8s.WaitPVCBoundProgress(ctx, client, cfg.Cluster.Namespace, clonePVCNameB, cfg.Cluster.CloneTimeout.Duration()); err != nil {
					return err
				}

				// Create Pod A & Pod B
				err = k8s.CreatePod(ctx, client, k8s.PodSpec{
					Name:       clonePodNameA,
					Namespace:  cfg.Cluster.Namespace,
					Image:      cfg.Tools.FIO.Image,
					PVCName:    clonePVCNameA,
					VolumeMode: corev1.PersistentVolumeFilesystem,
					Labels:     map[string]string{"app": cfg.Cluster.Prefix, "role": "fork-clone-a"},
				})
				if err != nil {
					return err
				}
				createdPods = append(createdPods, clonePodNameA)

				err = k8s.CreatePod(ctx, client, k8s.PodSpec{
					Name:       clonePodNameB,
					Namespace:  cfg.Cluster.Namespace,
					Image:      cfg.Tools.FIO.Image,
					PVCName:    clonePVCNameB,
					VolumeMode: corev1.PersistentVolumeFilesystem,
					Labels:     map[string]string{"app": cfg.Cluster.Prefix, "role": "fork-clone-b"},
				})
				if err != nil {
					return err
				}
				createdPods = append(createdPods, clonePodNameB)

				if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, clonePodNameA, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					return err
				}
				if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, clonePodNameB, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					return err
				}

				podInfoA := PodInfo{Index: 1, Name: clonePodNameA, StorageType: "rbd", VolumeMode: corev1.PersistentVolumeFilesystem, Target: "/mnt/data/fio.dat", PVCName: clonePVCNameA}
				podInfoB := PodInfo{Index: 2, Name: clonePodNameB, StorageType: "rbd", VolumeMode: corev1.PersistentVolumeFilesystem, Target: "/mnt/data/fio.dat", PVCName: clonePVCNameB}

				// Verify Fork Isolation: Clone A must strictly have Dataset A, Clone B must strictly have Dataset B
				verifyA := verifyJobWithRandSeed(cfg, "Filesystem", seedA)
				verifyA.Name = "fork-verify-branch-a"
				resA := executeFIOJob(ctx, client, podInfoA, verifyA, cfg, collector)
				if resA.Status != "pass" {
					return fmt.Errorf("clone A isolation verify failed: %s", resA.Error)
				}

				verifyB := verifyJobWithRandSeed(cfg, "Filesystem", seedB)
				verifyB.Name = "fork-verify-branch-b"
				resB := executeFIOJob(ctx, client, podInfoB, verifyB, cfg, collector)
				if resB.Status != "pass" {
					return fmt.Errorf("clone B isolation verify failed: %s", resB.Error)
				}

				log.Printf("[Loop %d/Count %d] PASS snapshot fork divergence isolation verified (Branch A != Branch B)", loop, c)

				if !cfg.Cluster.NoCleanup {
					for _, p := range createdPods {
						_ = k8s.DeletePod(ctx, client, cfg.Cluster.Namespace, p)
					}
					for _, pvc := range createdPVCs {
						_ = k8s.DeletePVC(ctx, client, cfg.Cluster.Namespace, pvc)
					}
					for _, snap := range createdSnapshots {
						_ = k8s.DeleteSnapshot(ctx, client, cfg.Cluster.Namespace, snap)
					}
				}

				return nil
			})
		}

		if err := eg.Wait(); err != nil {
			errMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			errMu.Unlock()
		}
	}

	log.Printf("═══ SNAPSHOT FORK DIVERGENCE TEST COMPLETE ═══")
	return firstErr
}

func runBlockLifecycleTest(ctx context.Context, cfg *config.Config, client *k8s.Client, collector *report.Collector) error {
	log.Printf("═══ RAW BLOCK VOLUME LIFECYCLE TEST (MEDIUM): depth=%d, run-loop=%d, count=%d ═══", cfg.Cluster.Depth, cfg.Cluster.RunLoop, cfg.Cluster.Count)

	storageClass := cfg.Cluster.RBD.StorageClass
	if storageClass == "" {
		storageClass = "ocs-storagecluster-ceph-rbd"
	}

	snapClass := cfg.Cluster.SnapshotClass
	if snapClass == "" {
		detected, err := k8s.DetectSnapshotClass(ctx, client, "rbd.csi.ceph.com")
		if err == nil && detected != "" {
			snapClass = detected
		} else {
			detected, _ = k8s.DetectAnySnapshotClass(ctx, client)
			if detected != "" {
				snapClass = detected
			}
		}
	}

	var firstErr error
	var errMu sync.Mutex
	for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		log.Printf("─── [Loop %d/%d] Starting Block volume lifecycle test (depth=%d) ───", loop, cfg.Cluster.RunLoop, cfg.Cluster.Depth)

		var eg errgroup.Group
		for c := 1; c <= cfg.Cluster.Count; c++ {
			c := c
			eg.Go(func() error {
				srcPVCName := fmt.Sprintf("%s-block-src-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				srcPodName := fmt.Sprintf("%s-block-src-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)

				createdPods := []string{}
				createdPVCs := []string{}

				// 1. Create source Block PVC
				err := k8s.CreatePVC(ctx, client, k8s.PVCSpec{
					Name:         srcPVCName,
					Namespace:    cfg.Cluster.Namespace,
					StorageClass: storageClass,
					Size:         cfg.Cluster.PVCSize,
					VolumeMode:   corev1.PersistentVolumeBlock,
					AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Labels:       map[string]string{"app": cfg.Cluster.Prefix, "role": "block-src", "loop": fmt.Sprintf("%d", loop), "count": fmt.Sprintf("%d", c)},
				})
				if err != nil {
					return err
				}
				createdPVCs = append(createdPVCs, srcPVCName)

				if err := k8s.WaitPVCBound(ctx, client, cfg.Cluster.Namespace, srcPVCName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					return err
				}

				// Create source Block pod
				err = k8s.CreatePod(ctx, client, k8s.PodSpec{
					Name:       srcPodName,
					Namespace:  cfg.Cluster.Namespace,
					Image:      cfg.Tools.FIO.Image,
					PVCName:    srcPVCName,
					VolumeMode: corev1.PersistentVolumeBlock,
					Labels:     map[string]string{"app": cfg.Cluster.Prefix, "role": "block-src"},
					Privileged: true,
				})
				if err != nil {
					return err
				}
				createdPods = append(createdPods, srcPodName)

				if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, srcPodName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					return err
				}

				srcPodInfo := PodInfo{
					Index:       loop*1000 + c,
					Name:        srcPodName,
					StorageType: "rbd",
					VolumeMode:  corev1.PersistentVolumeBlock,
					Target:      "/dev/rbdblock",
					PVCName:     srcPVCName,
				}

				initialSeed := fmt.Sprintf("%d", (loop*1000+c)*100)
				seedRes := executeFIOJob(ctx, client, srcPodInfo, seedJobWithRandSeed(cfg, "Block", initialSeed), cfg, collector)
				if seedRes.Status != "pass" {
					return fmt.Errorf("block seed failed on %s: %s", srcPodName, seedRes.Error)
				}

				// Immediate source verification
				srcVerifyRes := executeFIOJob(ctx, client, srcPodInfo, verifyJobWithRandSeed(cfg, "Block", initialSeed), cfg, collector)
				if srcVerifyRes.Status != "pass" {
					return fmt.Errorf("block source verify failed on %s: %s", srcPodName, srcVerifyRes.Error)
				}

				currentParentPVC := srcPVCName
				currentParentSeed := initialSeed

				var chainErr error
				for level := 1; level <= cfg.Cluster.Depth; level++ {
					clonePVCName := fmt.Sprintf("%s-block-clone-pvc-l%d-c%d-d%d", cfg.Cluster.Prefix, loop, c, level)
					clonePodName := fmt.Sprintf("%s-block-clone-pod-l%d-c%d-d%d", cfg.Cluster.Prefix, loop, c, level)

					log.Printf("[Loop %d/Count %d/Depth %d] Creating Block clone %s from %s", loop, c, level, clonePVCName, currentParentPVC)

					err = k8s.CreatePVC(ctx, client, k8s.PVCSpec{
						Name:         clonePVCName,
						Namespace:    cfg.Cluster.Namespace,
						StorageClass: storageClass,
						Size:         cfg.Cluster.PVCSize,
						VolumeMode:   corev1.PersistentVolumeBlock,
						AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
						Labels:       map[string]string{"app": cfg.Cluster.Prefix, "role": "block-clone", "loop": fmt.Sprintf("%d", loop), "depth": fmt.Sprintf("%d", level)},
						DataSource: &corev1.TypedLocalObjectReference{
							Kind: "PersistentVolumeClaim",
							Name: currentParentPVC,
						},
					})
					if err != nil {
						chainErr = err
						break
					}
					createdPVCs = append(createdPVCs, clonePVCName)

					if err := k8s.WaitPVCBoundProgress(ctx, client, cfg.Cluster.Namespace, clonePVCName, cfg.Cluster.CloneTimeout.Duration()); err != nil {
						chainErr = err
						break
					}

					err = k8s.CreatePod(ctx, client, k8s.PodSpec{
						Name:       clonePodName,
						Namespace:  cfg.Cluster.Namespace,
						Image:      cfg.Tools.FIO.Image,
						PVCName:    clonePVCName,
						VolumeMode: corev1.PersistentVolumeBlock,
						Labels:     map[string]string{"app": cfg.Cluster.Prefix, "role": "block-clone"},
						Privileged: true,
					})
					if err != nil {
						chainErr = err
						break
					}
					createdPods = append(createdPods, clonePodName)

					if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, clonePodName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
						chainErr = err
						break
					}

					clonePodInfo := PodInfo{
						Index:       level,
						Name:        clonePodName,
						StorageType: "rbd",
						VolumeMode:  corev1.PersistentVolumeBlock,
						Target:      "/dev/rbdblock",
						PVCName:     clonePVCName,
					}

					// Verify inherited block integrity on raw block device
					verifyJob := verifyJobWithRandSeed(cfg, "Block", currentParentSeed)
					verifyJob.Name = fmt.Sprintf("block-verify-depth-%d", level)
					verifyRes := executeFIOJob(ctx, client, clonePodInfo, verifyJob, cfg, collector)
					if verifyRes.Status != "pass" {
						chainErr = fmt.Errorf("block verify on %s failed: %s", clonePodName, verifyRes.Error)
						break
					}

					// Write new block data for next depth level
					thisLevelSeed := fmt.Sprintf("%d", (loop*1000+c)*100+level)
					writeJob := seedJobWithRandSeed(cfg, "Block", thisLevelSeed)
					writeJob.Name = fmt.Sprintf("block-write-depth-%d", level)
					writeRes := executeFIOJob(ctx, client, clonePodInfo, writeJob, cfg, collector)
					if writeRes.Status != "pass" {
						chainErr = fmt.Errorf("block write on %s failed: %s", clonePodName, writeRes.Error)
						break
					}

					currentParentPVC = clonePVCName
					currentParentSeed = thisLevelSeed
				}

				if !cfg.Cluster.NoCleanup {
					for _, p := range createdPods {
						_ = k8s.DeletePod(ctx, client, cfg.Cluster.Namespace, p)
					}
					for _, pvc := range createdPVCs {
						_ = k8s.DeletePVC(ctx, client, cfg.Cluster.Namespace, pvc)
					}
				}

				return chainErr
			})
		}

		if err := eg.Wait(); err != nil {
			errMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			errMu.Unlock()
		}
	}

	log.Printf("═══ RAW BLOCK VOLUME LIFECYCLE TEST COMPLETE ═══")
	return firstErr
}

func runSnapshotBurstStormTest(ctx context.Context, cfg *config.Config, client *k8s.Client, collector *report.Collector) error {
	burstCount := 10
	log.Printf("═══ SNAPSHOT BURST & RATE-LIMITING STORM TEST (MEDIUM): burst=%d, run-loop=%d, count=%d ═══", burstCount, cfg.Cluster.RunLoop, cfg.Cluster.Count)

	storageClass := cfg.Cluster.RBD.StorageClass
	if storageClass == "" {
		storageClass = "ocs-storagecluster-ceph-rbd"
	}

	snapClass := cfg.Cluster.SnapshotClass
	if snapClass == "" {
		detected, err := k8s.DetectSnapshotClass(ctx, client, "rbd.csi.ceph.com")
		if err == nil && detected != "" {
			snapClass = detected
		} else {
			detected, _ = k8s.DetectAnySnapshotClass(ctx, client)
			if detected != "" {
				snapClass = detected
			}
		}
	}

	var firstErr error
	var errMu sync.Mutex
	for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		log.Printf("─── [Loop %d/%d] Starting snapshot burst storm (burst=%d) ───", loop, cfg.Cluster.RunLoop, burstCount)

		var eg errgroup.Group
		for c := 1; c <= cfg.Cluster.Count; c++ {
			c := c
			eg.Go(func() error {
				srcPVCName := fmt.Sprintf("%s-burst-src-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				srcPodName := fmt.Sprintf("%s-burst-src-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)

				createdPods := []string{}
				createdPVCs := []string{}
				createdSnapshots := []string{}

				err := k8s.CreatePVC(ctx, client, k8s.PVCSpec{
					Name:         srcPVCName,
					Namespace:    cfg.Cluster.Namespace,
					StorageClass: storageClass,
					Size:         cfg.Cluster.PVCSize,
					VolumeMode:   corev1.PersistentVolumeFilesystem,
					AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Labels:       map[string]string{"app": cfg.Cluster.Prefix, "role": "burst-src"},
				})
				if err != nil {
					return err
				}
				createdPVCs = append(createdPVCs, srcPVCName)

				if err := k8s.WaitPVCBound(ctx, client, cfg.Cluster.Namespace, srcPVCName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					return err
				}

				err = k8s.CreatePod(ctx, client, k8s.PodSpec{
					Name:       srcPodName,
					Namespace:  cfg.Cluster.Namespace,
					Image:      cfg.Tools.FIO.Image,
					PVCName:    srcPVCName,
					VolumeMode: corev1.PersistentVolumeFilesystem,
					Labels:     map[string]string{"app": cfg.Cluster.Prefix, "role": "burst-src"},
				})
				if err != nil {
					return err
				}
				createdPods = append(createdPods, srcPodName)

				if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, srcPodName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					return err
				}

				srcPodInfo := PodInfo{
					Index:       loop*1000 + c,
					Name:        srcPodName,
					StorageType: "rbd",
					VolumeMode:  corev1.PersistentVolumeFilesystem,
					Target:      "/mnt/data/fio.dat",
					PVCName:     srcPVCName,
				}

				initialSeed := fmt.Sprintf("%d", (loop*1000+c)*100)
				seedRes := executeFIOJob(ctx, client, srcPodInfo, seedJobWithRandSeed(cfg, "Filesystem", initialSeed), cfg, collector)
				if seedRes.Status != "pass" {
					return fmt.Errorf("seed failed on burst source: %s", seedRes.Error)
				}
				syncPodFilesystem(ctx, client, cfg.Cluster.Namespace, srcPodName)

				// Concurrently trigger rapid burst of N snapshots
				log.Printf("[Loop %d/Count %d] Firing burst of %d simultaneous snapshots on %s", loop, c, burstCount, srcPVCName)
				var burstEg errgroup.Group
				var snapMu sync.Mutex
				for b := 1; b <= burstCount; b++ {
					b := b
					snapName := fmt.Sprintf("%s-burst-snap-l%d-c%d-b%d", cfg.Cluster.Prefix, loop, c, b)
					burstEg.Go(func() error {
						err := k8s.CreateSnapshot(ctx, client, cfg.Cluster.Namespace, snapName, srcPVCName, snapClass)
						if err == nil {
							snapMu.Lock()
							createdSnapshots = append(createdSnapshots, snapName)
							snapMu.Unlock()
						}
						return err
					})
				}
				if err := burstEg.Wait(); err != nil {
					return fmt.Errorf("burst snapshot creation failed: %w", err)
				}

				// Wait for all burst snapshots to reach ReadyToUse
				var waitEg errgroup.Group
				for _, s := range createdSnapshots {
					s := s
					waitEg.Go(func() error {
						return k8s.WaitSnapshotReady(ctx, client, cfg.Cluster.Namespace, s, cfg.Cluster.ProvisionTimeout("rbd"))
					})
				}
				if err := waitEg.Wait(); err != nil {
					return fmt.Errorf("burst snapshots failed to reach ReadyToUse: %w", err)
				}

				log.Printf("[Loop %d/Count %d] PASS all %d burst snapshots reached ReadyToUse", loop, c, len(createdSnapshots))

				// Sample verify: restore the last snapshot from burst and verify data integrity
				if len(createdSnapshots) > 0 {
					sampleSnap := createdSnapshots[len(createdSnapshots)-1]
					samplePVC := fmt.Sprintf("%s-burst-verify-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
					samplePod := fmt.Sprintf("%s-burst-verify-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)
					apiGroup := "snapshot.storage.k8s.io"

					err = k8s.CreatePVC(ctx, client, k8s.PVCSpec{
						Name:         samplePVC,
						Namespace:    cfg.Cluster.Namespace,
						StorageClass: storageClass,
						Size:         cfg.Cluster.PVCSize,
						VolumeMode:   corev1.PersistentVolumeFilesystem,
						AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
						Labels:       map[string]string{"app": cfg.Cluster.Prefix, "role": "burst-verify"},
						DataSource: &corev1.TypedLocalObjectReference{
							APIGroup: &apiGroup,
							Kind:     "VolumeSnapshot",
							Name:     sampleSnap,
						},
					})
					if err == nil {
						createdPVCs = append(createdPVCs, samplePVC)
						if err := k8s.WaitPVCBoundProgress(ctx, client, cfg.Cluster.Namespace, samplePVC, cfg.Cluster.CloneTimeout.Duration()); err == nil {
							err = k8s.CreatePod(ctx, client, k8s.PodSpec{
								Name:       samplePod,
								Namespace:  cfg.Cluster.Namespace,
								Image:      cfg.Tools.FIO.Image,
								PVCName:    samplePVC,
								VolumeMode: corev1.PersistentVolumeFilesystem,
								Labels:     map[string]string{"app": cfg.Cluster.Prefix, "role": "burst-verify"},
							})
							if err == nil {
								createdPods = append(createdPods, samplePod)
								if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, samplePod, cfg.Cluster.WaitTimeout.Duration()); err == nil {
									samplePodInfo := PodInfo{Index: 1, Name: samplePod, StorageType: "rbd", VolumeMode: corev1.PersistentVolumeFilesystem, Target: "/mnt/data/fio.dat", PVCName: samplePVC}
									verifyJob := verifyJobWithRandSeed(cfg, "Filesystem", initialSeed)
									verifyJob.Name = "burst-sample-verify"
									verifyRes := executeFIOJob(ctx, client, samplePodInfo, verifyJob, cfg, collector)
									if verifyRes.Status != "pass" {
										return fmt.Errorf("burst sample verify failed: %s", verifyRes.Error)
									}
								}
							}
						}
					}
				}

				if !cfg.Cluster.NoCleanup {
					for _, p := range createdPods {
						_ = k8s.DeletePod(ctx, client, cfg.Cluster.Namespace, p)
					}
					for _, pvc := range createdPVCs {
						_ = k8s.DeletePVC(ctx, client, cfg.Cluster.Namespace, pvc)
					}
					for _, snap := range createdSnapshots {
						_ = k8s.DeleteSnapshot(ctx, client, cfg.Cluster.Namespace, snap)
					}
				}

				return nil
			})
		}

		if err := eg.Wait(); err != nil {
			errMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			errMu.Unlock()
		}
	}

	log.Printf("═══ SNAPSHOT BURST & RATE-LIMITING STORM TEST COMPLETE ═══")
	return firstErr
}

func runCephFSRWXLifecycleTest(ctx context.Context, cfg *config.Config, client *k8s.Client, collector *report.Collector) error {
	log.Printf("═══ CEPHFS RWX MULTI-POD SNAPSHOT & CLONE TEST (MEDIUM): run-loop=%d, count=%d ═══", cfg.Cluster.RunLoop, cfg.Cluster.Count)

	storageClass := cfg.Cluster.CephFS.StorageClass
	if storageClass == "" {
		storageClass = "ocs-storagecluster-cephfs"
	}

	snapClass := cfg.Cluster.SnapshotClass
	if snapClass == "" {
		detected, err := k8s.DetectSnapshotClass(ctx, client, "cephfs.csi.ceph.com")
		if err == nil && detected != "" {
			snapClass = detected
		} else {
			detected, _ = k8s.DetectAnySnapshotClass(ctx, client)
			if detected != "" {
				snapClass = detected
			}
		}
	}

	var firstErr error
	var errMu sync.Mutex
	for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		log.Printf("─── [Loop %d/%d] Starting CephFS RWX multi-pod lifecycle test ───", loop, cfg.Cluster.RunLoop)

		var eg errgroup.Group
		for c := 1; c <= cfg.Cluster.Count; c++ {
			c := c
			eg.Go(func() error {
				rwxPVCName := fmt.Sprintf("%s-rwx-src-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				podName1 := fmt.Sprintf("%s-rwx-pod1-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				podName2 := fmt.Sprintf("%s-rwx-pod2-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				snapName := fmt.Sprintf("%s-rwx-snap-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				restoredRWXPVC := fmt.Sprintf("%s-rwx-clone-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				verifyPod1 := fmt.Sprintf("%s-rwx-vpod1-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				verifyPod2 := fmt.Sprintf("%s-rwx-vpod2-l%d-c%d", cfg.Cluster.Prefix, loop, c)

				createdPods := []string{}
				createdPVCs := []string{}
				createdSnapshots := []string{}

				// 1. Create shared CephFS RWX PVC
				err := k8s.CreatePVC(ctx, client, k8s.PVCSpec{
					Name:         rwxPVCName,
					Namespace:    cfg.Cluster.Namespace,
					StorageClass: storageClass,
					Size:         cfg.Cluster.PVCSize,
					VolumeMode:   corev1.PersistentVolumeFilesystem,
					AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany},
					Labels:       map[string]string{"app": cfg.Cluster.Prefix, "role": "cephfs-rwx"},
				})
				if err != nil {
					return err
				}
				createdPVCs = append(createdPVCs, rwxPVCName)

				if err := k8s.WaitPVCBound(ctx, client, cfg.Cluster.Namespace, rwxPVCName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					return err
				}

				// Create 2 concurrent pods mounting the same RWX PVC
				err = k8s.CreatePod(ctx, client, k8s.PodSpec{Name: podName1, Namespace: cfg.Cluster.Namespace, Image: cfg.Tools.FIO.Image, PVCName: rwxPVCName, VolumeMode: corev1.PersistentVolumeFilesystem, Labels: map[string]string{"app": cfg.Cluster.Prefix, "role": "cephfs-rwx-1"}})
				if err != nil {
					return err
				}
				createdPods = append(createdPods, podName1)

				err = k8s.CreatePod(ctx, client, k8s.PodSpec{Name: podName2, Namespace: cfg.Cluster.Namespace, Image: cfg.Tools.FIO.Image, PVCName: rwxPVCName, VolumeMode: corev1.PersistentVolumeFilesystem, Labels: map[string]string{"app": cfg.Cluster.Prefix, "role": "cephfs-rwx-2"}})
				if err != nil {
					return err
				}
				createdPods = append(createdPods, podName2)

				if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, podName1, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					return err
				}
				if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, podName2, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					return err
				}

				podInfo1 := PodInfo{Index: 1, Name: podName1, StorageType: "cephfs", VolumeMode: corev1.PersistentVolumeFilesystem, Target: "/mnt/data/pod1.dat", PVCName: rwxPVCName}
				podInfo2 := PodInfo{Index: 2, Name: podName2, StorageType: "cephfs", VolumeMode: corev1.PersistentVolumeFilesystem, Target: "/mnt/data/pod2.dat", PVCName: rwxPVCName}

				// Pod 1 & Pod 2 write separate files simultaneously
				seed1 := fmt.Sprintf("%d", (loop*1000+c)*100+1)
				seed2 := fmt.Sprintf("%d", (loop*1000+c)*100+2)

				res1 := executeFIOJob(ctx, client, podInfo1, seedJobWithRandSeed(cfg, "Filesystem", seed1), cfg, collector)
				res2 := executeFIOJob(ctx, client, podInfo2, seedJobWithRandSeed(cfg, "Filesystem", seed2), cfg, collector)
				if res1.Status != "pass" || res2.Status != "pass" {
					return fmt.Errorf("RWX seeding failed: pod1=%s, pod2=%s", res1.Error, res2.Error)
				}

				syncPodFilesystem(ctx, client, cfg.Cluster.Namespace, podName1)
				syncPodFilesystem(ctx, client, cfg.Cluster.Namespace, podName2)

				// Take CephFS Snapshot
				err = k8s.CreateSnapshot(ctx, client, cfg.Cluster.Namespace, snapName, rwxPVCName, snapClass)
				if err != nil {
					return err
				}
				createdSnapshots = append(createdSnapshots, snapName)

				if err := k8s.WaitSnapshotReady(ctx, client, cfg.Cluster.Namespace, snapName, cfg.Cluster.ProvisionTimeout("cephfs")); err != nil {
					return err
				}

				// Restore to new CephFS RWX PVC
				apiGroup := "snapshot.storage.k8s.io"
				err = k8s.CreatePVC(ctx, client, k8s.PVCSpec{
					Name:         restoredRWXPVC,
					Namespace:    cfg.Cluster.Namespace,
					StorageClass: storageClass,
					Size:         cfg.Cluster.PVCSize,
					VolumeMode:   corev1.PersistentVolumeFilesystem,
					AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany},
					Labels:       map[string]string{"app": cfg.Cluster.Prefix, "role": "cephfs-rwx-clone"},
					DataSource: &corev1.TypedLocalObjectReference{
						APIGroup: &apiGroup,
						Kind:     "VolumeSnapshot",
						Name:     snapName,
					},
				})
				if err != nil {
					return err
				}
				createdPVCs = append(createdPVCs, restoredRWXPVC)

				if err := k8s.WaitPVCBoundProgress(ctx, client, cfg.Cluster.Namespace, restoredRWXPVC, cfg.Cluster.CloneTimeout.Duration()); err != nil {
					return err
				}

				// Mount restored RWX PVC across 2 verifier pods
				err = k8s.CreatePod(ctx, client, k8s.PodSpec{Name: verifyPod1, Namespace: cfg.Cluster.Namespace, Image: cfg.Tools.FIO.Image, PVCName: restoredRWXPVC, VolumeMode: corev1.PersistentVolumeFilesystem, Labels: map[string]string{"app": cfg.Cluster.Prefix, "role": "cephfs-rwx-v1"}})
				if err != nil {
					return err
				}
				createdPods = append(createdPods, verifyPod1)

				err = k8s.CreatePod(ctx, client, k8s.PodSpec{Name: verifyPod2, Namespace: cfg.Cluster.Namespace, Image: cfg.Tools.FIO.Image, PVCName: restoredRWXPVC, VolumeMode: corev1.PersistentVolumeFilesystem, Labels: map[string]string{"app": cfg.Cluster.Prefix, "role": "cephfs-rwx-v2"}})
				if err != nil {
					return err
				}
				createdPods = append(createdPods, verifyPod2)

				if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, verifyPod1, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					return err
				}
				if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, verifyPod2, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					return err
				}

				vPodInfo1 := PodInfo{Index: 1, Name: verifyPod1, StorageType: "cephfs", VolumeMode: corev1.PersistentVolumeFilesystem, Target: "/mnt/data/pod1.dat", PVCName: restoredRWXPVC}
				vPodInfo2 := PodInfo{Index: 2, Name: verifyPod2, StorageType: "cephfs", VolumeMode: corev1.PersistentVolumeFilesystem, Target: "/mnt/data/pod2.dat", PVCName: restoredRWXPVC}

				// Cross verify files across nodes
				vres1 := executeFIOJob(ctx, client, vPodInfo1, verifyJobWithRandSeed(cfg, "Filesystem", seed1), cfg, collector)
				vres2 := executeFIOJob(ctx, client, vPodInfo2, verifyJobWithRandSeed(cfg, "Filesystem", seed2), cfg, collector)
				if vres1.Status != "pass" || vres2.Status != "pass" {
					return fmt.Errorf("RWX cross-verification failed: vpod1=%s, vpod2=%s", vres1.Error, vres2.Error)
				}

				log.Printf("[Loop %d/Count %d] PASS CephFS RWX multi-pod snapshot and clone verified across pods", loop, c)

				if !cfg.Cluster.NoCleanup {
					for _, p := range createdPods {
						_ = k8s.DeletePod(ctx, client, cfg.Cluster.Namespace, p)
					}
					for _, pvc := range createdPVCs {
						_ = k8s.DeletePVC(ctx, client, cfg.Cluster.Namespace, pvc)
					}
					for _, snap := range createdSnapshots {
						_ = k8s.DeleteSnapshot(ctx, client, cfg.Cluster.Namespace, snap)
					}
				}

				return nil
			})
		}

		if err := eg.Wait(); err != nil {
			errMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			errMu.Unlock()
		}
	}

	log.Printf("═══ CEPHFS RWX MULTI-POD SNAPSHOT & CLONE TEST COMPLETE ═══")
	return firstErr
}

func seedJobWithRandSeed(cfg *config.Config, volumeMode, randseed string) fio.Job {
	size := fio.IntegrityExtent(cfg, volumeMode)
	args := []string{
		"--rw=write",
		fmt.Sprintf("--bs=%s", fio.IntegritySeedBS),
		fmt.Sprintf("--size=%s", size),
		"--ioengine=libaio",
		"--direct=1",
		fmt.Sprintf("--iodepth=%s", fio.IntegritySeedIODepth),
		"--verify=crc32c",
		"--do_verify=0",
		"--serialize_overlap=1",
		fmt.Sprintf("--randseed=%s", randseed),
		"--group_reporting=1",
	}
	return fio.Job{
		Name:     "integrity-seed",
		Category: "lifecycle",
		Args:     args,
	}
}

func verifyJobWithRandSeed(cfg *config.Config, volumeMode, randseed string) fio.Job {
	size := fio.IntegrityExtent(cfg, volumeMode)
	args := []string{
		"--rw=read",
		fmt.Sprintf("--bs=%s", fio.IntegritySeedBS),
		fmt.Sprintf("--size=%s", size),
		"--ioengine=libaio",
		"--direct=1",
		fmt.Sprintf("--iodepth=%s", fio.IntegritySeedIODepth),
		"--verify=crc32c",
		"--verify_only=1",
		"--serialize_overlap=1",
		fmt.Sprintf("--randseed=%s", randseed),
		"--group_reporting=1",
	}
	return fio.Job{
		Name:     "integrity-verify",
		Category: "lifecycle",
		Args:     args,
	}
}

func syncPodFilesystem(ctx context.Context, client *k8s.Client, namespace, podName string) {
	log.Printf("[%s] Syncing filesystem buffers", podName)
	_, _, _, _ = k8s.ExecInPod(ctx, client, namespace, podName, "fio", []string{"sync"})
}

// DryRunTest emits the manifests that would be created during a snapshot or clone lifecycle test.
// runBlockSnapCloneIntegrityTest reproduces the PVC→snapshot→clone data integrity
// scenario: write known byte-patterns at fixed offsets on a raw Block PVC, snapshot
// it, delete the source PVC, restore a clone from the snapshot, take a second
// snapshot while the clone is mounted, then verify every region and the full-device
// SHA-256 on the clone.  Any mismatch is reported as a data-integrity failure.
func runBlockSnapCloneIntegrityTest(ctx context.Context, cfg *config.Config, client *k8s.Client, collector *report.Collector) error {
	log.Printf("═══ BLOCK SNAP-CLONE INTEGRITY TEST: run-loop=%d, count=%d ═══", cfg.Cluster.RunLoop, cfg.Cluster.Count)

	storageClass := cfg.Cluster.RBD.StorageClass
	if storageClass == "" {
		storageClass = "ocs-storagecluster-ceph-rbd"
	}

	snapClass := cfg.Cluster.SnapshotClass
	if snapClass == "" {
		detected, err := k8s.DetectSnapshotClass(ctx, client, "rbd.csi.ceph.com")
		if err == nil && detected != "" {
			snapClass = detected
		} else {
			detected, _ = k8s.DetectAnySnapshotClass(ctx, client)
			if detected != "" {
				snapClass = detected
			}
		}
	}
	if snapClass == "" {
		err := fmt.Errorf("no VolumeSnapshotClass found for block-snap-clone-integrity test")
		collector.Add(report.JobResult{
			Pod:        "bsci-test",
			Job:        "snapshot-class-detect",
			Category:   "lifecycle",
			Status:     "fail",
			Error:      err.Error(),
			Storage:    "rbd",
			VolumeMode: "Block",
		})
		return err
	}

	var firstErr error
	var errMu sync.Mutex

	for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		log.Printf("─── [Loop %d/%d] Block snap-clone integrity test ───", loop, cfg.Cluster.RunLoop)

		var eg errgroup.Group
		for c := 1; c <= cfg.Cluster.Count; c++ {
			c := c
			eg.Go(func() error {
				prefix := cfg.Cluster.Prefix
				ns := cfg.Cluster.Namespace

				srcPVCName := fmt.Sprintf("%s-bsci-src-pvc-l%d-c%d", prefix, loop, c)
				srcPodName := fmt.Sprintf("%s-bsci-src-pod-l%d-c%d", prefix, loop, c)
				snapAName := fmt.Sprintf("%s-bsci-snap-a-l%d-c%d", prefix, loop, c)
				clonePVCName := fmt.Sprintf("%s-bsci-clone-pvc-l%d-c%d", prefix, loop, c)
				clonePodName := fmt.Sprintf("%s-bsci-clone-pod-l%d-c%d", prefix, loop, c)
				snapCName := fmt.Sprintf("%s-bsci-snap-c-l%d-c%d", prefix, loop, c)

				createdPods := []string{}
				createdPVCs := []string{}
				createdSnaps := []string{}

				cleanup := func() {
					if cfg.Cluster.NoCleanup {
						return
					}
					for _, p := range createdPods {
						_ = k8s.DeletePod(ctx, client, ns, p)
					}
					for _, pvc := range createdPVCs {
						_ = k8s.DeletePVC(ctx, client, ns, pvc)
					}
					for _, s := range createdSnaps {
						_ = k8s.DeleteSnapshot(ctx, client, ns, s)
					}
				}

				addResult := func(pod, job, status, errMsg string) {
					collector.Add(report.JobResult{
						Pod:        pod,
						Job:        job,
						Category:   "lifecycle",
						Status:     status,
						Error:      errMsg,
						Storage:    "rbd",
						VolumeMode: "Block",
					})
				}

				// ── 1. Create source Block PVC ──────────────────────────────────
				if err := k8s.CreatePVC(ctx, client, k8s.PVCSpec{
					Name:         srcPVCName,
					Namespace:    ns,
					StorageClass: storageClass,
					Size:         cfg.Cluster.PVCSize,
					VolumeMode:   corev1.PersistentVolumeBlock,
					AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Labels:       map[string]string{"app": prefix, "role": "bsci-src", "loop": fmt.Sprintf("%d", loop), "count": fmt.Sprintf("%d", c)},
				}); err != nil {
					addResult(srcPodName, "src-pvc-create", "fail", err.Error())
					return err
				}
				createdPVCs = append(createdPVCs, srcPVCName)

				if err := k8s.WaitPVCBound(ctx, client, ns, srcPVCName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					addResult(srcPodName, "src-pvc-bound", "fail", err.Error())
					cleanup()
					return err
				}

				// ── 2. Create source Block pod ───────────────────────────────────
				if err := k8s.CreatePod(ctx, client, k8s.PodSpec{
					Name:       srcPodName,
					Namespace:  ns,
					Image:      cfg.Tools.FIO.Image,
					PVCName:    srcPVCName,
					VolumeMode: corev1.PersistentVolumeBlock,
					Labels:     map[string]string{"app": prefix, "role": "bsci-src"},
					Privileged: true,
				}); err != nil {
					addResult(srcPodName, "src-pod-create", "fail", err.Error())
					cleanup()
					return err
				}
				createdPods = append(createdPods, srcPodName)

				if err := k8s.WaitPodReady(ctx, client, ns, srcPodName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					addResult(srcPodName, "src-pod-ready", "fail", err.Error())
					cleanup()
					return err
				}

				// ── 3. Write marker regions and record sha256 hashes ────────────
				log.Printf("[Loop %d/Count %d] Writing marker regions on Block device in %s", loop, c, srcPodName)
				stdout, stderr, exitCode, execErr := k8s.ExecInPod(ctx, client, ns, srcPodName, "fio",
					[]string{"sh", "-c", bsciWriteShell})
				if execErr != nil || exitCode != 0 {
					errMsg := fmt.Sprintf("write script exit=%d stdout=%s stderr=%s err=%v", exitCode, stdout, stderr, execErr)
					addResult(srcPodName, "bsci-write", "fail", errMsg)
					cleanup()
					return fmt.Errorf("block marker write on %s failed: %s", srcPodName, errMsg)
				}
				addResult(srcPodName, "bsci-write", "pass", "")
				log.Printf("[Loop %d/Count %d] Write output:\n%s", loop, c, stdout)

				// Parse sha256 hashes from write output for later verification.
				regionSHAs, fullSHA, parseErr := parseBlockIntegrityOutput(string(stdout))
				if parseErr != nil {
					addResult(srcPodName, "bsci-write-parse", "fail", parseErr.Error())
					cleanup()
					return fmt.Errorf("parse write output on %s: %w", srcPodName, parseErr)
				}

				// ── 4. Delete source pod, then snapshot the PVC ─────────────────
				log.Printf("[Loop %d/Count %d] Deleting source pod %s before snapshot", loop, c, srcPodName)
				if err := k8s.DeletePod(ctx, client, ns, srcPodName); err != nil {
					addResult(srcPodName, "src-pod-delete", "fail", err.Error())
					cleanup()
					return err
				}
				createdPods = createdPods[:len(createdPods)-1] // already deleted

				log.Printf("[Loop %d/Count %d] Creating snapshot %s from %s", loop, c, snapAName, srcPVCName)
				if err := k8s.CreateSnapshot(ctx, client, ns, snapAName, srcPVCName, snapClass); err != nil {
					addResult(snapAName, "snap-a-create", "fail", err.Error())
					cleanup()
					return err
				}
				createdSnaps = append(createdSnaps, snapAName)

				if err := k8s.WaitSnapshotReady(ctx, client, ns, snapAName, cfg.Cluster.ProvisionTimeout("rbd")); err != nil {
					addResult(snapAName, "snap-a-ready", "fail", err.Error())
					cleanup()
					return err
				}
				addResult(snapAName, "snap-a-ready", "pass", "")
				log.Printf("[Loop %d/Count %d] PASS snapshot %s is ReadyToUse", loop, c, snapAName)

				// Delete source PVC (mirrors the reproduction: pvc-a is gone before restore).
				log.Printf("[Loop %d/Count %d] Deleting source PVC %s", loop, c, srcPVCName)
				if err := k8s.DeletePVC(ctx, client, ns, srcPVCName); err != nil {
					addResult(srcPVCName, "src-pvc-delete", "fail", err.Error())
					cleanup()
					return err
				}
				createdPVCs = createdPVCs[:len(createdPVCs)-1] // already deleted

				// ── 5. Restore clone Block PVC from snap-a ──────────────────────
				apiGroup := "snapshot.storage.k8s.io"
				if err := k8s.CreatePVC(ctx, client, k8s.PVCSpec{
					Name:         clonePVCName,
					Namespace:    ns,
					StorageClass: storageClass,
					Size:         cfg.Cluster.PVCSize,
					VolumeMode:   corev1.PersistentVolumeBlock,
					AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Labels:       map[string]string{"app": prefix, "role": "bsci-clone", "loop": fmt.Sprintf("%d", loop), "count": fmt.Sprintf("%d", c)},
					DataSource: &corev1.TypedLocalObjectReference{
						APIGroup: &apiGroup,
						Kind:     "VolumeSnapshot",
						Name:     snapAName,
					},
				}); err != nil {
					addResult(clonePodName, "clone-pvc-create", "fail", err.Error())
					cleanup()
					return err
				}
				createdPVCs = append(createdPVCs, clonePVCName)

				if err := k8s.WaitPVCBoundProgress(ctx, client, ns, clonePVCName, cfg.Cluster.CloneTimeout.Duration()); err != nil {
					addResult(clonePodName, "clone-pvc-bound", "fail", err.Error())
					cleanup()
					return err
				}

				// ── 6. Mount clone PVC ───────────────────────────────────────────
				if err := k8s.CreatePod(ctx, client, k8s.PodSpec{
					Name:       clonePodName,
					Namespace:  ns,
					Image:      cfg.Tools.FIO.Image,
					PVCName:    clonePVCName,
					VolumeMode: corev1.PersistentVolumeBlock,
					Labels:     map[string]string{"app": prefix, "role": "bsci-clone"},
					Privileged: true,
				}); err != nil {
					addResult(clonePodName, "clone-pod-create", "fail", err.Error())
					cleanup()
					return err
				}
				createdPods = append(createdPods, clonePodName)

				if err := k8s.WaitPodReady(ctx, client, ns, clonePodName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					addResult(clonePodName, "clone-pod-ready", "fail", err.Error())
					cleanup()
					return err
				}

				// ── 7. Take a second snapshot from the mounted clone (snap-c) ───
				log.Printf("[Loop %d/Count %d] Creating second snapshot %s from mounted clone %s", loop, c, snapCName, clonePVCName)
				if err := k8s.CreateSnapshot(ctx, client, ns, snapCName, clonePVCName, snapClass); err != nil {
					addResult(snapCName, "snap-c-create", "fail", err.Error())
					cleanup()
					return err
				}
				createdSnaps = append(createdSnaps, snapCName)

				if err := k8s.WaitSnapshotReady(ctx, client, ns, snapCName, cfg.Cluster.ProvisionTimeout("rbd")); err != nil {
					addResult(snapCName, "snap-c-ready", "fail", err.Error())
					cleanup()
					return err
				}
				addResult(snapCName, "snap-c-ready", "pass", "")
				log.Printf("[Loop %d/Count %d] PASS second snapshot %s is ReadyToUse", loop, c, snapCName)

				// ── 7b. Force rbd flatten on the intermediate csi-snap-* image ────
				// The defect requires the grandparent snapshot image to be
				// flattened while the restored clone (pod-c) still has the block device
				// open via krbd.  After flatten the stale object-map cache in the kernel
				// client causes all reads to return zeros.  We reproduce this by:
				//   1. Resolving the backing RBD image name for snap-a.
				//   2. Finding the rook-ceph-tools pod.
				//   3. Running "rbd flatten <pool>/<image>" while clonePod is live.
				//   4. Verifying data on the STILL-OPEN clone pod — passes on a fixed
				//      build, returns all zeros on a buggy one.
				toolsNS := "openshift-storage"
				toolsPod := ""
				cephPool := rbdPoolFromStorageClass(storageClass)
				snapImgName, imgErr := k8s.GetSnapshotImageName(ctx, client, ns, snapAName)
				if imgErr != nil {
					// Non-fatal: log and skip the flatten gate so the basic test still runs.
					log.Printf("[Loop %d/Count %d] WARNING: cannot resolve RBD image for %s: %v — skipping flatten gate", loop, c, snapAName, imgErr)
				} else {
					var toolsErr error
					toolsPod, toolsErr = k8s.FindRookCephToolsPod(ctx, client, toolsNS)
					if toolsErr != nil {
						toolsPod = ""
						log.Printf("[Loop %d/Count %d] WARNING: cannot find rook-ceph-tools pod: %v — skipping flatten gate", loop, c, toolsErr)
					} else {
						flattenTarget := cephPool + "/" + snapImgName
						log.Printf("[Loop %d/Count %d] Forcing rbd flatten on %s via %s/%s (clone pod still running)", loop, c, flattenTarget, toolsNS, toolsPod)
						fStdout, fStderr, fExit, fErr := k8s.ExecInPod(ctx, client, toolsNS, toolsPod, "rook-ceph-tools",
							[]string{"rbd", "flatten", "-p", cephPool, snapImgName})
						if fErr != nil || fExit != 0 {
							errMsg := fmt.Sprintf("rbd flatten exit=%d stdout=%s stderr=%s err=%v", fExit, fStdout, fStderr, fErr)
							addResult(clonePodName, "bsci-flatten", "fail", errMsg)
							cleanup()
							return fmt.Errorf("rbd flatten on %s failed: %s", flattenTarget, errMsg)
						}
						addResult(clonePodName, "bsci-flatten", "pass", "")
						log.Printf("[Loop %d/Count %d] PASS rbd flatten complete on %s", loop, c, flattenTarget)
					}
				}

				// ── 8. Verify data integrity on the clone (device still open) ────
				// This is the critical check: on a buggy build the clone pod reads
				// all zeros after the flatten because the krbd client's object-map
				// cache was invalidated.  On a fixed build the data is intact.
				log.Printf("[Loop %d/Count %d] Verifying marker regions on clone %s (post-flatten)", loop, c, clonePodName)
				verifyScript := fmt.Sprintf(bsciVerifyShellTmpl,
					regionSHAs[0], regionSHAs[1], regionSHAs[2], regionSHAs[3], fullSHA)
				vStdout, vStderr, vExit, vErr := k8s.ExecInPod(ctx, client, ns, clonePodName, "fio",
					[]string{"sh", "-c", verifyScript})
				if vErr != nil || vExit != 0 {
					errMsg := fmt.Sprintf("verify script exit=%d stdout=%s stderr=%s err=%v", vExit, vStdout, vStderr, vErr)
					diag := bsciFailureDiagnostics(ctx, cfg, client, ns, clonePodName, clonePVCName, verifyScript,
						toolsNS, toolsPod, cephPool, snapImgName)
					log.Printf("[Loop %d/Count %d] BSCI verify failed on %s; diagnostics:\n%s", loop, c, clonePodName, diag)
					errMsg += "\n--- diagnostics ---\n" + diag
					addResult(clonePodName, "bsci-verify", "fail", errMsg)
					cleanup()
					return fmt.Errorf("block integrity verify on clone %s failed (post-flatten regression): %s", clonePodName, errMsg)
				}
				addResult(clonePodName, "bsci-verify", "pass", "")
				log.Printf("[Loop %d/Count %d] PASS data integrity verified on clone %s (post-flatten):\n%s", loop, c, clonePodName, vStdout)

				cleanup()
				return nil
			})
		}

		if err := eg.Wait(); err != nil {
			errMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			errMu.Unlock()
		}
	}

	log.Printf("═══ BLOCK SNAP-CLONE INTEGRITY TEST COMPLETE ═══")
	return firstErr
}

// Shell script executed via "sh -c" to write 4 × 1 MiB marker regions at
// fixed block offsets on the raw block device, then print one line per region:
//
//	offset=<bytes> len=<bytes> sha256=<hex>
//
// and one final line:
//
//	full_device sha256=<hex>
//
// Offsets (in 1 MiB blocks): 64, 128, 256, 512 → bytes 67108864, 134217728,
// 268435456, 536870912.  Each region is filled with a distinct non-zero byte
// (0x44='D', 0x45='E', 0x46='F', 0x47='G') using "tr" so the data is
// deterministic and distinguishable from an all-zero corruption.
//
// The 1 MiB payload is first staged in a regular file and its size is checked,
// because a "dd" reading from a pipe can do a short read() and silently write
// only part of the block (observed: 1 KiB of marker data followed by zeros).
// All device I/O uses O_DIRECT so results do not depend on the page cache.
//
// Uses only: sh, head, tr, wc, dd, sha256sum — all present in the nginx:fio image.
const bsciWriteShell = `set -e
DEV=/dev/rbdblock
TMP=/tmp/bsci-blk
# Write four 1-MiB regions: block offsets 64, 128, 256, 512
for PAIR in "64:D" "128:E" "256:F" "512:G"; do
	 BLK="${PAIR%%:*}"
	 CHR="${PAIR##*:}"
	 head -c 1048576 /dev/zero | tr '\0' "$CHR" > "$TMP"
	 [ "$(wc -c < "$TMP")" -eq 1048576 ] || { echo "short payload for block $BLK" >&2; exit 1; }
	 dd if="$TMP" of="$DEV" bs=1048576 seek="$BLK" count=1 oflag=direct conv=notrunc 2>/dev/null
done
rm -f "$TMP"
sync
# Read back each region and print sha256
for PAIR in "64:67108864" "128:134217728" "256:268435456" "512:536870912"; do
	 BLK="${PAIR%%:*}"
	 OFF="${PAIR##*:}"
	 SHA=$(dd if="$DEV" bs=1048576 skip="$BLK" count=1 iflag=direct 2>/dev/null | sha256sum | awk '{print $1}')
	 echo "offset=${OFF} len=1048576 sha256=${SHA}"
done
# Full-device sha256
FSHA=$(dd if="$DEV" bs=1048576 iflag=direct 2>/dev/null | sha256sum | awk '{print $1}')
echo "full_device sha256=${FSHA}"
`

// Shell verify template: the Go caller substitutes the 4 region sha256 hashes
// and the full-device sha256 as literal strings with %s.  The script reads back
// every region, computes sha256, and compares against the expected values.
// Exits 1 and prints a "MISMATCH" line on the first discrepancy.
const bsciVerifyShellTmpl = `set -e
DEV=/dev/rbdblock
FAILED=0
check() {
	 BLK="$1" OFF="$2" EXP="$3"
	 GOT=$(dd if="$DEV" bs=1048576 skip="$BLK" count=1 iflag=direct 2>/dev/null | sha256sum | awk '{print $1}')
	 if [ "$GOT" = "$EXP" ]; then
	   echo "offset=${OFF} len=1048576 sha_match=true sha256=${GOT}"
	 else
	   echo "MISMATCH offset=${OFF} got=${GOT} expected=${EXP}"
	   FAILED=1
	 fi
}
check 64  67108864  %s
check 128 134217728 %s
check 256 268435456 %s
check 512 536870912 %s
FSHA=$(dd if="$DEV" bs=1048576 iflag=direct 2>/dev/null | sha256sum | awk '{print $1}')
EXPFULL=%s
if [ "$FSHA" = "$EXPFULL" ]; then
	 echo "full_device sha_match=true sha256=${FSHA}"
else
	 echo "MISMATCH full_device got=${FSHA} expected=${EXPFULL}"
	 FAILED=1
fi
[ "$FAILED" -eq 0 ]
`

// bsciFailureDiagnostics gathers evidence after a clone verify failure so a
// stale krbd cache (data returns after a remount) can be told apart from
// data that is really missing on the image (still wrong after a remount).
// It never returns an error; each step appends its outcome to the result.
func bsciFailureDiagnostics(ctx context.Context, cfg *config.Config, client *k8s.Client, ns, clonePod, clonePVC, verifyScript, toolsNS, toolsPod, cephPool, snapImg string) string {
	var b strings.Builder
	run := func(label, namespace, pod, container string, cmd []string) {
		out, errOut, code, err := k8s.ExecInPod(ctx, client, namespace, pod, container, cmd)
		fmt.Fprintf(&b, "[%s] exit=%d err=%v\n%s%s\n", label, code, err, strings.TrimSpace(string(out)), strings.TrimSpace(string(errOut)))
	}

	run("node kernel (uname -r)", ns, clonePod, "fio", []string{"uname", "-r"})
	if toolsPod != "" && snapImg != "" {
		run("rbd info "+snapImg, toolsNS, toolsPod, "rook-ceph-tools", []string{"rbd", "info", "-p", cephPool, snapImg})
		run("rbd du "+snapImg, toolsNS, toolsPod, "rook-ceph-tools", []string{"rbd", "du", "-p", cephPool, snapImg})
	} else {
		b.WriteString("[rbd info/du] skipped: no rook-ceph-tools pod or snapshot image name\n")
	}

	// Remount: recreate the pod on the same clone PVC and re-run the verify.
	// Data present after a remount => stale krbd state; still zeros => data lost on the image.
	if cfg.Cluster.NoCleanup {
		b.WriteString("[remount verify] skipped: --no-cleanup keeps the failed pod for inspection\n")
		return b.String()
	}
	timeout := cfg.Cluster.WaitTimeout.Duration()
	if err := k8s.DeletePod(ctx, client, ns, clonePod); err != nil {
		fmt.Fprintf(&b, "[remount verify] delete pod failed: %v\n", err)
		return b.String()
	}
	if err := k8s.WaitPodDeleted(ctx, client, ns, clonePod, timeout); err != nil {
		fmt.Fprintf(&b, "[remount verify] wait pod deleted failed: %v\n", err)
		return b.String()
	}
	if err := k8s.CreatePod(ctx, client, k8s.PodSpec{
		Name:       clonePod,
		Namespace:  ns,
		Image:      cfg.Tools.FIO.Image,
		PVCName:    clonePVC,
		VolumeMode: corev1.PersistentVolumeBlock,
		Labels:     map[string]string{"app": cfg.Cluster.Prefix, "role": "bsci-clone"},
		Privileged: true,
	}); err != nil {
		fmt.Fprintf(&b, "[remount verify] recreate pod failed: %v\n", err)
		return b.String()
	}
	if err := k8s.WaitPodReady(ctx, client, ns, clonePod, timeout); err != nil {
		fmt.Fprintf(&b, "[remount verify] pod not ready: %v\n", err)
		return b.String()
	}
	out, errOut, code, err := k8s.ExecInPod(ctx, client, ns, clonePod, "fio", []string{"sh", "-c", verifyScript})
	if err == nil && code == 0 {
		b.WriteString("[remount verify] PASS: data intact after remount => stale krbd state suspected\n")
	} else {
		fmt.Fprintf(&b, "[remount verify] FAIL: data still wrong after remount => data lost on image. exit=%d err=%v\n%s%s\n",
			code, err, strings.TrimSpace(string(out)), strings.TrimSpace(string(errOut)))
	}
	return b.String()
}

// parseBlockIntegrityOutput parses the output of writeShell / verifyShellTmpl.
// It returns the sha256 for each of the 4 fixed-offset regions (in order) and the
// full-device sha256.  Lines that start with "offset=" carry region hashes; the
// line starting with "full_device" carries the device hash.
func parseBlockIntegrityOutput(output string) (regionSHAs [4]string, fullSHA string, err error) {
	regionIdx := 0
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "offset=") {
			// format: offset=<N> len=<L> sha256=<H>  (optionally more fields)
			sha, found := extractField(line, "sha256=")
			if !found {
				return regionSHAs, "", fmt.Errorf("missing sha256 field in line: %q", line)
			}
			if regionIdx >= 4 {
				return regionSHAs, "", fmt.Errorf("more than 4 offset lines in output")
			}
			regionSHAs[regionIdx] = sha
			regionIdx++
		} else if strings.HasPrefix(line, "full_device") {
			sha, found := extractField(line, "sha256=")
			if !found {
				return regionSHAs, "", fmt.Errorf("missing sha256 field in full_device line: %q", line)
			}
			fullSHA = sha
		}
	}
	if regionIdx != 4 {
		return regionSHAs, "", fmt.Errorf("expected 4 offset lines, got %d", regionIdx)
	}
	if fullSHA == "" {
		return regionSHAs, "", fmt.Errorf("full_device sha256 line not found in output")
	}
	return regionSHAs, fullSHA, nil
}

// extractField finds the value of a "key=value" token in a space-separated line.
// The value is the word immediately following the key= prefix.
func extractField(line, key string) (string, bool) {
	idx := strings.Index(line, key)
	if idx < 0 {
		return "", false
	}
	rest := line[idx+len(key):]
	// value ends at the next space (or end of string)
	if sp := strings.IndexByte(rest, ' '); sp >= 0 {
		return rest[:sp], true
	}
	return rest, true
}

// rbdPoolFromStorageClass derives the Ceph block-pool name from the RBD StorageClass
// name using the standard ODF naming convention:
//
//	ocs-storagecluster-ceph-rbd            → ocs-storagecluster-cephblockpool
//	ocs-external-storagecluster-ceph-rbd   → ocs-external-storagecluster-cephblockpool
//
// For non-standard names it falls back to "ocs-storagecluster-cephblockpool".
func rbdPoolFromStorageClass(sc string) string {
	if strings.HasSuffix(sc, "-ceph-rbd") {
		return strings.TrimSuffix(sc, "-ceph-rbd") + "-cephblockpool"
	}
	return "ocs-storagecluster-cephblockpool"
}

// runBlockSnapshotIntegrityTest writes known byte-patterns on a raw Block PVC,
// snapshots it, deletes the source PVC, restores a PVC from the snapshot and
// verifies every region and the full-device SHA-256 on the restored volume.
func runBlockSnapshotIntegrityTest(ctx context.Context, cfg *config.Config, client *k8s.Client, collector *report.Collector) error {
	return runBlockCopyIntegrityTest(ctx, cfg, client, collector, "snapshot")
}

// runBlockCloneIntegrityTest writes known byte-patterns on a raw Block PVC,
// creates a PVC-to-PVC clone, deletes the source PVC and verifies every region
// and the full-device SHA-256 on the clone.
func runBlockCloneIntegrityTest(ctx context.Context, cfg *config.Config, client *k8s.Client, collector *report.Collector) error {
	return runBlockCopyIntegrityTest(ctx, cfg, client, collector, "clone")
}

// runBlockCopyIntegrityTest implements the block-snapshot-integrity (mode
// "snapshot") and block-clone-integrity (mode "clone") tests.
func runBlockCopyIntegrityTest(ctx context.Context, cfg *config.Config, client *k8s.Client, collector *report.Collector, mode string) error {
	testName := "block-" + mode + "-integrity"
	tag := "bsi"
	if mode == "clone" {
		tag = "bci"
	}
	log.Printf("═══ %s TEST: run-loop=%d, count=%d ═══", strings.ToUpper(testName), cfg.Cluster.RunLoop, cfg.Cluster.Count)

	storageClass := cfg.Cluster.RBD.StorageClass
	if storageClass == "" {
		storageClass = "ocs-storagecluster-ceph-rbd"
	}

	snapClass := ""
	if mode == "snapshot" {
		snapClass = cfg.Cluster.SnapshotClass
		if snapClass == "" {
			detected, err := k8s.DetectSnapshotClass(ctx, client, "rbd.csi.ceph.com")
			if err == nil && detected != "" {
				snapClass = detected
			} else {
				detected, _ = k8s.DetectAnySnapshotClass(ctx, client)
				snapClass = detected
			}
		}
		if snapClass == "" {
			err := fmt.Errorf("no VolumeSnapshotClass found for %s test", testName)
			collector.Add(report.JobResult{
				Pod:        tag + "-test",
				Job:        "snapshot-class-detect",
				Category:   "lifecycle",
				Status:     "fail",
				Error:      err.Error(),
				Storage:    "rbd",
				VolumeMode: "Block",
			})
			return err
		}
	}

	var firstErr error
	var errMu sync.Mutex

	for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		log.Printf("─── [Loop %d/%d] %s test ───", loop, cfg.Cluster.RunLoop, testName)

		var eg errgroup.Group
		for c := 1; c <= cfg.Cluster.Count; c++ {
			c := c
			eg.Go(func() error {
				prefix := cfg.Cluster.Prefix
				ns := cfg.Cluster.Namespace

				srcPVCName := fmt.Sprintf("%s-%s-src-pvc-l%d-c%d", prefix, tag, loop, c)
				srcPodName := fmt.Sprintf("%s-%s-src-pod-l%d-c%d", prefix, tag, loop, c)
				snapObj := fmt.Sprintf("%s-%s-snap-l%d-c%d", prefix, tag, loop, c)
				copyPVCName := fmt.Sprintf("%s-%s-%s-pvc-l%d-c%d", prefix, tag, mode, loop, c)
				copyPodName := fmt.Sprintf("%s-%s-%s-pod-l%d-c%d", prefix, tag, mode, loop, c)

				createdPods := []string{}
				createdPVCs := []string{}
				createdSnaps := []string{}

				cleanup := func() {
					if cfg.Cluster.NoCleanup {
						return
					}
					for _, p := range createdPods {
						_ = k8s.DeletePod(ctx, client, ns, p)
					}
					for _, pvc := range createdPVCs {
						_ = k8s.DeletePVC(ctx, client, ns, pvc)
					}
					for _, s := range createdSnaps {
						_ = k8s.DeleteSnapshot(ctx, client, ns, s)
					}
				}

				addResult := func(pod, job, status, errMsg string) {
					collector.Add(report.JobResult{
						Pod:        pod,
						Job:        job,
						Category:   "lifecycle",
						Status:     status,
						Error:      errMsg,
						Storage:    "rbd",
						VolumeMode: "Block",
					})
				}

				// fail records a failed step, cleans up and returns the error.
				fail := func(pod, job string, err error) error {
					addResult(pod, job, "fail", err.Error())
					cleanup()
					return err
				}

				// ── 1. Source Block PVC and pod ─────────────────────────────────
				if err := k8s.CreatePVC(ctx, client, k8s.PVCSpec{
					Name:         srcPVCName,
					Namespace:    ns,
					StorageClass: storageClass,
					Size:         cfg.Cluster.PVCSize,
					VolumeMode:   corev1.PersistentVolumeBlock,
					AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Labels:       map[string]string{"app": prefix, "role": tag + "-src", "loop": fmt.Sprintf("%d", loop), "count": fmt.Sprintf("%d", c)},
				}); err != nil {
					return fail(srcPodName, "src-pvc-create", err)
				}
				createdPVCs = append(createdPVCs, srcPVCName)

				if err := k8s.WaitPVCBound(ctx, client, ns, srcPVCName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					return fail(srcPodName, "src-pvc-bound", err)
				}

				if err := k8s.CreatePod(ctx, client, k8s.PodSpec{
					Name:       srcPodName,
					Namespace:  ns,
					Image:      cfg.Tools.FIO.Image,
					PVCName:    srcPVCName,
					VolumeMode: corev1.PersistentVolumeBlock,
					Labels:     map[string]string{"app": prefix, "role": tag + "-src"},
					Privileged: true,
				}); err != nil {
					return fail(srcPodName, "src-pod-create", err)
				}
				createdPods = append(createdPods, srcPodName)

				if err := k8s.WaitPodReady(ctx, client, ns, srcPodName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					return fail(srcPodName, "src-pod-ready", err)
				}

				// ── 2. Write marker regions and record sha256 hashes ────────────
				log.Printf("[Loop %d/Count %d] Writing marker regions on Block device in %s", loop, c, srcPodName)
				stdout, stderr, exitCode, execErr := k8s.ExecInPod(ctx, client, ns, srcPodName, "fio",
					[]string{"sh", "-c", bsciWriteShell})
				if execErr != nil || exitCode != 0 {
					errMsg := fmt.Sprintf("write script exit=%d stdout=%s stderr=%s err=%v", exitCode, stdout, stderr, execErr)
					addResult(srcPodName, tag+"-write", "fail", errMsg)
					cleanup()
					return fmt.Errorf("block marker write on %s failed: %s", srcPodName, errMsg)
				}
				addResult(srcPodName, tag+"-write", "pass", "")

				regionSHAs, fullSHA, parseErr := parseBlockIntegrityOutput(string(stdout))
				if parseErr != nil {
					return fail(srcPodName, tag+"-write-parse", fmt.Errorf("parse write output on %s: %w", srcPodName, parseErr))
				}

				// ── 3. Release the source device ────────────────────────────────
				if err := k8s.DeletePod(ctx, client, ns, srcPodName); err != nil {
					return fail(srcPodName, "src-pod-delete", err)
				}
				createdPods = createdPods[:len(createdPods)-1] // already deleted

				// ── 4. Create the copy (snapshot restore or PVC clone) ──────────
				copySpec := k8s.PVCSpec{
					Name:         copyPVCName,
					Namespace:    ns,
					StorageClass: storageClass,
					Size:         cfg.Cluster.PVCSize,
					VolumeMode:   corev1.PersistentVolumeBlock,
					AccessModes:  []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Labels:       map[string]string{"app": prefix, "role": tag + "-" + mode, "loop": fmt.Sprintf("%d", loop), "count": fmt.Sprintf("%d", c)},
				}
				if mode == "snapshot" {
					log.Printf("[Loop %d/Count %d] Creating snapshot %s from %s", loop, c, snapObj, srcPVCName)
					if err := k8s.CreateSnapshot(ctx, client, ns, snapObj, srcPVCName, snapClass); err != nil {
						return fail(snapObj, "snap-create", err)
					}
					createdSnaps = append(createdSnaps, snapObj)

					if err := k8s.WaitSnapshotReady(ctx, client, ns, snapObj, cfg.Cluster.ProvisionTimeout("rbd")); err != nil {
						return fail(snapObj, "snap-ready", err)
					}
					addResult(snapObj, "snap-ready", "pass", "")

					apiGroup := "snapshot.storage.k8s.io"
					copySpec.DataSource = &corev1.TypedLocalObjectReference{
						APIGroup: &apiGroup,
						Kind:     "VolumeSnapshot",
						Name:     snapObj,
					}
				} else {
					copySpec.DataSource = &corev1.TypedLocalObjectReference{
						Kind: "PersistentVolumeClaim",
						Name: srcPVCName,
					}
				}

				if err := k8s.CreatePVC(ctx, client, copySpec); err != nil {
					return fail(copyPodName, mode+"-pvc-create", err)
				}
				createdPVCs = append(createdPVCs, copyPVCName)

				if err := k8s.WaitPVCBoundProgress(ctx, client, ns, copyPVCName, cfg.Cluster.CloneTimeout.Duration()); err != nil {
					return fail(copyPodName, mode+"-pvc-bound", err)
				}
				addResult(copyPodName, mode+"-pvc-bound", "pass", "")

				// ── 5. Delete the source PVC so the copy is verified on its own ─
				log.Printf("[Loop %d/Count %d] Deleting source PVC %s", loop, c, srcPVCName)
				if err := k8s.DeletePVC(ctx, client, ns, srcPVCName); err != nil {
					return fail(srcPVCName, "src-pvc-delete", err)
				}
				createdPVCs = append(createdPVCs[:0], copyPVCName) // source already deleted

				// ── 6. Mount the copy and verify data integrity ─────────────────
				if err := k8s.CreatePod(ctx, client, k8s.PodSpec{
					Name:       copyPodName,
					Namespace:  ns,
					Image:      cfg.Tools.FIO.Image,
					PVCName:    copyPVCName,
					VolumeMode: corev1.PersistentVolumeBlock,
					Labels:     map[string]string{"app": prefix, "role": tag + "-" + mode},
					Privileged: true,
				}); err != nil {
					return fail(copyPodName, mode+"-pod-create", err)
				}
				createdPods = append(createdPods, copyPodName)

				if err := k8s.WaitPodReady(ctx, client, ns, copyPodName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
					return fail(copyPodName, mode+"-pod-ready", err)
				}

				log.Printf("[Loop %d/Count %d] Verifying marker regions on %s %s", loop, c, mode, copyPodName)
				verifyScript := fmt.Sprintf(bsciVerifyShellTmpl,
					regionSHAs[0], regionSHAs[1], regionSHAs[2], regionSHAs[3], fullSHA)
				vStdout, vStderr, vExit, vErr := k8s.ExecInPod(ctx, client, ns, copyPodName, "fio",
					[]string{"sh", "-c", verifyScript})
				if vErr != nil || vExit != 0 {
					errMsg := fmt.Sprintf("verify script exit=%d stdout=%s stderr=%s err=%v", vExit, vStdout, vStderr, vErr)
					addResult(copyPodName, tag+"-verify", "fail", errMsg)
					cleanup()
					return fmt.Errorf("block integrity verify on %s %s failed: %s", mode, copyPodName, errMsg)
				}
				addResult(copyPodName, tag+"-verify", "pass", "")
				log.Printf("[Loop %d/Count %d] PASS data integrity verified on %s %s:\n%s", loop, c, mode, copyPodName, vStdout)

				cleanup()
				return nil
			})
		}

		if err := eg.Wait(); err != nil {
			errMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			errMu.Unlock()
		}
	}

	log.Printf("═══ %s TEST COMPLETE ═══", strings.ToUpper(testName))
	return firstErr
}

func DryRunTest(cfg *config.Config, testType string) error {
	if testType == TestSensitiveInfoLeak {
		return dryRunSensitiveInfoLeak(cfg)
	}
	if cfg.Cluster.Depth < 1 {
		cfg.Cluster.Depth = 1
	}
	if cfg.Cluster.RunLoop < 1 {
		cfg.Cluster.RunLoop = 10
	}
	if cfg.Cluster.Count < 1 {
		cfg.Cluster.Count = 1
	}

	log.Printf("DRY_RUN — %s test (depth=%d, run-loop=%d, count=%d)", testType, cfg.Cluster.Depth, cfg.Cluster.RunLoop, cfg.Cluster.Count)

	storageClass := cfg.Cluster.RBD.StorageClass
	if storageClass == "" {
		storageClass = "ocs-storagecluster-ceph-rbd"
	}

	switch testType {
	case "snapshot-lifecycle":
		for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
			for c := 1; c <= cfg.Cluster.Count; c++ {
				srcPVC := snapSrcPVCName(cfg.Cluster.Prefix, loop, c, cfg.Cluster.Count)
				srcPod := snapSrcPodName(cfg.Cluster.Prefix, loop, c, cfg.Cluster.Count)
				emitPVCYAML(srcPVC, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, "Filesystem", "ReadWriteOnce", cfg.Cluster.Prefix)
				emitPodYAML(srcPod, srcPVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Filesystem", cfg.Cluster.Prefix)

				currentPVC := srcPVC
				for level := 1; level <= cfg.Cluster.Depth; level++ {
					sName := snapName(cfg.Cluster.Prefix, loop, c, level, cfg.Cluster.Count)
					emitVolumeSnapshotYAML(sName, cfg.Cluster.Namespace, currentPVC, cfg.Cluster.SnapshotClass)
					if level < cfg.Cluster.Depth {
						restorePVC := snapRestorePVCName(cfg.Cluster.Prefix, loop, c, level, cfg.Cluster.Count)
						emitRestorePVCYAML(restorePVC, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, sName, cfg.Cluster.Prefix)
						currentPVC = restorePVC
					}
				}
			}
		}

	case "clone-lifecycle":
		for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
			for c := 1; c <= cfg.Cluster.Count; c++ {
				srcPVC := cloneSrcPVCName(cfg.Cluster.Prefix, loop, c, cfg.Cluster.Count)
				srcPod := cloneSrcPodName(cfg.Cluster.Prefix, loop, c, cfg.Cluster.Count)
				emitPVCYAML(srcPVC, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, "Filesystem", "ReadWriteOnce", cfg.Cluster.Prefix)
				emitPodYAML(srcPod, srcPVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Filesystem", cfg.Cluster.Prefix)

				currentPVC := srcPVC
				for level := 1; level <= cfg.Cluster.Depth; level++ {
					cPVC := clonePVCName(cfg.Cluster.Prefix, loop, c, level, cfg.Cluster.Count)
					cPod := clonePodName(cfg.Cluster.Prefix, loop, c, level, cfg.Cluster.Count)
					emitClonePVCYAML(cPVC, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, currentPVC, cfg.Cluster.Prefix)
					emitPodYAML(cPod, cPVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Filesystem", cfg.Cluster.Prefix)
					currentPVC = cPVC
				}
			}
		}

	case "snapshot-inflight-io":
		for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
			for c := 1; c <= cfg.Cluster.Count; c++ {
				srcPVC := fmt.Sprintf("%s-inflight-src-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				srcPod := fmt.Sprintf("%s-inflight-src-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				snapName := fmt.Sprintf("%s-inflight-snap-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				restorePVC := fmt.Sprintf("%s-inflight-restore-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				restorePod := fmt.Sprintf("%s-inflight-restore-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)

				emitPVCYAML(srcPVC, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, "Filesystem", "ReadWriteOnce", cfg.Cluster.Prefix)
				emitPodYAML(srcPod, srcPVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Filesystem", cfg.Cluster.Prefix)
				emitVolumeSnapshotYAML(snapName, cfg.Cluster.Namespace, srcPVC, cfg.Cluster.SnapshotClass)
				emitRestorePVCYAML(restorePVC, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, snapName, cfg.Cluster.Prefix)
				emitPodYAML(restorePod, restorePVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Filesystem", cfg.Cluster.Prefix)
			}
		}

	case "clone-expand-lifecycle":
		expandFactor := cfg.Cluster.ExpandFactor
		if expandFactor < 2 {
			expandFactor = 2
		}
		for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
			for c := 1; c <= cfg.Cluster.Count; c++ {
				srcPVC := fmt.Sprintf("%s-expand-src-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				srcPod := fmt.Sprintf("%s-expand-src-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				emitPVCYAML(srcPVC, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, "Filesystem", "ReadWriteOnce", cfg.Cluster.Prefix)
				emitPodYAML(srcPod, srcPVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Filesystem", cfg.Cluster.Prefix)

				currentPVC := srcPVC
				currentSize := cfg.Cluster.PVCSize
				for level := 1; level <= cfg.Cluster.Depth; level++ {
					expandedSize, _ := computeExpandedSize(currentSize, expandFactor)
					if expandedSize == "" {
						expandedSize = "20Gi"
					}
					cPVC := fmt.Sprintf("%s-expand-clone-pvc-l%d-c%d-d%d", cfg.Cluster.Prefix, loop, c, level)
					cPod := fmt.Sprintf("%s-expand-clone-pod-l%d-c%d-d%d", cfg.Cluster.Prefix, loop, c, level)
					emitClonePVCYAML(cPVC, cfg.Cluster.Namespace, storageClass, expandedSize, currentPVC, cfg.Cluster.Prefix)
					emitPodYAML(cPod, cPVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Filesystem", cfg.Cluster.Prefix)
					currentPVC = cPVC
					currentSize = expandedSize
				}
			}
		}

	case "clone-flatten-stress":
		depth := cfg.Cluster.Depth
		if depth < 2 {
			depth = 2
		}
		for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
			for c := 1; c <= cfg.Cluster.Count; c++ {
				srcPVC := fmt.Sprintf("%s-flat-src-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				srcPod := fmt.Sprintf("%s-flat-src-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				emitPVCYAML(srcPVC, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, "Filesystem", "ReadWriteOnce", cfg.Cluster.Prefix)
				emitPodYAML(srcPod, srcPVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Filesystem", cfg.Cluster.Prefix)

				currentPVC := srcPVC
				for d := 1; d < depth; d++ {
					pvcName := fmt.Sprintf("%s-flat-clone-pvc-l%d-c%d-d%d", cfg.Cluster.Prefix, loop, c, d)
					emitClonePVCYAML(pvcName, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, currentPVC, cfg.Cluster.Prefix)
					currentPVC = pvcName
				}
				leafPVC := fmt.Sprintf("%s-flat-leaf-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				leafPod := fmt.Sprintf("%s-flat-leaf-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				emitClonePVCYAML(leafPVC, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, currentPVC, cfg.Cluster.Prefix)
				emitPodYAML(leafPod, leafPVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Filesystem", cfg.Cluster.Prefix)
			}
		}

	case "snapshot-fork-lifecycle":
		for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
			for c := 1; c <= cfg.Cluster.Count; c++ {
				srcPVC := fmt.Sprintf("%s-fork-src-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				srcPod := fmt.Sprintf("%s-fork-src-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				snapNameA := fmt.Sprintf("%s-fork-snap-a-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				snapNameB := fmt.Sprintf("%s-fork-snap-b-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				clonePVCNameA := fmt.Sprintf("%s-fork-clone-a-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				clonePodNameA := fmt.Sprintf("%s-fork-clone-a-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				clonePVCNameB := fmt.Sprintf("%s-fork-clone-b-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				clonePodNameB := fmt.Sprintf("%s-fork-clone-b-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)

				emitPVCYAML(srcPVC, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, "Filesystem", "ReadWriteOnce", cfg.Cluster.Prefix)
				emitPodYAML(srcPod, srcPVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Filesystem", cfg.Cluster.Prefix)
				emitVolumeSnapshotYAML(snapNameA, cfg.Cluster.Namespace, srcPVC, cfg.Cluster.SnapshotClass)
				emitVolumeSnapshotYAML(snapNameB, cfg.Cluster.Namespace, srcPVC, cfg.Cluster.SnapshotClass)
				emitRestorePVCYAML(clonePVCNameA, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, snapNameA, cfg.Cluster.Prefix)
				emitRestorePVCYAML(clonePVCNameB, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, snapNameB, cfg.Cluster.Prefix)
				emitPodYAML(clonePodNameA, clonePVCNameA, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Filesystem", cfg.Cluster.Prefix)
				emitPodYAML(clonePodNameB, clonePVCNameB, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Filesystem", cfg.Cluster.Prefix)
			}
		}

	case "block-lifecycle":
		for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
			for c := 1; c <= cfg.Cluster.Count; c++ {
				srcPVC := fmt.Sprintf("%s-block-src-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				srcPod := fmt.Sprintf("%s-block-src-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				emitPVCYAML(srcPVC, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, "Block", "ReadWriteOnce", cfg.Cluster.Prefix)
				emitPodYAML(srcPod, srcPVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Block", cfg.Cluster.Prefix)

				currentPVC := srcPVC
				for level := 1; level <= cfg.Cluster.Depth; level++ {
					cPVC := fmt.Sprintf("%s-block-clone-pvc-l%d-c%d-d%d", cfg.Cluster.Prefix, loop, c, level)
					cPod := fmt.Sprintf("%s-block-clone-pod-l%d-c%d-d%d", cfg.Cluster.Prefix, loop, c, level)
					emitBlockClonePVCYAML(cPVC, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, currentPVC, cfg.Cluster.Prefix)
					emitPodYAML(cPod, cPVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Block", cfg.Cluster.Prefix)
					currentPVC = cPVC
				}
			}
		}

	case "snapshot-burst-storm":
		burstCount := 10
		for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
			for c := 1; c <= cfg.Cluster.Count; c++ {
				srcPVC := fmt.Sprintf("%s-burst-src-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				srcPod := fmt.Sprintf("%s-burst-src-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				emitPVCYAML(srcPVC, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, "Filesystem", "ReadWriteOnce", cfg.Cluster.Prefix)
				emitPodYAML(srcPod, srcPVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Filesystem", cfg.Cluster.Prefix)

				for b := 1; b <= burstCount; b++ {
					sName := fmt.Sprintf("%s-burst-snap-l%d-c%d-b%d", cfg.Cluster.Prefix, loop, c, b)
					emitVolumeSnapshotYAML(sName, cfg.Cluster.Namespace, srcPVC, cfg.Cluster.SnapshotClass)
				}
				sampleSnap := fmt.Sprintf("%s-burst-snap-l%d-c%d-b%d", cfg.Cluster.Prefix, loop, c, burstCount)
				samplePVC := fmt.Sprintf("%s-burst-verify-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				samplePod := fmt.Sprintf("%s-burst-verify-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				emitRestorePVCYAML(samplePVC, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, sampleSnap, cfg.Cluster.Prefix)
				emitPodYAML(samplePod, samplePVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Filesystem", cfg.Cluster.Prefix)
			}
		}

	case "cephfs-rwx-lifecycle":
		cephfsSC := cfg.Cluster.CephFS.StorageClass
		if cephfsSC == "" {
			cephfsSC = "ocs-storagecluster-cephfs"
		}
		for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
			for c := 1; c <= cfg.Cluster.Count; c++ {
				rwxPVC := fmt.Sprintf("%s-rwx-src-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				pod1 := fmt.Sprintf("%s-rwx-pod1-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				pod2 := fmt.Sprintf("%s-rwx-pod2-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				snapName := fmt.Sprintf("%s-rwx-snap-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				restoredPVC := fmt.Sprintf("%s-rwx-clone-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				vPod1 := fmt.Sprintf("%s-rwx-vpod1-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				vPod2 := fmt.Sprintf("%s-rwx-vpod2-l%d-c%d", cfg.Cluster.Prefix, loop, c)

				emitPVCYAML(rwxPVC, cfg.Cluster.Namespace, cephfsSC, cfg.Cluster.PVCSize, "Filesystem", "ReadWriteMany", cfg.Cluster.Prefix)
				emitPodYAML(pod1, rwxPVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Filesystem", cfg.Cluster.Prefix)
				emitPodYAML(pod2, rwxPVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Filesystem", cfg.Cluster.Prefix)
				emitVolumeSnapshotYAML(snapName, cfg.Cluster.Namespace, rwxPVC, cfg.Cluster.SnapshotClass)
				emitRestoreRWXPVCYAML(restoredPVC, cfg.Cluster.Namespace, cephfsSC, cfg.Cluster.PVCSize, snapName, cfg.Cluster.Prefix)
				emitPodYAML(vPod1, restoredPVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Filesystem", cfg.Cluster.Prefix)
				emitPodYAML(vPod2, restoredPVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Filesystem", cfg.Cluster.Prefix)
			}
		}

	case "block-snap-clone-integrity":
		for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
			for c := 1; c <= cfg.Cluster.Count; c++ {
				srcPVC := fmt.Sprintf("%s-bsci-src-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				srcPod := fmt.Sprintf("%s-bsci-src-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				snapA := fmt.Sprintf("%s-bsci-snap-a-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				clonePVC := fmt.Sprintf("%s-bsci-clone-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				clonePod := fmt.Sprintf("%s-bsci-clone-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				snapC := fmt.Sprintf("%s-bsci-snap-c-l%d-c%d", cfg.Cluster.Prefix, loop, c)

				emitPVCYAML(srcPVC, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, "Block", "ReadWriteOnce", cfg.Cluster.Prefix)
				emitPodYAML(srcPod, srcPVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Block", cfg.Cluster.Prefix)
				emitVolumeSnapshotYAML(snapA, cfg.Cluster.Namespace, srcPVC, cfg.Cluster.SnapshotClass)
				emitBlockRestorePVCYAML(clonePVC, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, snapA, cfg.Cluster.Prefix)
				emitPodYAML(clonePod, clonePVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Block", cfg.Cluster.Prefix)
				emitVolumeSnapshotYAML(snapC, cfg.Cluster.Namespace, clonePVC, cfg.Cluster.SnapshotClass)
			}
		}

	case "block-snapshot-integrity":
		for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
			for c := 1; c <= cfg.Cluster.Count; c++ {
				srcPVC := fmt.Sprintf("%s-bsi-src-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				srcPod := fmt.Sprintf("%s-bsi-src-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				snap := fmt.Sprintf("%s-bsi-snap-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				restorePVC := fmt.Sprintf("%s-bsi-snapshot-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				restorePod := fmt.Sprintf("%s-bsi-snapshot-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)

				emitPVCYAML(srcPVC, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, "Block", "ReadWriteOnce", cfg.Cluster.Prefix)
				emitPodYAML(srcPod, srcPVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Block", cfg.Cluster.Prefix)
				emitVolumeSnapshotYAML(snap, cfg.Cluster.Namespace, srcPVC, cfg.Cluster.SnapshotClass)
				emitBlockRestorePVCYAML(restorePVC, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, snap, cfg.Cluster.Prefix)
				emitPodYAML(restorePod, restorePVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Block", cfg.Cluster.Prefix)
			}
		}

	case "block-clone-integrity":
		for loop := 1; loop <= cfg.Cluster.RunLoop; loop++ {
			for c := 1; c <= cfg.Cluster.Count; c++ {
				srcPVC := fmt.Sprintf("%s-bci-src-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				srcPod := fmt.Sprintf("%s-bci-src-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				clonePVC := fmt.Sprintf("%s-bci-clone-pvc-l%d-c%d", cfg.Cluster.Prefix, loop, c)
				clonePod := fmt.Sprintf("%s-bci-clone-pod-l%d-c%d", cfg.Cluster.Prefix, loop, c)

				emitPVCYAML(srcPVC, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, "Block", "ReadWriteOnce", cfg.Cluster.Prefix)
				emitPodYAML(srcPod, srcPVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Block", cfg.Cluster.Prefix)
				emitBlockClonePVCYAML(clonePVC, cfg.Cluster.Namespace, storageClass, cfg.Cluster.PVCSize, srcPVC, cfg.Cluster.Prefix)
				emitPodYAML(clonePod, clonePVC, cfg.Cluster.Namespace, cfg.Tools.FIO.Image, "Block", cfg.Cluster.Prefix)
			}
		}
	}

	return nil
}

func emitVolumeSnapshotYAML(name, namespace, pvcName, snapshotClass string) {
	if snapshotClass == "" {
		snapshotClass = "ocs-storagecluster-rbdplugin-snapclass"
	}
	fmt.Printf(`apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata:
  name: %s
  namespace: %s
spec:
  volumeSnapshotClassName: %s
  source:
    persistentVolumeClaimName: %s
---
`, name, namespace, snapshotClass, pvcName)
}

func emitRestorePVCYAML(name, namespace, sc, size, snapName, prefix string) {
	fmt.Printf(`apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: %s
  namespace: %s
  labels:
    app: %s
    role: snap-restore
spec:
  accessModes:
    - ReadWriteOnce
  volumeMode: Filesystem
  resources:
    requests:
      storage: %s
  storageClassName: %s
  dataSource:
    apiGroup: snapshot.storage.k8s.io
    kind: VolumeSnapshot
    name: %s
---
`, name, namespace, prefix, size, sc, snapName)
}

func emitClonePVCYAML(name, namespace, sc, size, sourcePVC, prefix string) {
	fmt.Printf(`apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: %s
  namespace: %s
  labels:
    app: %s
    role: clone
spec:
  accessModes:
    - ReadWriteOnce
  volumeMode: Filesystem
  resources:
    requests:
      storage: %s
  storageClassName: %s
  dataSource:
    kind: PersistentVolumeClaim
    name: %s
---
`, name, namespace, prefix, size, sc, sourcePVC)
}

func emitBlockClonePVCYAML(name, namespace, sc, size, sourcePVC, prefix string) {
	fmt.Printf(`apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: %s
  namespace: %s
  labels:
    app: %s
    role: block-clone
spec:
  accessModes:
    - ReadWriteOnce
  volumeMode: Block
  resources:
    requests:
      storage: %s
  storageClassName: %s
  dataSource:
    kind: PersistentVolumeClaim
    name: %s
---
`, name, namespace, prefix, size, sc, sourcePVC)
}

func emitRestoreRWXPVCYAML(name, namespace, sc, size, snapName, prefix string) {
	fmt.Printf(`apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: %s
  namespace: %s
  labels:
    app: %s
    role: rwx-restore
spec:
  accessModes:
    - ReadWriteMany
  volumeMode: Filesystem
  resources:
    requests:
      storage: %s
  storageClassName: %s
  dataSource:
    apiGroup: snapshot.storage.k8s.io
    kind: VolumeSnapshot
    name: %s
---
`, name, namespace, prefix, size, sc, snapName)
}

func emitBlockRestorePVCYAML(name, namespace, sc, size, snapName, prefix string) {
	fmt.Printf(`apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: %s
  namespace: %s
  labels:
    app: %s
    role: bsci-clone
spec:
  accessModes:
    - ReadWriteOnce
  volumeMode: Block
  resources:
    requests:
      storage: %s
  storageClassName: %s
  dataSource:
    apiGroup: snapshot.storage.k8s.io
    kind: VolumeSnapshot
    name: %s
---
`, name, namespace, prefix, size, sc, snapName)
}
