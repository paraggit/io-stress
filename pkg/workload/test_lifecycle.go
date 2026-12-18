package workload

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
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

	if cfg.Cluster.ResultsDir == "" {
		cfg.Cluster.ResultsDir = filepath.Join(".", "results", time.Now().Format("20060102-150405"))
	}
	base := finalizeOpts{hasOptions: true, options: usedRunOptions(cfg, configPath, "")}
	if err := os.MkdirAll(cfg.Cluster.ResultsDir, 0755); err != nil {
		return finalize(os.Stdout, "", nil, fmt.Errorf("create results dir: %w", err), base)
	}

	client, err := k8s.NewClient(cfg.Cluster.Kubeconfig)
	if err != nil {
		return finalize(os.Stdout, cfg.Cluster.ResultsDir, nil, fmt.Errorf("create k8s client: %w", err), base)
	}

	if err := k8s.EnsureNamespace(ctx, client, cfg.Cluster.Namespace); err != nil {
		return finalize(os.Stdout, cfg.Cluster.ResultsDir, nil, fmt.Errorf("ensure namespace: %w", err), base)
	}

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
	default:
		testErr = fmt.Errorf("unknown test type %q", testType)
	}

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
func DryRunTest(cfg *config.Config, testType string) error {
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
