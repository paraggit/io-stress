package workload

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/red-hat-storage/odf-io-stress/pkg/config"
	"github.com/red-hat-storage/odf-io-stress/pkg/fio"
	"github.com/red-hat-storage/odf-io-stress/pkg/k8s"
	"github.com/red-hat-storage/odf-io-stress/pkg/report"
	"golang.org/x/sync/errgroup"
)

func runPhase1(ctx context.Context, cfg *config.Config, client *k8s.Client, pods []PodInfo, collector *report.Collector) error {
	log.Println("=== PHASE 1: FIO STRESS ===")
	useAppTypes := len(cfg.Cluster.AppTypes) > 0
	if cfg.Cluster.WriteVerify {
		log.Printf("Write-verify mode: sequential write + immediate crc32c verify on all %d PVC/pod(s)", len(pods))
	} else if useAppTypes {
		log.Printf("App-type mode: running profile(s) %v on all %d PVC/pod(s)", cfg.Cluster.AppTypes, len(pods))
	}

	g, gCtx := errgroup.WithContext(ctx)
	if cfg.Cluster.MaxParallelPods > 0 {
		g.SetLimit(cfg.Cluster.MaxParallelPods)
	}

	for _, pod := range pods {
		pod := pod
		g.Go(func() error {
			if !cfg.Cluster.WriteVerify && useAppTypes {
				return runAppTypesOnPod(gCtx, cfg, client, pod, collector)
			}
			return runFIOOnPod(gCtx, cfg, client, pod, collector)
		})
	}

	if err := g.Wait(); err != nil {
		log.Printf("Phase 1 completed with errors: %v", err)
	}
	// SIGTERM/cancel: stop cleanly instead of continuing into Phase 2/3.
	if err := ctx.Err(); err != nil {
		return err
	}

	// CephFS RWX is part of the standard suite path only.
	if !useAppTypes && !cfg.Cluster.WriteVerify && hasCephFS(pods) {
		if err := runCephFSRWXTests(ctx, cfg, client, pods, collector); err != nil {
			log.Printf("CephFS RWX tests completed with errors: %v", err)
		}
	}

	log.Println("=== PHASE 1 COMPLETE ===")
	return nil
}

func hasCephFS(pods []PodInfo) bool {
	for _, p := range pods {
		if p.StorageType == "cephfs" {
			return true
		}
	}
	return false
}

// runAppTypesOnPod runs every selected app-type suite on this pod (same profiles on all PVCs).
func runAppTypesOnPod(ctx context.Context, cfg *config.Config, client *k8s.Client, pod PodInfo, collector *report.Collector) error {
	log.Printf("[%s] Running app-type workload(s): %v", pod.Name, cfg.Cluster.AppTypes)
	for _, appType := range cfg.Cluster.AppTypes {
		jobs := fio.AppTypeJobs(appType, cfg)
		for _, job := range jobs {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
			result := executeFIOJob(ctx, client, pod, job, cfg, collector)
			if err := report.WriteJobFile(cfg.Cluster.ResultsDir, result); err != nil {
				log.Printf("warning: failed to write job file: %v", err)
			}
		}
	}
	return nil
}

func runFIOOnPod(ctx context.Context, cfg *config.Config, client *k8s.Client, pod PodInfo, collector *report.Collector) error {
	jobs := fio.Phase1Jobs(pod.StorageType, pod.VolumeModeStr(), cfg)
	layoutTarget(ctx, cfg, client, pod, jobs)
	for _, job := range jobs {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		result := executeFIOJob(ctx, client, pod, job, cfg, collector)
		if err := report.WriteJobFile(cfg.Cluster.ResultsDir, result); err != nil {
			log.Printf("warning: failed to write job file: %v", err)
		}
	}
	return nil
}

// layoutTarget writes the shared target file to its full size before the first
// job, so the cost of growing it is not hidden inside whichever job reads the
// whole file first (see fio.LayoutExtent). It applies to filesystem volumes
// only; a block device has a fixed size. It is not a counted job: a failure
// here only means the first read job pays the cost itself, so it is logged and
// the suite carries on.
func layoutTarget(ctx context.Context, cfg *config.Config, client *k8s.Client, pod PodInfo, jobs []fio.Job) {
	if pod.VolumeModeStr() != "Filesystem" {
		return
	}
	extent, ok := fio.LayoutExtent(jobs)
	if !ok {
		return
	}
	log.Printf("[%s] Laying out %s (%d bytes) before the suite", pod.Name, pod.Target, extent)
	start := time.Now()
	_, stderr, exitCode, err := k8s.ExecInPod(ctx, client, cfg.Cluster.Namespace, pod.Name, "fio", fio.LayoutCommand(pod.Target, extent))
	took := time.Since(start).Round(time.Second)
	switch {
	case err != nil:
		log.Printf("[%s] warning: file layout failed after %v: %v", pod.Name, took, err)
	case exitCode != 0:
		log.Printf("[%s] warning: file layout exited %d after %v: %s", pod.Name, exitCode, took, bytes.TrimSpace(stderr))
	default:
		log.Printf("[%s] File layout complete (%v)", pod.Name, took)
	}
}

func executeFIOJob(ctx context.Context, client *k8s.Client, pod PodInfo, job fio.Job, cfg *config.Config, collector *report.Collector) report.JobResult {
	result := runFIOJob(ctx, client, pod, job, cfg)
	collector.Add(result)
	return result
}

func runFIOJob(ctx context.Context, client *k8s.Client, pod PodInfo, job fio.Job, cfg *config.Config) report.JobResult {
	log.Printf("[%s] Running %s", pod.Name, job.Name)
	start := time.Now()

	args := fio.BuildArgs(job, pod.Target, cfg.Tools.FIO.OutputFormat)
	cmd := append([]string{"fio"}, args...)

	stdout, stderr, exitCode, err := k8s.ExecInPod(ctx, client, cfg.Cluster.Namespace, pod.Name, "fio", cmd)
	duration := time.Since(start)

	result := report.JobResult{
		Pod:        pod.Name,
		Job:        job.Name,
		Category:   job.Category,
		Storage:    pod.StorageType,
		VolumeMode: pod.VolumeModeStr(),
		ExitCode:   exitCode,
		Duration:   duration,
	}

	result.Status, result.Error = classifyFIOExec(stdout, stderr, exitCode, err, duration)
	switch result.Status {
	case "pass":
		result.FIOOutput = fioOutputRaw(stdout)
		log.Printf("[%s] PASS %s (%v)", pod.Name, job.Name, duration)
	case "infra-fail":
		log.Printf("[%s] INFRA-FAIL %s (exec returned no fio output after %v)", pod.Name, job.Name, duration)
	default:
		log.Printf("[%s] FAIL %s (rc=%d, %v)", pod.Name, job.Name, exitCode, duration)
	}
	return result
}

// classifyFIOExec turns the result of exec-ing fio into a job status and error.
//
// An exit-0 session with no stdout is not a pass. fio always prints a report,
// so empty output means the exec stream ended before fio finished: the harness
// lost its connection to the pod. That says nothing about the storage, so it
// is an infrastructure failure rather than a pass or a storage failure.
func classifyFIOExec(stdout, stderr []byte, exitCode int, err error, d time.Duration) (status, errMsg string) {
	switch {
	case err != nil:
		return "fail", fmt.Sprintf("%v; stderr: %s", err, string(stderr))
	case exitCode != 0:
		return "fail", string(stderr)
	case len(bytes.TrimSpace(stdout)) == 0:
		return "infra-fail", emptyOutputError(d, stderr)
	}
	return "pass", ""
}

// emptyOutputError explains an exit-0 job with no output, keeping any stderr
// fio did write so the cause is not lost.
func emptyOutputError(d time.Duration, stderr []byte) string {
	msg := fmt.Sprintf("fio exec returned exit 0 with no output after %v; the exec stream likely ended early", d.Round(time.Second))
	if s := bytes.TrimSpace(stderr); len(s) > 0 {
		msg += "; stderr: " + string(s)
	}
	return msg
}

// fioOutputRaw stores FIO stdout as json.RawMessage. JSON (--format=json) is kept
// as-is; non-JSON (--format=normal) is wrapped as a JSON string so report.json stays valid.
func fioOutputRaw(stdout []byte) json.RawMessage {
	if json.Valid(stdout) {
		return json.RawMessage(append([]byte(nil), stdout...))
	}
	b, err := json.Marshal(string(stdout))
	if err != nil {
		return nil
	}
	return json.RawMessage(b)
}

func runCephFSRWXTests(ctx context.Context, cfg *config.Config, client *k8s.Client, pods []PodInfo, collector *report.Collector) error {
	log.Println("Running CephFS RWX multi-pod tests")

	var cephfsPods []PodInfo
	for _, p := range pods {
		if p.StorageType == "cephfs" {
			cephfsPods = append(cephfsPods, p)
		}
	}

	rwxJobs := fio.CephFSRWXJobs(cfg)
	g, ctx := newProvisionGroup(ctx, cfg)

	for _, pod := range cephfsPods {
		pod := pod
		g.Go(func() error {
			secondPodName := pod.Name + "-rwx"
			secondPod := k8s.PodSpec{
				Name:       secondPodName,
				Namespace:  cfg.Cluster.Namespace,
				Image:      cfg.Tools.FIO.Image,
				PVCName:    pod.PVCName,
				VolumeMode: pod.VolumeMode,
				Labels:     map[string]string{"app": cfg.Cluster.Prefix, "role": "rwx"},
			}
			if err := k8s.CreatePod(ctx, client, secondPod); err != nil {
				return fmt.Errorf("create RWX pod %s: %w", secondPodName, err)
			}
			defer func() {
				k8s.DeletePod(context.Background(), client, cfg.Cluster.Namespace, secondPodName)
			}()

			if err := k8s.WaitPodReady(ctx, client, cfg.Cluster.Namespace, secondPodName, cfg.Cluster.WaitTimeout.Duration()); err != nil {
				return fmt.Errorf("wait RWX pod %s: %w", secondPodName, err)
			}

			if len(rwxJobs) < 2 {
				log.Printf("Warning: CephFS RWX test requires at least 2 jobs, but got %d; skipping RWX test for pod %s", len(rwxJobs), pod.Name)
				return nil
			}

			writeJob := rwxJobs[0]
			readJob := rwxJobs[1]

			innerG, innerCtx := errgroup.WithContext(ctx)
			innerG.Go(func() error {
				executeFIOJob(innerCtx, client, pod, writeJob, cfg, collector)
				return nil
			})

			rwxPodInfo := PodInfo{
				Name:        secondPodName,
				StorageType: "cephfs",
				VolumeMode:  pod.VolumeMode,
				Target:      pod.Target,
				PVCName:     pod.PVCName,
			}
			innerG.Go(func() error {
				executeFIOJob(innerCtx, client, rwxPodInfo, readJob, cfg, collector)
				return nil
			})

			return innerG.Wait()
		})
	}

	return g.Wait()
}
