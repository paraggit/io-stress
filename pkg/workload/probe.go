package workload

import (
	"context"
	"log"
	"strings"
	"time"

	"github.com/red-hat-storage/odf-io-stress/pkg/config"
	"github.com/red-hat-storage/odf-io-stress/pkg/health"
	"github.com/red-hat-storage/odf-io-stress/pkg/k8s"
	"github.com/red-hat-storage/odf-io-stress/pkg/leak"
	"github.com/red-hat-storage/odf-io-stress/pkg/report"
	"github.com/red-hat-storage/odf-io-stress/pkg/resource"
)

// probeSession holds the pre-workload state of the cluster-level checks. It
// is created before the workload runs and closed after, so the findings
// describe what the workload did rather than what it found.
//
// An inert session (no checks enabled) costs nothing and returns no
// findings, which is what keeps the default run byte-identical to before.
type probeSession struct {
	client *k8s.Client
	exec   health.ExecFunc

	healthGate    bool
	leakCheck     bool
	resourceCheck bool
	sampler       *resource.Sampler

	before    *health.Snapshot
	baseline  *leak.Pass
	setupErrs []report.Finding

	pools      []string
	fsName     string
	radosNS    string
	rbdSC      string
	cephfsSC   string
	toolsNS    string
	confirmGap time.Duration
}

// startProbes resolves the toolbox and captures the pre-workload state.
func startProbes(ctx context.Context, cfg *config.Config, client *k8s.Client) *probeSession {
	checks := cfg.Cluster.Checks
	if !checks.HealthGate && !checks.LeakCheck && !checks.ResourceCheck {
		return &probeSession{}
	}

	toolsNS := checks.ToolsNS
	if toolsNS == "" {
		toolsNS = config.NewDefault().Cluster.Checks.ToolsNS
	}

	var sampler *resource.Sampler
	if checks.ResourceCheck && client != nil {
		sampler = resource.NewSampler(ctx, client, toolsNS, 15*time.Second)
	}

	exec, err := health.ToolboxExec(ctx, client, toolsNS)
	if err != nil {
		// No toolbox is a very common cluster shape. Record it as a warning
		// per enabled check and let the run proceed: losing the oracle must
		// never cost the workload result.
		log.Printf("cluster checks: %v (checks will report a warning)", err)
		s := newProbeSession(cfg, client, nil)
		s.sampler = sampler
		if checks.HealthGate {
			s.setupErrs = append(s.setupErrs, report.Finding{
				Kind:     "probe-failed",
				Severity: report.SeverityWarn,
				Summary:  "could not read cluster health",
				Detail:   err.Error(),
			})
		}
		if checks.LeakCheck {
			s.setupErrs = append(s.setupErrs, report.Finding{
				Kind:     "leak-probe-failed",
				Severity: report.SeverityWarn,
				Summary:  "could not list the Ceph backend",
				Detail:   err.Error(),
			})
		}
		return s
	}

	s := newProbeSession(cfg, client, exec)
	s.sampler = sampler
	s.resolveTargets(ctx)
	s.baselinePass(ctx)
	return s
}

// newProbeSession builds a session over an already-resolved exec. Split out
// from startProbes so tests can drive the session with a scripted exec.
func newProbeSession(cfg *config.Config, client *k8s.Client, exec health.ExecFunc) *probeSession {
	checks := cfg.Cluster.Checks
	toolsNS := checks.ToolsNS
	if toolsNS == "" {
		toolsNS = config.NewDefault().Cluster.Checks.ToolsNS
	}
	return &probeSession{
		client:        client,
		exec:          exec,
		healthGate:    checks.HealthGate,
		leakCheck:     checks.LeakCheck,
		resourceCheck: checks.ResourceCheck,
		toolsNS:       toolsNS,
		confirmGap:    checks.ConfirmDelay.Duration(),
		pools:         []string{rbdPoolFromStorageClass(cfg.Cluster.RBD.StorageClass)},
		fsName:        cephFSNameFromStorageClass(cfg.Cluster.CephFS.StorageClass),
		rbdSC:         cfg.Cluster.RBD.StorageClass,
		cephfsSC:      cfg.Cluster.CephFS.StorageClass,
	}
}

// resolveTargets replaces the name-derived pool and filesystem with the ones
// the StorageClass actually names. The heuristic is right for a default ODF
// install and wrong for any custom CephBlockPool, and a wrong pool scans
// nothing at all — so prefer the authoritative source when it is readable.
//
// It also finds the RADOS namespace of the ceph-csi RBD journal. ODF can keep
// csi.volumes.default and csi.snaps.default in a namespace rather than the
// pool's default one; listing the default then fails with ENOENT and the
// omap checks cover nothing.
func (s *probeSession) resolveTargets(ctx context.Context) {
	if pool, ok := k8s.StorageClassParam(ctx, s.client, s.rbdSC, "pool"); ok && pool != "" {
		s.pools = []string{pool}
	}
	if clusterID, ok := k8s.StorageClassParam(ctx, s.client, s.rbdSC, "clusterID"); ok {
		s.radosNS = leak.RBDRadosNamespace(ctx, s.client, s.toolsNS, clusterID)
		if s.radosNS != "" {
			log.Printf("leak check: ceph-csi RBD journal is in RADOS namespace %q", s.radosNS)
		}
	}
	if fs, ok := k8s.StorageClassParam(ctx, s.client, s.cephfsSC, "fsName"); ok && fs != "" {
		s.fsName = fs
	}
}

// baselinePass captures the pre-workload state used for attribution.
func (s *probeSession) baselinePass(ctx context.Context) {
	if s.exec == nil {
		return
	}
	if s.healthGate {
		s.before = health.Take(ctx, s.exec, s.client, s.toolsNS)
		if s.before.Status != nil {
			log.Printf("health gate: baseline %s, %d/%d OSDs up, %d PGs not active+clean",
				s.before.Status.Health, s.before.Status.OSDsUp,
				s.before.Status.OSDsTotal, s.before.Status.PGsNotActiveClean)
		}
	}
	if s.leakCheck {
		p := s.takeLeakPass(ctx)
		s.baseline = &p
	}
}

// finish captures the post-workload state and turns both comparisons into
// findings.
//
// Both leak confirmation passes happen here, after the workload. A pass taken
// before it cannot contain an object the run went on to strand, so pairing a
// pre-run pass with a post-run one would suppress exactly the leaks the check
// exists to find — while reporting every inherited orphan as this run's. The
// pre-run pass is a baseline for attribution only.
func (s *probeSession) finish(ctx context.Context) []report.Finding {
	if s == nil || (!s.healthGate && !s.leakCheck && !s.resourceCheck) {
		return nil
	}
	findings := s.setupErrs
	if s.exec == nil {
		if s.resourceCheck {
			findings = append(findings, s.resourceFindings(ctx, nil)...)
		}
		return findings
	}

	var first leak.Pass
	if s.leakCheck {
		first = s.takeLeakPass(ctx)
	}

	// The confirmation gap is what separates "this run leaked it" from
	// "another run was mid-provision".
	confirmed := sleepCtx(ctx, s.confirmGap)

	var afterSnap *health.Snapshot
	// The health snapshot comes after the gap so it also covers it: a pod
	// that crashes during the confirmation window is still the run's problem.
	if s.healthGate || s.resourceCheck {
		afterSnap = s.takeAfterSnapshot(ctx)
	}
	if s.healthGate {
		findings = append(findings, health.Compare(s.before, afterSnap)...)
	}
	if s.resourceCheck {
		findings = append(findings, s.resourceFindings(ctx, afterSnap)...)
	}
	if s.leakCheck {
		findings = append(findings, s.leakFindings(ctx, first, confirmed)...)
	}
	return findings
}

// splitsAtCleanup reports whether the leak check can be deferred until after
// cleanup. It needs a working toolbox: without one the leak check has already
// reported its warning and there is nothing left to run.
func (s *probeSession) splitsAtCleanup() bool {
	return s != nil && s.leakCheck && s.exec != nil
}

// finishHealth is finish for the health gate alone, plus any setup warnings.
// The FIO path calls it before cleanup, while the workload's pods and PVCs
// still exist, and calls finishLeak after cleanup.
func (s *probeSession) finishHealth(ctx context.Context) []report.Finding {
	if s == nil || (!s.healthGate && !s.leakCheck && !s.resourceCheck) {
		return nil
	}
	findings := s.setupErrs
	if s.exec == nil && !s.resourceCheck {
		return findings
	}

	var afterSnap *health.Snapshot
	if s.exec != nil && (s.healthGate || s.resourceCheck) {
		afterSnap = s.takeAfterSnapshot(ctx)
	}
	if s.healthGate && afterSnap != nil {
		findings = append(findings, health.Compare(s.before, afterSnap)...)
	}
	if s.resourceCheck {
		findings = append(findings, s.resourceFindings(ctx, afterSnap)...)
	}
	return findings
}

func (s *probeSession) takeAfterSnapshot(ctx context.Context) *health.Snapshot {
	after := health.Take(ctx, s.exec, s.client, s.toolsNS)
	if s.before != nil {
		logErrs, err := health.ScrapeOperatorLogs(ctx, s.client, s.toolsNS, s.before.At)
		after.OperatorErrors = logErrs
		if err != nil {
			after.OperatorErr = err.Error()
		}
	}
	return after
}

func (s *probeSession) resourceFindings(ctx context.Context, afterSnap *health.Snapshot) []report.Finding {
	if !s.resourceCheck {
		return nil
	}
	var podSeries map[string][]resource.PodMetrics
	var nodeSnaps [][]resource.NodeMetrics
	if s.sampler != nil {
		podSeries, nodeSnaps = s.sampler.Stop()
	}

	nsCfg := resource.DefaultNamespaceAnalysisConfig()
	nsCfg.Namespace = s.toolsNS
	nsRes := resource.AnalyzeNamespacePods(podSeries, nsCfg)

	var latestNodes []resource.NodeMetrics
	if len(nodeSnaps) > 0 {
		latestNodes = nodeSnaps[len(nodeSnaps)-1]
	}
	nodeCfg := resource.DefaultNodeAnalysisConfig()
	nodeRes := resource.AnalyzeNodes(latestNodes, nil, nodeCfg)

	allBugs := append(nsRes.Bugs, nodeRes.Bugs...)

	var podStates []health.PodState
	var events []health.EventState
	var operatorLogs []health.LogError
	if afterSnap != nil {
		podStates = afterSnap.Pods
		events = afterSnap.Events
		operatorLogs = afterSnap.OperatorErrors
	}

	correlated := resource.CorrelateFindings(allBugs, podStates, events, operatorLogs, nil)
	var findings []report.Finding
	for _, b := range correlated {
		findings = append(findings, b.ToFinding())
	}
	return findings
}

// finishLeak runs both leak confirmation passes. Called after cleanup, it
// sees what the teardown stranded — a leaked image on PVC or snapshot
// deletion is the classic leak, and invisible while the objects still exist.
func (s *probeSession) finishLeak(ctx context.Context) []report.Finding {
	if !s.splitsAtCleanup() {
		return nil
	}
	first := s.takeLeakPass(ctx)
	confirmed := sleepCtx(ctx, s.confirmGap)
	return s.leakFindings(ctx, first, confirmed)
}

func (s *probeSession) healthFindings(ctx context.Context) []report.Finding {
	after := health.Take(ctx, s.exec, s.client, s.toolsNS)
	// Operator logs are read from the baseline time forward, so a run
	// with no baseline snapshot reads none (see ScrapeOperatorLogs).
	if s.before != nil {
		logErrs, err := health.ScrapeOperatorLogs(ctx, s.client, s.toolsNS, s.before.At)
		after.OperatorErrors = logErrs
		if err != nil {
			after.OperatorErr = err.Error()
		}
	}
	return health.Compare(s.before, after)
}

func (s *probeSession) leakFindings(ctx context.Context, first leak.Pass, confirmed bool) []report.Finding {
	if !confirmed {
		log.Printf("leak check: cancelled before the confirmation pass; skipping")
		return []report.Finding{{
			Kind:     "leak-probe-failed",
			Severity: report.SeverityWarn,
			Summary:  "skipped: cancelled before the confirmation pass",
		}}
	}
	second := s.takeLeakPass(ctx)
	return leak.Reconcile(s.baseline, first, second)
}

func (s *probeSession) takeLeakPass(ctx context.Context) leak.Pass {
	p := leak.Pass{Ceph: leak.CollectCeph(ctx, s.exec, s.pools, s.fsName, s.radosNS)}
	kube, err := leak.CollectKube(ctx, s.client, leak.CephCSIDriverSuffixes)
	if err != nil {
		// Leave Kube nil. Reconcile refuses to report orphans without both
		// inventories, because an absent one would mean "Kubernetes owns
		// nothing" and accuse the entire backend.
		p.Ceph.Errors = append(p.Ceph.Errors, err.Error())
		return p
	}
	p.Kube = kube
	return p
}

// sleepCtx waits d, reporting false if the context ended first.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// cephFSNameFromStorageClass maps the CephFS StorageClass to the filesystem
// name, mirroring rbdPoolFromStorageClass: ODF names the class
// "<cluster>-cephfs" and the filesystem "<cluster>-cephfilesystem". Only a
// fallback; resolveTargets prefers the StorageClass's own fsName parameter.
func cephFSNameFromStorageClass(sc string) string {
	if strings.HasSuffix(sc, "-cephfs") {
		return strings.TrimSuffix(sc, "-cephfs") + "-cephfilesystem"
	}
	return "ocs-storagecluster-cephfilesystem"
}
