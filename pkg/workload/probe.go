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
)

// cephCSIDrivers are the provisioners whose volumes the leak check owns.
// Anything else in the PV list belongs to another storage vendor and is
// counted but never reconciled.
func cephCSIDrivers(toolsNS string) []string {
	return []string{
		toolsNS + ".rbd.csi.ceph.com",
		toolsNS + ".cephfs.csi.ceph.com",
	}
}

// probeSession holds the before-state of the cluster-level checks. It is
// created before the workload runs and closed after, so the findings describe
// what the workload did rather than what it found.
//
// An inert session (neither check enabled) costs nothing and returns no
// findings, which is what keeps the default run byte-identical to before.
type probeSession struct {
	cfg    *config.Config
	client *k8s.Client
	exec   health.ExecFunc

	healthGate bool
	leakCheck  bool

	before     *health.Snapshot
	firstPass  leak.Pass
	setupErrs  []report.Finding
	pools      []string
	fsName     string
	drivers    []string
	toolsNS    string
	confirmGap time.Duration
}

func startProbes(ctx context.Context, cfg *config.Config, client *k8s.Client) *probeSession {
	checks := cfg.Cluster.Checks
	s := &probeSession{
		cfg:        cfg,
		client:     client,
		healthGate: checks.HealthGate,
		leakCheck:  checks.LeakCheck,
		toolsNS:    checks.ToolsNS,
		confirmGap: checks.ConfirmDelay.Duration(),
	}
	if !s.healthGate && !s.leakCheck {
		return s
	}
	if s.toolsNS == "" {
		s.toolsNS = config.NewDefault().Cluster.Checks.ToolsNS
	}
	s.pools = []string{rbdPoolFromStorageClass(cfg.Cluster.RBD.StorageClass)}
	s.fsName = cephFSNameFromStorageClass(cfg.Cluster.CephFS.StorageClass)
	s.drivers = cephCSIDrivers(s.toolsNS)

	exec, err := health.ToolboxExec(client, s.toolsNS)
	if err != nil {
		// No toolbox is a very common cluster shape. Record it as a warning
		// per enabled check and let the run proceed: losing the oracle must
		// never cost the workload result.
		log.Printf("cluster checks: %v (checks will report a warning)", err)
		if s.healthGate {
			s.setupErrs = append(s.setupErrs, report.Finding{
				Kind:     "probe-failed",
				Severity: report.SeverityWarn,
				Summary:  "could not read cluster health",
				Detail:   err.Error(),
			})
		}
		if s.leakCheck {
			s.setupErrs = append(s.setupErrs, report.Finding{
				Kind:     "leak-probe-failed",
				Severity: report.SeverityWarn,
				Summary:  "could not list the Ceph backend",
				Detail:   err.Error(),
			})
		}
		return s
	}
	s.exec = exec

	if s.healthGate {
		s.before = health.Take(ctx, exec, client, s.toolsNS)
		if s.before.Status != nil {
			log.Printf("health gate: baseline %s, %d/%d OSDs up, %d PGs not active+clean",
				s.before.Status.Health, s.before.Status.OSDsUp,
				s.before.Status.OSDsTotal, s.before.Status.PGsNotActiveClean)
		}
	}
	if s.leakCheck {
		s.firstPass = s.takeLeakPass(ctx)
	}
	return s
}

// finish captures the after-state and turns both comparisons into findings.
func (s *probeSession) finish(ctx context.Context) []report.Finding {
	if s == nil || (!s.healthGate && !s.leakCheck) {
		return nil
	}
	findings := s.setupErrs
	if s.exec == nil {
		return findings
	}

	if s.healthGate {
		after := health.Take(ctx, s.exec, s.client, s.toolsNS)
		findings = append(findings, health.Compare(s.before, after)...)
	}

	if s.leakCheck {
		// The confirmation gap is what separates "this run leaked it" from
		// "another run was mid-provision". Skip it if the context is done;
		// a single-pass reconcile then reports nothing, which is the safe
		// direction to fail.
		if !sleepCtx(ctx, s.confirmGap) {
			log.Printf("leak check: cancelled before the confirmation pass; skipping")
			return findings
		}
		second := s.takeLeakPass(ctx)
		findings = append(findings, leak.Reconcile(s.firstPass, second)...)
	}
	return findings
}

func (s *probeSession) takeLeakPass(ctx context.Context) leak.Pass {
	p := leak.Pass{Ceph: leak.CollectCeph(ctx, s.exec, s.pools, s.fsName)}
	kube, err := leak.CollectKube(ctx, s.client, s.drivers)
	if err != nil {
		p.Ceph.Errors = append(p.Ceph.Errors, err.Error())
		// An empty-but-non-nil inventory would make every backend object look
		// orphaned. Leave Kube nil and let Reconcile see no confirmed orphans.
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
// "<cluster>-cephfs" and the filesystem "<cluster>-cephfilesystem".
func cephFSNameFromStorageClass(sc string) string {
	if strings.HasSuffix(sc, "-cephfs") {
		return strings.TrimSuffix(sc, "-cephfs") + "-cephfilesystem"
	}
	return "ocs-storagecluster-cephfilesystem"
}
