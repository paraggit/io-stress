package workload

import (
	"testing"

	"github.com/red-hat-storage/odf-io-stress/pkg/config"
	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

func TestJobSpecCarriesRunIDConcurrencyAndTracking(t *testing.T) {
	cfg := config.NewDefault()
	cfg.Tools.Object.Enabled = true
	cfg.Tools.Object.Seed = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	cfg.Tools.Object.WorkerConcurrency = 10
	cfg.Tools.Object.TrackInflight = true
	cfg.Cluster.RunID = "abcd1234"
	o := &objectRun{cfg: cfg, collector: report.NewCollector()}

	job := waveJob{Worker: 0, Workers: 1, Buckets: []bucketBind{{Name: "b", Ordinal: 0}}}
	spec, _, err := o.jobSpec("write", "write", job)
	if err != nil {
		t.Fatal(err)
	}
	if spec.RunID != "abcd1234" {
		t.Errorf("RunID = %q, want abcd1234", spec.RunID)
	}
	if spec.Concurrency != 10 {
		t.Errorf("Concurrency = %d, want 10", spec.Concurrency)
	}
	if !spec.TrackInflight {
		t.Error("TrackInflight = false, want true")
	}
}

// The diagnostic is opt-in: a run that never mentions it must not pay for it.
func TestJobSpecTrackingIsOffByDefault(t *testing.T) {
	cfg := config.NewDefault()
	cfg.Tools.Object.Enabled = true
	cfg.Tools.Object.Seed = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	o := &objectRun{cfg: cfg, collector: report.NewCollector()}

	job := waveJob{Worker: 0, Workers: 1, Buckets: []bucketBind{{Name: "b", Ordinal: 0}}}
	spec, _, err := o.jobSpec("write", "write", job)
	if err != nil {
		t.Fatal(err)
	}
	if spec.TrackInflight {
		t.Fatal("TrackInflight is on without --object-track-inflight")
	}
}

func TestUsedRunOptionsRecordsConcurrencyCell(t *testing.T) {
	cfg := config.NewDefault()
	cfg.Tools.Object.Enabled = true
	cfg.Tools.Object.Workers = 4
	cfg.Tools.Object.WorkerConcurrency = 10
	cfg.Tools.Object.TrackInflight = true

	got := usedRunOptions(cfg, "", "")
	if got.ObjectWorkers != 4 || got.ObjectConcurrency != 10 || !got.ObjectTrackInflight {
		t.Fatalf("options = workers %d concurrency %d track %v, want 4, 10, true",
			got.ObjectWorkers, got.ObjectConcurrency, got.ObjectTrackInflight)
	}
}
