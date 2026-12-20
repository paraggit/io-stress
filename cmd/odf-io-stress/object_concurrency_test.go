package main

import (
	"testing"

	"github.com/red-hat-storage/odf-io-stress/pkg/config"
	"github.com/spf13/pflag"
)

func objectFlagSet(t *testing.T, args ...string) (*pflag.FlagSet, *config.Config) {
	t.Helper()
	fs := pflag.NewFlagSet("run", pflag.ContinueOnError)
	addRunFlags(fs, runFlagsObject)
	if err := fs.Parse(args); err != nil {
		t.Fatal(err)
	}
	cfg := config.NewDefault()
	cfg.Tools.Object.Enabled = true
	return fs, cfg
}

// The four cells of the concurrency matrix: workers x in-worker concurrency.
func TestObjectConcurrencyMatrixFlags(t *testing.T) {
	for _, tc := range []struct{ workers, conc string }{
		{"1", "1"}, {"4", "1"}, {"1", "10"}, {"4", "10"},
	} {
		t.Run("w"+tc.workers+"-c"+tc.conc, func(t *testing.T) {
			fs, cfg := objectFlagSet(t, "--object-workers", tc.workers, "--object-concurrency", tc.conc, "--object-track-inflight")
			if err := config.ApplyChangedFlags(fs, cfg); err != nil {
				t.Fatal(err)
			}
			o := cfg.Tools.Object
			wantW, wantC := atoi(t, tc.workers), atoi(t, tc.conc)
			if o.Workers != wantW || o.WorkerConcurrency != wantC || !o.TrackInflight {
				t.Fatalf("workers=%d concurrency=%d track=%v, want %d %d true", o.Workers, o.WorkerConcurrency, o.TrackInflight, wantW, wantC)
			}
			if err := config.Validate(cfg); err != nil {
				t.Fatalf("cell rejected by validation: %v", err)
			}
		})
	}
}

// A run that names neither flag keeps the profile's concurrency and does not
// turn the diagnostic on.
func TestObjectConcurrencyFlagsDefaultToProfile(t *testing.T) {
	fs, cfg := objectFlagSet(t)
	want := cfg.Tools.Object.WorkerConcurrency
	if err := config.ApplyChangedFlags(fs, cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.Tools.Object.WorkerConcurrency != want || cfg.Tools.Object.TrackInflight {
		t.Fatalf("concurrency=%d track=%v, want %d false", cfg.Tools.Object.WorkerConcurrency, cfg.Tools.Object.TrackInflight, want)
	}
}

func TestObjectConcurrencyZeroIsRejected(t *testing.T) {
	fs, cfg := objectFlagSet(t, "--object-concurrency", "0")
	if err := config.ApplyChangedFlags(fs, cfg); err != nil {
		t.Fatal(err)
	}
	if err := config.Validate(cfg); err == nil {
		t.Fatal("--object-concurrency 0 passed validation")
	}
}

func atoi(t *testing.T, s string) int {
	t.Helper()
	n := 0
	for _, r := range s {
		n = n*10 + int(r-'0')
	}
	return n
}
