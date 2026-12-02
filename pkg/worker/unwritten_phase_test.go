package worker

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/red-hat-storage/odf-io-stress/pkg/config"
	"github.com/red-hat-storage/odf-io-stress/pkg/objstore"
	"github.com/red-hat-storage/odf-io-stress/pkg/objstore/fakes3"
	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

const phaseObjects = 8

func phaseSpec(srv *fakes3.Server, role string, ranges [][2]uint64) *Spec {
	return &Spec{
		SpecVersion:      SpecVersion,
		Phase:            role,
		Role:             role,
		Worker:           0,
		Workers:          1,
		Seed:             strings.Repeat("cd", 32),
		ObjectsPerBucket: phaseObjects,
		KeyPrefix:        "objstress",
		KeyLayout:        "hashed",
		SizeMix:          []config.SizeWeight{{Size: "1KB", Weight: 1}},
		Concurrency:      1,
		MaxRetries:       0,
		InsecureTLS:      true,
		VerifyMode:       "full",
		Buckets: []BucketSpec{{
			Name:            "b",
			Ordinal:         0,
			Endpoint:        srv.URL,
			Region:          "us-east-1",
			UnwrittenRanges: ranges,
		}},
	}
}

func runPhase(t *testing.T, spec *Spec) report.ObjectResult {
	t.Helper()
	var buf bytes.Buffer
	runErr := Run(context.Background(), spec, &buf)
	results, err := ParseResults(buf.String())
	if err != nil {
		t.Fatalf("parsing results (run err %v): %v", runErr, err)
	}
	if len(results) != 1 {
		t.Fatalf("got %d results, want 1", len(results))
	}
	return results[0]
}

// The point of the ledger. A fault kills some writes; the verify pass that
// follows must report those objects as expected-absent, while an object the
// cluster actually lost still fails. Without the ledger both look identical.
func TestUnwrittenLedgerSeparatesNeverWrittenFromLost(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKID")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "SECRET")

	srv := fakes3.NewTLS(t)
	srv.CreateBucket("b")

	// AccessDenied is terminal, so these two writes never land and never
	// retry. Skip lets the first few objects through first.
	srv.InjectGlobalFault(fakes3.Fault{
		StatusCode: 403,
		Code:       "AccessDenied",
		Skip:       4,
		Remaining:  2,
	})

	write := runPhase(t, phaseSpec(srv, "write", nil))
	srv.ClearFaults()

	if write.ObjectsFail == 0 {
		t.Fatal("write phase should have recorded the faulted writes as failures")
	}
	if write.UnwrittenCount != write.ObjectsFail {
		t.Errorf("unwrittenCount = %d, objectsFail = %d; every failed write should be on the ledger",
			write.UnwrittenCount, write.ObjectsFail)
	}
	if len(write.UnwrittenRanges) == 0 {
		t.Fatal("write phase reported failures but an empty ledger")
	}

	// Verify without the ledger: the absent objects are indistinguishable
	// from objects the cluster lost, so they are reported as failures.
	blind := runPhase(t, phaseSpec(srv, "verify", nil))
	if blind.ObjectsFail != write.UnwrittenCount {
		t.Errorf("verify without the ledger failed %d objects, want %d (the never-written ones)",
			blind.ObjectsFail, write.UnwrittenCount)
	}

	// Verify with the ledger: the same absences are explained and skipped.
	informed := runPhase(t, phaseSpec(srv, "verify", write.UnwrittenRanges))
	if informed.ObjectsFail != 0 {
		t.Errorf("verify with the ledger failed %d objects, want 0: %s", informed.ObjectsFail, informed.Error)
	}
	if informed.SkippedUnwritten != write.UnwrittenCount {
		t.Errorf("skippedUnwritten = %d, want %d", informed.SkippedUnwritten, write.UnwrittenCount)
	}
	if informed.ObjectsOK != phaseObjects-write.UnwrittenCount {
		t.Errorf("objectsOk = %d, want %d; everything written must still be verified",
			informed.ObjectsOK, phaseObjects-write.UnwrittenCount)
	}
}

// The ledger must not mask a real loss: an object that was written and then
// disappeared is outside the excluded ranges and still fails verification.
func TestUnwrittenLedgerStillCatchesALostObject(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKID")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "SECRET")

	srv := fakes3.NewTLS(t)
	srv.CreateBucket("b")

	srv.InjectGlobalFault(fakes3.Fault{StatusCode: 403, Code: "AccessDenied", Skip: 4, Remaining: 2})
	write := runPhase(t, phaseSpec(srv, "write", nil))
	srv.ClearFaults()
	if write.UnwrittenCount == 0 {
		t.Fatal("expected the fault to leave some objects unwritten")
	}

	// Drop one object that was written successfully, simulating storage
	// losing an object it acknowledged.
	var dropped string
	for i := uint64(0); i < phaseObjects; i++ {
		key, err := objstore.Key("hashed", "objstress", i)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := srv.Object("b", key); ok {
			srv.DropObject("b", key)
			dropped = key
			break
		}
	}
	if dropped == "" {
		t.Fatal("no successfully written object to drop")
	}

	informed := runPhase(t, phaseSpec(srv, "verify", write.UnwrittenRanges))
	if informed.ObjectsFail != 1 {
		t.Errorf("objectsFail = %d, want 1; the ledger must not excuse a lost object (err=%q)",
			informed.ObjectsFail, informed.Error)
	}
	if informed.SkippedUnwritten != write.UnwrittenCount {
		t.Errorf("skippedUnwritten = %d, want %d", informed.SkippedUnwritten, write.UnwrittenCount)
	}
}

// Sustained mode keeps re-walking the shard until the window closes, so a
// write phase moves more objects than the shard holds.
func TestSustainedWriteRewalksTheShard(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKID")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "SECRET")

	srv := fakes3.NewTLS(t)
	srv.CreateBucket("b")

	spec := phaseSpec(srv, "write", nil)
	spec.Duration = config.Duration(300 * time.Millisecond)
	start := time.Now()
	res := runPhase(t, spec)
	elapsed := time.Since(start)

	if res.Generations == 0 {
		t.Fatal("sustained write did not re-walk its shard")
	}
	if res.ObjectsOK <= phaseObjects {
		t.Errorf("objectsOk = %d, want more than one pass over %d objects", res.ObjectsOK, phaseObjects)
	}
	if elapsed < 300*time.Millisecond {
		t.Errorf("sustained write returned after %v, before its window closed", elapsed)
	}
	// Rewrites are byte-identical, so a verify over the same seed still passes.
	if v := runPhase(t, phaseSpec(srv, "verify", nil)); v.ObjectsFail != 0 {
		t.Errorf("verify after a sustained write failed %d objects: %s", v.ObjectsFail, v.Error)
	}
}

// Verify must never sustain: it is the quiescent check after the load stops.
func TestVerifyIgnoresDuration(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKID")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "SECRET")

	srv := fakes3.NewTLS(t)
	srv.CreateBucket("b")
	runPhase(t, phaseSpec(srv, "write", nil))

	spec := phaseSpec(srv, "verify", nil)
	spec.Duration = config.Duration(2 * time.Second)
	start := time.Now()
	res := runPhase(t, spec)

	if res.Generations != 0 {
		t.Errorf("generations = %d, want 0; verify must not sustain", res.Generations)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("verify took %v; it honoured a duration it should ignore", elapsed)
	}
}
