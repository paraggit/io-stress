# Health Gate and Backend Leak Check Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make every existing suite fail when the run damaged the Ceph cluster or leaked a backend resource, instead of passing blind.

**Architecture:** Two new packages whose cores are pure functions over captured command output, so they are fully testable without a cluster. `pkg/health` snapshots Ceph and CSI state before and after a run and diffs the two. `pkg/leak` lists the backend inventory (RBD images, CephFS subvolumes, ceph-csi omap keys, RBD trash) and reconciles it against the cluster's PVs and VolumeSnapshotContents. Both emit a shared `report.Finding`, which lands in `summary.json` and escalates a passing run to a new exit code 4.

**Tech Stack:** Go 1.26.0, client-go v0.36.2 (clientset + dynamic + fakes), cobra/pflag, existing `k8s.ExecInPod` against the `rook-ceph-tools` pod.

**Spec:** `docs/superpowers/specs/2026-12-26-odf-resiliency-framework-design.md` — this plan implements §5 P0 weeks 1–3 (`pkg/health`, `pkg/leak`, scenario **LC-01**) and the §6 call-2 decision to put the gate behind a flag.

## Global Constraints

- Module path `github.com/red-hat-storage/odf-io-stress`; Go directive `go 1.26.0`.
- No new third-party dependencies. `go.mod` must be unchanged by this work.
- Tests run as `make test` (`go test -race -count=1 ./...`). Every new package needs tests that pass under `-race` with no cluster.
- Exec against the cluster goes through a `func(ctx, cmd []string) ([]byte, error)` field so tests inject canned output. No test may construct a `rest.Config` or dial a network.
- Default behaviour is unchanged: with neither `--health-gate` nor `--leak-check` set, no new command runs against the cluster and `summary.json` gains no new keys.
- A finding never downgrades a failure. Exit code 4 is reached only from exit code 0.
- Backward compatibility: `AgentSummary` gains one optional field (`findings`, `omitempty`). No existing field changes name, type, or meaning.
- Ceph tools namespace default is `openshift-storage`.

## Review Focus

Input classes the spec implies but that no task's happy path exercises. Each has its test pinned to the owning task.

1. **The `rook-ceph-tools` pod does not exist** (common on clusters where the toolbox is not deployed). The probe must degrade to a warning finding and let the run finish, never abort it. → Task 9.
2. **Malformed or truncated JSON from `ceph status`** (toolbox restarting, exec stream cut). Parsing must return an error naming the command, not panic on a nil map. → Task 2.
3. **A PV for another tenant's StorageClass / a non-ceph CSI driver** is in the cluster-wide PV list. Reconcile must ignore foreign drivers rather than reporting every ceph image as orphaned. → Task 7.
4. **An image created by a concurrent run between the two confirmation passes.** The two-pass rule must suppress it; a one-pass orphan is not a finding. → Task 7.
5. **`rbd ls` on a pool that does not exist** (wrong StorageClass → pool mapping). Must produce one warning finding naming the pool, not a hard error that fails an otherwise-good run. → Task 5.

---

### Task 1: `report.Finding`, summary surfacing, and exit code 4

**Files:**
- Create: `pkg/report/finding.go`
- Create: `pkg/report/finding_test.go`
- Modify: `pkg/report/agent.go:14-47` (add `ExitHealth`, add `Findings` to `AgentSummary`)
- Modify: `pkg/report/summary.go:17-42` (print a findings line)
- Modify: `pkg/report/summary_test.go`

**Interfaces:**
- Consumes: nothing.
- Produces:
  ```go
  const ExitHealth = 4
  const (SeverityWarn = "warn"; SeverityError = "error")
  type Finding struct {
      Kind     string `json:"kind"`
      Severity string `json:"severity"`
      Summary  string `json:"summary"`
      Detail   string `json:"detail,omitempty"`
      Count    int    `json:"count,omitempty"`
  }
  func HasError(findings []Finding) bool
  func SortFindings(findings []Finding)   // errors before warns, then Kind, then Summary
  ```
  `AgentSummary.Findings []Finding \`json:"findings,omitempty"\``

- [ ] **Step 1: Write the failing test** in `pkg/report/finding_test.go`

```go
func TestHasError(t *testing.T) {
    if HasError([]Finding{{Severity: SeverityWarn}}) {
        t.Error("warn-only must not be an error")
    }
    if !HasError([]Finding{{Severity: SeverityWarn}, {Severity: SeverityError}}) {
        t.Error("any error makes the set an error")
    }
    if HasError(nil) {
        t.Error("nil must not be an error")
    }
}

func TestSortFindingsPutsErrorsFirst(t *testing.T) {
    f := []Finding{
        {Severity: SeverityWarn, Kind: "ceph-health", Summary: "b"},
        {Severity: SeverityError, Kind: "leak-rbd-image", Summary: "a"},
        {Severity: SeverityWarn, Kind: "ceph-health", Summary: "a"},
    }
    SortFindings(f)
    want := []string{"a", "a", "b"}
    for i, w := range want {
        if f[i].Summary != w {
            t.Errorf("index %d: got %q want %q", i, f[i].Summary, w)
        }
    }
    if f[0].Severity != SeverityError {
        t.Errorf("errors must sort first, got %q", f[0].Severity)
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./pkg/report/ -run 'TestHasError|TestSortFindings' -v`
Expected: FAIL — undefined: `HasError`, `SortFindings`, `Finding`.

- [ ] **Step 3: Implement `Finding`, `HasError`, `SortFindings` in `pkg/report/finding.go`**

`SortFindings` uses `sort.SliceStable` with the key order given in Interfaces.

- [ ] **Step 4: Add `ExitHealth = 4` and `Findings` to `AgentSummary`**

In `pkg/report/agent.go`, add `ExitHealth = 4` to the exit-code const block with a comment
saying it means the workload passed but a health or leak check failed, and add the
`Findings` field to `AgentSummary` after `Failures`.

- [ ] **Step 5: Write the failing test for the human summary line** in `pkg/report/summary_test.go`

```go
func TestWriteFindingsLine(t *testing.T) {
    var b bytes.Buffer
    WriteFindings(&b, []Finding{
        {Severity: SeverityError, Kind: "leak-rbd-image", Summary: "2 orphan RBD images", Count: 2},
        {Severity: SeverityWarn, Kind: "ceph-health", Summary: "HEALTH_WARN: 1 slow op"},
    })
    out := b.String()
    for _, want := range []string{"=== FINDINGS ===", "ERROR  leak-rbd-image", "WARN   ceph-health", "2 orphan RBD images"} {
        if !strings.Contains(out, want) {
            t.Errorf("missing %q in:\n%s", want, out)
        }
    }
}

func TestWriteFindingsEmptyPrintsNothing(t *testing.T) {
    var b bytes.Buffer
    WriteFindings(&b, nil)
    if b.Len() != 0 {
        t.Errorf("want no output, got %q", b.String())
    }
}
```

- [ ] **Step 6: Run test to verify it fails**

Run: `go test ./pkg/report/ -run TestWriteFindings -v`
Expected: FAIL — undefined: `WriteFindings`.

- [ ] **Step 7: Implement `WriteFindings(w io.Writer, findings []Finding)` in `pkg/report/finding.go`**

Sorts a copy with `SortFindings`, writes the `=== FINDINGS ===` header then one line per
finding as `  <SEVERITY padded to 5>  <kind>  <summary>`, and writes nothing at all for an
empty slice.

- [ ] **Step 8: Run the package tests**

Run: `go test -race ./pkg/report/`
Expected: PASS.

- [ ] **Step 9: Commit**

```bash
git add pkg/report/finding.go pkg/report/finding_test.go pkg/report/agent.go pkg/report/summary.go pkg/report/summary_test.go
git commit -m "feat(report): add Finding type, findings in summary.json, exit code 4"
```

---

### Task 2: Parse `ceph status` and `ceph health detail`

**Files:**
- Create: `pkg/health/ceph.go`
- Create: `pkg/health/ceph_test.go`

**Interfaces:**
- Consumes: nothing.
- Produces:
  ```go
  type Check struct { Code, Severity, Summary string }
  type Status struct {
      Health             string           // HEALTH_OK | HEALTH_WARN | HEALTH_ERR
      Checks             []Check
      PGStates           map[string]int   // state string -> pg count
      PGsTotal           int
      PGsNotActiveClean  int
      OSDsTotal, OSDsUp, OSDsIn int
      MONsInQuorum       int
      MDSsUp             int
      SlowOps            int
      BlocklistedClients int
  }
  func ParseStatus(raw []byte) (*Status, error)
  func ParseBlocklist(raw []byte) (int, error)
  ```

`ParseStatus` reads the `ceph status --format json` document: `health.status`,
`health.checks` (map of code → `{severity, summary.message}`), `pgmap.pgs_by_state`
(array of `{state_name, count}`), `pgmap.num_pgs`, `osdmap.num_osds`/`num_up_osds`/
`num_in_osds`, `quorum` (array length), `fsmap.up`. `PGsNotActiveClean` is `PGsTotal`
minus the count of the exact state `active+clean`. `SlowOps` is parsed out of the
`SLOW_OPS` check summary message (leading integer), 0 when the check is absent.

- [ ] **Step 1: Write the failing tests** in `pkg/health/ceph_test.go`

Use a `const healthyStatusJSON` and a `const warnStatusJSON` fixture in the test file.
`warnStatusJSON` must contain `health.status: "HEALTH_WARN"`, a `SLOW_OPS` check whose
summary message is `"3 slow ops, oldest one blocked for 61 sec"`, `pgs_by_state` of
`[{"state_name":"active+clean","count":96},{"state_name":"active+undersized","count":4}]`,
`num_osds: 6`, `num_up_osds: 5`, `num_in_osds: 6`, a `quorum` of `[0,1,2]`, and `fsmap.up: 1`.

```go
func TestParseStatusHealthy(t *testing.T) {
    s, err := ParseStatus([]byte(healthyStatusJSON))
    if err != nil { t.Fatal(err) }
    if s.Health != "HEALTH_OK" { t.Errorf("Health = %q", s.Health) }
    if s.PGsNotActiveClean != 0 { t.Errorf("PGsNotActiveClean = %d, want 0", s.PGsNotActiveClean) }
    if s.SlowOps != 0 { t.Errorf("SlowOps = %d, want 0", s.SlowOps) }
}

func TestParseStatusWarn(t *testing.T) {
    s, err := ParseStatus([]byte(warnStatusJSON))
    if err != nil { t.Fatal(err) }
    if s.Health != "HEALTH_WARN" { t.Errorf("Health = %q", s.Health) }
    if s.PGsTotal != 100 { t.Errorf("PGsTotal = %d, want 100", s.PGsTotal) }
    if s.PGsNotActiveClean != 4 { t.Errorf("PGsNotActiveClean = %d, want 4", s.PGsNotActiveClean) }
    if s.OSDsUp != 5 || s.OSDsTotal != 6 { t.Errorf("OSDs up/total = %d/%d, want 5/6", s.OSDsUp, s.OSDsTotal) }
    if s.MONsInQuorum != 3 { t.Errorf("MONsInQuorum = %d, want 3", s.MONsInQuorum) }
    if s.MDSsUp != 1 { t.Errorf("MDSsUp = %d, want 1", s.MDSsUp) }
    if s.SlowOps != 3 { t.Errorf("SlowOps = %d, want 3", s.SlowOps) }
    if len(s.Checks) == 0 { t.Error("want at least one check") }
}

// Review Focus item 2.
func TestParseStatusRejectsMalformedJSON(t *testing.T) {
    for _, raw := range []string{"", "not json", `{"health":`, `{"health": "a string"}`} {
        if _, err := ParseStatus([]byte(raw)); err == nil {
            t.Errorf("ParseStatus(%q) = nil error, want error", raw)
        }
    }
}

func TestParseBlocklist(t *testing.T) {
    out := "10.128.2.17:0/1234567 2026-12-26T10:00:00.000000+0000\n10.128.2.18:0/7654321 2026-12-26T10:05:00.000000+0000\n"
    n, err := ParseBlocklist([]byte(out))
    if err != nil { t.Fatal(err) }
    if n != 2 { t.Errorf("n = %d, want 2", n) }
}

func TestParseBlocklistEmpty(t *testing.T) {
    for _, raw := range []string{"", "\n", "listed 0 entries\n"} {
        n, err := ParseBlocklist([]byte(raw))
        if err != nil { t.Fatalf("raw %q: %v", raw, err) }
        if n != 0 { t.Errorf("raw %q: n = %d, want 0", raw, n) }
    }
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/health/ -v`
Expected: FAIL — package does not exist / undefined `ParseStatus`.

- [ ] **Step 3: Implement `Check`, `Status`, `ParseStatus`, `ParseBlocklist` in `pkg/health/ceph.go`**

Unmarshal into an unexported struct mirroring the `ceph status` shape rather than
`map[string]any`, so a type mismatch is a decode error. `ParseBlocklist` counts non-blank
lines that are not the `listed N entries` trailer.

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test -race ./pkg/health/`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add pkg/health/ceph.go pkg/health/ceph_test.go
git commit -m "feat(health): parse ceph status and osd blocklist output"
```

---

### Task 3: Summarize CSI and ODF pod state

**Files:**
- Create: `pkg/health/pods.go`
- Create: `pkg/health/pods_test.go`

**Interfaces:**
- Consumes: nothing.
- Produces:
  ```go
  type PodState struct {
      Name         string `json:"name"`
      Phase        string `json:"phase"`
      Ready        bool   `json:"ready"`
      RestartCount int32  `json:"restartCount"`
  }
  func SummarizePods(pods []corev1.Pod) []PodState   // sorted by Name
  func PodDelta(before, after []PodState) (restarted []PodState, notReady []PodState)
  ```

`SummarizePods` sums `RestartCount` across all container statuses. `Ready` is the
`PodReady` condition being `True`. `PodDelta` reports a pod in `restarted` when its
`RestartCount` in `after` exceeds the value in `before` (a pod absent from `before`
counts as 0), with the `after` state carrying the new total; `notReady` is every pod in
`after` that is not ready.

- [ ] **Step 1: Write the failing tests** in `pkg/health/pods_test.go`

Add a test helper `func pod(name, phase string, ready bool, restarts ...int32) corev1.Pod`
that builds one container status per element of `restarts`.

```go
func TestSummarizePodsSumsRestartsAcrossContainers(t *testing.T) {
    got := SummarizePods([]corev1.Pod{pod("csi-rbdplugin-abc", "Running", true, 2, 3)})
    if len(got) != 1 { t.Fatalf("len = %d, want 1", len(got)) }
    if got[0].RestartCount != 5 { t.Errorf("RestartCount = %d, want 5", got[0].RestartCount) }
    if !got[0].Ready { t.Error("want Ready") }
}

func TestSummarizePodsSortsByName(t *testing.T) {
    got := SummarizePods([]corev1.Pod{pod("b", "Running", true, 0), pod("a", "Running", true, 0)})
    if got[0].Name != "a" || got[1].Name != "b" {
        t.Errorf("not sorted: %v", got)
    }
}

func TestPodDeltaDetectsRestart(t *testing.T) {
    before := []PodState{{Name: "a", RestartCount: 1, Ready: true}, {Name: "b", RestartCount: 0, Ready: true}}
    after := []PodState{{Name: "a", RestartCount: 3, Ready: true}, {Name: "b", RestartCount: 0, Ready: false}}
    restarted, notReady := PodDelta(before, after)
    if len(restarted) != 1 || restarted[0].Name != "a" || restarted[0].RestartCount != 3 {
        t.Errorf("restarted = %v", restarted)
    }
    if len(notReady) != 1 || notReady[0].Name != "b" {
        t.Errorf("notReady = %v", notReady)
    }
}

func TestPodDeltaTreatsNewPodAsZeroBaseline(t *testing.T) {
    restarted, _ := PodDelta(nil, []PodState{{Name: "new", RestartCount: 2, Ready: true}})
    if len(restarted) != 1 { t.Errorf("want the new pod's 2 restarts reported, got %v", restarted) }
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/health/ -run 'TestSummarizePods|TestPodDelta' -v`
Expected: FAIL — undefined `SummarizePods`.

- [ ] **Step 3: Implement `PodState`, `SummarizePods`, `PodDelta` in `pkg/health/pods.go`**

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test -race ./pkg/health/`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add pkg/health/pods.go pkg/health/pods_test.go
git commit -m "feat(health): summarize ODF pod readiness and restart counts"
```

---

### Task 4: The gate — diff two snapshots into findings

**Files:**
- Create: `pkg/health/gate.go`
- Create: `pkg/health/gate_test.go`

**Interfaces:**
- Consumes: `Status`, `PodState`, `PodDelta` (Tasks 2–3); `report.Finding`,
  `report.SeverityWarn`, `report.SeverityError` (Task 1).
- Produces:
  ```go
  type Snapshot struct {
      Status *Status    `json:"ceph,omitempty"`
      Pods   []PodState `json:"pods,omitempty"`
      Err    string     `json:"error,omitempty"`
  }
  func Compare(before, after *Snapshot) []report.Finding
  ```

Rules, each producing at most one finding:

| Condition | Kind | Severity |
|---|---|---|
| `after.Status.Health` is `HEALTH_ERR` | `ceph-health` | error |
| `after.Status.Health` is `HEALTH_WARN` and `before` was `HEALTH_OK` | `ceph-health` | error |
| `after.Status.Health` is `HEALTH_WARN` and `before` was too | `ceph-health` | warn (pre-existing) |
| `after.Status.PGsNotActiveClean > before`'s | `pg-not-clean` | error |
| `after.Status.SlowOps > 0` | `slow-ops` | error |
| `after.Status.BlocklistedClients > before`'s | `blocklist` | error |
| `after.Status.OSDsUp < before.Status.OSDsUp` | `osd-down` | error |
| `after.Status.MONsInQuorum < before`'s | `mon-quorum` | error |
| `PodDelta` restarted is non-empty | `pod-restart` | error |
| `PodDelta` notReady is non-empty | `pod-not-ready` | error |
| `after.Err != ""` | `probe-failed` | warn |

A nil `before` means no baseline was taken: skip every comparative rule and apply only the
absolute ones (`HEALTH_ERR`, `SlowOps`, `probe-failed`). A nil `after` returns nil.

- [ ] **Step 1: Write the failing tests** in `pkg/health/gate_test.go`

Add a helper `func findingKinds(f []report.Finding) []string`.

```go
func TestCompareCleanRunHasNoFindings(t *testing.T) {
    s := &Snapshot{Status: &Status{Health: "HEALTH_OK", PGsTotal: 100}}
    if got := Compare(s, &Snapshot{Status: &Status{Health: "HEALTH_OK", PGsTotal: 100}}); len(got) != 0 {
        t.Errorf("want no findings, got %v", got)
    }
}

func TestCompareNewWarnIsAnError(t *testing.T) {
    got := Compare(
        &Snapshot{Status: &Status{Health: "HEALTH_OK"}},
        &Snapshot{Status: &Status{Health: "HEALTH_WARN"}},
    )
    if len(got) != 1 || got[0].Kind != "ceph-health" || got[0].Severity != report.SeverityError {
        t.Fatalf("got %+v", got)
    }
}

func TestComparePreExistingWarnIsOnlyAWarning(t *testing.T) {
    got := Compare(
        &Snapshot{Status: &Status{Health: "HEALTH_WARN"}},
        &Snapshot{Status: &Status{Health: "HEALTH_WARN"}},
    )
    if len(got) != 1 || got[0].Severity != report.SeverityWarn {
        t.Fatalf("pre-existing warn must not fail the run: %+v", got)
    }
}

func TestCompareDetectsDegradation(t *testing.T) {
    before := &Snapshot{Status: &Status{Health: "HEALTH_OK", PGsNotActiveClean: 0, OSDsUp: 6, MONsInQuorum: 3}}
    after := &Snapshot{Status: &Status{Health: "HEALTH_ERR", PGsNotActiveClean: 7, SlowOps: 2, BlocklistedClients: 1, OSDsUp: 4, MONsInQuorum: 2}}
    kinds := findingKinds(Compare(before, after))
    for _, want := range []string{"ceph-health", "pg-not-clean", "slow-ops", "blocklist", "osd-down", "mon-quorum"} {
        if !slices.Contains(kinds, want) { t.Errorf("missing %q in %v", want, kinds) }
    }
    if report.HasError(Compare(before, after)) != true { t.Error("want HasError") }
}

func TestComparePodRestartIsAFinding(t *testing.T) {
    before := &Snapshot{Pods: []PodState{{Name: "csi-rbdplugin-a", RestartCount: 0, Ready: true}}}
    after := &Snapshot{Pods: []PodState{{Name: "csi-rbdplugin-a", RestartCount: 2, Ready: true}}}
    got := Compare(before, after)
    if len(got) != 1 || got[0].Kind != "pod-restart" { t.Fatalf("got %+v", got) }
    if !strings.Contains(got[0].Detail, "csi-rbdplugin-a") { t.Errorf("detail must name the pod: %q", got[0].Detail) }
}

func TestCompareWithNilBaselineSkipsComparativeRules(t *testing.T) {
    got := Compare(nil, &Snapshot{Status: &Status{Health: "HEALTH_WARN", PGsNotActiveClean: 5}})
    if slices.Contains(findingKinds(got), "pg-not-clean") {
        t.Error("pg-not-clean needs a baseline")
    }
}

func TestCompareProbeErrorIsOnlyAWarning(t *testing.T) {
    got := Compare(nil, &Snapshot{Err: "no rook-ceph-tools pod"})
    if len(got) != 1 || got[0].Kind != "probe-failed" || got[0].Severity != report.SeverityWarn {
        t.Fatalf("got %+v", got)
    }
}

func TestCompareNilAfterReturnsNil(t *testing.T) {
    if got := Compare(&Snapshot{}, nil); got != nil { t.Errorf("got %v", got) }
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/health/ -run TestCompare -v`
Expected: FAIL — undefined `Compare`, `Snapshot`.

- [ ] **Step 3: Implement `Snapshot` and `Compare` in `pkg/health/gate.go`**

One rule per table row, in the table's order. Every finding's `Detail` names the concrete
values that triggered it (`before` → `after`), and `pod-restart`/`pod-not-ready` list the
pod names.

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test -race ./pkg/health/`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add pkg/health/gate.go pkg/health/gate_test.go
git commit -m "feat(health): compare before/after snapshots into findings"
```

---

### Task 5: Parse the Ceph backend inventory

**Files:**
- Create: `pkg/leak/parse.go`
- Create: `pkg/leak/parse_test.go`

**Interfaces:**
- Consumes: nothing.
- Produces:
  ```go
  func ParseRBDList(raw []byte) ([]string, error)       // rbd ls -p <pool> --format json
  func ParseRBDTrash(raw []byte) ([]string, error)      // rbd trash ls -p <pool> --format json -> ids
  func ParseSubvolumeList(raw []byte) ([]string, error) // ceph fs subvolume ls <fs> --group_name csi --format json
  func ParseOmapKeys(raw []byte) []string               // rados listomapkeys, one per line
  ```

`ParseRBDList` decodes a JSON array of strings. `ParseRBDTrash` decodes a JSON array of
objects and returns each `name` (falling back to `id` when `name` is empty).
`ParseSubvolumeList` decodes a JSON array of `{"name": "..."}`. `ParseOmapKeys` splits on
newlines and drops blanks — it never fails, because `rados` prints bare text.

- [ ] **Step 1: Write the failing tests** in `pkg/leak/parse_test.go`

```go
func TestParseRBDList(t *testing.T) {
    got, err := ParseRBDList([]byte(`["csi-vol-aaa","csi-vol-bbb"]`))
    if err != nil { t.Fatal(err) }
    if !slices.Equal(got, []string{"csi-vol-aaa", "csi-vol-bbb"}) { t.Errorf("got %v", got) }
}

func TestParseRBDListEmpty(t *testing.T) {
    got, err := ParseRBDList([]byte(`[]`))
    if err != nil { t.Fatal(err) }
    if len(got) != 0 { t.Errorf("got %v", got) }
}

func TestParseRBDListRejectsGarbage(t *testing.T) {
    if _, err := ParseRBDList([]byte("rbd: error opening pool")); err == nil {
        t.Error("want an error for non-JSON output")
    }
}

func TestParseRBDTrash(t *testing.T) {
    got, err := ParseRBDTrash([]byte(`[{"id":"123","name":"csi-vol-ccc"},{"id":"456","name":""}]`))
    if err != nil { t.Fatal(err) }
    if !slices.Equal(got, []string{"csi-vol-ccc", "456"}) { t.Errorf("got %v", got) }
}

func TestParseSubvolumeList(t *testing.T) {
    got, err := ParseSubvolumeList([]byte(`[{"name":"csi-vol-ddd"},{"name":"csi-vol-eee"}]`))
    if err != nil { t.Fatal(err) }
    if !slices.Equal(got, []string{"csi-vol-ddd", "csi-vol-eee"}) { t.Errorf("got %v", got) }
}

func TestParseOmapKeys(t *testing.T) {
    got := ParseOmapKeys([]byte("csi.volume.aaa\ncsi.volume.bbb\n\n"))
    if !slices.Equal(got, []string{"csi.volume.aaa", "csi.volume.bbb"}) { t.Errorf("got %v", got) }
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/leak/ -v`
Expected: FAIL — package does not exist.

- [ ] **Step 3: Implement the four parsers in `pkg/leak/parse.go`**

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test -race ./pkg/leak/`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add pkg/leak/parse.go pkg/leak/parse_test.go
git commit -m "feat(leak): parse rbd, subvolume, trash and omap listings"
```

---

### Task 6: Kubernetes inventory and volume-handle mapping

**Files:**
- Modify: `pkg/k8s/snapshot.go:189-207` (export `rbdImageNameFromHandle`)
- Modify: `pkg/k8s/snapshot_test.go` (rename call sites)
- Create: `pkg/leak/kube.go`
- Create: `pkg/leak/kube_test.go`

**Interfaces:**
- Consumes: `k8s.Client`.
- Produces:
  ```go
  // in pkg/k8s
  func RBDImageNameFromHandle(handle, prefix string) string   // was rbdImageNameFromHandle

  // in pkg/leak
  const (PrefixVolume = "csi-vol-"; PrefixSnapshot = "csi-snap-")
  type KubeInventory struct {
      Images    map[string]string // expected backend name -> owning PV / content name
      Drivers   map[string]int    // csi driver -> count, for diagnostics
  }
  func CollectKube(ctx context.Context, c *k8s.Client, drivers []string) (*KubeInventory, error)
  func kubeNamesFromHandles(handles map[string]string, prefix string) map[string]string
  ```

`CollectKube` lists all PVs cluster-wide and all VolumeSnapshotContents via the dynamic
client. For each PV whose `spec.csi.driver` is in `drivers`, it maps
`spec.csi.volumeHandle` through `k8s.RBDImageNameFromHandle(handle, PrefixVolume)`. For
each VolumeSnapshotContent whose `spec.driver` matches, it maps
`status.snapshotHandle` through the same function with `PrefixSnapshot`. A PV with a
driver not in the list is counted in `Drivers` and otherwise ignored (Review Focus item 3).

- [ ] **Step 1: Export the handle mapper**

Rename `rbdImageNameFromHandle` to `RBDImageNameFromHandle` in `pkg/k8s/snapshot.go` and
update its two call sites (`GetSnapshotImageName` and any test). Keep the doc comment.

Run: `go build ./... && go test -race ./pkg/k8s/`
Expected: PASS.

- [ ] **Step 2: Write the failing test** in `pkg/leak/kube_test.go`

Build the client with `k8sfake.NewSimpleClientset` for PVs and
`dynamicfake.NewSimpleDynamicClientWithCustomListKinds` for VolumeSnapshotContents,
following the pattern in `pkg/k8s/rgw_test.go:18-40`. Add helpers
`func csiPV(name, driver, handle string) *corev1.PersistentVolume` and
`func snapContent(name, driver, handle string) *unstructured.Unstructured`.

```go
func TestCollectKubeMapsHandlesToImageNames(t *testing.T) {
    c := kubeTestClient(t,
        []*corev1.PersistentVolume{
            csiPV("pv-1", "openshift-storage.rbd.csi.ceph.com",
                "0001-0011-openshift-storage-0000000000000002-ef74f016-eefd-4363-b119-734ee1843795"),
        },
        []*unstructured.Unstructured{
            snapContent("snapcontent-1", "openshift-storage.rbd.csi.ceph.com",
                "0001-0011-openshift-storage-0000000000000002-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"),
        },
    )
    inv, err := CollectKube(context.Background(), c, []string{"openshift-storage.rbd.csi.ceph.com"})
    if err != nil { t.Fatal(err) }
    if _, ok := inv.Images["csi-vol-ef74f016-eefd-4363-b119-734ee1843795"]; !ok {
        t.Errorf("missing volume image, have %v", inv.Images)
    }
    if _, ok := inv.Images["csi-snap-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"]; !ok {
        t.Errorf("missing snapshot image, have %v", inv.Images)
    }
}

// Review Focus item 3.
func TestCollectKubeIgnoresForeignDrivers(t *testing.T) {
    c := kubeTestClient(t,
        []*corev1.PersistentVolume{
            csiPV("pv-aws", "ebs.csi.aws.com", "vol-0123456789"),
        }, nil)
    inv, err := CollectKube(context.Background(), c, []string{"openshift-storage.rbd.csi.ceph.com"})
    if err != nil { t.Fatal(err) }
    if len(inv.Images) != 0 { t.Errorf("foreign driver must be ignored, got %v", inv.Images) }
    if inv.Drivers["ebs.csi.aws.com"] != 1 { t.Errorf("Drivers = %v", inv.Drivers) }
}

func TestCollectKubeSkipsNonCSIVolumes(t *testing.T) {
    c := kubeTestClient(t, []*corev1.PersistentVolume{hostPathPV("pv-host")}, nil)
    inv, err := CollectKube(context.Background(), c, []string{"openshift-storage.rbd.csi.ceph.com"})
    if err != nil { t.Fatal(err) }
    if len(inv.Images) != 0 { t.Errorf("got %v", inv.Images) }
}
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `go test ./pkg/leak/ -run TestCollectKube -v`
Expected: FAIL — undefined `CollectKube`.

- [ ] **Step 4: Implement `KubeInventory`, `CollectKube`, `kubeNamesFromHandles` in `pkg/leak/kube.go`**

- [ ] **Step 5: Run tests to verify they pass**

Run: `go test -race ./pkg/leak/ ./pkg/k8s/`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add pkg/k8s/snapshot.go pkg/k8s/snapshot_test.go pkg/leak/kube.go pkg/leak/kube_test.go
git commit -m "feat(leak): collect expected backend names from PVs and snapshot contents"
```

---

### Task 7: Reconcile with two-pass confirmation

**Files:**
- Create: `pkg/leak/reconcile.go`
- Create: `pkg/leak/reconcile_test.go`

**Interfaces:**
- Consumes: `KubeInventory` (Task 6); `report.Finding` (Task 1).
- Produces:
  ```go
  type CephInventory struct {
      RBDImages   map[string][]string // pool -> image names
      Trash       map[string][]string // pool -> trashed image names
      Subvolumes  []string
      OmapKeys    map[string][]string // omap object name -> keys
      Errors      []string            // per-command failures, non-fatal
  }
  type Pass struct { Kube *KubeInventory; Ceph *CephInventory }
  func Reconcile(first, second Pass) []report.Finding
  func orphans(kube *KubeInventory, ceph *CephInventory) map[string]string // backend name -> pool/location
  ```

`orphans` returns every backend name present in `ceph` but absent from `kube.Images`.
`Reconcile` reports a `leak-rbd-image` / `leak-subvolume` / `leak-omap-key` /
`leak-rbd-trash` finding **only for names orphaned in both passes** (Review Focus item 4),
at severity error. Each `ceph.Errors` entry in the *second* pass becomes one
`leak-probe-failed` warning (Review Focus item 5). Findings carry `Count` and list up to
10 names in `Detail` with a `(+N more)` suffix.

- [ ] **Step 1: Write the failing tests** in `pkg/leak/reconcile_test.go`

```go
func kubeInv(names ...string) *KubeInventory {
    m := map[string]string{}
    for _, n := range names { m[n] = "pv-" + n }
    return &KubeInventory{Images: m, Drivers: map[string]int{}}
}
func cephInv(pool string, images ...string) *CephInventory {
    return &CephInventory{RBDImages: map[string][]string{pool: images}}
}

func TestReconcileCleanClusterHasNoFindings(t *testing.T) {
    p := Pass{Kube: kubeInv("csi-vol-a"), Ceph: cephInv("rbd", "csi-vol-a")}
    if got := Reconcile(p, p); len(got) != 0 { t.Errorf("got %v", got) }
}

func TestReconcileReportsImageOrphanedInBothPasses(t *testing.T) {
    p := Pass{Kube: kubeInv("csi-vol-a"), Ceph: cephInv("rbd", "csi-vol-a", "csi-vol-orphan")}
    got := Reconcile(p, p)
    if len(got) != 1 || got[0].Kind != "leak-rbd-image" || got[0].Severity != report.SeverityError {
        t.Fatalf("got %+v", got)
    }
    if got[0].Count != 1 { t.Errorf("Count = %d, want 1", got[0].Count) }
    if !strings.Contains(got[0].Detail, "csi-vol-orphan") { t.Errorf("Detail = %q", got[0].Detail) }
}

// Review Focus item 4: a concurrent run's image appears only in the second pass.
func TestReconcileSuppressesImageSeenInOnePassOnly(t *testing.T) {
    first := Pass{Kube: kubeInv("csi-vol-a"), Ceph: cephInv("rbd", "csi-vol-a")}
    second := Pass{Kube: kubeInv("csi-vol-a"), Ceph: cephInv("rbd", "csi-vol-a", "csi-vol-new")}
    if got := Reconcile(first, second); len(got) != 0 {
        t.Errorf("one-pass orphan must be suppressed, got %v", got)
    }
}

func TestReconcileSuppressesImageThatGainedAPVBetweenPasses(t *testing.T) {
    first := Pass{Kube: kubeInv(), Ceph: cephInv("rbd", "csi-vol-racing")}
    second := Pass{Kube: kubeInv("csi-vol-racing"), Ceph: cephInv("rbd", "csi-vol-racing")}
    if got := Reconcile(first, second); len(got) != 0 { t.Errorf("got %v", got) }
}

func TestReconcileReportsSubvolumeAndOmapOrphans(t *testing.T) {
    ceph := &CephInventory{
        Subvolumes: []string{"csi-vol-fs-a", "csi-vol-fs-orphan"},
        OmapKeys:   map[string][]string{"csi.volumes.default": {"csi.volume.csi-vol-fs-a", "csi.volume.ghost"}},
    }
    p := Pass{Kube: kubeInv("csi-vol-fs-a"), Ceph: ceph}
    kinds := findingKinds(Reconcile(p, p))
    if !slices.Contains(kinds, "leak-subvolume") { t.Errorf("kinds = %v", kinds) }
    if !slices.Contains(kinds, "leak-omap-key") { t.Errorf("kinds = %v", kinds) }
}

// Review Focus item 5.
func TestReconcileTurnsCephErrorsIntoWarnings(t *testing.T) {
    ceph := &CephInventory{Errors: []string{`rbd ls -p nosuchpool: error opening pool`}}
    p := Pass{Kube: kubeInv(), Ceph: ceph}
    got := Reconcile(p, p)
    if len(got) != 1 || got[0].Kind != "leak-probe-failed" || got[0].Severity != report.SeverityWarn {
        t.Fatalf("a bad pool must warn, not fail: %+v", got)
    }
}

func TestReconcileTruncatesLongDetail(t *testing.T) {
    var images []string
    for i := 0; i < 25; i++ { images = append(images, fmt.Sprintf("csi-vol-%02d", i)) }
    p := Pass{Kube: kubeInv(), Ceph: cephInv("rbd", images...)}
    got := Reconcile(p, p)
    if len(got) != 1 { t.Fatalf("got %+v", got) }
    if got[0].Count != 25 { t.Errorf("Count = %d, want 25", got[0].Count) }
    if !strings.Contains(got[0].Detail, "+15 more") { t.Errorf("Detail = %q", got[0].Detail) }
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/leak/ -run TestReconcile -v`
Expected: FAIL — undefined `Reconcile`.

- [ ] **Step 3: Implement `CephInventory`, `Pass`, `orphans`, `Reconcile` in `pkg/leak/reconcile.go`**

Omap keys are matched by checking whether any `kube.Images` name is a suffix of the key,
since ceph-csi writes `csi.volume.<name>`-style keys.

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test -race ./pkg/leak/`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add pkg/leak/reconcile.go pkg/leak/reconcile_test.go
git commit -m "feat(leak): reconcile backend inventory against Kubernetes with two-pass confirmation"
```

---

### Task 8: Cluster probes behind an injectable exec

**Files:**
- Create: `pkg/health/probe.go`
- Create: `pkg/health/probe_test.go`
- Create: `pkg/leak/collect.go`
- Create: `pkg/leak/collect_test.go`

**Interfaces:**
- Consumes: everything above; `k8s.ExecInPod`, `k8s.FindRookCephToolsPod`.
- Produces:
  ```go
  // ExecFunc runs a command in the Rook toolbox and returns stdout.
  type ExecFunc func(ctx context.Context, cmd []string) ([]byte, error)

  // in pkg/health
  func ToolboxExec(c *k8s.Client, toolsNS string) (ExecFunc, error)  // errors when no toolbox pod
  func Take(ctx context.Context, exec ExecFunc, c *k8s.Client, toolsNS string) *Snapshot

  // in pkg/leak
  func CollectCeph(ctx context.Context, exec health.ExecFunc, pools []string, fsName string) *CephInventory
  ```

`Take` runs `ceph status --format json` and `ceph osd blocklist ls`, lists pods in
`toolsNS`, and never returns nil — a failure populates `Snapshot.Err` and leaves `Status`
nil. `CollectCeph` runs `rbd ls`/`rbd trash ls` per pool, `ceph fs subvolume ls <fs>
--group_name csi`, and `rados -p <pool> listomapkeys csi.volumes.default`; each command
failure appends to `CephInventory.Errors` instead of aborting.

`ExecFunc` is declared in `pkg/health` and referenced by `pkg/leak` as `health.ExecFunc`,
so `pkg/leak` imports `pkg/health` and not the reverse.

- [ ] **Step 1: Write the failing tests**

In `pkg/health/probe_test.go`, build a fake `ExecFunc` from a `map[string][]byte` keyed by
`strings.Join(cmd, " ")`.

```go
func TestTakeCollectsStatusAndBlocklist(t *testing.T) {
    exec := fakeExec(map[string][]byte{
        "ceph status --format json":  []byte(healthyStatusJSON),
        "ceph osd blocklist ls":      []byte("10.0.0.1:0/1 2026-12-26T10:00:00.000000+0000\n"),
    })
    got := Take(context.Background(), exec, nil, "openshift-storage")
    if got.Err != "" { t.Fatalf("Err = %q", got.Err) }
    if got.Status.Health != "HEALTH_OK" { t.Errorf("Health = %q", got.Status.Health) }
    if got.Status.BlocklistedClients != 1 { t.Errorf("BlocklistedClients = %d", got.Status.BlocklistedClients) }
}

func TestTakeRecordsExecFailureInErr(t *testing.T) {
    got := Take(context.Background(), failingExec("exec: no such pod"), nil, "openshift-storage")
    if got == nil { t.Fatal("Take must never return nil") }
    if got.Err == "" { t.Error("want Err set") }
    if got.Status != nil { t.Error("want nil Status") }
}
```

In `pkg/leak/collect_test.go`:

```go
func TestCollectCephGathersAllSources(t *testing.T) {
    exec := fakeExec(map[string][]byte{
        "rbd ls -p ocs-storagecluster-cephblockpool --format json":       []byte(`["csi-vol-a"]`),
        "rbd trash ls -p ocs-storagecluster-cephblockpool --format json": []byte(`[]`),
        "ceph fs subvolume ls ocs-storagecluster-cephfilesystem --group_name csi --format json": []byte(`[{"name":"csi-vol-b"}]`),
        "rados -p ocs-storagecluster-cephblockpool listomapkeys csi.volumes.default":            []byte("csi.volume.csi-vol-a\n"),
    })
    got := CollectCeph(context.Background(), exec, []string{"ocs-storagecluster-cephblockpool"}, "ocs-storagecluster-cephfilesystem")
    if len(got.Errors) != 0 { t.Fatalf("Errors = %v", got.Errors) }
    if !slices.Equal(got.RBDImages["ocs-storagecluster-cephblockpool"], []string{"csi-vol-a"}) { t.Errorf("%v", got.RBDImages) }
    if !slices.Equal(got.Subvolumes, []string{"csi-vol-b"}) { t.Errorf("%v", got.Subvolumes) }
}

// Review Focus item 5.
func TestCollectCephRecordsPerCommandFailures(t *testing.T) {
    got := CollectCeph(context.Background(), failingExec("error opening pool"), []string{"nosuchpool"}, "nofs")
    if len(got.Errors) == 0 { t.Error("want the failure recorded") }
    if got.RBDImages == nil { t.Error("want a usable zero inventory, not nil maps") }
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/health/ ./pkg/leak/ -run 'TestTake|TestCollectCeph' -v`
Expected: FAIL — undefined `Take`, `CollectCeph`.

- [ ] **Step 3: Implement `ExecFunc`, `ToolboxExec`, `Take` in `pkg/health/probe.go` and `CollectCeph` in `pkg/leak/collect.go`**

`ToolboxExec` resolves the toolbox pod once with `k8s.FindRookCephToolsPod` and returns a
closure over `k8s.ExecInPod(ctx, c, toolsNS, pod, "rook-ceph-tools", cmd)` that turns a
non-zero exit code into an error carrying stderr. `Take` tolerates a nil `*k8s.Client`
(pod listing is skipped) so it is testable without a clientset.

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test -race ./pkg/health/ ./pkg/leak/`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add pkg/health/probe.go pkg/health/probe_test.go pkg/leak/collect.go pkg/leak/collect_test.go
git commit -m "feat(health,leak): collect cluster state through an injectable exec"
```

---

### Task 9: Config, flags, and the probe session

**Files:**
- Modify: `pkg/config/config.go:14-49` (add `Checks` to `Cluster`)
- Modify: `pkg/config/flags.go` (register and apply four flags)
- Modify: `cmd/odf-io-stress/run.go` (declare the flags on `run` and `run test`)
- Create: `pkg/workload/probe.go`
- Create: `pkg/workload/probe_test.go`
- Modify: `pkg/report/agent.go` (add the four options to `UsedOptions`)

**Interfaces:**
- Consumes: `health.Take`, `health.Compare`, `health.ToolboxExec`, `leak.CollectCeph`,
  `leak.CollectKube`, `leak.Reconcile`.
- Produces:
  ```go
  // in pkg/config
  type Checks struct {
      HealthGate   bool     `yaml:"health_gate" json:"health_gate"`
      LeakCheck    bool     `yaml:"leak_check" json:"leak_check"`
      ToolsNS      string   `yaml:"tools_namespace" json:"tools_namespace"`
      ConfirmDelay Duration `yaml:"leak_confirm_delay" json:"leak_confirm_delay"`
  }

  // in pkg/workload
  type probeSession struct { /* unexported */ }
  func startProbes(ctx context.Context, cfg *config.Config, client *k8s.Client) *probeSession
  func (p *probeSession) finish(ctx context.Context) []report.Finding
  ```

Flags, all defaulting off/empty so behaviour is unchanged:

| Flag | Default | Config key |
|---|---|---|
| `--health-gate` | `false` | `cluster.checks.health_gate` |
| `--leak-check` | `false` | `cluster.checks.leak_check` |
| `--ceph-tools-namespace` | `openshift-storage` | `cluster.checks.tools_namespace` |
| `--leak-confirm-delay` | `30s` | `cluster.checks.leak_confirm_delay` |

`startProbes` returns a session that is inert when both toggles are off. With
`--health-gate` it takes the baseline `health.Snapshot`; with `--leak-check` it takes the
first `leak.Pass`. `finish` takes the after-snapshot, sleeps `ConfirmDelay` (respecting
ctx cancellation), takes the second `leak.Pass`, and concatenates `health.Compare` and
`leak.Reconcile` output. Pool names come from `cfg.Cluster.RBD.StorageClass` via the
existing `rbdPoolFromStorageClass` helper in `pkg/workload/test_lifecycle.go:2919`; the
CephFS filesystem name is derived from `cfg.Cluster.CephFS.StorageClass` by the same
convention.

- [ ] **Step 1: Write the failing tests** in `pkg/workload/probe_test.go`

```go
func TestStartProbesInertWhenDisabled(t *testing.T) {
    cfg := &config.Config{}
    p := startProbes(context.Background(), cfg, nil)
    if got := p.finish(context.Background()); got != nil {
        t.Errorf("disabled probes must produce no findings, got %v", got)
    }
}

// Review Focus item 1.
func TestFinishWarnsWhenToolboxMissing(t *testing.T) {
    cfg := &config.Config{}
    cfg.Cluster.Checks.HealthGate = true
    cfg.Cluster.Checks.ToolsNS = "openshift-storage"
    p := startProbes(context.Background(), cfg, clientWithNoToolboxPod(t))
    got := p.finish(context.Background())
    if !slices.Contains(findingKinds(got), "probe-failed") {
        t.Errorf("want a probe-failed warning, got %v", got)
    }
    if report.HasError(got) {
        t.Error("a missing toolbox must not fail the run")
    }
}
```

Add a `clientWithNoToolboxPod` helper returning a `k8s.Client` whose `Clientset` is an
empty `k8sfake.NewSimpleClientset()`. Add `findingKinds` to this package's test helpers.

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/workload/ -run 'TestStartProbes|TestFinishWarns' -v`
Expected: FAIL — undefined `startProbes`.

- [ ] **Step 3: Add `Checks` to `config.Cluster` and register the four flags**

Add the struct, add `Checks Checks` to `Cluster`, set the two string/duration defaults in
the same place the other `Cluster` defaults are set, register the flags on both the `run`
and `run test` flag sets in `cmd/odf-io-stress/run.go` alongside the existing ones, and add
the four `get(...)` blocks to `ApplyChangedFlags`.

- [ ] **Step 4: Implement `probeSession`, `startProbes`, `finish` in `pkg/workload/probe.go`**

- [ ] **Step 5: Add the four fields to `report.UsedOptions`**

JSON names `health-gate`, `leak-check`, `ceph-tools-namespace`, `leak-confirm-delay`, all
`omitempty`, and populate them in `usedRunOptions`.

- [ ] **Step 6: Run tests to verify they pass**

Run: `go test -race ./pkg/workload/ ./pkg/config/ ./pkg/report/ ./cmd/...`
Expected: PASS.

- [ ] **Step 7: Commit**

```bash
git add pkg/config/config.go pkg/config/flags.go cmd/odf-io-stress/run.go pkg/workload/probe.go pkg/workload/probe_test.go pkg/report/agent.go
git commit -m "feat(config): add --health-gate and --leak-check with a probe session"
```

---

### Task 10: Wire the session into both run paths

**Files:**
- Modify: `pkg/workload/runner.go:21-57` (`Run`)
- Modify: `pkg/workload/test_lifecycle.go:22-96` (`RunTest`)
- Modify: `pkg/workload/finalize.go:52-66` (`finalizeOpts`), `:68-140` (`finalize`)
- Modify: `pkg/workload/finalize_test.go`

**Interfaces:**
- Consumes: `probeSession` (Task 9), `report.Finding`, `report.HasError`,
  `report.ExitHealth`, `report.WriteFindings` (Task 1).
- Produces: `finalizeOpts.findings []report.Finding`.

`finalize` attaches `opts.findings` to `AgentSummary.Findings`, prints them with
`report.WriteFindings(os.Stderr, ...)` when `opts.printHuman`, and escalates the exit code
to `report.ExitHealth` **only when the computed code is `ExitPass` and
`report.HasError(opts.findings)`**, setting `runErr` to a message naming the error-severity
finding count.

- [ ] **Step 1: Write the failing tests** in `pkg/workload/finalize_test.go`

```go
func TestFinalizeEscalatesPassToExitHealth(t *testing.T) {
    var b bytes.Buffer
    err := finalize(&b, "", nil, nil, finalizeOpts{
        findings: []report.Finding{{Kind: "leak-rbd-image", Severity: report.SeverityError, Summary: "1 orphan"}},
    })
    var exit *ExitError
    if !errors.As(err, &exit) { t.Fatalf("want ExitError, got %v", err) }
    if exit.Code != report.ExitHealth { t.Errorf("Code = %d, want %d", exit.Code, report.ExitHealth) }
}

func TestFinalizeWarningFindingsStillPass(t *testing.T) {
    var b bytes.Buffer
    if err := finalize(&b, "", nil, nil, finalizeOpts{
        findings: []report.Finding{{Kind: "ceph-health", Severity: report.SeverityWarn, Summary: "pre-existing"}},
    }); err != nil {
        t.Errorf("warnings must not fail the run: %v", err)
    }
}

func TestFinalizeNeverDowngradesARealFailure(t *testing.T) {
    var b bytes.Buffer
    results := []report.JobResult{{Pod: "p", Job: "j", Status: "failed"}}
    err := finalize(&b, "", results, nil, finalizeOpts{
        findings: []report.Finding{{Kind: "leak-rbd-image", Severity: report.SeverityError}},
    })
    var exit *ExitError
    if !errors.As(err, &exit) { t.Fatalf("want ExitError, got %v", err) }
    if exit.Code != report.ExitJobsFailed {
        t.Errorf("Code = %d, want %d (job failure outranks a finding)", exit.Code, report.ExitJobsFailed)
    }
}

func TestFinalizeEmitsFindingsInSummaryJSON(t *testing.T) {
    var b bytes.Buffer
    _ = finalize(&b, "", nil, nil, finalizeOpts{
        findings: []report.Finding{{Kind: "slow-ops", Severity: report.SeverityError, Summary: "2 slow ops"}},
    })
    var got report.AgentSummary
    if err := json.Unmarshal(b.Bytes(), &got); err != nil { t.Fatal(err) }
    if len(got.Findings) != 1 || got.Findings[0].Kind != "slow-ops" {
        t.Errorf("Findings = %+v", got.Findings)
    }
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/workload/ -run TestFinalize -v`
Expected: FAIL — unknown field `findings` in `finalizeOpts`.

- [ ] **Step 3: Add `findings` to `finalizeOpts` and implement the escalation in `finalize`**

- [ ] **Step 4: Call the session from `Run` and `RunTest`**

In `Run`, call `startProbes` immediately after the client is built and before `execute`,
then set `opts.findings = session.finish(ctx)` after `execute` returns and after cleanup
for the object path, so teardown leaks are caught. In `RunTest`, call `startProbes` after
`EnsureNamespace` and `opts.findings = session.finish(ctx)` after the test switch, before
`finalize`.

- [ ] **Step 5: Run the full suite**

Run: `make test`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add pkg/workload/runner.go pkg/workload/test_lifecycle.go pkg/workload/finalize.go pkg/workload/finalize_test.go
git commit -m "feat(workload): run health and leak checks around every suite"
```

---

### Task 11: Document the flags and the new exit code

**Files:**
- Modify: `README.md` (new `## Cluster health and leak checks` section before `## Results`; exit-code paragraph in `## Results`; flag table in `### Flags`)
- Modify: `AGENTS.md` (`## run options` table, `## Option rules`, `## Read the result` exit table)

- [ ] **Step 1: Document the four flags in both tables**

Copy the flag/default/purpose rows from Task 9's table verbatim.

- [ ] **Step 2: Document exit code 4 and the `findings` field**

In `AGENTS.md` `## Read the result`, add the row `| 4 | Workload passed but a cluster
health or leak check failed | \`findings\` in \`summary.json\` |`, and describe
`findings[]` fields `kind`, `severity`, `summary`, `detail`, `count` with the kind list
from Tasks 4 and 7. State the rule that a finding never downgrades a failure and that only
`severity: error` reaches exit 4.

- [ ] **Step 3: Write the README section**

Explain that the checks are off by default, what `--health-gate` compares (before/after),
why a pre-existing `HEALTH_WARN` is only a warning, and why `--leak-check` needs two passes
(`--leak-confirm-delay`) to avoid flagging a concurrent run's volumes. Include:

```bash
# Fail the run if the suite damaged the cluster or leaked a backend resource
./odf-io-stress run test block-snap-clone-integrity --health-gate --leak-check

# Longer confirmation window on a busy shared cluster
./odf-io-stress run fio --leak-check --leak-confirm-delay 2m
```

- [ ] **Step 4: Verify the build and full suite**

Run: `make lint && make test && make build`
Expected: all PASS.

- [ ] **Step 5: Commit**

```bash
git add README.md AGENTS.md
git commit -m "docs: document --health-gate, --leak-check and exit code 4"
```

---

## Self-review notes

- **Spec coverage:** this plan implements the spec's §5 P0 weeks 1–3 rows (`pkg/health`,
  `pkg/leak`/LC-01) and §6 call 2 (gate behind a flag). `pkg/evidence`, `pkg/disrupt`,
  `pkg/scenario`, `pkg/metrics` and every numbered scenario are explicitly out of scope
  for this plan and belong to later ones.
- **Deferred from LC-01:** the spec also asks for a periodic sweep during long runs and a
  pool-`USED`-returns-to-baseline check. Both need the soak runner (`run soak`), which does
  not exist yet; this plan does the before/after sweep only.
- **Type consistency:** `health.ExecFunc` is the one exec type, declared in `pkg/health`
  and used by `pkg/leak`; `report.Finding` is the one finding type, declared in
  `pkg/report` so neither probe package depends on the other.
- **Review Focus coverage:** items 1–5 map to tests in Tasks 9, 2, 6, 7, and 7/8.
