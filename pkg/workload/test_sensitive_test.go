package workload

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/red-hat-storage/odf-io-stress/pkg/config"
	"github.com/red-hat-storage/odf-io-stress/pkg/k8s"
	"github.com/red-hat-storage/odf-io-stress/pkg/report"
	"github.com/red-hat-storage/odf-io-stress/pkg/sensitive"
)

// Built at run time so the source holds no credential-shaped literal.
var (
	secretPassword = "Zq8" + "Lm2xV9pQw"
	secretToken    = "tok" + strings.Repeat("Ab3dE6", 5)
)

func sensitiveClient(t *testing.T, pods ...string) *k8s.Client {
	t.Helper()
	cs := k8sfake.NewSimpleClientset()
	for _, name := range pods {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "openshift-storage"},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		}
		if _, err := cs.CoreV1().Pods(p.Namespace).Create(context.Background(), p, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	return &k8s.Client{Clientset: cs}
}

func sensitiveFetch(logs map[string]string) sensitive.LogFetcher {
	return func(_ context.Context, _, pod, _ string, _ bool, _ int64) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader(logs[pod])), nil
	}
}

func sensitiveConfig(t *testing.T) (*config.Config, []*sensitive.Rule, finalizeOpts) {
	t.Helper()
	cfg := config.NewDefault()
	cfg.Cluster.Namespace = "openshift-storage"
	cfg.Cluster.ResultsDir = t.TempDir()
	cfg.Cluster.RunID = "abc"
	rules, err := sensitive.BuildRules(cfg.Cluster.Sensitive)
	if err != nil {
		t.Fatal(err)
	}
	base := finalizeOpts{
		hasOptions:  true,
		options:     report.UsedOptions{RunID: "abc", Namespace: cfg.Cluster.Namespace},
		writeReport: true,
		start:       time.Now(),
	}
	return cfg, rules, base
}

func TestSensitiveScanPassWritesReportAndSummary(t *testing.T) {
	cfg, rules, base := sensitiveConfig(t)
	var stdout bytes.Buffer
	err := scanAndFinalize(context.Background(), &stdout, sensitiveClient(t, "a", "b"), cfg, rules, base,
		sensitiveFetch(map[string]string{"a": "all fine\n", "b": "also fine\nline two\n"}))
	if err != nil {
		t.Fatalf("clean scan returned %v", err)
	}

	var summary report.AgentSummary
	if err := json.Unmarshal(stdout.Bytes(), &summary); err != nil {
		t.Fatal(err)
	}
	if summary.Status != "pass" || summary.ExitCode != report.ExitPass {
		t.Fatalf("summary = %+v", summary)
	}
	s := summary.SensitiveScan
	if s == nil || s.Status != report.SensitiveScanPass || s.PodsScanned != 2 || s.ContainersScanned != 2 || s.LogLines != 3 || s.PotentialLeaks != 0 {
		t.Fatalf("scan = %+v", s)
	}
	if _, err := os.Stat(filepath.Join(cfg.Cluster.ResultsDir, "report-abc.json")); err != nil {
		t.Fatal(err)
	}
	onDisk, err := os.ReadFile(filepath.Join(cfg.Cluster.ResultsDir, "summary-abc.json"))
	if err != nil {
		t.Fatal(err)
	}
	if string(onDisk) != stdout.String() {
		t.Fatal("stdout and summary file differ")
	}
}

func TestSensitiveScanLeakFailsWithoutExposingValues(t *testing.T) {
	cfg, rules, base := sensitiveConfig(t)
	var stdout bytes.Buffer
	err := scanAndFinalize(context.Background(), &stdout, sensitiveClient(t, "leaky", "clean"), cfg, rules, base,
		sensitiveFetch(map[string]string{
			"leaky": "start\npassword=" + secretPassword + "\naccess_token=" + secretToken + "\n",
			"clean": "nothing\n",
		}))
	var exit *ExitError
	if !errors.As(err, &exit) || exit.Code != report.ExitJobsFailed || !exit.Emitted {
		t.Fatalf("err = %v, want ExitError code %d", err, report.ExitJobsFailed)
	}

	var summary report.AgentSummary
	if err := json.Unmarshal(stdout.Bytes(), &summary); err != nil {
		t.Fatal(err)
	}
	s := summary.SensitiveScan
	wantLogDir := filepath.Join(cfg.Cluster.ResultsDir, "pod-logs-abc")
	wantLeakyFile := filepath.Join(wantLogDir, "leaky", "main.log")
	wantCleanFile := filepath.Join(wantLogDir, "clean", "main.log")
	if s == nil || s.Status != report.SensitiveScanFail || s.PotentialLeaks != 2 || s.LogDir != wantLogDir {
		t.Fatalf("scan = %+v", s)
	}
	if _, err := os.Stat(wantCleanFile); err != nil {
		t.Fatalf("expected separate log file for clean/main: %v", err)
	}
	rawLog, err := os.ReadFile(wantLeakyFile)
	if err != nil {
		t.Fatalf("read saved log file: %v", err)
	}
	logLines := strings.Split(strings.TrimSuffix(string(rawLog), "\n"), "\n")
	for _, l := range s.Leaks {
		if l.Pod != "leaky" || l.Container != "main" || l.Pattern == "" || !strings.HasPrefix(l.Masked, "****") || l.LogFile != wantLeakyFile {
			t.Errorf("leak = %+v", l)
		}
		if l.Line < 1 || l.Line > len(logLines) {
			t.Fatalf("leak line %d out of range [1, %d]", l.Line, len(logLines))
		}
		lineText := logLines[l.Line-1]
		if !strings.Contains(lineText, "password="+secretPassword) && !strings.Contains(lineText, "access_token="+secretToken) {
			t.Errorf("line %d in saved log file (%q) does not match expected leak %+v", l.Line, lineText, l)
		}
	}
	if len(summary.Failures) != 1 || summary.Failures[0].Pod != "leaky" || summary.Failures[0].Job != "main" ||
		summary.Failures[0].Classification != report.ClassSensitive {
		t.Fatalf("failures = %+v", summary.Failures)
	}

	// Report, summary, stdout, and human output must never contain a secret value.
	// Only the saved pod log files hold the raw collected logs.
	entries, err := os.ReadDir(cfg.Cluster.ResultsDir)
	if err != nil {
		t.Fatal(err)
	}
	var human bytes.Buffer
	report.WriteSensitiveScan(&human, s)
	outputs := map[string][]byte{"stdout": stdout.Bytes(), "human": human.Bytes()}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		b, err := os.ReadFile(filepath.Join(cfg.Cluster.ResultsDir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		outputs[e.Name()] = b
	}
	for name, out := range outputs {
		for _, secret := range []string{secretPassword, secretToken} {
			if bytes.Contains(out, []byte(secret)) {
				t.Errorf("%s contains a secret value", name)
			}
		}
	}
	for _, wantField := range []string{"file=" + wantLeakyFile, "pod=leaky", "container=main", "line=", "pattern=", "value=****"} {
		if !strings.Contains(human.String(), wantField) {
			t.Errorf("human output missing %q:\n%s", wantField, human.String())
		}
	}
	if len(entries) != 3 {
		t.Errorf("results dir has %d entries, want report, summary, and pod-logs dir", len(entries))
	}
}

func TestSensitiveScanUnreadableNamespaceIsAClusterFailure(t *testing.T) {
	cfg, rules, base := sensitiveConfig(t)
	failing := func(context.Context, string, string, string, bool, int64) (io.ReadCloser, error) {
		return nil, errors.New("connection refused")
	}
	var stdout bytes.Buffer
	err := scanAndFinalize(context.Background(), &stdout, sensitiveClient(t, "a"), cfg, rules, base, failing)
	var exit *ExitError
	if !errors.As(err, &exit) || exit.Code != report.ExitCluster {
		t.Fatalf("err = %v, want exit code %d", err, report.ExitCluster)
	}
	var summary report.AgentSummary
	if err := json.Unmarshal(stdout.Bytes(), &summary); err != nil {
		t.Fatal(err)
	}
	if summary.Status != "fail" || summary.SensitiveScan == nil || len(summary.SensitiveScan.Skipped) != 1 {
		t.Fatalf("summary = %+v", summary)
	}
}

func TestSensitiveResultsMapping(t *testing.T) {
	start := time.Now()
	clean := sensitiveResults(&report.SensitiveScan{Namespace: "openshift-storage"}, start)
	if len(clean) != 1 || clean[0].Status != "pass" || clean[0].Category != report.CategorySensitiveScan {
		t.Fatalf("clean = %+v", clean)
	}
	leaky := sensitiveResults(&report.SensitiveScan{Leaks: []report.SensitiveLeak{
		{Pod: "p", Container: "c", Pattern: "jwt", Masked: "****(10 chars)", Source: "current", Line: 3},
		{Pod: "p", Container: "c", Pattern: "api-key-assignment", Masked: "****(20 chars)", Source: "previous", Line: 1},
		{Pod: "p", Container: "d", Pattern: "jwt", Masked: "****(10 chars)", Source: "current", Line: 9},
	}}, start)
	if len(leaky) != 2 {
		t.Fatalf("results = %+v, want one failed job per container", leaky)
	}
	for _, r := range leaky {
		if r.Status != "fail" || r.ExitCode != 1 || r.Category != report.CategorySensitiveScan {
			t.Errorf("result = %+v", r)
		}
	}
	if !strings.Contains(leaky[0].Error, "2 potential") || !strings.Contains(leaky[0].Error, "jwt") {
		t.Errorf("error = %q", leaky[0].Error)
	}
	if s := report.ComputeSummary(leaky); s.Failed != 2 {
		t.Errorf("summary = %+v", s)
	}
}

func TestSensitiveBadPatternIsAUsageErrorBeforeAnyClusterCall(t *testing.T) {
	cfg := config.NewDefault()
	cfg.Cluster.ResultsDir = t.TempDir()
	cfg.Cluster.RunID = "abc"
	cfg.Cluster.Sensitive.Patterns = []config.SensitivePattern{{Name: "bad", Regex: "("}}
	// An unreachable kubeconfig proves no client is built first.
	cfg.Cluster.Kubeconfig = filepath.Join(t.TempDir(), "missing")

	err := runSensitiveInfoLeakTest(context.Background(), cfg, finalizeOpts{})
	var exit *ExitError
	if !errors.As(err, &exit) || exit.Code != report.ExitUsage {
		t.Fatalf("err = %v, want usage exit %d", err, report.ExitUsage)
	}
	if !strings.Contains(err.Error(), `"bad"`) {
		t.Errorf("error does not name the pattern: %v", err)
	}
}

func TestDryRunSensitiveInfoLeakNeedsNoCluster(t *testing.T) {
	cfg := config.NewDefault()
	cfg.Cluster.Namespace = "openshift-storage"
	if err := DryRunTest(cfg, TestSensitiveInfoLeak); err != nil {
		t.Fatal(err)
	}
	cfg.Cluster.Sensitive.PatternsFile = filepath.Join(t.TempDir(), "missing.yaml")
	if err := DryRunTest(cfg, TestSensitiveInfoLeak); err == nil {
		t.Fatal("dry run must still validate the pattern file")
	}
}
