package sensitive

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/red-hat-storage/odf-io-stress/pkg/config"
	"github.com/red-hat-storage/odf-io-stress/pkg/k8s"
	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

// Fixture secrets are built at run time so the source holds no literal that
// looks like a real credential. Each is long and distinctive enough to be
// searched for in the output.
var (
	fxPassword = "Zq8" + "Lm2xV9pQw" // not a placeholder word
	fxToken    = "tok" + strings.Repeat("Ab3dE6", 5)
	fxAPIKey   = "key" + strings.Repeat("Q7rT2w", 4)
	fxAWS      = "AKIA" + "ABCDEFGHIJKLMNOP"
	fxJWT      = "eyJ" + "hbGciOiJIUzI1NiJ9" + ".eyJ" + "zdWIiOiIxMjM0NTY3ODkwIn0" + "." + "dBjftJeZ4CVPmB92K27uhbUJU1p1r"
	fxPEM      = "-----BEGIN " + "RSA PRIVATE KEY-----"
)

func mustRules(t *testing.T) []*Rule {
	t.Helper()
	rules, err := BuildRules(config.Sensitive{})
	if err != nil {
		t.Fatal(err)
	}
	return rules
}

func scanText(t *testing.T, text string) []Finding {
	t.Helper()
	cs := NewContainerScan()
	if err := cs.ScanStream(strings.NewReader(text), "current", mustRules(t), 0); err != nil {
		t.Fatal(err)
	}
	return cs.Findings()
}

func rulesOf(fs []Finding) map[string]int {
	m := map[string]int{}
	for _, f := range fs {
		m[f.Rule]++
	}
	return m
}

func TestBuiltinPatternsAllCompile(t *testing.T) {
	if _, err := Compile(BuiltinPatterns()); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, p := range BuiltinPatterns() {
		if seen[p.Name] {
			t.Errorf("duplicate built-in pattern %q", p.Name)
		}
		seen[p.Name] = true
	}
}

func TestDetectsEachCategory(t *testing.T) {
	tests := []struct {
		name string
		line string
		want string
	}{
		{"password key=value", "connecting with password=" + fxPassword + " to db", "password-assignment"},
		{"password json", `{"user":"admin","password":"` + fxPassword + `"}`, "password-assignment"},
		{"password colon", "login attempt Password: " + fxPassword, "password-assignment"},
		{"password at line start", "password=" + fxPassword, "password-assignment"},
		{"prefixed password name", "db_password=" + fxPassword, "password-assignment"},
		{"token assignment", "using access_token=" + fxToken, "token-assignment"},
		{"bare token json", `{"token": "` + fxToken + `"}`, "token-assignment"},
		{"bearer", "Authorization: Bearer " + fxToken, "bearer-token"},
		{"api key", "request api_key=" + fxAPIKey, "api-key-assignment"},
		{"secret key", "aws_secret_access_key=" + fxToken, "secret-key-assignment"},
		{"aws id", "using key " + fxAWS + " for s3", "aws-access-key-id"},
		{"jwt", "token is " + fxJWT, "jwt"},
		{"private key", "dumping " + fxPEM, "private-key-block"},
		{"url creds", "dial https://admin:" + fxPassword + "@10.0.0.1:8080/x", "url-credentials"},
		{"cephx key", "key = AQ" + strings.Repeat("a1B2c3", 6) + "==", "ceph-auth-key"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := rulesOf(scanText(t, tt.line+"\n"))
			if got[tt.want] != 1 {
				t.Fatalf("line %q: findings = %v, want %s", tt.line, got, tt.want)
			}
		})
	}
}

func TestBase64PrivateKeyDetected(t *testing.T) {
	// Base64 of "-----BEGIN RSA PRIVATE KEY-----", as a Secret's tls.key holds it.
	b64 := "LS0tLS1CRUdJTiBSU0EgUFJJVkFURSBLRVktLS0tLQ=="
	got := rulesOf(scanText(t, "tls.key: "+b64+"\n"))
	if got["private-key-base64"] != 1 {
		t.Fatalf("findings = %v", got)
	}
}

func TestIgnoresBenignLines(t *testing.T) {
	lines := []string{
		"password: <redacted>",
		"password=********",
		"token=REDACTED_VALUE_HERE",
		"password=SENSITIVE-****",
		"token=SENSITIVE-1234567890abcdef",
		"api_key=SENSITIVE_VALUE_HERE",
		"password: required",
		"/opt/app-root/etc/generate_container_user: line 6: /opt/app-root/etc/passwd: Read-only file system",
		"cannot open /etc/passwd: Permission denied",
		"cannot open passwd: Permission denied",
		"failed to read secret key from secret store",
		"token expired, requesting a new one",
		"using Bearer authentication for the proxy",
		"password=$(PASSWORD_ENV)",
		"password={{ .Values.pw }}",
		"I0101 12:00:00 leader election: lease acquired mon.a",
		"cephx key rotation complete",
		"access_key_id: ",
		"Authorization: <hidden>",
		"image pulled: quay.io/ceph/ceph@sha256:" + strings.Repeat("ab12", 16),
	}
	for _, l := range lines {
		if got := scanText(t, l+"\n"); len(got) != 0 {
			t.Errorf("line %q: unexpected findings %+v", l, got)
		}
	}
}

func TestDeduplicatesSameValue(t *testing.T) {
	text := strings.Repeat("retry password="+fxPassword+"\n", 5) +
		"other line\n" +
		"retry password=" + fxPassword + "Different\n"
	got := scanText(t, text)
	if len(got) != 2 {
		t.Fatalf("findings = %+v, want 2 distinct values", got)
	}
	if got[0].Count != 5 || got[0].Line != 1 {
		t.Errorf("first = %+v, want count 5 at line 1", got[0])
	}
}

func TestOneValueIsNamedByTheMostSpecificRule(t *testing.T) {
	got := scanText(t, "Authorization: Bearer "+fxToken+"\n")
	if len(got) != 1 || got[0].Rule != "bearer-token" {
		t.Fatalf("findings = %+v, want a single bearer-token finding", got)
	}
}

func TestDeduplicatesAcrossCurrentAndPrevious(t *testing.T) {
	rules := mustRules(t)
	cs := NewContainerScan()
	line := "password=" + fxPassword + "\n"
	if err := cs.ScanStream(strings.NewReader(line), "current", rules, 0); err != nil {
		t.Fatal(err)
	}
	if err := cs.ScanStream(strings.NewReader("x\n"+line), "previous", rules, 0); err != nil {
		t.Fatal(err)
	}
	got := cs.Findings()
	if len(got) != 1 || got[0].Count != 2 || got[0].Source != "current" {
		t.Fatalf("findings = %+v, want one finding, count 2, first seen in current", got)
	}
	if cs.Lines != 3 || cs.Streams != 2 {
		t.Errorf("lines=%d streams=%d, want 3 and 2", cs.Lines, cs.Streams)
	}
}

func TestSameValueUnderDifferentRulesIsTwoFindings(t *testing.T) {
	text := "password=" + fxToken + "\nsecret_key=" + fxToken + "\n"
	got := rulesOf(scanText(t, text))
	if got["password-assignment"] != 1 || got["secret-key-assignment"] != 1 {
		t.Fatalf("findings = %v", got)
	}
}

func TestFindingNeverHoldsTheValue(t *testing.T) {
	got := scanText(t, "password="+fxPassword+"\n")
	if len(got) != 1 || got[0].ValueLen != len(fxPassword) {
		t.Fatalf("findings = %+v", got)
	}
	if m := Mask(got[0].ValueLen); strings.Contains(m, fxPassword) || !strings.Contains(m, "chars") {
		t.Fatalf("mask %q", m)
	}
}

func TestMaxBytesTruncates(t *testing.T) {
	rules := mustRules(t)
	cs := NewContainerScan()
	text := "first line\n" + strings.Repeat("filler line of text\n", 100) + "password=" + fxPassword + "\n"
	if err := cs.ScanStream(strings.NewReader(text), "current", rules, 64); err != nil {
		t.Fatal(err)
	}
	if cs.Truncated != 1 || len(cs.Findings()) != 0 {
		t.Fatalf("truncated=%d findings=%+v, want 1 and none", cs.Truncated, cs.Findings())
	}
}

func TestVeryLongLineIsReadToItsEnd(t *testing.T) {
	long := strings.Repeat("a", 3<<20)
	cs := NewContainerScan()
	text := "password=" + fxPassword + "\n" + long + "\npassword=" + fxPassword + "Z\n"
	if err := cs.ScanStream(strings.NewReader(text), "current", mustRules(t), 0); err != nil {
		t.Fatal(err)
	}
	if cs.Lines != 3 || len(cs.Findings()) != 2 {
		t.Fatalf("lines=%d findings=%+v, want 3 lines and 2 findings", cs.Lines, cs.Findings())
	}
}

func TestFinalLineWithoutNewline(t *testing.T) {
	got := scanText(t, "ok\npassword="+fxPassword)
	if len(got) != 1 || got[0].Line != 2 {
		t.Fatalf("findings = %+v", got)
	}
}

func TestCompileRejectsBadPatterns(t *testing.T) {
	tests := []struct {
		name string
		p    config.SensitivePattern
	}{
		{"no name", config.SensitivePattern{Regex: "abc"}},
		{"no regex", config.SensitivePattern{Name: "x"}},
		{"bad regex", config.SensitivePattern{Name: "x", Regex: "("}},
		{"bad group", config.SensitivePattern{Name: "x", Regex: "abc", ValueGroup: 1}},
		{"matches empty", config.SensitivePattern{Name: "x", Regex: "a*"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := Compile([]config.SensitivePattern{tt.p}); err == nil {
				t.Fatal("want an error")
			}
		})
	}
}

func TestMergeReplacesAddsAndDisables(t *testing.T) {
	base := []config.SensitivePattern{{Name: "a", Regex: "aaa"}, {Name: "b", Regex: "bbb"}}
	got, err := Merge(base, []config.SensitivePattern{{Name: "b", Regex: "BBB"}, {Name: "c", Regex: "ccc"}}, []string{"a"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Name != "b" || got[0].Regex != "BBB" || got[1].Name != "c" {
		t.Fatalf("merged = %+v", got)
	}
	if _, err := Merge(base, nil, []string{"typo"}); err == nil {
		t.Fatal("disabling an unknown pattern must be an error")
	}
	if len(base) != 2 || base[1].Regex != "bbb" {
		t.Fatal("Merge modified its input")
	}
}

func TestCustomPatternFromFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "p.yaml")
	body := "patterns:\n  - name: acme-token\n    regex: 'acme_[a-z0-9]{12}'\n    keywords: [acme_]\ndisable_patterns: [jwt]\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	rules, err := BuildRules(config.Sensitive{PatternsFile: path})
	if err != nil {
		t.Fatal(err)
	}
	cs := NewContainerScan()
	text := "x acme_abcdef123456 y\ntoken " + fxJWT + "\n"
	if err := cs.ScanStream(strings.NewReader(text), "current", rules, 0); err != nil {
		t.Fatal(err)
	}
	got := rulesOf(cs.Findings())
	if got["acme-token"] != 1 || got["jwt"] != 0 {
		t.Fatalf("findings = %v, want acme-token only", got)
	}
}

func TestPatternsFileRejectsUnknownKeysAndExtensions(t *testing.T) {
	dir := t.TempDir()
	bad := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(bad, []byte("pattern:\n  - name: x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := LoadPatternsFile(bad); err == nil {
		t.Error("unknown key must be rejected")
	}
	if _, _, err := LoadPatternsFile(filepath.Join(dir, "p.txt")); err == nil {
		t.Error("unsupported extension must be rejected")
	}
	if _, _, err := LoadPatternsFile(filepath.Join(dir, "missing.yaml")); err == nil {
		t.Error("missing file must be rejected")
	}
}

func TestBuildRulesRejectsEverythingDisabled(t *testing.T) {
	var names []string
	for _, p := range BuiltinPatterns() {
		names = append(names, p.Name)
	}
	if _, err := BuildRules(config.Sensitive{DisablePatterns: names}); err == nil {
		t.Fatal("no enabled patterns must be an error")
	}
}

// ---- namespace scan ----

type fakeLogs map[string]string // "pod/container" or "pod/container/previous"

func fetcherFor(logs fakeLogs, errs map[string]error, calls *[]string) LogFetcher {
	var mu sync.Mutex
	return func(_ context.Context, _, pod, container string, previous bool, _ int64) (io.ReadCloser, error) {
		key := pod + "/" + container
		if previous {
			key += "/previous"
		}
		if calls != nil {
			mu.Lock()
			*calls = append(*calls, key)
			mu.Unlock()
		}
		if err, ok := errs[key]; ok {
			return nil, err
		}
		text, ok := logs[key]
		if !ok {
			return nil, apierrors.NewBadRequest("previous terminated container not found")
		}
		return io.NopCloser(strings.NewReader(text)), nil
	}
}

func pod(name string, phase corev1.PodPhase, init, regular, ephemeral []string) *corev1.Pod {
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"}, Status: corev1.PodStatus{Phase: phase}}
	for _, n := range init {
		p.Spec.InitContainers = append(p.Spec.InitContainers, corev1.Container{Name: n})
	}
	for _, n := range regular {
		p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: n})
	}
	for _, n := range ephemeral {
		p.Spec.EphemeralContainers = append(p.Spec.EphemeralContainers, corev1.EphemeralContainer{EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: n}})
	}
	return p
}

func clientWith(objs ...*corev1.Pod) *k8s.Client {
	cs := k8sfake.NewSimpleClientset()
	for _, o := range objs {
		_, _ = cs.CoreV1().Pods(o.Namespace).Create(context.Background(), o, metav1.CreateOptions{})
	}
	return &k8s.Client{Clientset: cs}
}

func TestScanNamespaceCoversEveryContainerKind(t *testing.T) {
	p := pod("mon-a", corev1.PodRunning, []string{"init-perms"}, []string{"mon", "log-collector"}, []string{"debugger"})
	logs := fakeLogs{
		"mon-a/init-perms":    "chmod done\n",
		"mon-a/mon":           "password=" + fxPassword + "\n",
		"mon-a/log-collector": "all quiet\n",
		"mon-a/debugger":      "token=" + fxToken + "\n",
	}
	var calls []string
	scan, err := ScanNamespace(context.Background(), clientWith(p), Options{
		Namespace: "ns", Rules: mustRules(t), Fetch: fetcherFor(logs, nil, &calls),
	})
	if err != nil {
		t.Fatal(err)
	}
	if scan.PodsTotal != 1 || scan.PodsScanned != 1 || scan.ContainersTotal != 4 || scan.ContainersScanned != 4 {
		t.Fatalf("counts = %+v", scan)
	}
	if scan.LogsScanned != 4 || scan.LogLines != 4 {
		t.Fatalf("logs=%d lines=%d, want 4 and 4", scan.LogsScanned, scan.LogLines)
	}
	if scan.Status != report.SensitiveScanFail || scan.PotentialLeaks != 2 {
		t.Fatalf("status=%s leaks=%d", scan.Status, scan.PotentialLeaks)
	}
	if scan.Leaks[0].Container != "debugger" || scan.Leaks[1].Container != "mon" {
		t.Fatalf("leaks = %+v", scan.Leaks)
	}
	if len(calls) != 4 {
		t.Fatalf("fetched %v, want one call per container", calls)
	}
}

func TestScanNamespacePassWhenClean(t *testing.T) {
	p := pod("a", corev1.PodRunning, nil, []string{"c"}, nil)
	scan, err := ScanNamespace(context.Background(), clientWith(p), Options{
		Namespace: "ns", Rules: mustRules(t), Fetch: fetcherFor(fakeLogs{"a/c": "nothing here\n"}, nil, nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	if scan.Status != report.SensitiveScanPass || scan.PotentialLeaks != 0 || len(scan.Leaks) != 0 {
		t.Fatalf("scan = %+v", scan)
	}
}

func TestScanNamespaceRestartedContainerReadsPreviousOnce(t *testing.T) {
	p := pod("a", corev1.PodRunning, nil, []string{"c"}, nil)
	p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "c", RestartCount: 2}}
	line := "password=" + fxPassword + "\n"
	logs := fakeLogs{"a/c": line, "a/c/previous": "boot\n" + line}
	scan, err := ScanNamespace(context.Background(), clientWith(p), Options{
		Namespace: "ns", Rules: mustRules(t), Fetch: fetcherFor(logs, nil, nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	if scan.LogsScanned != 2 || scan.ContainersScanned != 1 || scan.PotentialLeaks != 1 {
		t.Fatalf("logs=%d containers=%d leaks=%d", scan.LogsScanned, scan.ContainersScanned, scan.PotentialLeaks)
	}
	if scan.Leaks[0].Occurrences != 2 {
		t.Fatalf("occurrences = %d, want 2", scan.Leaks[0].Occurrences)
	}
	if len(scan.Skipped) != 0 {
		t.Fatalf("skipped = %+v", scan.Skipped)
	}
}

func TestScanNamespaceMissingPreviousLogIsNotReported(t *testing.T) {
	p := pod("a", corev1.PodRunning, nil, []string{"c"}, nil)
	p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "c", RestartCount: 1}}
	scan, err := ScanNamespace(context.Background(), clientWith(p), Options{
		Namespace: "ns", Rules: mustRules(t), Fetch: fetcherFor(fakeLogs{"a/c": "ok\n"}, nil, nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(scan.Skipped) != 0 || scan.LogsScanned != 1 {
		t.Fatalf("skipped=%+v logs=%d", scan.Skipped, scan.LogsScanned)
	}
}

func TestScanNamespaceNotStartedAndUnreadable(t *testing.T) {
	pending := pod("pending", corev1.PodPending, nil, []string{"c"}, nil)
	waiting := pod("waiting", corev1.PodRunning, nil, []string{"w"}, nil)
	waiting.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "w", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "PodInitializing"}}}}
	broken := pod("broken", corev1.PodRunning, nil, []string{"b"}, nil)
	good := pod("good", corev1.PodRunning, nil, []string{"g"}, nil)

	errs := map[string]error{
		"broken/b": apierrors.NewForbidden(schema.GroupResource{Resource: "pods/log"}, "broken", errors.New("denied")),
	}
	var calls []string
	scan, err := ScanNamespace(context.Background(), clientWith(pending, waiting, broken, good), Options{
		Namespace: "ns", Rules: mustRules(t), Fetch: fetcherFor(fakeLogs{"good/g": "fine\n"}, errs, &calls),
	})
	if err != nil {
		t.Fatalf("one readable container is enough: %v", err)
	}
	if scan.ContainersTotal != 4 || scan.ContainersScanned != 1 || scan.PodsScanned != 1 {
		t.Fatalf("counts = %+v", scan)
	}
	if len(scan.Skipped) != 3 {
		t.Fatalf("skipped = %+v, want 3", scan.Skipped)
	}
	for _, c := range calls {
		if strings.HasPrefix(c, "pending/") || strings.HasPrefix(c, "waiting/") {
			t.Errorf("asked for the log of a container that never started: %s", c)
		}
	}
	if scan.Status != report.SensitiveScanPass {
		t.Errorf("status = %s", scan.Status)
	}
}

func TestScanNamespaceFailsWhenNothingReadable(t *testing.T) {
	p := pod("a", corev1.PodRunning, nil, []string{"c"}, nil)
	errs := map[string]error{"a/c": errors.New("boom")}
	scan, err := ScanNamespace(context.Background(), clientWith(p), Options{
		Namespace: "ns", Rules: mustRules(t), Fetch: fetcherFor(nil, errs, nil),
	})
	if err == nil {
		t.Fatal("a scan that read nothing must not pass")
	}
	if scan == nil || len(scan.Skipped) != 1 {
		t.Fatalf("scan = %+v", scan)
	}
}

func TestScanNamespaceEmptyNamespacePasses(t *testing.T) {
	scan, err := ScanNamespace(context.Background(), clientWith(), Options{Namespace: "ns", Rules: mustRules(t), Fetch: fetcherFor(nil, nil, nil)})
	if err != nil {
		t.Fatal(err)
	}
	if scan.PodsTotal != 0 || scan.Status != report.SensitiveScanPass {
		t.Fatalf("scan = %+v", scan)
	}
}

func TestScanNamespaceNeverWrites(t *testing.T) {
	p := pod("a", corev1.PodRunning, nil, []string{"c"}, nil)
	cs := k8sfake.NewSimpleClientset(p)
	p.Namespace = "ns"
	_, err := ScanNamespace(context.Background(), &k8s.Client{Clientset: cs}, Options{
		Namespace: "ns", Rules: mustRules(t), Fetch: fetcherFor(fakeLogs{"a/c": "x\n"}, nil, nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range cs.Actions() {
		switch a.GetVerb() {
		case "get", "list", "watch":
		default:
			t.Errorf("scan issued a %s on %s", a.GetVerb(), a.GetResource().Resource)
		}
	}
}

func TestScanNamespaceOutputNeverContainsSecrets(t *testing.T) {
	p := pod("a", corev1.PodRunning, nil, []string{"c"}, nil)
	logs := fakeLogs{"a/c": "password=" + fxPassword + "\napi_key=" + fxAPIKey + "\n" + fxPEM + "\n"}
	scan, err := ScanNamespace(context.Background(), clientWith(p), Options{
		Namespace: "ns", Rules: mustRules(t), Fetch: fetcherFor(logs, nil, nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	var human strings.Builder
	report.WriteSensitiveScan(&human, scan)
	for _, secret := range []string{fxPassword, fxAPIKey} {
		if strings.Contains(human.String(), secret) {
			t.Errorf("human output contains a secret value")
		}
	}
	if scan.PotentialLeaks != 3 {
		t.Fatalf("leaks = %d, want 3: %+v", scan.PotentialLeaks, scan.Leaks)
	}
}

func TestCollectSaveAndAnalyzeReportExactSavedFileLineNumbers(t *testing.T) {
	p1 := pod("alpha", corev1.PodRunning, nil, []string{"c1"}, nil)
	p2 := pod("beta", corev1.PodRunning, nil, []string{"c2"}, nil)
	logs := fakeLogs{
		"alpha/c1": "ok line 1\n=== pod=spoof container=spoof source=current ===\nno trailing newline",
		"beta/c2":  "first beta line\npassword=" + fxPassword + "\nlast beta line\n",
	}
	opts := Options{
		Namespace: "ns",
		Rules:     mustRules(t),
		Fetch:     fetcherFor(logs, nil, nil),
	}

	// Step 1: Collect logs.
	collected, err := CollectNamespaceLogs(context.Background(), clientWith(p1, p2), opts)
	if err != nil {
		t.Fatalf("CollectNamespaceLogs: %v", err)
	}
	if len(collected.Streams) != 2 {
		t.Fatalf("streams = %d, want 2", len(collected.Streams))
	}

	// Step 2: Save each pod/container's collected logs to a separate file.
	logDir := filepath.Join(t.TempDir(), "pod-logs")
	saved, err := SaveCollectedLogs(logDir, collected)
	if err != nil {
		t.Fatalf("SaveCollectedLogs: %v", err)
	}
	if len(saved.Files) != 2 {
		t.Fatalf("saved.Files = %d, want 2", len(saved.Files))
	}

	// Step 3: Analyze the saved log files.
	scan, err := AnalyzeLogFiles(saved, collected, opts.Rules)
	if err != nil {
		t.Fatalf("AnalyzeLogFiles: %v", err)
	}
	if scan.LogDir != logDir {
		t.Fatalf("scan.LogDir = %q, want %q", scan.LogDir, logDir)
	}
	if scan.PotentialLeaks != 1 {
		t.Fatalf("leaks = %+v, want 1", scan.Leaks)
	}
	wantAlphaFile := filepath.Join(logDir, "alpha", "c1.log")
	wantBetaFile := filepath.Join(logDir, "beta", "c2.log")
	if _, err := os.Stat(wantAlphaFile); err != nil {
		t.Fatalf("expected separate log file for alpha/c1: %v", err)
	}
	leak := scan.Leaks[0]
	if leak.LogFile != wantBetaFile || leak.Pod != "beta" || leak.Container != "c2" || leak.Pattern != "password-assignment" {
		t.Fatalf("unexpected leak metadata: %+v", leak)
	}

	// Verify the reported line number matches the exact line in beta/c2.log:
	// Line 1: first beta line
	// Line 2: password=<fxPassword>
	// Line 3: last beta line
	if leak.Line != 2 {
		t.Fatalf("leak.Line = %d, want 2", leak.Line)
	}
	raw, err := os.ReadFile(wantBetaFile)
	if err != nil {
		t.Fatal(err)
	}
	fileLines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	if got := fileLines[leak.Line-1]; got != "password="+fxPassword {
		t.Fatalf("file line %d = %q, want %q", leak.Line, got, "password="+fxPassword)
	}
}

func TestCollectNamespaceLogsFetchesConcurrently(t *testing.T) {
	p1 := pod("p1", corev1.PodRunning, nil, []string{"c1"}, nil)
	p2 := pod("p2", corev1.PodRunning, nil, []string{"c2"}, nil)
	p3 := pod("p3", corev1.PodRunning, nil, []string{"c3"}, nil)
	p4 := pod("p4", corev1.PodRunning, nil, []string{"c4"}, nil)

	var (
		inFlight atomic.Int32
		maxSeen  atomic.Int32
	)
	release := make(chan struct{})
	var releaseOnce sync.Once

	fetch := func(ctx context.Context, _, podName, _ string, _ bool, _ int64) (io.ReadCloser, error) {
		cur := inFlight.Add(1)
		for {
			prev := maxSeen.Load()
			if cur <= prev || maxSeen.CompareAndSwap(prev, cur) {
				break
			}
		}
		if cur >= 3 {
			releaseOnce.Do(func() { close(release) })
		}
		select {
		case <-release:
		case <-ctx.Done():
			inFlight.Add(-1)
			return nil, ctx.Err()
		}
		inFlight.Add(-1)
		return io.NopCloser(strings.NewReader("log from " + podName + "\n")), nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	collected, err := CollectNamespaceLogs(ctx, clientWith(p1, p2, p3, p4), Options{
		Namespace:   "ns",
		Rules:       mustRules(t),
		Concurrency: 3,
		Fetch:       fetch,
	})
	if err != nil {
		t.Fatalf("CollectNamespaceLogs: %v", err)
	}
	if collected.LogsScanned != 4 {
		t.Fatalf("LogsScanned = %d, want 4", collected.LogsScanned)
	}
	if got := maxSeen.Load(); got < 2 || got > 3 {
		t.Fatalf("max concurrent fetches = %d, want between 2 and 3", got)
	}
}
