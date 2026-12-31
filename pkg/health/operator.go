package health

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/red-hat-storage/odf-io-stress/pkg/k8s"
)

// operatorPodPrefixes name the ODF operators whose logs are scraped. Matching
// on the pod name avoids depending on label conventions that differ between
// ODF releases.
var operatorPodPrefixes = []string{
	"rook-ceph-operator",
	"ocs-operator",
	"odf-operator",
	"noobaa-operator",
}

// maxOperatorLogBytes bounds how much of one container's log is read. The
// Rook operator is chatty, and the scrape must not turn a short run into a
// large download.
const maxOperatorLogBytes int64 = 8 << 20

// maxLogErrorLen truncates a normalised error line so one runaway message
// cannot flood the finding.
const maxLogErrorLen = 300

// LogError is one distinct operator error line and how often it repeated.
type LogError struct {
	Pod     string `json:"pod"`
	Message string `json:"message"`
	Count   int    `json:"count"`
}

// rookErrorLine matches Rook's text format: "<date> <time> E | <component>: <msg>".
var rookErrorLine = regexp.MustCompile(`^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d+ E \| (.*)$`)

// logrErrorLine matches controller-runtime's console format:
// "<timestamp>\tERROR\t<logger>\t<msg>".
var logrErrorLine = regexp.MustCompile(`^\S+\s+ERROR\s+(.*)$`)

// uuidPattern matches the per-reconcile identifiers controller-runtime stamps
// on every line. They make repeats of one error look distinct, so they are
// replaced before grouping.
var uuidPattern = regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`)

// benignErrorMarkers are error lines that are normal optimistic-concurrency
// conflicts. Controllers hit them constantly on a healthy cluster and retry
// on the next reconcile, so reporting them would bury every real error.
var benignErrorMarkers = []string{
	"Operation cannot be fulfilled",
	"the object has been modified",
}

// ParseOperatorLog extracts the distinct error lines from one container's log,
// grouped by normalised message so a message repeating every few seconds is
// one entry with a count, not hundreds. It understands Rook's text format,
// controller-runtime's console format, and zap JSON.
func ParseOperatorLog(pod, log string) []LogError {
	counts := map[string]int{}
	for _, line := range strings.Split(log, "\n") {
		msg, ok := errorMessage(strings.TrimSpace(line))
		if !ok || isBenign(msg) {
			continue
		}
		msg = uuidPattern.ReplaceAllString(msg, "<id>")
		if len(msg) > maxLogErrorLen {
			msg = msg[:maxLogErrorLen] + "..."
		}
		counts[msg]++
	}
	out := make([]LogError, 0, len(counts))
	for msg, n := range counts {
		out = append(out, LogError{Pod: pod, Message: msg, Count: n})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Count != out[j].Count {
			return out[i].Count > out[j].Count
		}
		return out[i].Message < out[j].Message
	})
	return out
}

// errorMessage returns the message of an error-level log line, with the
// timestamp removed so repeats of the same error compare equal.
func errorMessage(line string) (string, bool) {
	if line == "" {
		return "", false
	}
	if m := rookErrorLine.FindStringSubmatch(line); m != nil {
		return m[1], true
	}
	if strings.HasPrefix(line, "{") {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			return "", false
		}
		if level, _ := rec["level"].(string); level != "error" {
			return "", false
		}
		msg, _ := rec["msg"].(string)
		if e, _ := rec["error"].(string); e != "" {
			msg += ": " + e
		}
		return msg, msg != ""
	}
	if m := logrErrorLine.FindStringSubmatch(line); m != nil {
		return m[1], true
	}
	return "", false
}

func isBenign(msg string) bool {
	for _, marker := range benignErrorMarkers {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

// ScrapeOperatorLogs reads the ODF operators' logs since the given time and
// returns the distinct error lines. since is the baseline snapshot time, so
// only what was logged during the run is attributed to it; a zero since
// returns nothing, because without a baseline there is no way to tell this
// run's errors from the ones the operator had already logged.
//
// A container whose log cannot be read is reported through the error while
// the readable ones are still returned.
func ScrapeOperatorLogs(ctx context.Context, c *k8s.Client, ns string, since time.Time) ([]LogError, error) {
	if c == nil || c.Clientset == nil || since.IsZero() {
		return nil, nil
	}
	pods, err := c.Clientset.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list pods in %s: %w", ns, err)
	}

	var (
		out  []LogError
		errs []string
	)
	for i := range pods.Items {
		p := &pods.Items[i]
		if !isOperatorPod(p.Name) || p.Status.Phase != corev1.PodRunning {
			continue
		}
		for _, ctr := range p.Spec.Containers {
			// kube-rbac-proxy sidecars log request noise, not reconcile errors.
			if strings.Contains(ctr.Name, "proxy") {
				continue
			}
			logs, err := readContainerLog(ctx, c, ns, p.Name, ctr.Name, since)
			if err != nil {
				errs = append(errs, err.Error())
				continue
			}
			out = append(out, ParseOperatorLog(p.Name, logs)...)
		}
	}
	if len(errs) > 0 {
		return out, fmt.Errorf("operator logs: %s", strings.Join(errs, "; "))
	}
	return out, nil
}

func isOperatorPod(name string) bool {
	for _, prefix := range operatorPodPrefixes {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

func readContainerLog(ctx context.Context, c *k8s.Client, ns, pod, container string, since time.Time) (string, error) {
	sinceTime := metav1.NewTime(since)
	limit := maxOperatorLogBytes
	stream, err := c.Clientset.CoreV1().Pods(ns).GetLogs(pod, &corev1.PodLogOptions{
		Container:  container,
		SinceTime:  &sinceTime,
		LimitBytes: &limit,
	}).Stream(ctx)
	if err != nil {
		return "", fmt.Errorf("logs for %s/%s: %w", pod, container, err)
	}
	defer stream.Close()
	body, err := io.ReadAll(stream)
	if err != nil {
		return "", fmt.Errorf("read logs for %s/%s: %w", pod, container, err)
	}
	return string(body), nil
}
