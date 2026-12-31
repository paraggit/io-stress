package sensitive

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/red-hat-storage/odf-io-stress/pkg/k8s"
	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

// scanConcurrency bounds how many container logs are read at once.
const scanConcurrency = 8

// LogFetcher opens one container log. previous selects the log of the
// container's last terminated instance. limit > 0 asks the server to stop
// after that many bytes. The caller closes the returned stream.
type LogFetcher func(ctx context.Context, ns, pod, container string, previous bool, limit int64) (io.ReadCloser, error)

// KubeLogFetcher reads logs through the Kubernetes API. It is a read-only
// call: nothing is created, patched or deleted.
func KubeLogFetcher(c *k8s.Client) LogFetcher {
	return func(ctx context.Context, ns, pod, container string, previous bool, limit int64) (io.ReadCloser, error) {
		opts := &corev1.PodLogOptions{Container: container, Previous: previous}
		if limit > 0 {
			opts.LimitBytes = &limit
		}
		return c.Clientset.CoreV1().Pods(ns).GetLogs(pod, opts).Stream(ctx)
	}
}

// Options configures CollectNamespaceLogs and ScanNamespace.
type Options struct {
	Namespace   string
	Rules       []*Rule
	MaxLogBytes int64
	Fetch       LogFetcher
	// LogFile is where collected logs are written before analysis. If empty in
	// ScanNamespace, a temporary file is created.
	LogFile string
	// Concurrency bounds how many pod/container log streams are fetched at
	// once. Values <= 0 default to scanConcurrency (8).
	Concurrency int
}

// CollectedStream holds the raw log bytes fetched from one container log
// stream ("current" or "previous") before they are written to disk.
type CollectedStream struct {
	Pod       string
	Container string
	Source    string
	Data      []byte
	Truncated bool
}

// CollectedLogs holds all pod/container logs collected from a namespace.
type CollectedLogs struct {
	Namespace         string
	Patterns          int
	PodsTotal         int
	PodsScanned       int
	ContainersTotal   int
	ContainersScanned int
	LogsScanned       int
	TruncatedLogs     int
	Streams           []CollectedStream
	Skipped           []report.SensitiveSkip
}

// ToScan builds a SensitiveScan summary from the collected metadata (used when
// collection fails before analysis can run).
func (c *CollectedLogs) ToScan() *report.SensitiveScan {
	if c == nil {
		return nil
	}
	return &report.SensitiveScan{
		Namespace:         c.Namespace,
		Status:            report.SensitiveScanFail,
		Patterns:          c.Patterns,
		PodsTotal:         c.PodsTotal,
		PodsScanned:       c.PodsScanned,
		ContainersTotal:   c.ContainersTotal,
		ContainersScanned: c.ContainersScanned,
		LogsScanned:       c.LogsScanned,
		TruncatedLogs:     c.TruncatedLogs,
		Leaks:             []report.SensitiveLeak{},
		Skipped:           c.Skipped,
	}
}

// LogSection records the exact 1-based line range of one container log stream
// within the saved log file.
type LogSection struct {
	Pod        string
	Container  string
	Source     string
	HeaderLine int
	StartLine  int
	EndLine    int
}

// SavedLogFile describes the log file written by SaveCollectedLogs.
type SavedLogFile struct {
	Path     string
	Sections []LogSection
}

type containerRef struct {
	pod       string
	name      string
	kind      string
	restarted bool
	// notStarted is why no log can exist, or "" when one may.
	notStarted string
}

// ScanNamespace collects all container logs in a namespace, saves them to a log
// file, and analyzes the saved log file for sensitive information.
func ScanNamespace(ctx context.Context, c *k8s.Client, opts Options) (*report.SensitiveScan, error) {
	collected, err := CollectNamespaceLogs(ctx, c, opts)
	if err != nil {
		return collected.ToScan(), err
	}

	logPath := opts.LogFile
	if logPath == "" {
		f, err := os.CreateTemp("", "odf-io-stress-pod-logs-*.log")
		if err != nil {
			return collected.ToScan(), fmt.Errorf("create temp log file: %w", err)
		}
		logPath = f.Name()
		_ = f.Close()
		defer os.Remove(logPath)
	}

	saved, err := SaveCollectedLogs(logPath, collected)
	if err != nil {
		return collected.ToScan(), fmt.Errorf("save collected logs: %w", err)
	}

	return AnalyzeLogFile(saved, collected, opts.Rules)
}

// CollectNamespaceLogs fetches the current (and, if restarted, previous) logs
// of every container of every pod in opts.Namespace without analyzing them.
func CollectNamespaceLogs(ctx context.Context, c *k8s.Client, opts Options) (*CollectedLogs, error) {
	if c == nil || c.Clientset == nil {
		return nil, fmt.Errorf("sensitive scan: no Kubernetes client")
	}
	if opts.Fetch == nil {
		opts.Fetch = KubeLogFetcher(c)
	}
	pods, err := c.Clientset.CoreV1().Pods(opts.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list pods in %s: %w", opts.Namespace, err)
	}

	collected := &CollectedLogs{
		Namespace: opts.Namespace,
		Patterns:  len(opts.Rules),
		PodsTotal: len(pods.Items),
	}
	var refs []containerRef
	for i := range pods.Items {
		refs = append(refs, podContainers(&pods.Items[i])...)
	}
	collected.ContainersTotal = len(refs)

	concurrency := opts.Concurrency
	if concurrency <= 0 {
		concurrency = scanConcurrency
	}
	limit := opts.MaxLogBytes
	if limit > 0 {
		limit++ // one byte past the cap reveals truncation
	}

	type fetchTask struct {
		refIdx   int
		previous bool
		source   string
	}
	type taskResult struct {
		stream  *CollectedStream
		skipped *report.SensitiveSkip
	}

	var tasks []fetchTask
	for i, ref := range refs {
		if ref.notStarted != "" {
			collected.Skipped = append(collected.Skipped, report.SensitiveSkip{
				Pod:       ref.pod,
				Container: ref.name,
				Reason:    ref.notStarted,
			})
		} else {
			tasks = append(tasks, fetchTask{refIdx: i, previous: false, source: "current"})
		}
		if ref.restarted {
			tasks = append(tasks, fetchTask{refIdx: i, previous: true, source: "previous"})
		}
	}

	taskResults := make([]taskResult, len(tasks))
	var wg errgroup.Group
	wg.SetLimit(concurrency)
	for i, task := range tasks {
		wg.Go(func() error {
			ref := refs[task.refIdx]
			s, reason := fetchLogStream(ctx, opts, ref, task.previous, task.source, limit)
			var sk *report.SensitiveSkip
			if reason != "" && (!task.previous || !strings.HasPrefix(reason, "no ")) {
				sk = &report.SensitiveSkip{Pod: ref.pod, Container: ref.name, Reason: reason}
			}
			taskResults[i] = taskResult{stream: s, skipped: sk}
			return nil
		})
	}
	_ = wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("sensitive scan interrupted: %w", err)
	}

	scannedPods := map[string]bool{}
	scannedContainers := make([]bool, len(refs))
	for i, tr := range taskResults {
		ref := refs[tasks[i].refIdx]
		if tr.skipped != nil {
			collected.Skipped = append(collected.Skipped, *tr.skipped)
		}
		if tr.stream == nil {
			continue
		}
		if !scannedContainers[tasks[i].refIdx] {
			scannedContainers[tasks[i].refIdx] = true
			collected.ContainersScanned++
		}
		scannedPods[ref.pod] = true
		collected.LogsScanned++
		if tr.stream.Truncated {
			collected.TruncatedLogs++
		}
		collected.Streams = append(collected.Streams, *tr.stream)
	}
	collected.PodsScanned = len(scannedPods)

	sort.SliceStable(collected.Streams, func(i, j int) bool {
		a, b := collected.Streams[i], collected.Streams[j]
		if a.Pod != b.Pod {
			return a.Pod < b.Pod
		}
		if a.Container != b.Container {
			return a.Container < b.Container
		}
		return a.Source < b.Source
	})
	sort.SliceStable(collected.Skipped, func(i, j int) bool {
		a, b := collected.Skipped[i], collected.Skipped[j]
		if a.Pod != b.Pod {
			return a.Pod < b.Pod
		}
		return a.Container < b.Container
	})

	if collected.ContainersTotal > 0 && collected.ContainersScanned == 0 {
		return collected, fmt.Errorf("no container log in %s could be read (%d container(s) skipped)", opts.Namespace, len(collected.Skipped))
	}
	return collected, nil
}

// SaveCollectedLogs writes all collected pod/container logs into path before
// analysis, recording the exact 1-based line range of each stream.
func SaveCollectedLogs(path string, collected *CollectedLogs) (*SavedLogFile, error) {
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create log directory %s: %w", dir, err)
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open log file %s: %w", path, err)
	}
	bw := bufio.NewWriterSize(f, 64<<10)

	var sections []LogSection
	lineNo := 0
	for _, s := range collected.Streams {
		lineNo++
		headerLine := lineNo
		if _, err := fmt.Fprintf(bw, "=== pod=%s container=%s source=%s ===\n", s.Pod, s.Container, s.Source); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("write log header: %w", err)
		}
		startLine := lineNo + 1
		endLine := headerLine
		if len(s.Data) > 0 {
			if _, err := bw.Write(s.Data); err != nil {
				_ = f.Close()
				return nil, fmt.Errorf("write log data: %w", err)
			}
			newlines := bytes.Count(s.Data, []byte{'\n'})
			if s.Data[len(s.Data)-1] != '\n' {
				if err := bw.WriteByte('\n'); err != nil {
					_ = f.Close()
					return nil, fmt.Errorf("write log newline: %w", err)
				}
				newlines++
			}
			lineNo += newlines
			endLine = lineNo
		}
		sections = append(sections, LogSection{
			Pod:        s.Pod,
			Container:  s.Container,
			Source:     s.Source,
			HeaderLine: headerLine,
			StartLine:  startLine,
			EndLine:    endLine,
		})
	}
	if err := bw.Flush(); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("flush log file %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return nil, fmt.Errorf("close log file %s: %w", path, err)
	}
	return &SavedLogFile{Path: path, Sections: sections}, nil
}

// AnalyzeLogFile reads the saved log file from disk and scans each line against
// rules, reporting the exact 1-based line number within the saved log file.
func AnalyzeLogFile(saved *SavedLogFile, collected *CollectedLogs, rules []*Rule) (*report.SensitiveScan, error) {
	f, err := os.Open(saved.Path)
	if err != nil {
		return nil, fmt.Errorf("open saved log file %s: %w", saved.Path, err)
	}
	defer f.Close()

	scan := &report.SensitiveScan{
		Namespace:         collected.Namespace,
		Patterns:          len(rules),
		PodsTotal:         collected.PodsTotal,
		PodsScanned:       collected.PodsScanned,
		ContainersTotal:   collected.ContainersTotal,
		ContainersScanned: collected.ContainersScanned,
		LogsScanned:       collected.LogsScanned,
		TruncatedLogs:     collected.TruncatedLogs,
		LogFile:           saved.Path,
		Leaks:             []report.SensitiveLeak{},
		Skipped:           collected.Skipped,
	}
	for _, s := range collected.Streams {
		scan.LogBytes += int64(len(s.Data))
	}

	type containerKey struct{ pod, container string }
	scans := map[containerKey]*ContainerScan{}
	var order []containerKey
	getScan := func(pod, container string) *ContainerScan {
		k := containerKey{pod: pod, container: container}
		if cs, ok := scans[k]; ok {
			return cs
		}
		cs := NewContainerScan()
		scans[k] = cs
		order = append(order, k)
		return cs
	}

	br := bufio.NewReaderSize(f, 64<<10)
	var (
		line       []byte
		fileLineNo int
		secIdx     int
	)
	processLine := func() {
		fileLineNo++
		for secIdx < len(saved.Sections) && fileLineNo > saved.Sections[secIdx].EndLine && fileLineNo != saved.Sections[secIdx].HeaderLine {
			secIdx++
		}
		if secIdx >= len(saved.Sections) {
			line = line[:0]
			return
		}
		sec := saved.Sections[secIdx]
		if fileLineNo == sec.HeaderLine {
			if sec.StartLine > sec.EndLine {
				secIdx++
			}
			line = line[:0]
			return
		}
		if fileLineNo >= sec.StartLine && fileLineNo <= sec.EndLine {
			scan.LogLines++
			cs := getScan(sec.Pod, sec.Container)
			cs.scanLine(string(line), sec.Source, fileLineNo, rules)
			if fileLineNo == sec.EndLine {
				secIdx++
			}
		}
		line = line[:0]
	}

	for {
		chunk, isPrefix, err := br.ReadLine()
		if len(chunk) > 0 && len(line) < maxLineBytes {
			room := maxLineBytes - len(line)
			if len(chunk) > room {
				chunk = chunk[:room]
			}
			line = append(line, chunk...)
		}
		if err != nil {
			if len(line) > 0 {
				processLine()
			}
			if !errors.Is(err, io.EOF) {
				return nil, fmt.Errorf("read saved log file %s: %w", saved.Path, err)
			}
			break
		}
		if !isPrefix {
			processLine()
		}
	}

	for _, k := range order {
		cs := scans[k]
		for _, finding := range cs.Findings() {
			scan.Leaks = append(scan.Leaks, report.SensitiveLeak{
				Pod:         k.pod,
				Container:   k.container,
				Pattern:     finding.Rule,
				LogFile:     saved.Path,
				Source:      finding.Source,
				Line:        finding.Line,
				Masked:      Mask(finding.ValueLen),
				Occurrences: finding.Count,
			})
		}
	}

	sort.SliceStable(scan.Leaks, func(i, j int) bool {
		a, b := scan.Leaks[i], scan.Leaks[j]
		if a.Pod != b.Pod {
			return a.Pod < b.Pod
		}
		if a.Container != b.Container {
			return a.Container < b.Container
		}
		if a.Pattern != b.Pattern {
			return a.Pattern < b.Pattern
		}
		return a.Line < b.Line
	})
	scan.PotentialLeaks = len(scan.Leaks)
	scan.Status = report.SensitiveScanPass
	if scan.PotentialLeaks > 0 {
		scan.Status = report.SensitiveScanFail
	}
	return scan, nil
}

// podContainers lists every container of a pod: init containers (which also
// covers native sidecars), regular containers, and ephemeral containers.
func podContainers(p *corev1.Pod) []containerRef {
	var refs []containerRef
	add := func(name, kind string, statuses []corev1.ContainerStatus) {
		ref := containerRef{pod: p.Name, name: name, kind: kind}
		for _, st := range statuses {
			if st.Name != name {
				continue
			}
			ref.restarted = st.RestartCount > 0 || st.LastTerminationState.Terminated != nil
			if w := st.State.Waiting; w != nil && !ref.restarted {
				ref.notStarted = "not started (waiting: " + w.Reason + ")"
			}
		}
		if len(statuses) == 0 && p.Status.Phase == corev1.PodPending {
			ref.notStarted = "not started (pod is Pending)"
		}
		refs = append(refs, ref)
	}
	for _, c := range p.Spec.InitContainers {
		add(c.Name, "init", p.Status.InitContainerStatuses)
	}
	for _, c := range p.Spec.Containers {
		add(c.Name, "container", p.Status.ContainerStatuses)
	}
	for _, c := range p.Spec.EphemeralContainers {
		add(c.Name, "ephemeral", p.Status.EphemeralContainerStatuses)
	}
	return refs
}

// fetchLogStream reads one log stream into memory (bounded by MaxLogBytes) and
// returns it along with any skip reason.
func fetchLogStream(ctx context.Context, opts Options, ref containerRef, previous bool, source string, limit int64) (*CollectedStream, string) {
	stream, err := opts.Fetch(ctx, opts.Namespace, ref.pod, ref.name, previous, limit)
	if err != nil {
		return nil, describeLogError(source, err)
	}
	defer stream.Close()

	var r io.Reader = stream
	if limit > 0 {
		r = io.LimitReader(stream, limit)
	}
	data, readErr := io.ReadAll(r)
	truncated := false
	if opts.MaxLogBytes > 0 && int64(len(data)) > opts.MaxLogBytes {
		truncated = true
		data = data[:opts.MaxLogBytes]
	}
	cs := &CollectedStream{
		Pod:       ref.pod,
		Container: ref.name,
		Source:    source,
		Data:      data,
		Truncated: truncated,
	}
	if readErr != nil {
		log.Printf("sensitive scan: %s/%s %s log read stopped early: %v", ref.pod, ref.name, source, readErr)
		return cs, fmt.Sprintf("%s log read stopped early: %v", source, readErr)
	}
	return cs, ""
}

// describeLogError turns an API error into a short reason. A reason starting
// with "no " means the log simply does not exist.
func describeLogError(source string, err error) string {
	switch {
	case apierrors.IsNotFound(err):
		return "no " + source + " log: pod or container not found"
	case apierrors.IsBadRequest(err):
		return "no " + source + " log available: " + trimReason(err)
	case apierrors.IsForbidden(err):
		return source + " log forbidden: " + trimReason(err)
	default:
		return source + " log unreadable: " + trimReason(err)
	}
}

func trimReason(err error) string {
	msg := strings.Join(strings.Fields(err.Error()), " ")
	if len(msg) > 200 {
		msg = msg[:200] + "..."
	}
	return msg
}
