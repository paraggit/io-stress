package sensitive

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/red-hat-storage/odf-io-stress/pkg/k8s"
	"github.com/red-hat-storage/odf-io-stress/pkg/report"
)

const (
	// scanConcurrency bounds how many container log streams are read at once.
	scanConcurrency = 16
	// defaultStreamTimeout bounds a single container log fetch so one stalled
	// kubelet stream cannot hang the entire collection.
	defaultStreamTimeout = 60 * time.Second
)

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
	// LogDir is the directory where per-pod/container log files are written
	// before analysis. If empty in ScanNamespace, a temporary directory is created.
	LogDir string
	// Concurrency bounds how many pod/container log streams are fetched at
	// once. Values <= 0 default to scanConcurrency (16).
	Concurrency int
	// StreamTimeout bounds how long a single container log stream fetch may
	// take. Values <= 0 default to defaultStreamTimeout (60s).
	StreamTimeout time.Duration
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

// SavedLogFile describes one per-pod/container log file written by SaveCollectedLogs.
type SavedLogFile struct {
	Pod       string
	Container string
	Source    string // "current" or "previous"
	Path      string
}

// SavedLogs describes the directory of per-pod/container log files written by
// SaveCollectedLogs.
type SavedLogs struct {
	Dir   string
	Files []SavedLogFile
}

type containerRef struct {
	pod       string
	name      string
	kind      string
	restarted bool
	// notStarted is why no log can exist, or "" when one may.
	notStarted string
}

// ScanNamespace collects all container logs in a namespace, saves each pod and
// container log to a separate file, and analyzes the saved log files.
func ScanNamespace(ctx context.Context, c *k8s.Client, opts Options) (*report.SensitiveScan, error) {
	collected, err := CollectNamespaceLogs(ctx, c, opts)
	if err != nil {
		return collected.ToScan(), err
	}

	logDir := opts.LogDir
	if logDir == "" {
		tmpDir, err := os.MkdirTemp("", "odf-io-stress-pod-logs-*")
		if err != nil {
			return collected.ToScan(), fmt.Errorf("create temp log dir: %w", err)
		}
		logDir = tmpDir
		defer os.RemoveAll(logDir)
	}

	saved, err := SaveCollectedLogs(logDir, collected)
	if err != nil {
		return collected.ToScan(), fmt.Errorf("save collected logs: %w", err)
	}

	return AnalyzeLogFiles(saved, collected, opts.Rules)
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

	streamTimeout := opts.StreamTimeout
	if streamTimeout <= 0 {
		streamTimeout = defaultStreamTimeout
	}
	if len(tasks) > 0 {
		log.Printf("Collecting logs from %d stream(s) across %d pod(s) in %s (concurrency=%d)...",
			len(tasks), collected.PodsTotal, opts.Namespace, concurrency)
	}

	taskResults := make([]taskResult, len(tasks))
	var completed atomic.Int64
	var wg errgroup.Group
	wg.SetLimit(concurrency)
	for i, task := range tasks {
		wg.Go(func() error {
			ref := refs[task.refIdx]
			streamCtx, cancel := context.WithTimeout(ctx, streamTimeout)
			s, reason := fetchLogStream(streamCtx, opts, ref, task.previous, task.source, limit)
			cancel()
			var sk *report.SensitiveSkip
			if reason != "" && (!task.previous || !strings.HasPrefix(reason, "no ")) {
				sk = &report.SensitiveSkip{Pod: ref.pod, Container: ref.name, Reason: reason}
			}
			taskResults[i] = taskResult{stream: s, skipped: sk}
			done := completed.Add(1)
			if len(tasks) >= 20 && done%20 == 0 {
				log.Printf("Collected %d/%d log stream(s)...", done, len(tasks))
			}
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

// SaveCollectedLogs writes each pod and container's collected log stream to a
// separate file under dir (<dir>/<pod>/<container>.log, or
// <dir>/<pod>/<container>.previous.log for restarted containers) before analysis.
func SaveCollectedLogs(dir string, collected *CollectedLogs) (*SavedLogs, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create log directory %s: %w", dir, err)
	}
	files := make([]SavedLogFile, 0, len(collected.Streams))
	for _, s := range collected.Streams {
		podDir := filepath.Join(dir, s.Pod)
		if err := os.MkdirAll(podDir, 0o755); err != nil {
			return nil, fmt.Errorf("create pod log directory %s: %w", podDir, err)
		}
		filename := s.Container + ".log"
		if s.Source == "previous" {
			filename = s.Container + ".previous.log"
		}
		path := filepath.Join(podDir, filename)
		if err := os.WriteFile(path, s.Data, 0o600); err != nil {
			return nil, fmt.Errorf("write log file %s: %w", path, err)
		}
		files = append(files, SavedLogFile{
			Pod:       s.Pod,
			Container: s.Container,
			Source:    s.Source,
			Path:      path,
		})
	}
	return &SavedLogs{Dir: dir, Files: files}, nil
}

// AnalyzeLogFiles reads each saved per-pod/container log file from disk and
// scans it against rules, reporting the exact 1-based line number within that
// pod/container's log file.
func AnalyzeLogFiles(saved *SavedLogs, collected *CollectedLogs, rules []*Rule) (*report.SensitiveScan, error) {
	scan := &report.SensitiveScan{
		Namespace:         collected.Namespace,
		Patterns:          len(rules),
		PodsTotal:         collected.PodsTotal,
		PodsScanned:       collected.PodsScanned,
		ContainersTotal:   collected.ContainersTotal,
		ContainersScanned: collected.ContainersScanned,
		LogsScanned:       collected.LogsScanned,
		TruncatedLogs:     collected.TruncatedLogs,
		LogDir:            saved.Dir,
		Leaks:             []report.SensitiveLeak{},
		Skipped:           collected.Skipped,
	}

	type containerKey struct{ pod, container string }
	type sourceKey struct{ pod, container, source string }

	scans := map[containerKey]*ContainerScan{}
	var order []containerKey
	fileBySource := map[sourceKey]string{}

	for _, sf := range saved.Files {
		fileBySource[sourceKey{sf.Pod, sf.Container, sf.Source}] = sf.Path
		k := containerKey{sf.Pod, sf.Container}
		cs, ok := scans[k]
		if !ok {
			cs = NewContainerScan()
			scans[k] = cs
			order = append(order, k)
		}
		f, err := os.Open(sf.Path)
		if err != nil {
			return nil, fmt.Errorf("open saved log file %s: %w", sf.Path, err)
		}
		scanErr := cs.ScanStream(f, sf.Source, rules, 0)
		_ = f.Close()
		if scanErr != nil {
			return nil, fmt.Errorf("read saved log file %s: %w", sf.Path, scanErr)
		}
	}

	for _, k := range order {
		cs := scans[k]
		scan.LogLines += cs.Lines
		scan.LogBytes += cs.Bytes
		for _, finding := range cs.Findings() {
			scan.Leaks = append(scan.Leaks, report.SensitiveLeak{
				Pod:         k.pod,
				Container:   k.container,
				Pattern:     finding.Rule,
				LogFile:     fileBySource[sourceKey{k.pod, k.container, finding.Source}],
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
