package sensitive

import (
	"context"
	"fmt"
	"io"
	"log"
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

// Options configures ScanNamespace.
type Options struct {
	Namespace   string
	Rules       []*Rule
	MaxLogBytes int64
	Fetch       LogFetcher
}

type containerRef struct {
	pod       string
	name      string
	kind      string
	restarted bool
	// notStarted is why no log can exist, or "" when one may.
	notStarted string
}

// ScanNamespace reads the log of every container of every pod in a namespace,
// init and ephemeral containers included, and the previous log of every
// container that restarted, and returns what the rules found.
//
// A container that has no log yet, or whose log cannot be read, is listed in
// Skipped and does not stop the scan. An error is returned only when pods
// cannot be listed or no log at all could be read.
func ScanNamespace(ctx context.Context, c *k8s.Client, opts Options) (*report.SensitiveScan, error) {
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

	scan := &report.SensitiveScan{
		Namespace: opts.Namespace,
		Patterns:  len(opts.Rules),
		PodsTotal: len(pods.Items),
		Leaks:     []report.SensitiveLeak{},
	}
	var refs []containerRef
	for i := range pods.Items {
		refs = append(refs, podContainers(&pods.Items[i])...)
	}
	scan.ContainersTotal = len(refs)

	type outcome struct {
		cs      *ContainerScan
		skipped []report.SensitiveSkip
	}
	results := make([]outcome, len(refs))

	var wg errgroup.Group
	wg.SetLimit(scanConcurrency)
	for i := range refs {
		wg.Go(func() error {
			cs, skipped := scanContainer(ctx, opts, refs[i])
			results[i] = outcome{cs: cs, skipped: skipped}
			return nil
		})
	}
	_ = wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("sensitive scan interrupted: %w", err)
	}

	scannedPods := map[string]bool{}
	for i, r := range results {
		ref := refs[i]
		scan.Skipped = append(scan.Skipped, r.skipped...)
		if r.cs == nil || r.cs.Streams == 0 {
			continue
		}
		scan.ContainersScanned++
		scannedPods[ref.pod] = true
		scan.LogsScanned += r.cs.Streams
		scan.LogLines += r.cs.Lines
		scan.LogBytes += r.cs.Bytes
		scan.TruncatedLogs += r.cs.Truncated
		for _, f := range r.cs.Findings() {
			scan.Leaks = append(scan.Leaks, report.SensitiveLeak{
				Pod:         ref.pod,
				Container:   ref.name,
				Pattern:     f.Rule,
				Source:      f.Source,
				Line:        f.Line,
				Masked:      Mask(f.ValueLen),
				Occurrences: f.Count,
			})
		}
	}
	scan.PodsScanned = len(scannedPods)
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
	sort.SliceStable(scan.Skipped, func(i, j int) bool {
		a, b := scan.Skipped[i], scan.Skipped[j]
		if a.Pod != b.Pod {
			return a.Pod < b.Pod
		}
		return a.Container < b.Container
	})
	scan.PotentialLeaks = len(scan.Leaks)
	scan.Status = report.SensitiveScanPass
	if scan.PotentialLeaks > 0 {
		scan.Status = report.SensitiveScanFail
	}

	if scan.ContainersTotal > 0 && scan.ContainersScanned == 0 {
		return scan, fmt.Errorf("no container log in %s could be read (%d container(s) skipped)", opts.Namespace, len(scan.Skipped))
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

// scanContainer reads a container's current log and, when it restarted, the
// log of its previous instance, into one ContainerScan so a value present in
// both is one finding.
func scanContainer(ctx context.Context, opts Options, ref containerRef) (*ContainerScan, []report.SensitiveSkip) {
	cs := NewContainerScan()
	var skipped []report.SensitiveSkip
	skip := func(reason string) {
		skipped = append(skipped, report.SensitiveSkip{Pod: ref.pod, Container: ref.name, Reason: reason})
	}
	limit := opts.MaxLogBytes
	if limit > 0 {
		limit++ // one byte past the cap reveals truncation
	}

	if ref.notStarted != "" {
		skip(ref.notStarted)
	} else if reason := scanLog(ctx, opts, ref, false, "current", limit, cs); reason != "" {
		skip(reason)
	}
	if ref.restarted {
		// A missing previous log is normal (the runtime may have pruned it)
		// and is not worth a line in the report; any other failure is.
		if reason := scanLog(ctx, opts, ref, true, "previous", limit, cs); reason != "" && !strings.HasPrefix(reason, "no ") {
			skip(reason)
		}
	}
	return cs, skipped
}

// scanLog scans one log into cs and returns why it could not be read, or "".
func scanLog(ctx context.Context, opts Options, ref containerRef, previous bool, source string, limit int64, cs *ContainerScan) string {
	stream, err := opts.Fetch(ctx, opts.Namespace, ref.pod, ref.name, previous, limit)
	if err != nil {
		return describeLogError(source, err)
	}
	defer stream.Close()
	if err := cs.ScanStream(stream, source, opts.Rules, opts.MaxLogBytes); err != nil {
		log.Printf("sensitive scan: %s/%s %s log read stopped early: %v", ref.pod, ref.name, source, err)
		return fmt.Sprintf("%s log read stopped early: %v", source, err)
	}
	return ""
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
