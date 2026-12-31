package health

import (
	"context"
	"fmt"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/red-hat-storage/odf-io-stress/pkg/k8s"
)

// toolsContainer is the container name in the rook-ceph-tools pod.
const toolsContainer = "rook-ceph-tools"

// ExecFunc runs a command in the Rook toolbox and returns its stdout.
//
// Every cluster-facing call in pkg/health and pkg/leak goes through this one
// type, so the parsing and reconciliation above it can be tested against
// canned output with no cluster and no network.
type ExecFunc func(ctx context.Context, cmd []string) ([]byte, error)

// CommandTimeout bounds every toolbox command.
//
// "ceph status" blocks indefinitely when there is no MON quorum — which is
// exactly the cluster state the health gate exists to detect. Without this
// the gate would hang the run after the workload had already finished, with
// results collected but summary.json never written. A timeout surfaces as
// the intended probe-failed warning instead.
const CommandTimeout = 2 * time.Minute

// ToolboxExec resolves the rook-ceph-tools pod once and returns an ExecFunc
// bound to it. It fails when the toolbox is not deployed, which is common
// enough that callers are expected to degrade to a warning rather than abort.
func ToolboxExec(ctx context.Context, c *k8s.Client, toolsNS string) (ExecFunc, error) {
	if c == nil || c.Clientset == nil {
		return nil, fmt.Errorf("kubernetes client not configured")
	}
	pod, err := k8s.FindRookCephToolsPod(ctx, c, toolsNS)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, cmd []string) ([]byte, error) {
		ctx, cancel := context.WithTimeout(ctx, CommandTimeout)
		defer cancel()
		stdout, stderr, code, err := k8s.ExecInPod(ctx, c, toolsNS, pod, toolsContainer, cmd)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", strings.Join(cmd, " "), err)
		}
		if code != 0 {
			return nil, fmt.Errorf("%s: exit %d: %s",
				strings.Join(cmd, " "), code, strings.TrimSpace(string(stderr)))
		}
		return stdout, nil
	}, nil
}

// Take captures cluster state. It never returns nil: a probe that could not
// run produces a Snapshot carrying only Err, which Compare turns into a
// warning rather than a failure, because "nobody looked" must not read as
// "the cluster is broken".
//
// c may be nil, in which case the pod survey is skipped and only the Ceph
// side is captured.
func Take(ctx context.Context, exec ExecFunc, c *k8s.Client, toolsNS string) *Snapshot {
	snap := &Snapshot{At: time.Now()}
	if exec == nil {
		snap.Err = "no toolbox exec available"
		return snap
	}

	// The Ceph read and the pod survey are independent. One failing must not
	// cost the other: a snapshot with pods but no Ceph status still lets the
	// pod rules compare, and losing the pod list on the baseline would make
	// every long-lived pod look like it restarted during the run.
	var errs []string

	if raw, err := exec(ctx, []string{"ceph", "status", "--format", "json"}); err != nil {
		errs = append(errs, err.Error())
	} else if status, err := ParseStatus(raw); err != nil {
		errs = append(errs, err.Error())
	} else {
		// A blocklist read that fails is not worth losing the whole snapshot
		// for; the count stays 0 and the gate simply has one less signal.
		if raw, err := exec(ctx, []string{"ceph", "osd", "blocklist", "ls"}); err == nil {
			if n, err := ParseBlocklist(raw); err == nil {
				status.BlocklistedClients = n
			}
		}
		snap.Status = status
	}

	if c != nil && c.Clientset != nil {
		pods, err := c.Clientset.CoreV1().Pods(toolsNS).List(ctx, metav1.ListOptions{})
		if err != nil {
			errs = append(errs, fmt.Sprintf("list pods in %s: %v", toolsNS, err))
		} else {
			snap.Pods = SummarizePods(pods.Items)
		}
		events, err := c.Clientset.CoreV1().Events(toolsNS).List(ctx, metav1.ListOptions{})
		if err != nil {
			errs = append(errs, fmt.Sprintf("list events in %s: %v", toolsNS, err))
		} else {
			snap.Events = SummarizeEvents(events.Items)
			snap.EventsRead = true
		}
	}

	snap.Err = strings.Join(errs, "; ")
	return snap
}
