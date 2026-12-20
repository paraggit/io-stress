package k8s

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilnet "k8s.io/apimachinery/pkg/util/net"
)

// podSnapshotMaxAge is how old a namespace's pod snapshot may be before the
// next lookup refreshes it. Waiters poll every 2s, so 1s keeps every poll
// current while collapsing all the pods polled in that window into one LIST.
var podSnapshotMaxAge = time.Second

// podListTimeout bounds the shared LIST. It runs detached from any one
// caller's context, so one caller giving up cannot fail the others.
const podListTimeout = 30 * time.Second

// podSnapshots caches one LIST of pods per namespace. The zero value is ready
// to use, so a Client built as a struct literal needs no setup.
type podSnapshots struct {
	mu   sync.Mutex
	byNS map[string]*nsSnapshot
}

type nsSnapshot struct {
	// gen advances on every invalidation. A LIST is only stored, and only
	// shared, within the generation it started in, so a LIST that began before
	// a pod was created or deleted is never handed to a caller that arrived
	// after.
	gen    uint64
	at     time.Time
	pods   map[string]*corev1.Pod
	flight singleflight.Group
}

// nsLocked returns the namespace's snapshot state. s.mu must be held.
func (s *podSnapshots) nsLocked(ns string) *nsSnapshot {
	if s.byNS == nil {
		s.byNS = map[string]*nsSnapshot{}
	}
	n := s.byNS[ns]
	if n == nil {
		n = &nsSnapshot{}
		s.byNS[ns] = n
	}
	return n
}

// invalidate drops the namespace's snapshot and starts a new generation. It
// never waits on a LIST in flight.
func (s *podSnapshots) invalidate(ns string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.nsLocked(ns)
	n.gen++
	n.pods = nil
}

// GetPodPolled returns a pod's current state for a poll loop. Every pod in the
// namespace is read with one LIST that all callers share, instead of one GET
// per pod per poll, so the request rate does not grow with the pod count.
//
// Callers that find the snapshot expired at the same moment join a single
// in-flight LIST. Each still honours its own context while waiting.
//
// The LIST carries no resourceVersion, so the API server answers it with a
// consistent read rather than from its watch cache; a snapshot is never older
// than the moment its LIST was served. Creating or deleting a pod or namespace
// through this package starts a new generation, so a pod recreated under the
// same name is never answered with its predecessor's state.
//
// A pod missing from the snapshot may simply have been created after it was
// taken, so the answer for a missing pod comes from a direct GET. A pod that
// is really gone still returns NotFound.
func (c *Client) GetPodPolled(ctx context.Context, namespace, name string) (*corev1.Pod, error) {
	s := &c.snaps
	s.mu.Lock()
	n := s.nsLocked(namespace)
	gen := n.gen
	pods, fresh := n.pods, n.pods != nil && time.Since(n.at) <= podSnapshotMaxAge
	s.mu.Unlock()

	if !fresh {
		ch := n.flight.DoChan(strconv.FormatUint(gen, 10), func() (any, error) {
			listCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), podListTimeout)
			defer cancel()
			list, err := c.Clientset.CoreV1().Pods(namespace).List(listCtx, metav1.ListOptions{})
			if err != nil {
				return nil, err
			}
			m := make(map[string]*corev1.Pod, len(list.Items))
			for i := range list.Items {
				m[list.Items[i].Name] = &list.Items[i]
			}
			s.mu.Lock()
			if n.gen == gen {
				n.pods, n.at = m, time.Now()
			}
			s.mu.Unlock()
			return m, nil
		})
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case res := <-ch:
			if res.Err != nil {
				return nil, res.Err
			}
			pods = res.Val.(map[string]*corev1.Pod)
		}
	}
	if pod := pods[name]; pod != nil {
		return pod, nil
	}
	return c.Clientset.CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{})
}

// maxPollErrors is how many failed polls in a row a wait loop absorbs before it
// gives up. A reset connection or a restarting API server fails one poll; it
// should not fail a phase that is otherwise healthy.
const maxPollErrors = 5

// pollTolerance counts consecutive failed polls.
type pollTolerance struct{ failures int }

// ok records a successful poll.
func (p *pollTolerance) ok() { p.failures = 0 }

// absorb reports whether err should be tolerated and the loop should poll
// again. Only transient errors are tolerated, and only maxPollErrors in a row.
// NotFound and context errors are never absorbed here: callers decide what
// those mean.
func (p *pollTolerance) absorb(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil || !transientAPIError(err) {
		return false
	}
	p.failures++
	return p.failures < maxPollErrors
}

// transientAPIError reports whether retrying the same request could succeed.
// Authentication, authorisation, validation and not-found errors will not
// change on a retry, so they fail the wait at once.
func transientAPIError(err error) bool {
	switch {
	case err == nil:
		return false
	case apierrors.IsNotFound(err), apierrors.IsUnauthorized(err), apierrors.IsForbidden(err),
		apierrors.IsBadRequest(err), apierrors.IsInvalid(err), apierrors.IsMethodNotSupported(err):
		return false
	case apierrors.IsTooManyRequests(err), apierrors.IsServerTimeout(err), apierrors.IsTimeout(err),
		apierrors.IsInternalError(err), apierrors.IsServiceUnavailable(err):
		return true
	case utilnet.IsConnectionReset(err), utilnet.IsConnectionRefused(err),
		utilnet.IsProbableEOF(err), utilnet.IsTimeout(err):
		return true
	case errors.Is(err, context.DeadlineExceeded):
		// The shared LIST hit its own timeout; the caller's context is fine.
		return true
	}
	return false
}
