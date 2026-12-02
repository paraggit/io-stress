package k8s

import (
	"context"
	"fmt"
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ObjectWorkerSelector matches the pods the object workload creates.
const ObjectWorkerSelector = "component=object-worker"

// StopObjectWorkers deletes every object worker pod and its spec ConfigMap
// (which shares the pod's name), then waits for the pods to be gone. It
// returns the pods still present when the timeout expired.
func StopObjectWorkers(ctx context.Context, c *Client, namespace string, timeout time.Duration) ([]string, error) {
	pods, err := c.Clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: ObjectWorkerSelector})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("list worker pods in %s: %w", namespace, err)
	}
	for _, p := range pods.Items {
		if err := DeletePod(ctx, c, namespace, p.Name); err != nil {
			return nil, err
		}
		err := c.Clientset.CoreV1().ConfigMaps(namespace).Delete(ctx, p.Name, metav1.DeleteOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("delete worker configmap %s: %w", p.Name, err)
		}
	}
	var left []string
	err = pollUntil(ctx, timeout, func() (bool, error) {
		cur, err := c.Clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: ObjectWorkerSelector})
		if err != nil {
			return false, err
		}
		left = left[:0]
		for _, p := range cur.Items {
			left = append(left, p.Name)
		}
		return len(left) == 0, nil
	})
	if err != nil && len(left) == 0 {
		return nil, err
	}
	return left, nil
}

// WaitObjectBucketsGone waits for the named cluster-scoped ObjectBuckets to be
// deleted by the provisioner. It returns the ones still present at the
// timeout. A cluster without the ObjectBucket CRD has none.
func WaitObjectBucketsGone(ctx context.Context, c *Client, names []string, timeout time.Duration) ([]string, error) {
	if len(names) == 0 {
		return nil, nil
	}
	dc, err := dynamicClient(c)
	if err != nil {
		return nil, err
	}
	var left []string
	err = pollUntil(ctx, timeout, func() (bool, error) {
		left = left[:0]
		for _, n := range names {
			_, err := dc.Resource(OBGVR).Get(ctx, n, metav1.GetOptions{})
			if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
				continue
			}
			if err != nil {
				return false, err
			}
			left = append(left, n)
		}
		return len(left) == 0, nil
	})
	if err != nil && len(left) == 0 {
		return nil, err
	}
	return left, nil
}

// VerifyClaimDataGone checks that the Secret and ConfigMap the provisioner
// creates for each claim (both are named after the claim) are gone. They are
// owned by the claim and normally garbage-collected. It waits up to timeout
// for that, then deletes any that remain. It returns the leftovers it had to
// delete as "secret/<name>" and "configmap/<name>".
func VerifyClaimDataGone(ctx context.Context, c *Client, namespace string, claims []string, timeout time.Duration) ([]string, error) {
	if len(claims) == 0 {
		return nil, nil
	}
	present := func() []string {
		var out []string
		for _, n := range claims {
			if _, err := c.Clientset.CoreV1().Secrets(namespace).Get(ctx, n, metav1.GetOptions{}); err == nil {
				out = append(out, "secret/"+n)
			}
			if _, err := c.Clientset.CoreV1().ConfigMaps(namespace).Get(ctx, n, metav1.GetOptions{}); err == nil {
				out = append(out, "configmap/"+n)
			}
		}
		return out
	}
	_ = pollUntil(ctx, timeout, func() (bool, error) { return len(present()) == 0, nil })
	left := present()
	for _, ref := range left {
		kind, name := splitRef(ref)
		var err error
		if kind == "secret" {
			err = c.Clientset.CoreV1().Secrets(namespace).Delete(ctx, name, metav1.DeleteOptions{})
		} else {
			err = c.Clientset.CoreV1().ConfigMaps(namespace).Delete(ctx, name, metav1.DeleteOptions{})
		}
		if err != nil && !apierrors.IsNotFound(err) {
			return left, fmt.Errorf("delete leftover %s: %w", ref, err)
		}
	}
	return left, nil
}

func splitRef(ref string) (kind, name string) {
	for i := 0; i < len(ref); i++ {
		if ref[i] == '/' {
			return ref[:i], ref[i+1:]
		}
	}
	return "", ref
}

// NamespaceResiduals lists what the object workload could have left in the
// namespace: pods, ObjectBucketClaims, and user Secrets and ConfigMaps.
// Namespace-managed objects (the root and service CA bundles, service-account
// tokens, image-pull secrets) are ignored. The result is sorted.
func NamespaceResiduals(ctx context.Context, c *Client, namespace string) ([]string, error) {
	var out []string
	pods, err := c.Clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list pods in %s: %w", namespace, err)
	}
	for _, p := range pods.Items {
		out = append(out, "pod/"+p.Name)
	}
	cms, err := c.Clientset.CoreV1().ConfigMaps(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list configmaps in %s: %w", namespace, err)
	}
	for _, cm := range cms.Items {
		if cm.Name == "kube-root-ca.crt" || cm.Name == ServiceCAConfigMap {
			continue
		}
		out = append(out, "configmap/"+cm.Name)
	}
	secrets, err := c.Clientset.CoreV1().Secrets(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list secrets in %s: %w", namespace, err)
	}
	for _, s := range secrets.Items {
		if s.Type != corev1.SecretTypeOpaque {
			continue
		}
		out = append(out, "secret/"+s.Name)
	}
	dc, err := dynamicClient(c)
	if err != nil {
		return nil, err
	}
	obcs, err := dc.Resource(OBCGVR).Namespace(namespace).List(ctx, metav1.ListOptions{})
	if err != nil && !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
		return nil, fmt.Errorf("list OBCs in %s: %w", namespace, err)
	}
	if err == nil {
		for _, o := range obcs.Items {
			out = append(out, "obc/"+o.GetName())
		}
	}
	sort.Strings(out)
	return out, nil
}

// pollUntil calls fn every two seconds until it reports done, returns an
// error, or timeout elapses. A timeout is an error.
func pollUntil(ctx context.Context, timeout time.Duration, fn func() (bool, error)) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		done, err := fn()
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("not done within %s", timeout)
		case <-ticker.C:
		}
	}
}
