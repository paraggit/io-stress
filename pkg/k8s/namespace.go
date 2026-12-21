package k8s

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// podSecurityLabels are applied to every namespace this tool creates or reuses.
// They suppress PodSecurity admission warnings for privileged Block-mode pods
// (raw block devices require a privileged security context).
var podSecurityLabels = map[string]string{
	"pod-security.kubernetes.io/enforce":         "privileged",
	"pod-security.kubernetes.io/enforce-version": "latest",
	"pod-security.kubernetes.io/warn":            "privileged",
	"pod-security.kubernetes.io/warn-version":    "latest",
	"pod-security.kubernetes.io/audit":           "privileged",
	"pod-security.kubernetes.io/audit-version":   "latest",
}

func EnsureNamespace(ctx context.Context, c *Client, namespace string) error {
	defer c.snaps.invalidate(namespace)
	existing, err := c.Clientset.CoreV1().Namespaces().Get(ctx, namespace, metav1.GetOptions{})
	if err == nil {
		// Namespace already exists — patch the PodSecurity labels if any are missing.
		return ensurePodSecurityLabels(ctx, c, existing)
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("get namespace %s: %w", namespace, err)
	}
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   namespace,
			Labels: podSecurityLabels,
		},
	}
	_, err = c.Clientset.CoreV1().Namespaces().Create(ctx, ns, metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create namespace %s: %w", namespace, err)
	}
	return nil
}

// ensurePodSecurityLabels patches missing pod-security labels onto an existing namespace.
func ensurePodSecurityLabels(ctx context.Context, c *Client, ns *corev1.Namespace) error {
	missing := make(map[string]string)
	for k, v := range podSecurityLabels {
		if ns.Labels[k] != v {
			missing[k] = v
		}
	}
	if len(missing) == 0 {
		return nil
	}
	patch, err := json.Marshal(map[string]interface{}{
		"metadata": map[string]interface{}{"labels": missing},
	})
	if err != nil {
		return fmt.Errorf("marshal namespace label patch: %w", err)
	}
	_, err = c.Clientset.CoreV1().Namespaces().Patch(
		ctx, ns.Name, types.MergePatchType, patch, metav1.PatchOptions{},
	)
	if err != nil {
		return fmt.Errorf("patch namespace %s pod-security labels: %w", ns.Name, err)
	}
	return nil
}

func DeleteNamespace(ctx context.Context, c *Client, namespace string) error {
	defer c.snaps.invalidate(namespace)
	err := c.Clientset.CoreV1().Namespaces().Delete(ctx, namespace, metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete namespace %s: %w", namespace, err)
	}
	return nil
}

// WaitNamespaceDeleted blocks until the namespace is fully gone or timeout.
func WaitNamespaceDeleted(ctx context.Context, c *Client, namespace string, timeout time.Duration) error {
	defer c.snaps.invalidate(namespace)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		_, err := c.Clientset.CoreV1().Namespaces().Get(ctx, namespace, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil && ctx.Err() != nil {
			return fmt.Errorf("wait namespace %s deleted: %w", namespace, ctx.Err())
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("namespace %s still present after %v", namespace, timeout)
		case <-ticker.C:
		}
	}
}

// ResetNamespace deletes the namespace (cascading leftovers) and recreates it.
func ResetNamespace(ctx context.Context, c *Client, namespace string, timeout time.Duration) error {
	if err := DeleteNamespace(ctx, c, namespace); err != nil {
		return err
	}
	if err := WaitNamespaceDeleted(ctx, c, namespace, timeout); err != nil {
		return err
	}
	return EnsureNamespace(ctx, c, namespace)
}
