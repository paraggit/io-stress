package k8s

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
)

type PodSpec struct {
	Name       string
	Namespace  string
	Image      string
	PVCName    string
	VolumeMode corev1.PersistentVolumeMode
	Labels     map[string]string
	Privileged bool
}

// fioNonRootUID is the UID/GID used for restricted (non-privileged) FIO pods so
// they satisfy Pod Security "restricted" without running as root.
const fioNonRootUID int64 = 1000

func boolPtr(v bool) *bool { return &v }

func int64Ptr(v int64) *int64 { return &v }

func buildPod(spec PodSpec) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      spec.Name,
			Namespace: spec.Namespace,
			Labels:    spec.Labels,
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{
				{
					Name:            "fio",
					Image:           spec.Image,
					ImagePullPolicy: corev1.PullIfNotPresent,
					Command:         []string{"sleep", "infinity"},
				},
			},
			Volumes: []corev1.Volume{
				{
					Name: "data",
					VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
							ClaimName: spec.PVCName,
						},
					},
				},
			},
		},
	}

	if spec.VolumeMode == corev1.PersistentVolumeFilesystem {
		pod.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{
			{Name: "data", MountPath: "/mnt/data"},
		}
	} else {
		pod.Spec.Containers[0].VolumeDevices = []corev1.VolumeDevice{
			{Name: "data", DevicePath: "/dev/rbdblock"},
		}
	}

	if spec.Privileged {
		pod.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{
			Privileged: boolPtr(true),
		}
		return pod
	}

	applyRestrictedSecurityContext(pod)
	return pod
}

func applyRestrictedSecurityContext(pod *corev1.Pod) {
	fsGroupPolicy := corev1.FSGroupChangeOnRootMismatch
	pod.Spec.SecurityContext = &corev1.PodSecurityContext{
		RunAsNonRoot: boolPtr(true),
		RunAsUser:    int64Ptr(fioNonRootUID),
		FSGroup:      int64Ptr(fioNonRootUID),
		SeccompProfile: &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		},
		FSGroupChangePolicy: &fsGroupPolicy,
	}
	pod.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{
		AllowPrivilegeEscalation: boolPtr(false),
		RunAsNonRoot:             boolPtr(true),
		RunAsUser:                int64Ptr(fioNonRootUID),
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{"ALL"},
		},
		SeccompProfile: &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		},
	}
}

func CreatePod(ctx context.Context, c *Client, spec PodSpec) error {
	pod := buildPod(spec)

	c.snaps.invalidate(spec.Namespace)
	_, err := c.Clientset.CoreV1().Pods(spec.Namespace).Create(ctx, pod, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		// Replace stale pods (e.g. RestartPolicy=Never after OOMKill).
		if delErr := DeletePod(ctx, c, spec.Namespace, spec.Name); delErr != nil {
			return fmt.Errorf("replace pod %s: delete: %w", spec.Name, delErr)
		}
		if waitErr := WaitPodDeleted(ctx, c, spec.Namespace, spec.Name, 2*time.Minute); waitErr != nil {
			return fmt.Errorf("replace pod %s: %w", spec.Name, waitErr)
		}
		c.snaps.invalidate(spec.Namespace)
		_, err = c.Clientset.CoreV1().Pods(spec.Namespace).Create(ctx, pod, metav1.CreateOptions{})
	}
	if err != nil {
		return fmt.Errorf("create pod %s: %w", spec.Name, err)
	}
	return nil
}

func WaitPodReady(ctx context.Context, c *Client, namespace, name string, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Poll rather than Watch. A per-pod Watch is closed by the apiserver once
	// many pods are created together, which looks like the pod never became
	// Ready. The poll reads a LIST shared by every pod in the namespace, so
	// the request rate does not grow with the pod count.
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	var tol pollTolerance
	ready, err := podIsReady(ctx, c, namespace, name)
	if ready {
		return nil
	}
	if err != nil && !tol.absorb(ctx, err) {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return fmt.Errorf("pod %s did not become Ready within %v", name, timeout)
			}
			return ctx.Err()
		case <-ticker.C:
			ready, err := podIsReady(ctx, c, namespace, name)
			if ready {
				return nil
			}
			if err == nil {
				tol.ok()
				continue
			}
			if tol.absorb(ctx, err) {
				continue
			}
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return fmt.Errorf("pod %s did not become Ready within %v", name, timeout)
			}
			return err
		}
	}
}

func podIsReady(ctx context.Context, c *Client, namespace, name string) (bool, error) {
	pod, err := c.GetPodPolled(ctx, namespace, name)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return false, fmt.Errorf("get pod %s: %w", name, err)
	}
	if err := unschedulablePod(pod); err != nil {
		return false, err
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
			return true, nil
		}
	}
	return false, nil
}

// DeletePod issues a force delete and returns once the API accepts it (does not wait).
func DeletePod(ctx context.Context, c *Client, namespace, name string) error {
	defer c.snaps.invalidate(namespace)
	gracePeriod := int64(0)
	err := c.Clientset.CoreV1().Pods(namespace).Delete(ctx, name, metav1.DeleteOptions{
		GracePeriodSeconds: &gracePeriod,
	})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("delete pod %s: %w", name, err)
	}
	return nil
}

// WaitPodDeleted waits until the pod object is gone.
func WaitPodDeleted(ctx context.Context, c *Client, namespace, name string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	watcher, err := c.Clientset.CoreV1().Pods(namespace).Watch(ctx, metav1.ListOptions{
		FieldSelector: "metadata.name=" + name,
	})
	if err != nil {
		// Fall back to polling get.
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			_, getErr := c.Clientset.CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{})
			if apierrors.IsNotFound(getErr) {
				return nil
			}
			select {
			case <-ctx.Done():
				return fmt.Errorf("pod %s still present after %v", name, timeout)
			case <-ticker.C:
			}
		}
	}
	defer watcher.Stop()

	// If already gone, a watch may never fire Deleted.
	if _, getErr := c.Clientset.CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{}); apierrors.IsNotFound(getErr) {
		return nil
	}

	for event := range watcher.ResultChan() {
		if event.Type == watch.Deleted {
			return nil
		}
	}
	return fmt.Errorf("pod %s still present after %v", name, timeout)
}
