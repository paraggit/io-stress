package resource

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubernetesfake "k8s.io/client-go/kubernetes/fake"

	"github.com/red-hat-storage/odf-io-stress/pkg/k8s"
)

func TestCollectLiveNodeMetrics(t *testing.T) {
	scheme := runtime.NewScheme()

	// 1. Fake Kubernetes nodes
	node1 := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-1"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("4"),
				corev1.ResourceMemory: resource.MustParse("16Gi"),
			},
		},
	}
	clientset := kubernetesfake.NewClientset(node1)

	// 2. Fake dynamic metrics.k8s.io nodes
	nodeMetricObj := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "metrics.k8s.io/v1beta1",
			"kind":       "Node",
			"metadata": map[string]any{
				"name": "node-1",
			},
			"usage": map[string]any{
				"cpu":    "2000m",
				"memory": "8Gi",
			},
		},
	}
	dynamicClient := dynamicfake.NewSimpleDynamicClient(scheme, nodeMetricObj)

	client := &k8s.Client{
		Clientset: clientset,
		Dynamic:   dynamicClient,
	}

	nodes, err := CollectLiveNodeMetrics(context.Background(), client)
	if err != nil {
		t.Fatalf("CollectLiveNodeMetrics failed: %v", err)
	}
	if len(nodes) != 1 {
		t.Fatalf("expected 1 node, got %d", len(nodes))
	}

	n := nodes[0]
	if n.Name != "node-1" {
		t.Errorf("expected node-1, got %s", n.Name)
	}
	if n.CPUCores != 2000 {
		t.Errorf("expected 2000m CPU, got %d", n.CPUCores)
	}
	if n.CPUPercent != 50.0 {
		t.Errorf("expected 50%% CPU, got %f", n.CPUPercent)
	}
	if n.MemoryPercent != 50.0 {
		t.Errorf("expected 50%% Memory, got %f", n.MemoryPercent)
	}
}

func TestCollectLivePodMetrics(t *testing.T) {
	scheme := runtime.NewScheme()

	podMetricObj := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "metrics.k8s.io/v1beta1",
			"kind":       "Pod",
			"metadata": map[string]any{
				"name":      "rook-ceph-operator-abc-123",
				"namespace": "openshift-storage",
			},
			"containers": []any{
				map[string]any{
					"name": "rook-ceph-operator",
					"usage": map[string]any{
						"cpu":    "350m",
						"memory": "600Mi",
					},
				},
			},
		},
	}
	dynamicClient := dynamicfake.NewSimpleDynamicClient(scheme, podMetricObj)
	client := &k8s.Client{
		Dynamic: dynamicClient,
	}

	pods, err := CollectLivePodMetrics(context.Background(), client, "openshift-storage")
	if err != nil {
		t.Fatalf("CollectLivePodMetrics failed: %v", err)
	}
	if len(pods) != 1 {
		t.Fatalf("expected 1 pod, got %d", len(pods))
	}

	p := pods[0]
	if p.PodName != "rook-ceph-operator-abc-123" || p.ContainerName != "rook-ceph-operator" {
		t.Errorf("pod name / container mismatch: %+v", p)
	}
	if p.CPUCores != 350 || p.MemoryBytes != 600*1024*1024 {
		t.Errorf("pod metrics mismatch: %+v", p)
	}
	if !p.IsODF || p.Component != "rook-ceph-operator" {
		t.Errorf("ODF classification mismatch: %+v", p)
	}
}

func TestSampler_StartAndStop(t *testing.T) {
	sampler := NewSampler(context.Background(), nil, "openshift-storage", 50*time.Millisecond)

	// Add manual samples
	now := time.Now()
	sampler.AddPodSample(PodMetrics{
		PodName:     "rook-ceph-operator-1",
		CPUCores:    100,
		MemoryBytes: 100 * 1024 * 1024,
		IsODF:       true,
		Component:   "rook-ceph-operator",
		Timestamp:   now,
	})
	sampler.AddPodSample(PodMetrics{
		PodName:     "rook-ceph-operator-1",
		CPUCores:    150,
		MemoryBytes: 200 * 1024 * 1024,
		IsODF:       true,
		Component:   "rook-ceph-operator",
		Timestamp:   now.Add(1 * time.Second),
	})

	podSeries, _ := sampler.Stop()
	if len(podSeries["rook-ceph-operator-1"]) != 2 {
		t.Errorf("expected 2 samples, got %d", len(podSeries["rook-ceph-operator-1"]))
	}
}
