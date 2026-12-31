package resource

import (
	"context"
	"fmt"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/red-hat-storage/odf-io-stress/pkg/k8s"
)

var (
	nodeMetricsGVR = schema.GroupVersionResource{Group: "metrics.k8s.io", Version: "v1beta1", Resource: "nodes"}
	podMetricsGVR  = schema.GroupVersionResource{Group: "metrics.k8s.io", Version: "v1beta1", Resource: "pods"}
)

// CollectLiveNodeMetrics queries the Kubernetes metrics.k8s.io API and node allocatable
// to construct live NodeMetrics with accurate CPU% and Memory% utilization.
func CollectLiveNodeMetrics(ctx context.Context, c *k8s.Client) ([]NodeMetrics, error) {
	if c == nil || c.Dynamic == nil || c.Clientset == nil {
		return nil, fmt.Errorf("kubernetes client not initialized")
	}

	nodesList, err := c.Clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}

	allocatable := make(map[string]struct {
		cpuMillis int64
		memBytes  int64
	})
	for i := range nodesList.Items {
		n := &nodesList.Items[i]
		cpuQ := n.Status.Allocatable.Cpu()
		memQ := n.Status.Allocatable.Memory()
		var cpuMillis int64
		if cpuQ != nil {
			cpuMillis = cpuQ.MilliValue()
		}
		var memBytes int64
		if memQ != nil {
			memBytes = memQ.Value()
		}
		allocatable[n.Name] = struct {
			cpuMillis int64
			memBytes  int64
		}{cpuMillis: cpuMillis, memBytes: memBytes}
	}

	metricsItems, err := c.Dynamic.Resource(nodeMetricsGVR).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list node metrics from metrics.k8s.io: %w", err)
	}

	var results []NodeMetrics
	now := time.Now()
	for i := range metricsItems.Items {
		item := &metricsItems.Items[i]
		name := item.GetName()

		usage, found, _ := unstructured.NestedMap(item.Object, "usage")
		if !found {
			continue
		}

		cpuStr, _ := usage["cpu"].(string)
		memStr, _ := usage["memory"].(string)

		cpuMillis, err := ParseCPUQuantity(cpuStr)
		if err != nil {
			continue
		}
		memBytes, err := ParseMemoryBytes(memStr)
		if err != nil {
			continue
		}

		var cpuPct, memPct float64
		if alloc, ok := allocatable[name]; ok {
			if alloc.cpuMillis > 0 {
				cpuPct = (float64(cpuMillis) / float64(alloc.cpuMillis)) * 100.0
			}
			if alloc.memBytes > 0 {
				memPct = (float64(memBytes) / float64(alloc.memBytes)) * 100.0
			}
		}

		results = append(results, NodeMetrics{
			Name:          name,
			CPUCores:      cpuMillis,
			CPUPercent:    cpuPct,
			MemoryBytes:   memBytes,
			MemoryPercent: memPct,
			RawCPU:        cpuStr,
			RawMemory:     memStr,
			Timestamp:     now,
		})
	}

	return results, nil
}

// CollectLivePodMetrics queries metrics.k8s.io for pods in the target namespace.
func CollectLivePodMetrics(ctx context.Context, c *k8s.Client, ns string) ([]PodMetrics, error) {
	if c == nil || c.Dynamic == nil {
		return nil, fmt.Errorf("kubernetes dynamic client not initialized")
	}

	metricsItems, err := c.Dynamic.Resource(podMetricsGVR).Namespace(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list pod metrics in %s: %w", ns, err)
	}

	var results []PodMetrics
	now := time.Now()

	for i := range metricsItems.Items {
		item := &metricsItems.Items[i]
		podName := item.GetName()
		comp, isODF := ClassifyODFPod(podName)

		containers, found, _ := unstructured.NestedSlice(item.Object, "containers")
		if !found || len(containers) == 0 {
			continue
		}

		for _, ctrObj := range containers {
			ctrMap, ok := ctrObj.(map[string]any)
			if !ok {
				continue
			}
			ctrName, _ := ctrMap["name"].(string)
			usage, ok := ctrMap["usage"].(map[string]any)
			if !ok {
				continue
			}

			cpuStr, _ := usage["cpu"].(string)
			memStr, _ := usage["memory"].(string)

			cpuMillis, _ := ParseCPUQuantity(cpuStr)
			memBytes, _ := ParseMemoryBytes(memStr)

			ctrComp := comp
			if isODF && ctrName != "" {
				if mapped, ok := odfComponentMap[ctrName]; ok {
					ctrComp = mapped
				}
			}

			results = append(results, PodMetrics{
				Namespace:     ns,
				PodName:       podName,
				ContainerName: ctrName,
				CPUCores:      cpuMillis,
				MemoryBytes:   memBytes,
				RawCPU:        cpuStr,
				RawMemory:     memStr,
				Component:     ctrComp,
				IsODF:         isODF,
				Timestamp:     now,
			})
		}
	}

	return results, nil
}

// Sampler runs in the background to capture periodic time-series metrics during workloads.
type Sampler struct {
	client    *k8s.Client
	namespace string
	interval  time.Duration
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	mu        sync.Mutex

	podSeries    map[string][]PodMetrics // podName -> timestamped metrics
	nodeSnapshots [][]NodeMetrics
}

// NewSampler creates and starts a background resource sampler.
func NewSampler(ctx context.Context, client *k8s.Client, namespace string, interval time.Duration) *Sampler {
	if interval <= 0 {
		interval = 10 * time.Second
	}
	if namespace == "" {
		namespace = "openshift-storage"
	}

	ctx, cancel := context.WithCancel(ctx)
	s := &Sampler{
		client:    client,
		namespace: namespace,
		interval:  interval,
		ctx:       ctx,
		cancel:    cancel,
		podSeries: make(map[string][]PodMetrics),
	}

	s.wg.Add(1)
	go s.run()
	return s
}

func (s *Sampler) run() {
	defer s.wg.Done()
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	// Initial capture
	s.sample()

	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			s.sample()
		}
	}
}

func (s *Sampler) sample() {
	if s.client == nil {
		return
	}
	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()

	// 1. Sample Pod Metrics
	podMetrics, err := CollectLivePodMetrics(ctx, s.client, s.namespace)
	if err == nil && len(podMetrics) > 0 {
		s.mu.Lock()
		for _, pm := range podMetrics {
			key := pm.PodName
			if pm.ContainerName != "" {
				key = pm.PodName + "/" + pm.ContainerName
			}
			s.podSeries[key] = append(s.podSeries[key], pm)
		}
		s.mu.Unlock()
	}

	// 2. Sample Node Metrics
	nodeMetrics, err := CollectLiveNodeMetrics(ctx, s.client)
	if err == nil && len(nodeMetrics) > 0 {
		s.mu.Lock()
		s.nodeSnapshots = append(s.nodeSnapshots, nodeMetrics)
		s.mu.Unlock()
	}
}

// AddPodSample manually inserts a pod metric sample (used in testing and explicit hooks).
func (s *Sampler) AddPodSample(pm PodMetrics) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := pm.PodName
	if pm.ContainerName != "" {
		key = pm.PodName + "/" + pm.ContainerName
	}
	s.podSeries[key] = append(s.podSeries[key], pm)
}

// Stop terminates background sampling and returns the collected time-series data.
func (s *Sampler) Stop() (map[string][]PodMetrics, [][]NodeMetrics) {
	if s.cancel != nil {
		s.cancel()
	}
	s.wg.Wait()

	s.mu.Lock()
	defer s.mu.Unlock()
	return s.podSeries, s.nodeSnapshots
}
