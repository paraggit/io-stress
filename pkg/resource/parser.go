package resource

import (
	"bufio"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// ODF component keyword identifiers used to classify processes and pods.
var odfComponentMap = map[string]string{
	"ceph-osd":                    "ceph-osd",
	"ceph-mon":                    "ceph-mon",
	"ceph-mgr":                    "ceph-mgr",
	"ceph-mds":                    "ceph-mds",
	"radosgw":                     "ceph-rgw",
	"rook-ceph-operator":          "rook-ceph-operator",
	"ocs-operator":                "ocs-operator",
	"odf-operator":                "odf-operator",
	"noobaa-operator":             "noobaa-operator",
	"noobaa-core":                 "noobaa-core",
	"noobaa-db":                   "noobaa-db",
	"csi-rbdplugin":               "csi-rbdplugin",
	"csi-cephfsplugin":            "csi-cephfsplugin",
	"csi-provisioner":             "csi-provisioner",
	"csi-attacher":                "csi-attacher",
	"csi-resizer":                 "csi-resizer",
	"csi-snapshotter":             "csi-snapshotter",
	"csi-node-driver-registrar":   "csi-node-driver-registrar",
	"csi-addons-node-plugin":      "csi-addons-node-plugin",
	"rook-ceph-tools":             "rook-ceph-tools",
}

// ClassifyODFProcess analyzes command strings (e.g. from ps aux) and returns
// the corresponding ODF component name and whether it is an ODF component.
func ClassifyODFProcess(cmd string) (string, bool) {
	lower := strings.ToLower(cmd)
	for key, comp := range odfComponentMap {
		if strings.Contains(lower, key) {
			return comp, true
		}
	}
	if strings.Contains(lower, "rbd") && strings.Contains(lower, "csi") {
		return "csi-rbdplugin", true
	}
	if strings.Contains(lower, "cephfs") && strings.Contains(lower, "csi") {
		return "csi-cephfsplugin", true
	}
	if strings.Contains(lower, "noobaa") {
		return "noobaa", true
	}
	if strings.Contains(lower, "rook") {
		return "rook-ceph", true
	}
	if strings.Contains(lower, "ceph") {
		return "ceph-daemon", true
	}
	return "non-odf", false
}

// ClassifyODFPod maps pod names to ODF components.
func ClassifyODFPod(podName string) (string, bool) {
	lower := strings.ToLower(podName)
	switch {
	case strings.HasPrefix(lower, "rook-ceph-osd-") && !strings.Contains(lower, "prepare"):
		return "ceph-osd", true
	case strings.HasPrefix(lower, "rook-ceph-mon-"):
		return "ceph-mon", true
	case strings.HasPrefix(lower, "rook-ceph-mgr-"):
		return "ceph-mgr", true
	case strings.HasPrefix(lower, "rook-ceph-mds-"):
		return "ceph-mds", true
	case strings.HasPrefix(lower, "rook-ceph-rgw-"):
		return "ceph-rgw", true
	case strings.HasPrefix(lower, "rook-ceph-operator-"):
		return "rook-ceph-operator", true
	case strings.HasPrefix(lower, "ocs-operator-"):
		return "ocs-operator", true
	case strings.HasPrefix(lower, "odf-operator-"):
		return "odf-operator", true
	case strings.HasPrefix(lower, "noobaa-operator-"):
		return "noobaa-operator", true
	case strings.HasPrefix(lower, "noobaa-core-"):
		return "noobaa-core", true
	case strings.HasPrefix(lower, "noobaa-db-"):
		return "noobaa-db", true
	case strings.HasPrefix(lower, "csi-rbdplugin-provisioner-") || strings.HasPrefix(lower, "rook-ceph-csi-rbdplugin-provisioner-"):
		return "csi-rbd-provisioner", true
	case strings.HasPrefix(lower, "csi-cephfsplugin-provisioner-") || strings.HasPrefix(lower, "rook-ceph-csi-cephfsplugin-provisioner-"):
		return "csi-cephfs-provisioner", true
	case strings.HasPrefix(lower, "csi-rbdplugin-") || strings.HasPrefix(lower, "rook-ceph-csi-rbdplugin-"):
		return "csi-rbd-nodeplugin", true
	case strings.HasPrefix(lower, "csi-cephfsplugin-") || strings.HasPrefix(lower, "rook-ceph-csi-cephfsplugin-"):
		return "csi-cephfs-nodeplugin", true
	case strings.HasPrefix(lower, "rook-ceph-tools"):
		return "rook-ceph-tools", true
	}

	for key, comp := range odfComponentMap {
		if strings.Contains(lower, key) {
			return comp, true
		}
	}
	return "non-odf", false
}

// ParseCPUQuantity converts CPU strings (e.g. "250m", "2", "1.5", "1500m") to millicores (int64).
func ParseCPUQuantity(val string) (int64, error) {
	val = strings.TrimSpace(val)
	if val == "" {
		return 0, fmt.Errorf("empty cpu value")
	}
	if strings.HasSuffix(val, "m") {
		v, err := strconv.ParseInt(strings.TrimSuffix(val, "m"), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid millicores cpu %q: %w", val, err)
		}
		return v, nil
	}
	if strings.HasSuffix(val, "n") {
		v, err := strconv.ParseInt(strings.TrimSuffix(val, "n"), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid nanocores cpu %q: %w", val, err)
		}
		return v / 1_000_000, nil
	}
	if strings.HasSuffix(val, "u") {
		v, err := strconv.ParseInt(strings.TrimSuffix(val, "u"), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid microcores cpu %q: %w", val, err)
		}
		return v / 1_000, nil
	}
	f, err := strconv.ParseFloat(val, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid cpu format %q: %w", val, err)
	}
	return int64(f * 1000), nil
}

// ParseMemoryBytes converts memory strings (e.g. "25410Mi", "16Gi", "512Ki", "1000M", "1073741824") to bytes (int64).
func ParseMemoryBytes(val string) (int64, error) {
	val = strings.TrimSpace(val)
	if val == "" {
		return 0, fmt.Errorf("empty memory value")
	}

	multipliers := map[string]int64{
		"ki": 1024,
		"mi": 1024 * 1024,
		"gi": 1024 * 1024 * 1024,
		"ti": 1024 * 1024 * 1024 * 1024,
		"pi": 1024 * 1024 * 1024 * 1024 * 1024,
		"ei": 1024 * 1024 * 1024 * 1024 * 1024 * 1024,
		"k":  1000,
		"m":  1000 * 1000,
		"g":  1000 * 1000 * 1000,
		"t":  1000 * 1000 * 1000 * 1000,
		"p":  1000 * 1000 * 1000 * 1000 * 1000,
		"e":  1000 * 1000 * 1000 * 1000 * 1000 * 1000,
	}

	lower := strings.ToLower(val)
	for unit, mult := range multipliers {
		if strings.HasSuffix(lower, unit) {
			numStr := strings.TrimSpace(val[:len(val)-len(unit)])
			f, err := strconv.ParseFloat(numStr, 64)
			if err != nil {
				return 0, fmt.Errorf("invalid memory number %q in %q: %w", numStr, val, err)
			}
			return int64(f * float64(mult)), nil
		}
	}

	// Plain integer bytes
	v, err := strconv.ParseInt(val, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid memory bytes %q: %w", val, err)
	}
	return v, nil
}

// ParsePercent parses a percentage string like "31%", "78.5%", "100%" into a float64 (0.0 to 100.0).
func ParsePercent(val string) (float64, error) {
	val = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(val), "%"))
	if val == "" {
		return 0, fmt.Errorf("empty percent")
	}
	f, err := strconv.ParseFloat(val, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid percent %q: %w", val, err)
	}
	return f, nil
}

// ParseTopNodes parses the output of `oc adm top nodes` / `kubectl top nodes`.
// Expected Header format:
// NAME CPU(cores) CPU% MEMORY(bytes) MEMORY%
func ParseTopNodes(output string) ([]NodeMetrics, error) {
	scanner := bufio.NewScanner(strings.NewReader(output))
	var nodes []NodeMetrics
	lineNum := 0
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		lineNum++
		// Skip header line
		if len(fields) >= 5 && strings.EqualFold(fields[0], "NAME") && strings.Contains(strings.ToLower(fields[1]), "cpu") {
			continue
		}
		if len(fields) < 5 {
			continue
		}

		cpuCores, err := ParseCPUQuantity(fields[1])
		if err != nil {
			return nil, fmt.Errorf("line %d: parse cpu for node %s: %w", lineNum, fields[0], err)
		}
		cpuPct, err := ParsePercent(fields[2])
		if err != nil {
			return nil, fmt.Errorf("line %d: parse cpu%% for node %s: %w", lineNum, fields[0], err)
		}
		memBytes, err := ParseMemoryBytes(fields[3])
		if err != nil {
			return nil, fmt.Errorf("line %d: parse memory for node %s: %w", lineNum, fields[0], err)
		}
		memPct, err := ParsePercent(fields[4])
		if err != nil {
			return nil, fmt.Errorf("line %d: parse memory%% for node %s: %w", lineNum, fields[0], err)
		}

		nodes = append(nodes, NodeMetrics{
			Name:          fields[0],
			CPUCores:      cpuCores,
			CPUPercent:    cpuPct,
			MemoryBytes:   memBytes,
			MemoryPercent: memPct,
			RawCPU:        fields[1],
			RawMemory:     fields[3],
			Timestamp:     time.Now(),
		})
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan top nodes: %w", err)
	}
	return nodes, nil
}

// ParseTopPods parses the output of `oc adm top pods` or `kubectl top pods`.
// It supports standard pod output: `NAME CPU(cores) MEMORY(bytes)`
// namespace-qualified: `NAMESPACE NAME CPU(cores) MEMORY(bytes)`
// and container-level output: `POD NAME CPU(cores) MEMORY(bytes)`
func ParseTopPods(output string, defaultNS string) ([]PodMetrics, error) {
	if defaultNS == "" {
		defaultNS = "openshift-storage"
	}
	scanner := bufio.NewScanner(strings.NewReader(output))
	var pods []PodMetrics
	lineNum := 0
	isContainerOutput := false
	isNamespaceOutput := false

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		lineNum++

		// Header checks
		if len(fields) >= 3 && strings.EqualFold(fields[0], "POD") && strings.EqualFold(fields[1], "NAME") {
			isContainerOutput = true
			continue
		}
		if len(fields) >= 4 && strings.EqualFold(fields[0], "NAMESPACE") && strings.EqualFold(fields[1], "NAME") {
			isNamespaceOutput = true
			continue
		}
		if len(fields) >= 3 && strings.EqualFold(fields[0], "NAME") && strings.Contains(strings.ToLower(fields[1]), "cpu") {
			continue
		}

		var ns, podName, containerName, cpuStr, memStr string

		if isContainerOutput && len(fields) >= 4 {
			podName = fields[0]
			containerName = fields[1]
			cpuStr = fields[2]
			memStr = fields[3]
			ns = defaultNS
		} else if isNamespaceOutput && len(fields) >= 4 {
			ns = fields[0]
			podName = fields[1]
			cpuStr = fields[2]
			memStr = fields[3]
		} else if len(fields) >= 3 {
			ns = defaultNS
			podName = fields[0]
			cpuStr = fields[1]
			memStr = fields[2]
		} else {
			continue
		}

		cpuCores, err := ParseCPUQuantity(cpuStr)
		if err != nil {
			return nil, fmt.Errorf("line %d: parse cpu for pod %s: %w", lineNum, podName, err)
		}
		memBytes, err := ParseMemoryBytes(memStr)
		if err != nil {
			return nil, fmt.Errorf("line %d: parse memory for pod %s: %w", lineNum, podName, err)
		}

		comp, isODF := ClassifyODFPod(podName)
		if isODF && containerName != "" {
			if cComp, ok := odfComponentMap[containerName]; ok {
				comp = cComp
			}
		}

		pods = append(pods, PodMetrics{
			Namespace:     ns,
			PodName:       podName,
			ContainerName: containerName,
			CPUCores:      cpuCores,
			MemoryBytes:   memBytes,
			RawCPU:        cpuStr,
			RawMemory:     memStr,
			Component:     comp,
			IsODF:         isODF,
			Timestamp:     time.Now(),
		})
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan top pods: %w", err)
	}
	return pods, nil
}

// ParseProcessList parses the output of `ps aux` or similar process survey.
// Standard ps aux header:
// USER PID %CPU %MEM VSZ RSS TTY STAT START TIME COMMAND
func ParseProcessList(output string, nodeName string) ([]ProcessInfo, error) {
	scanner := bufio.NewScanner(strings.NewReader(output))
	var procs []ProcessInfo
	lineNum := 0
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		lineNum++
		if len(fields) >= 11 && strings.EqualFold(fields[0], "USER") && strings.EqualFold(fields[1], "PID") {
			continue
		}
		if len(fields) < 11 {
			continue
		}

		user := fields[0]
		pid, err := strconv.Atoi(fields[1])
		if err != nil {
			continue
		}
		cpuPct, err := strconv.ParseFloat(fields[2], 64)
		if err != nil {
			cpuPct = 0
		}
		memPct, err := strconv.ParseFloat(fields[3], 64)
		if err != nil {
			memPct = 0
		}
		// RSS is in KiB
		rssKiB, err := strconv.ParseInt(fields[5], 10, 64)
		var memBytes int64
		if err == nil {
			memBytes = rssKiB * 1024
		}

		cmd := strings.Join(fields[10:], " ")
		comp, isODF := ClassifyODFProcess(cmd)

		procs = append(procs, ProcessInfo{
			Node:          nodeName,
			PID:           pid,
			User:          user,
			CPUPercent:    cpuPct,
			MemoryPercent: memPct,
			MemoryBytes:   memBytes,
			Command:       cmd,
			Component:     comp,
			IsODF:         isODF,
		})
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan process list: %w", err)
	}
	return procs, nil
}
