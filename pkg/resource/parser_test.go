package resource

import (
	"testing"
)

func TestParseCPUQuantity(t *testing.T) {
	tests := []struct {
		input string
		want  int64
		err   bool
	}{
		{"250m", 250, false},
		{"1500m", 1500, false},
		{"2", 2000, false},
		{"1.5", 1500, false},
		{"500000000n", 500, false},
		{"250000u", 250, false},
		{"", 0, true},
		{"abc", 0, true},
	}
	for _, tt := range tests {
		got, err := ParseCPUQuantity(tt.input)
		if (err != nil) != tt.err {
			t.Errorf("ParseCPUQuantity(%q) err = %v, wantErr %v", tt.input, err, tt.err)
		}
		if got != tt.want {
			t.Errorf("ParseCPUQuantity(%q) = %d, want %d", tt.input, got, tt.want)
		}
	}
}

func TestParseMemoryBytes(t *testing.T) {
	tests := []struct {
		input string
		want  int64
		err   bool
	}{
		{"1024Ki", 1024 * 1024, false},
		{"25410Mi", 25410 * 1024 * 1024, false},
		{"16Gi", 16 * 1024 * 1024 * 1024, false},
		{"1Ti", 1024 * 1024 * 1024 * 1024, false},
		{"1000k", 1000 * 1000, false},
		{"500M", 500 * 1000 * 1000, false},
		{"4G", 4 * 1000 * 1000 * 1000, false},
		{"1048576", 1048576, false},
		{"", 0, true},
		{"invalid", 0, true},
	}
	for _, tt := range tests {
		got, err := ParseMemoryBytes(tt.input)
		if (err != nil) != tt.err {
			t.Errorf("ParseMemoryBytes(%q) err = %v, wantErr %v", tt.input, err, tt.err)
		}
		if got != tt.want {
			t.Errorf("ParseMemoryBytes(%q) = %d, want %d", tt.input, got, tt.want)
		}
	}
}

func TestParsePercent(t *testing.T) {
	tests := []struct {
		input string
		want  float64
		err   bool
	}{
		{"31%", 31.0, false},
		{"78.5%", 78.5, false},
		{"100%", 100.0, false},
		{" 45 % ", 45.0, false},
		{"", 0, true},
		{"xyz%", 0, true},
	}
	for _, tt := range tests {
		got, err := ParsePercent(tt.input)
		if (err != nil) != tt.err {
			t.Errorf("ParsePercent(%q) err = %v, wantErr %v", tt.input, err, tt.err)
		}
		if got != tt.want {
			t.Errorf("ParsePercent(%q) = %f, want %f", tt.input, got, tt.want)
		}
	}
}

func TestParseTopNodes(t *testing.T) {
	raw := `
NAME                                                CPU(cores)   CPU%   MEMORY(bytes)   MEMORY%   
ip-10-0-130-141.us-east-2.compute.internal          1250m        31%    25410Mi         78%       
ip-10-0-165-20.us-east-2.compute.internal           3600m        90%    29500Mi         91%       
ip-10-0-218-189.us-east-2.compute.internal          450m         11%    12300Mi         38%       
`
	nodes, err := ParseTopNodes(raw)
	if err != nil {
		t.Fatalf("ParseTopNodes failed: %v", err)
	}
	if len(nodes) != 3 {
		t.Fatalf("expected 3 nodes, got %d", len(nodes))
	}

	n1 := nodes[0]
	if n1.Name != "ip-10-0-130-141.us-east-2.compute.internal" {
		t.Errorf("node 1 name mismatch: %s", n1.Name)
	}
	if n1.CPUCores != 1250 || n1.CPUPercent != 31.0 {
		t.Errorf("node 1 cpu mismatch: %d cores, %.1f%%", n1.CPUCores, n1.CPUPercent)
	}
	if n1.MemoryBytes != 25410*1024*1024 || n1.MemoryPercent != 78.0 {
		t.Errorf("node 1 mem mismatch: %d bytes, %.1f%%", n1.MemoryBytes, n1.MemoryPercent)
	}

	n2 := nodes[1]
	if n2.CPUCores != 3600 || n2.CPUPercent != 90.0 || n2.MemoryPercent != 91.0 {
		t.Errorf("node 2 stats mismatch: %+v", n2)
	}
}

func TestParseTopPods(t *testing.T) {
	raw := `
NAME                                                CPU(cores)   MEMORY(bytes)   
csi-cephfsplugin-provisioner-57bd65d56d-x6kv4       12m          85Mi            
csi-rbdplugin-provisioner-7dc8fc8d68-4m87q          15m          110Mi           
noobaa-core-0                                       350m         1450Mi          
noobaa-operator-675cf4f6c5-gkh6d                    8m           64Mi            
ocs-operator-589fcb56f8-q282w                       10m          72Mi            
rook-ceph-mds-ocs-storagecluster-cephfilesystem-a   2200m        3200Mi          
rook-ceph-mon-a-5f8997c7b8-q7rfx                    120m         850Mi           
rook-ceph-operator-79cbbdfbf7-r8f6t                 2500m        1850Mi          
rook-ceph-osd-0-67df768f54-v26wz                    4100m        4900Mi          
`
	pods, err := ParseTopPods(raw, "openshift-storage")
	if err != nil {
		t.Fatalf("ParseTopPods failed: %v", err)
	}
	if len(pods) != 9 {
		t.Fatalf("expected 9 pods, got %d", len(pods))
	}

	// Verify classifications
	foundOSD := false
	foundOperator := false
	foundMDS := false
	for _, p := range pods {
		if p.PodName == "rook-ceph-osd-0-67df768f54-v26wz" {
			foundOSD = true
			if !p.IsODF || p.Component != "ceph-osd" {
				t.Errorf("OSD pod misclassified: %+v", p)
			}
			if p.CPUCores != 4100 || p.MemoryBytes != 4900*1024*1024 {
				t.Errorf("OSD metrics mismatch: %+v", p)
			}
		}
		if p.PodName == "rook-ceph-operator-79cbbdfbf7-r8f6t" {
			foundOperator = true
			if !p.IsODF || p.Component != "rook-ceph-operator" {
				t.Errorf("Operator pod misclassified: %+v", p)
			}
		}
		if p.PodName == "rook-ceph-mds-ocs-storagecluster-cephfilesystem-a" {
			foundMDS = true
			if !p.IsODF || p.Component != "ceph-mds" {
				t.Errorf("MDS pod misclassified: %+v", p)
			}
		}
	}
	if !foundOSD || !foundOperator || !foundMDS {
		t.Errorf("expected pods not found: osd=%v, operator=%v, mds=%v", foundOSD, foundOperator, foundMDS)
	}
}

func TestParseTopPods_Containers(t *testing.T) {
	raw := `
POD                                           NAME                CPU(cores)   MEMORY(bytes)   
rook-ceph-operator-79cbbdfbf7-r8f6t           rook-ceph-operator  2400m        1800Mi          
rook-ceph-operator-79cbbdfbf7-r8f6t           kube-rbac-proxy     2m           30Mi            
csi-rbdplugin-provisioner-7dc8fc8d68-4m87q    csi-provisioner     10m          60Mi            
csi-rbdplugin-provisioner-7dc8fc8d68-4m87q    csi-attacher        5m           45Mi            
`
	pods, err := ParseTopPods(raw, "openshift-storage")
	if err != nil {
		t.Fatalf("ParseTopPods container format failed: %v", err)
	}
	if len(pods) != 4 {
		t.Fatalf("expected 4 container records, got %d", len(pods))
	}
	if pods[0].ContainerName != "rook-ceph-operator" || pods[0].CPUCores != 2400 {
		t.Errorf("container 0 mismatch: %+v", pods[0])
	}
	if pods[2].ContainerName != "csi-provisioner" || pods[2].Component != "csi-provisioner" {
		t.Errorf("container 2 mismatch: %+v", pods[2])
	}
}

func TestParseProcessList(t *testing.T) {
	raw := `
USER         PID %CPU %MEM    VSZ   RSS TTY      STAT START   TIME COMMAND
root           1  0.0  0.1 168432 11200 ?        Ss   08:00   0:04 /usr/lib/systemd/systemd
root         842  0.1  0.5 450000 48000 ?        Ssl  08:01   0:15 /usr/bin/kubelet
ceph        1234 85.2 38.5 8900000 6291456 ?    Ssl  08:05  45:10 /usr/bin/ceph-osd -f --cluster ceph --id 0
ceph        1235  2.1  5.0 1200000 819200 ?     Ssl  08:05   1:20 /usr/bin/ceph-mon -f --cluster ceph --id a
root        2045  0.0  0.2 120000 15000 ?        Sl   08:06   0:01 /usr/local/bin/csi-rbdplugin --nodeid=node-1
`
	procs, err := ParseProcessList(raw, "node-1")
	if err != nil {
		t.Fatalf("ParseProcessList failed: %v", err)
	}
	if len(procs) != 5 {
		t.Fatalf("expected 5 processes, got %d", len(procs))
	}

	// Verify OSD process
	osd := procs[2]
	if osd.PID != 1234 || osd.CPUPercent != 85.2 || osd.MemoryPercent != 38.5 {
		t.Errorf("OSD proc mismatch: %+v", osd)
	}
	if !osd.IsODF || osd.Component != "ceph-osd" {
		t.Errorf("OSD classification mismatch: %+v", osd)
	}
	if osd.MemoryBytes != 6291456*1024 {
		t.Errorf("OSD RSS bytes mismatch: got %d, want %d", osd.MemoryBytes, 6291456*1024)
	}

	// Verify systemd / kubelet are non-ODF
	if procs[0].IsODF || procs[1].IsODF {
		t.Errorf("system processes should not be classified as ODF")
	}
}

func TestClassifyODFProcess(t *testing.T) {
	tests := []struct {
		cmd       string
		wantComp  string
		wantIsODF bool
	}{
		{"/usr/bin/ceph-osd -i 0", "ceph-osd", true},
		{"/usr/bin/ceph-mds -i a", "ceph-mds", true},
		{"/usr/bin/radosgw -n client.rgw", "ceph-rgw", true},
		{"/usr/local/bin/rook-ceph-operator", "rook-ceph-operator", true},
		{"/usr/local/bin/csi-rbdplugin", "csi-rbdplugin", true},
		{"/usr/local/bin/noobaa-core", "noobaa-core", true},
		{"/usr/bin/dockerd", "non-odf", false},
		{"/usr/sbin/sshd", "non-odf", false},
	}
	for _, tt := range tests {
		comp, isODF := ClassifyODFProcess(tt.cmd)
		if comp != tt.wantComp || isODF != tt.wantIsODF {
			t.Errorf("ClassifyODFProcess(%q) = (%q, %v), want (%q, %v)", tt.cmd, comp, isODF, tt.wantComp, tt.wantIsODF)
		}
	}
}
