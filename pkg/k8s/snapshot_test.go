package k8s

import "testing"

func TestRBDImageNameFromHandle(t *testing.T) {
	cases := []struct {
		name   string
		handle string
		prefix string
		want   string
	}{
		{
			name:   "legacy pool/image",
			handle: "ocs-storagecluster-cephblockpool/csi-snap-cfb0f348-7117-495a-9780-5c5df3ac8e05",
			prefix: "csi-snap-",
			want:   "csi-snap-cfb0f348-7117-495a-9780-5c5df3ac8e05",
		},
		{
			name:   "current CSI volumeHandle snapshot",
			handle: "0001-0011-openshift-storage-0000000000000002-ef74f016-eefd-4363-b119-734ee1843795",
			prefix: "csi-snap-",
			want:   "csi-snap-ef74f016-eefd-4363-b119-734ee1843795",
		},
		{
			name:   "current CSI volumeHandle volume",
			handle: "0001-0011-openshift-storage-0000000000000002-9eac67f2-8b4b-431e-aadd-3fac294a3762",
			prefix: "csi-vol-",
			want:   "csi-vol-9eac67f2-8b4b-431e-aadd-3fac294a3762",
		},
		{
			name:   "plain image name no slashes",
			handle: "csi-snap-cfb0f348-7117-495a-9780-5c5df3ac8e05",
			prefix: "csi-snap-",
			want:   "csi-snap-cfb0f348-7117-495a-9780-5c5df3ac8e05",
		},
		{
			name:   "fallback too few parts",
			handle: "short",
			prefix: "csi-snap-",
			want:   "short",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := rbdImageNameFromHandle(tc.handle, tc.prefix)
			if got != tc.want {
				t.Errorf("rbdImageNameFromHandle(%q, %q) = %q, want %q", tc.handle, tc.prefix, got, tc.want)
			}
		})
	}
}
