package leak

import (
	"slices"
	"testing"
)

func TestParseRBDList(t *testing.T) {
	got, err := ParseRBDList([]byte(`["csi-vol-aaa","csi-vol-bbb"]`))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []string{"csi-vol-aaa", "csi-vol-bbb"}) {
		t.Errorf("got %v", got)
	}
}

func TestParseRBDListEmpty(t *testing.T) {
	got, err := ParseRBDList([]byte(`[]`))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Errorf("got %v", got)
	}
}

// Review Focus item 5: a wrong StorageClass to pool mapping makes rbd print a
// plain-text error. That must be an error the caller can record, not a panic
// and not a silently empty list that would make every PV look orphaned.
func TestParseRBDListRejectsGarbage(t *testing.T) {
	if _, err := ParseRBDList([]byte("rbd: error opening pool")); err == nil {
		t.Error("want an error for non-JSON output")
	}
}

func TestParseRBDTrash(t *testing.T) {
	got, err := ParseRBDTrash([]byte(`[{"id":"123","name":"csi-vol-ccc"},{"id":"456","name":""}]`))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []string{"csi-vol-ccc", "456"}) {
		t.Errorf("got %v", got)
	}
}

func TestParseSubvolumeList(t *testing.T) {
	got, err := ParseSubvolumeList([]byte(`[{"name":"csi-vol-ddd"},{"name":"csi-vol-eee"}]`))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []string{"csi-vol-ddd", "csi-vol-eee"}) {
		t.Errorf("got %v", got)
	}
}

func TestParseOmapKeys(t *testing.T) {
	got := ParseOmapKeys([]byte("csi.volume.aaa\ncsi.volume.bbb\n\n"))
	if !slices.Equal(got, []string{"csi.volume.aaa", "csi.volume.bbb"}) {
		t.Errorf("got %v", got)
	}
}
