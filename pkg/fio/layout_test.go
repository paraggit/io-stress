package fio

import (
	"strings"
	"testing"

	"github.com/red-hat-storage/odf-io-stress/pkg/config"
)

func TestLayoutExtentCoversOffsetPlusSize(t *testing.T) {
	jobs := []Job{
		{Name: "a", Args: []string{"--rw=randwrite", "--size=1G", "--offset=512"}},
		{Name: "b", Args: []string{"--rw=randwrite", "--size=64m"}},
	}
	got, ok := LayoutExtent(jobs)
	if !ok || got != 1<<30+512 {
		t.Fatalf("got %d, %v; want %d, true", got, ok, int64(1<<30+512))
	}
}

func TestLayoutExtentNeedsAnOffset(t *testing.T) {
	jobs := []Job{{Name: "a", Args: []string{"--rw=write", "--size=1G"}}}
	if got, ok := LayoutExtent(jobs); ok {
		t.Fatalf("no offset, nothing to lay out; got %d", got)
	}
}

func TestLayoutExtentIgnoresJobsOnOtherFiles(t *testing.T) {
	jobs := []Job{{Name: "a", Filename: "/mnt/data/other.dat", Args: []string{"--size=9G", "--offset=512"}}}
	if got, ok := LayoutExtent(jobs); ok {
		t.Fatalf("got %d", got)
	}
}

func TestLayoutExtentOfDefaultSuite(t *testing.T) {
	cfg := config.NewDefault()
	got, ok := LayoutExtent(JobsForVolume("cephfs", "Filesystem", cfg))
	if !ok || got != 1<<30+512 {
		t.Fatalf("default filesystem suite: got %d, %v", got, ok)
	}
}

func TestLayoutJobWritesTheWholeExtent(t *testing.T) {
	j := LayoutJob(1<<30 + 512)
	if j.Name != LayoutName || !containsArg(j.Args, "--size=1073742336") || !containsArg(j.Args, "--rw=write") {
		t.Fatalf("job = %+v", j)
	}
	if verifies(j.Args) {
		t.Error("layout must not verify")
	}
}

func TestLayoutCommandTruncatesToTheExactExtent(t *testing.T) {
	cmd := LayoutCommand("/mnt/data/fio.dat", 1<<30+512)
	if len(cmd) != 3 || cmd[0] != "sh" || cmd[1] != "-c" {
		t.Fatalf("cmd = %v", cmd)
	}
	for _, want := range []string{"'fio'", "'--filename=/mnt/data/fio.dat'", "'--size=1073742336'", "truncate -s 1073742336 '/mnt/data/fio.dat'"} {
		if !strings.Contains(cmd[2], want) {
			t.Errorf("script %q missing %q", cmd[2], want)
		}
	}
}
