package fio

import (
	"fmt"
	"strings"
)

// LayoutName is the job name of the one-time file layout write.
const LayoutName = "file-layout"

// LayoutExtent returns the file size, in bytes, that the jobs together need on
// the shared target file, and whether laying it out up front is worthwhile.
//
// A job with --offset=O --size=S touches bytes up to O+S. An earlier write job
// leaves the file O short of that, so the first job that reads the full extent
// makes fio write the missing part before its timed run starts. That write is
// not counted in the job's runtime, and on CephFS it took from 53 seconds to
// 11 minutes while four pods did it at once. Writing the file once, before the
// first job, moves that cost out of the jobs and makes it visible.
//
// Jobs with their own Filename use a different file and are ignored. Only an
// offset can leave the file short, so without one there is nothing to lay out.
func LayoutExtent(jobs []Job) (int64, bool) {
	var extent int64
	offsets := false
	for _, j := range jobs {
		if j.Filename != "" {
			continue
		}
		offset, _ := argBytes(j.Args, "--offset=")
		size, ok := argBytes(j.Args, "--size=")
		if !ok {
			continue
		}
		if offset > 0 {
			offsets = true
		}
		if offset+size > extent {
			extent = offset + size
		}
	}
	return extent, offsets && extent > 0
}

// LayoutCommand returns the argv that lays out target at exactly extent bytes.
//
// The block size cannot reach an extent that is not a multiple of it, so the
// write stops short, and a file left short is what triggers the stall this
// step exists to avoid. truncate then extends the file to the exact size.
func LayoutCommand(target string, extent int64) []string {
	fioArgs := append([]string{"fio"}, BuildArgs(LayoutJob(extent), target, "json")...)
	quoted := make([]string, len(fioArgs))
	for i, a := range fioArgs {
		quoted[i] = "'" + strings.ReplaceAll(a, "'", `'\''`) + "'"
	}
	script := strings.Join(quoted, " ") + fmt.Sprintf(" >/dev/null && truncate -s %d '%s'", extent, strings.ReplaceAll(target, "'", `'\''`))
	return []string{"sh", "-c", script}
}

// LayoutJob writes the whole target file once with large direct writes.
func LayoutJob(extent int64) Job {
	return Job{
		Name:     LayoutName,
		Category: "layout",
		Args: []string{
			"--rw=write",
			"--bs=1m",
			fmt.Sprintf("--size=%d", extent),
			"--ioengine=libaio",
			"--direct=1",
			"--iodepth=16",
			"--group_reporting=1",
		},
	}
}

// argBytes reads a size-valued option such as --size=1G from args.
func argBytes(args []string, prefix string) (int64, bool) {
	for _, a := range args {
		if !strings.HasPrefix(a, prefix) {
			continue
		}
		n, err := SizeBytes(strings.TrimPrefix(a, prefix))
		if err != nil {
			return 0, false
		}
		return n, true
	}
	return 0, false
}
