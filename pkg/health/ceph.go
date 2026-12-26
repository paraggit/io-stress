// Package health snapshots Ceph and ODF component state so a run can tell
// whether the workload left the cluster the way it found it.
//
// Everything that parses command output is a pure function over bytes, so the
// oracle is testable without a cluster. Only probe.go talks to Kubernetes.
package health

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// activeClean is the only PG state that counts as healthy.
const activeClean = "active+clean"

// Check is one entry from "ceph status" health.checks.
type Check struct {
	Code     string `json:"code"`
	Severity string `json:"severity"`
	Summary  string `json:"summary"`
}

// Status is the part of "ceph status" the gate compares between two points in
// a run.
type Status struct {
	Health            string         `json:"health"`
	Checks            []Check        `json:"checks,omitempty"`
	PGStates          map[string]int `json:"pgStates,omitempty"`
	PGsTotal          int            `json:"pgsTotal"`
	PGsNotActiveClean int            `json:"pgsNotActiveClean"`
	OSDsTotal         int            `json:"osdsTotal"`
	OSDsUp            int            `json:"osdsUp"`
	OSDsIn            int            `json:"osdsIn"`
	MONsInQuorum      int            `json:"monsInQuorum"`
	MDSsUp            int            `json:"mdssUp"`
	// SlowOps is the leading integer of the SLOW_OPS check summary, 0 when
	// the check is absent. A blocked op that never clears is how a stalled
	// OSD shows up in a run that otherwise looks like it passed.
	SlowOps int `json:"slowOps"`
	// BlocklistedClients is filled in by Take from "ceph osd blocklist ls",
	// not by ParseStatus.
	BlocklistedClients int `json:"blocklistedClients"`
}

// cephStatus mirrors the "ceph status --format json" document. Decoding into a
// typed struct rather than map[string]any makes a shape change a decode error
// instead of a silent zero.
type cephStatus struct {
	Health struct {
		Status string `json:"status"`
		Checks map[string]struct {
			Severity string `json:"severity"`
			Summary  struct {
				Message string `json:"message"`
			} `json:"summary"`
		} `json:"checks"`
	} `json:"health"`
	PGMap struct {
		NumPGs     int `json:"num_pgs"`
		PGsByState []struct {
			StateName string `json:"state_name"`
			Count     int    `json:"count"`
		} `json:"pgs_by_state"`
	} `json:"pgmap"`
	OSDMap struct {
		NumOSDs   int `json:"num_osds"`
		NumUpOSDs int `json:"num_up_osds"`
		NumInOSDs int `json:"num_in_osds"`
	} `json:"osdmap"`
	Quorum []int `json:"quorum"`
	FSMap  struct {
		Up int `json:"up"`
	} `json:"fsmap"`
}

// ParseStatus decodes "ceph status --format json".
func ParseStatus(raw []byte) (*Status, error) {
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil, fmt.Errorf("ceph status: empty output")
	}
	var doc cephStatus
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("ceph status: parse json: %w", err)
	}
	if doc.Health.Status == "" {
		return nil, fmt.Errorf("ceph status: no health.status in output")
	}

	s := &Status{
		Health:       doc.Health.Status,
		PGsTotal:     doc.PGMap.NumPGs,
		OSDsTotal:    doc.OSDMap.NumOSDs,
		OSDsUp:       doc.OSDMap.NumUpOSDs,
		OSDsIn:       doc.OSDMap.NumInOSDs,
		MONsInQuorum: len(doc.Quorum),
		MDSsUp:       doc.FSMap.Up,
		PGStates:     map[string]int{},
	}

	clean := 0
	for _, st := range doc.PGMap.PGsByState {
		s.PGStates[st.StateName] += st.Count
		if st.StateName == activeClean {
			clean += st.Count
		}
	}
	s.PGsNotActiveClean = s.PGsTotal - clean
	if s.PGsNotActiveClean < 0 {
		s.PGsNotActiveClean = 0
	}

	for code, c := range doc.Health.Checks {
		s.Checks = append(s.Checks, Check{Code: code, Severity: c.Severity, Summary: c.Summary.Message})
		if code == "SLOW_OPS" {
			s.SlowOps = leadingInt(c.Summary.Message)
		}
	}
	sortChecks(s.Checks)
	return s, nil
}

// sortChecks gives the checks a stable order. They arrive from a JSON map, so
// without this two snapshots of an identical cluster would differ.
func sortChecks(checks []Check) {
	sort.Slice(checks, func(i, j int) bool { return checks[i].Code < checks[j].Code })
}

// leadingInt reads the integer a Ceph check summary starts with, for example
// "3 slow ops, oldest one blocked for 61 sec" -> 3. Zero when there is none.
func leadingInt(msg string) int {
	fields := strings.Fields(msg)
	if len(fields) == 0 {
		return 0
	}
	n, err := strconv.Atoi(fields[0])
	if err != nil {
		return 0
	}
	return n
}

// ParseBlocklist counts entries in "ceph osd blocklist ls". The command prints
// one "<addr> <expiry>" line per entry and may print a "listed N entries"
// trailer, which is not itself an entry.
func ParseBlocklist(raw []byte) (int, error) {
	n := 0
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "listed ") {
			continue
		}
		n++
	}
	return n, nil
}
