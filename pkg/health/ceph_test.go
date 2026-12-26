package health

import "testing"

const healthyStatusJSON = `{
  "health": {"status": "HEALTH_OK", "checks": {}},
  "pgmap": {
    "num_pgs": 96,
    "pgs_by_state": [{"state_name": "active+clean", "count": 96}]
  },
  "osdmap": {"num_osds": 6, "num_up_osds": 6, "num_in_osds": 6},
  "quorum": [0, 1, 2],
  "fsmap": {"up": 1, "up:standby": 1}
}`

const warnStatusJSON = `{
  "health": {
    "status": "HEALTH_WARN",
    "checks": {
      "SLOW_OPS": {
        "severity": "HEALTH_WARN",
        "summary": {"message": "3 slow ops, oldest one blocked for 61 sec"}
      },
      "PG_DEGRADED": {
        "severity": "HEALTH_WARN",
        "summary": {"message": "Degraded data redundancy: 4 pgs undersized"}
      }
    }
  },
  "pgmap": {
    "num_pgs": 100,
    "pgs_by_state": [
      {"state_name": "active+clean", "count": 96},
      {"state_name": "active+undersized", "count": 4}
    ]
  },
  "osdmap": {"num_osds": 6, "num_up_osds": 5, "num_in_osds": 6},
  "quorum": [0, 1, 2],
  "fsmap": {"up": 1}
}`

func TestParseStatusHealthy(t *testing.T) {
	s, err := ParseStatus([]byte(healthyStatusJSON))
	if err != nil {
		t.Fatal(err)
	}
	if s.Health != "HEALTH_OK" {
		t.Errorf("Health = %q", s.Health)
	}
	if s.PGsNotActiveClean != 0 {
		t.Errorf("PGsNotActiveClean = %d, want 0", s.PGsNotActiveClean)
	}
	if s.SlowOps != 0 {
		t.Errorf("SlowOps = %d, want 0", s.SlowOps)
	}
}

func TestParseStatusWarn(t *testing.T) {
	s, err := ParseStatus([]byte(warnStatusJSON))
	if err != nil {
		t.Fatal(err)
	}
	if s.Health != "HEALTH_WARN" {
		t.Errorf("Health = %q", s.Health)
	}
	if s.PGsTotal != 100 {
		t.Errorf("PGsTotal = %d, want 100", s.PGsTotal)
	}
	if s.PGsNotActiveClean != 4 {
		t.Errorf("PGsNotActiveClean = %d, want 4", s.PGsNotActiveClean)
	}
	if s.OSDsUp != 5 || s.OSDsTotal != 6 {
		t.Errorf("OSDs up/total = %d/%d, want 5/6", s.OSDsUp, s.OSDsTotal)
	}
	if s.MONsInQuorum != 3 {
		t.Errorf("MONsInQuorum = %d, want 3", s.MONsInQuorum)
	}
	if s.MDSsUp != 1 {
		t.Errorf("MDSsUp = %d, want 1", s.MDSsUp)
	}
	if s.SlowOps != 3 {
		t.Errorf("SlowOps = %d, want 3", s.SlowOps)
	}
	if len(s.Checks) == 0 {
		t.Error("want at least one check")
	}
}

// Review Focus item 2: a toolbox restarting mid-exec yields truncated output.
// Parsing must report an error naming the problem, never panic.
func TestParseStatusRejectsMalformedJSON(t *testing.T) {
	for _, raw := range []string{"", "not json", `{"health":`, `{"health": "a string"}`} {
		if _, err := ParseStatus([]byte(raw)); err == nil {
			t.Errorf("ParseStatus(%q) = nil error, want error", raw)
		}
	}
}

func TestParseBlocklist(t *testing.T) {
	out := "10.128.2.17:0/1234567 2026-12-26T10:00:00.000000+0000\n10.128.2.18:0/7654321 2026-12-26T10:05:00.000000+0000\n"
	n, err := ParseBlocklist([]byte(out))
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Errorf("n = %d, want 2", n)
	}
}

func TestParseBlocklistEmpty(t *testing.T) {
	for _, raw := range []string{"", "\n", "listed 0 entries\n"} {
		n, err := ParseBlocklist([]byte(raw))
		if err != nil {
			t.Fatalf("raw %q: %v", raw, err)
		}
		if n != 0 {
			t.Errorf("raw %q: n = %d, want 0", raw, n)
		}
	}
}
