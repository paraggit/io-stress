package config

import (
	"strings"
	"testing"
)

func TestApplyRunIDTagsNamesAndResultsDir(t *testing.T) {
	cfg := NewDefault()
	cfg.Cluster.RunID = "abc123"
	cfg.Cluster.ResultsDir = "results/x/"
	if err := ApplyRunID(cfg); err != nil {
		t.Fatal(err)
	}
	if want := "odf-io-abc123"; cfg.Cluster.Prefix != want {
		t.Fatalf("prefix = %q, want %q", cfg.Cluster.Prefix, want)
	}
	if want := "odf-io-stress-abc123"; cfg.Cluster.Namespace != want {
		t.Fatalf("namespace = %q, want %q", cfg.Cluster.Namespace, want)
	}
	if want := "results/x-abc123"; cfg.Cluster.ResultsDir != want {
		t.Fatalf("results dir = %q, want %q", cfg.Cluster.ResultsDir, want)
	}
	// A second call must not stack the id again.
	if err := ApplyRunID(cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.Cluster.Prefix != "odf-io-abc123" || cfg.Cluster.Namespace != "odf-io-stress-abc123" {
		t.Fatalf("second apply changed names: %q %q", cfg.Cluster.Prefix, cfg.Cluster.Namespace)
	}
}

func TestApplyRunIDKeepsExplicitNamespace(t *testing.T) {
	cfg := NewDefault()
	cfg.Cluster.Namespace = "mine"
	cfg.Cluster.NamespaceExplicit = true
	if err := ApplyRunID(cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.Cluster.Namespace != "mine" {
		t.Fatalf("namespace = %q, want mine", cfg.Cluster.Namespace)
	}
	if cfg.Cluster.RunID == "" {
		t.Fatal("run id was not generated")
	}
	if !strings.Contains(cfg.Cluster.ResultsDir, cfg.Cluster.RunID) {
		t.Fatalf("results dir %q has no run id", cfg.Cluster.ResultsDir)
	}
}

func TestRunIDIsUniqueAndValid(t *testing.T) {
	a, err := NewRunID()
	if err != nil {
		t.Fatal(err)
	}
	b, _ := NewRunID()
	if a == b {
		t.Fatalf("two run ids are equal: %s", a)
	}
	if err := ValidateRunID(a); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", "Abc", "-a", "a-", "has space", strings.Repeat("a", 17)} {
		if err := ValidateRunID(bad); err == nil {
			t.Errorf("ValidateRunID(%q) accepted", bad)
		}
	}
	cfg := NewDefault()
	cfg.Cluster.RunID = "BAD"
	if err := ApplyRunID(cfg); err == nil {
		t.Fatal("ApplyRunID accepted an invalid --run-id")
	}
}

func TestTagName(t *testing.T) {
	var c Cluster
	if got := c.TagName("p"); got != "p" {
		t.Fatalf("no run id: %q", got)
	}
	c.RunID = "r1"
	if got := c.TagName("p"); got != "p-r1" {
		t.Fatalf("with run id: %q", got)
	}
}
