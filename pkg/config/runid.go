package config

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// runIDPattern keeps a run id usable inside Kubernetes names, label values,
// and bucket names: lowercase DNS label characters, at most 16 long.
var runIDPattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,14}[a-z0-9])?$`)

// NewRunID returns a random 8 hex character run id.
func NewRunID() (string, error) {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate run id: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// ValidateRunID rejects a run id that cannot be part of a resource name.
func ValidateRunID(id string) error {
	if !runIDPattern.MatchString(id) {
		return fmt.Errorf("run-id %q must be 1-16 lowercase letters, digits, or hyphens, starting and ending with a letter or digit", id)
	}
	return nil
}

// ApplyRunID gives the run an id (generated unless --run-id was set) and
// stamps it on everything the run names:
//
//   - Cluster.Prefix, which every PVC, pod, snapshot, clone, worker pod, and
//     "app" label is built from
//   - Cluster.Namespace, unless the namespace was set explicitly
//   - Cluster.ResultsDir, which also holds the report and summary files
//
// Bucket names pick the id up through Cluster.TagName. It is safe to call
// more than once; only the first call changes the config.
func ApplyRunID(cfg *Config) error {
	if cfg == nil || cfg.Cluster.runIDApplied {
		return nil
	}
	c := &cfg.Cluster
	if c.RunID == "" {
		id, err := NewRunID()
		if err != nil {
			return err
		}
		c.RunID = id
	} else if err := ValidateRunID(c.RunID); err != nil {
		return err
	}
	c.Prefix = c.TagName(c.Prefix)
	if !c.NamespaceExplicit {
		c.Namespace = c.TagName(c.Namespace)
	}
	if c.ResultsDir == "" {
		c.ResultsDir = filepath.Join(".", "results", time.Now().Format("20060102-150405"))
	}
	c.ResultsDir = c.TagName(strings.TrimRight(c.ResultsDir, "/"+string(filepath.Separator)))
	c.runIDApplied = true
	return nil
}

// TagName returns base with the run id appended. Without a run id it is base.
func (c Cluster) TagName(base string) string {
	if c.RunID == "" {
		return base
	}
	return base + "-" + c.RunID
}
