package config

import "fmt"

// DefaultSensitiveNamespace is the namespace check-sensitive-info-leak scans
// when none is given.
const DefaultSensitiveNamespace = "openshift-storage"

// DefaultSensitiveMaxLogBytes caps how much of one container log is read.
const DefaultSensitiveMaxLogBytes int64 = 32 << 20

// SensitivePattern is one detection rule for check-sensitive-info-leak. The
// same shape is used for the built-in rules, for `sensitive.patterns` in a
// config file, and for the file named by --sensitive-patterns-file.
type SensitivePattern struct {
	// Name identifies the rule in the report. A custom rule with the name of
	// a built-in one replaces it.
	Name string `yaml:"name" json:"name"`
	// Regex is a Go (RE2) regular expression applied to every log line.
	Regex string `yaml:"regex" json:"regex"`
	// ValueGroup is the capture group holding the secret itself. Zero means
	// the whole match. Only the length of that value is ever reported.
	ValueGroup int `yaml:"value_group,omitempty" json:"value_group,omitempty"`
	// Keywords is an optional cheap pre-filter: the rule runs on a line only
	// when the line contains at least one of them (case-insensitive).
	Keywords []string `yaml:"keywords,omitempty" json:"keywords,omitempty"`
	// Description is free text for whoever reads the pattern list.
	Description string `yaml:"description,omitempty" json:"description,omitempty"`
}

// Sensitive configures check-sensitive-info-leak.
type Sensitive struct {
	// PatternsFile is a YAML or JSON file with `patterns` and
	// `disable_patterns`, merged over the built-in rules.
	PatternsFile string `yaml:"patterns_file,omitempty" json:"patterns_file,omitempty"`
	// MaxLogBytes caps how much of each container log is read, counted from
	// the start of the log. Zero means no cap.
	MaxLogBytes int64 `yaml:"max_log_bytes" json:"max_log_bytes"`
	// Patterns are extra or replacement rules.
	Patterns []SensitivePattern `yaml:"patterns,omitempty" json:"patterns,omitempty"`
	// DisablePatterns names built-in or custom rules to turn off.
	DisablePatterns []string `yaml:"disable_patterns,omitempty" json:"disable_patterns,omitempty"`
}

// ValidateSensitive checks the scan settings that do not need a cluster.
func ValidateSensitive(cfg *Config) error {
	if cfg.Cluster.Sensitive.MaxLogBytes < 0 {
		return fmt.Errorf("sensitive-max-log-bytes must be >= 0, got %d", cfg.Cluster.Sensitive.MaxLogBytes)
	}
	return nil
}
