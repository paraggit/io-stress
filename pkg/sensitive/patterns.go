// Package sensitive scans Kubernetes pod logs for potentially sensitive
// information such as passwords, tokens, API keys and private keys.
//
// It only reads. Nothing in this package creates, changes or deletes a
// Kubernetes object, and a matched value is never stored, logged or returned:
// a finding carries the pattern name, the location, and the length of the
// value, nothing else.
package sensitive

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/red-hat-storage/odf-io-stress/pkg/config"
)

// Value classes shared by the assignment-style rules. They stop at the usual
// delimiters of a "key=value" or "key": "value" pair in a log line.
const (
	anyValue    = `([^\s"',;&}\])]{4,})`
	secretValue = `([A-Za-z0-9_\-.~+/=]{8,})`
	tokenValue  = `([A-Za-z0-9._~+/=-]{16,})`
	// assign is what sits between a key name and its value: an optional
	// closing quote, then ':' or '=', then an optional opening quote.
	assign = `["']?\s*[:=]\s*["']?`
)

// BuiltinPatterns returns the default detection rules, most specific first.
// When one value is matched by several rules the first one in this order
// names it in the report.
//
// Rules are plain data on purpose: to add one, append an entry here, or give
// one in a config file or a --sensitive-patterns-file. RE2 syntax only.
func BuiltinPatterns() []config.SensitivePattern {
	return []config.SensitivePattern{
		{
			Name:        "private-key-block",
			Description: "PEM private key header (RSA, EC, DSA, OpenSSH, PGP, PKCS#8, encrypted)",
			Regex:       `-----BEGIN (?:RSA |EC |DSA |OPENSSH |ENCRYPTED |PGP )?PRIVATE KEY(?: BLOCK)?-----`,
			Keywords:    []string{"private key"},
		},
		{
			Name:        "private-key-base64",
			Description: "Base64-encoded PEM private key, as printed from a Secret such as tls.key",
			Regex: `(?:LS0tLS1CRUdJTiBQUklWQVRFIEtFWS0t|LS0tLS1CRUdJTiBSU0EgUFJJVkFURSBL|` +
				`LS0tLS1CRUdJTiBFQyBQUklWQVRFIEtF|LS0tLS1CRUdJTiBPUEVOU1NIIFBSSVZB|` +
				`LS0tLS1CRUdJTiBFTkNSWVBURUQgUFJJ)[A-Za-z0-9+/=]*`,
			Keywords: []string{"ls0tls1crudjti"},
		},
		{
			Name:        "jwt",
			Description: "JSON Web Token (service account, OAuth or session token)",
			Regex:       `\beyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}`,
			Keywords:    []string{"eyj"},
		},
		{
			Name:        "aws-access-key-id",
			Description: "AWS access key id",
			Regex:       `\b(?:AKIA|ASIA)[0-9A-Z]{16}\b`,
			Keywords:    []string{"akia", "asia"},
		},
		{
			Name:        "ceph-auth-key",
			Description: "cephx key as printed in a keyring or auth dump",
			Regex:       `\bAQ[A-Za-z0-9+/]{36}==`,
			Keywords:    []string{"aq"},
		},
		{
			Name:        "github-token",
			Description: "GitHub personal access or app token",
			Regex:       `\b(?:gh[pousr]_[A-Za-z0-9]{36,}|github_pat_[A-Za-z0-9_]{22,})`,
			Keywords:    []string{"gh", "github_pat_"},
		},
		{
			Name:        "slack-token",
			Description: "Slack API token",
			Regex:       `\bxox[abprs]-[A-Za-z0-9-]{10,}`,
			Keywords:    []string{"xox"},
		},
		{
			Name:        "google-api-key",
			Description: "Google API key",
			Regex:       `\bAIza[0-9A-Za-z_-]{35}`,
			Keywords:    []string{"aiza"},
		},
		{
			Name:        "url-credentials",
			Description: "Password embedded in a URL (scheme://user:password@host)",
			Regex:       `\b[a-zA-Z][a-zA-Z0-9+.-]{1,20}://[^\s:/@]+:([^\s@/]{3,})@`,
			ValueGroup:  1,
			Keywords:    []string{"://"},
		},
		{
			Name:        "bearer-token",
			Description: "HTTP Bearer credential",
			Regex:       `(?i)\bbearer\s+([A-Za-z0-9._~+/-]{16,}={0,2})`,
			ValueGroup:  1,
			Keywords:    []string{"bearer"},
		},
		{
			Name:        "basic-auth-header",
			Description: "HTTP Basic credential",
			Regex:       `(?i)\bbasic\s+([A-Za-z0-9+/]{16,}={0,2})`,
			ValueGroup:  1,
			Keywords:    []string{"basic"},
		},
		{
			Name:        "authorization-header",
			Description: "Authorization header or field carrying a credential",
			Regex:       `(?i)authorization` + assign + `(?:(?:basic|bearer|token)\s+)?` + tokenValue,
			ValueGroup:  1,
			Keywords:    []string{"authorization"},
		},
		{
			Name:        "password-assignment",
			Description: "password or passwd set to a value; not the /etc/passwd file path",
			Regex:       `(?i)(?:^|[^/])passw(?:or)?d` + assign + anyValue,
			ValueGroup:  1,
			Keywords:    []string{"passw"},
		},
		{
			Name:        "passphrase-assignment",
			Description: "passphrase set to a value",
			Regex:       `(?i)passphrase` + assign + anyValue,
			ValueGroup:  1,
			Keywords:    []string{"passphrase"},
		},
		{
			Name:        "secret-key-assignment",
			Description: "secret key or client secret set to a value",
			Regex:       `(?i)(?:secret[_-]?(?:access[_-]?)?key|client[_-]?secret|app[_-]?secret)` + assign + secretValue,
			ValueGroup:  1,
			Keywords:    []string{"secret"},
		},
		{
			Name:        "access-key-assignment",
			Description: "access key or access key id set to a value",
			Regex:       `(?i)access[_-]?key(?:[_-]?id)?` + assign + `([A-Za-z0-9]{16,})`,
			ValueGroup:  1,
			Keywords:    []string{"access"},
		},
		{
			Name:        "api-key-assignment",
			Description: "API key set to a value",
			Regex:       `(?i)api[_-]?key` + assign + `([A-Za-z0-9_\-.~+/=]{12,})`,
			ValueGroup:  1,
			Keywords:    []string{"api"},
		},
		{
			Name:        "token-assignment",
			Description: "access, auth, refresh, session or bare token set to a value",
			Regex: `(?i)(?:(?:access|auth|refresh|id|api|session|bearer|csrf|oauth|service[_-]?account|admin|root|vault|client)[_-]?token|` +
				`(?:^|[\s"'{,(])token)` + assign + tokenValue,
			ValueGroup: 1,
			Keywords:   []string{"token"},
		},
	}
}

// Rule is a compiled detection pattern.
type Rule struct {
	Name     string
	re       *regexp.Regexp
	group    int
	keywords []string // lowercase
}

// Compile validates and compiles patterns. A pattern whose regex cannot be
// compiled, names a capture group it does not have, or matches the empty
// string is an error: the last would flag every line.
func Compile(patterns []config.SensitivePattern) ([]*Rule, error) {
	rules := make([]*Rule, 0, len(patterns))
	for _, p := range patterns {
		if strings.TrimSpace(p.Name) == "" {
			return nil, fmt.Errorf("sensitive pattern with regex %q has no name", p.Regex)
		}
		if p.Regex == "" {
			return nil, fmt.Errorf("sensitive pattern %q has an empty regex", p.Name)
		}
		re, err := regexp.Compile(p.Regex)
		if err != nil {
			return nil, fmt.Errorf("sensitive pattern %q: %w", p.Name, err)
		}
		if p.ValueGroup < 0 || p.ValueGroup > re.NumSubexp() {
			return nil, fmt.Errorf("sensitive pattern %q: value_group %d but the regex has %d group(s)", p.Name, p.ValueGroup, re.NumSubexp())
		}
		if re.MatchString("") {
			return nil, fmt.Errorf("sensitive pattern %q matches the empty string", p.Name)
		}
		r := &Rule{Name: p.Name, re: re, group: p.ValueGroup}
		for _, k := range p.Keywords {
			if k = strings.ToLower(strings.TrimSpace(k)); k != "" {
				r.keywords = append(r.keywords, k)
			}
		}
		rules = append(rules, r)
	}
	return rules, nil
}

// Merge applies extra rules and removals to base. An extra rule with the name
// of an existing one replaces it in place; any other is appended. Removing a
// name that does not exist is an error so a typo cannot silently leave a rule
// switched on.
func Merge(base, extra []config.SensitivePattern, disable []string) ([]config.SensitivePattern, error) {
	out := append([]config.SensitivePattern(nil), base...)
	index := make(map[string]int, len(out))
	for i, p := range out {
		index[p.Name] = i
	}
	for _, p := range extra {
		if i, ok := index[p.Name]; ok {
			out[i] = p
			continue
		}
		index[p.Name] = len(out)
		out = append(out, p)
	}
	if len(disable) == 0 {
		return out, nil
	}
	drop := make(map[string]bool, len(disable))
	for _, name := range disable {
		if _, ok := index[name]; !ok {
			return nil, fmt.Errorf("disable_patterns names unknown pattern %q", name)
		}
		drop[name] = true
	}
	kept := out[:0:0]
	for _, p := range out {
		if !drop[p.Name] {
			kept = append(kept, p)
		}
	}
	return kept, nil
}

// patternFile is the layout of --sensitive-patterns-file.
type patternFile struct {
	Patterns        []config.SensitivePattern `yaml:"patterns"`
	DisablePatterns []string                  `yaml:"disable_patterns"`
}

// LoadPatternsFile reads a YAML or JSON file of extra patterns. Unknown keys
// are rejected so a misspelt field is not silently ignored.
func LoadPatternsFile(path string) ([]config.SensitivePattern, []string, error) {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".yaml", ".yml", ".json":
	default:
		return nil, nil, fmt.Errorf("sensitive patterns file %q: unsupported extension (use .yaml, .yml, or .json)", path)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, fmt.Errorf("read sensitive patterns file: %w", err)
	}
	var f patternFile
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil {
		return nil, nil, fmt.Errorf("parse sensitive patterns file %s: %w", path, err)
	}
	return f.Patterns, f.DisablePatterns, nil
}

// BuildRules assembles the active rules: the built-ins, then the patterns of
// the config file, then those of the patterns file, minus whatever either
// disables.
func BuildRules(cfg config.Sensitive) ([]*Rule, error) {
	extra := append([]config.SensitivePattern(nil), cfg.Patterns...)
	disable := append([]string(nil), cfg.DisablePatterns...)
	if cfg.PatternsFile != "" {
		p, d, err := LoadPatternsFile(cfg.PatternsFile)
		if err != nil {
			return nil, err
		}
		extra = append(extra, p...)
		disable = append(disable, d...)
	}
	merged, err := Merge(BuiltinPatterns(), extra, disable)
	if err != nil {
		return nil, err
	}
	if len(merged) == 0 {
		return nil, fmt.Errorf("no sensitive patterns are enabled")
	}
	return Compile(merged)
}

// Mask is what a report shows in place of a matched value. It deliberately
// takes only the length: no part of the secret can reach it.
func Mask(length int) string {
	return fmt.Sprintf("****(%d chars)", length)
}
