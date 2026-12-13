package main

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"

	"gopkg.in/yaml.v3"
)

// catalog is one engine's set of probe tables (catalogs/<engine>.yaml).
type catalog struct {
	Engine string       `yaml:"engine"`
	Setup  []string     `yaml:"setup"`
	Tables []probeTable `yaml:"tables"`
}

// probeTable is one source type: a table (id, v) whose v column has Type and
// holds one row per value, in order, with ids starting at 1.
type probeTable struct {
	Name   string   `yaml:"name"`
	Type   string   `yaml:"type"`
	Kind   kind     `yaml:"kind"`
	Values []string `yaml:"values"`
}

// tableNamePattern keeps probe table names identical on every engine: no
// quoting, case folding or sanitizing can change them.
var tableNamePattern = regexp.MustCompile(`^t_[a-z0-9_]+$`)

func loadCatalog(dir, engine string) (*catalog, error) {
	data, err := os.ReadFile(filepath.Join(dir, engine+".yaml"))
	if err != nil {
		return nil, err
	}
	var c catalog
	if err := yaml.Unmarshal(data, &c); err != nil {
		return nil, fmt.Errorf("%s catalog: %w", engine, err)
	}
	if c.Engine != engine {
		return nil, fmt.Errorf("%s catalog declares engine %q", engine, c.Engine)
	}
	seen := make(map[string]bool, len(c.Tables))
	for _, t := range c.Tables {
		switch {
		case !tableNamePattern.MatchString(t.Name):
			return nil, fmt.Errorf("%s catalog: table name %q must match %s", engine, t.Name, tableNamePattern)
		case seen[t.Name]:
			return nil, fmt.Errorf("%s catalog: duplicate table %s", engine, t.Name)
		case t.Type == "" || len(t.Values) == 0:
			return nil, fmt.Errorf("%s catalog: table %s needs a type and values", engine, t.Name)
		case !t.Kind.valid():
			return nil, fmt.Errorf("%s catalog: table %s has unknown kind %q", engine, t.Name, t.Kind)
		}
		seen[t.Name] = true
	}
	return &c, nil
}

// selectTables keeps only the named tables; an empty filter keeps all.
func (c *catalog) selectTables(names map[string]bool) []probeTable {
	if len(names) == 0 {
		return c.Tables
	}
	var out []probeTable
	for _, t := range c.Tables {
		if names[t.Name] {
			out = append(out, t)
		}
	}
	return out
}
