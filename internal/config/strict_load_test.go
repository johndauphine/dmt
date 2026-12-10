package config

import (
	"strings"
	"testing"
)

func TestLoadBytesValidatesMigrationSettings(t *testing.T) {
	t.Setenv("DMT_SECRETS_FILE", t.TempDir()+"/missing.yaml")
	const endpoints = "source: {type: sqlite, database: src.db}\ntarget: {type: sqlite, database: dst.db}\nprofile: {name: stored}\n"
	for _, tc := range []struct{ yaml, want string }{
		{"migration: {target_mod: upsert}", "migration.target_mod"},
		{"migration: {schema_contract: {colums: report}}", "migration.schema_contract.colums"},
		{"migration: {validation: {mode: smaple}}", "migration.validation.mode"},
		{"migration: {validation: {timeout: tomorrow}}", "migration.validation.timeout"},
		{"migration: {validation: {mode: sample, timeout: 4s}}", ""},
	} {
		t.Run(tc.yaml, func(t *testing.T) {
			cfg, err := LoadBytes([]byte(endpoints + tc.yaml))
			if tc.want == "" {
				if err != nil || cfg.Profile.Name != "stored" || cfg.Migration.Validation.Mode != "sample" {
					t.Fatalf("profile config did not load: %v", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected error mentioning %q, got %v", tc.want, err)
			}
		})
	}
}
