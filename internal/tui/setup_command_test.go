package tui

import (
	"os"
	"path/filepath"
	"testing"
)

// TestSetupCommandOpensWizardForMissingFile pins the PR #745 review fix:
// config.LoadRaw wraps the read error, so a missing file must be detected
// with errors.Is rather than os.IsNotExist, or /setup @new.yaml errors out
// instead of starting a fresh wizard.
func TestSetupCommandOpensWizardForMissingFile(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("DMT_SECRETS_FILE", filepath.Join(dir, "missing-secrets.yaml"))
	path := filepath.Join(dir, "new.yaml")

	m := InitialModel()
	cmd := m.handleCommand("/setup @" + path)

	if m.mode != ModeSetup {
		t.Fatalf("/setup on a missing file must open the wizard; mode = %v, output: %q", m.mode, runCmd(t, cmd))
	}
	if m.setupState == nil || m.setupState.EditMode || m.setupState.ConfigPath != path {
		t.Fatalf("expected a new-config wizard for %q, got %+v", path, m.setupState)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("opening the wizard must not create %q (stat err = %v)", path, err)
	}
}
