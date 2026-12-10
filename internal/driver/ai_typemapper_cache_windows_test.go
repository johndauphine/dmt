package driver

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCacheReplacementWaitsForWindowsReader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.json")
	if err := os.WriteFile(path, []byte("before"), 0600); err != nil {
		t.Fatal(err)
	}
	reader, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	candidate := path + ".replacement"
	if err := os.WriteFile(candidate, []byte("candidate"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(candidate, path); err == nil {
		t.Fatal("fixture handle must prevent direct replacement")
	}
	released := make(chan error, 1)
	go func() {
		time.Sleep(40 * time.Millisecond)
		released <- reader.Close()
	}()
	err = atomicWriteCacheFile(path, []byte("after"), 0600)
	if closeErr := <-released; closeErr != nil {
		t.Fatal(closeErr)
	}
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "after" {
		t.Fatalf("replacement = %q, err = %v", data, err)
	}
}
