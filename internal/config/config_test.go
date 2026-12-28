package config

import (
	"path/filepath"
	"reflect"
	"testing"
)

func TestSaveLoadAndLabels(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	cfg := &RunnerConfig{
		Name:    "linux-x64",
		Labels:  []string{"linux", "x64", "Linux"},
		Backend: BackendDocker,
		Docker:  &DockerConfig{Image: "runnerkit:linux-x64", Template: "linux-x64"},
	}
	if err := Save(path, cfg); err != nil {
		t.Fatalf("Save failed: %v", err)
	}
	loaded, err := Load(path)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if loaded.Concurrency != 1 || loaded.PollIntervalSecs != 10 {
		t.Fatalf("unexpected defaults: %+v", loaded)
	}
	want := []string{"self-hosted", "linux", "x64"}
	if got := loaded.NormalizedLabels(); !reflect.DeepEqual(got, want) {
		t.Fatalf("NormalizedLabels() = %v, want %v", got, want)
	}
}

func TestValidateName(t *testing.T) {
	if err := ValidateName("linux-x64_1"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, bad := range []string{"", "a/b", "bad name", "bad.name"} {
		if err := ValidateName(bad); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
}
