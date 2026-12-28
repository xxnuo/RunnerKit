package github

import (
	"testing"
	"time"
)

func TestJobMatchesRunner(t *testing.T) {
	runner := []string{"self-hosted", "Linux", "X64", "docker"}
	if !JobMatchesRunner([]string{"self-hosted", "linux", "x64"}, runner) {
		t.Fatal("expected case-insensitive subset match")
	}
	if !JobMatchesRunner([]string{"self-hosted"}, runner) {
		t.Fatal("expected bare self-hosted match")
	}
	if JobMatchesRunner([]string{"ubuntu-latest"}, runner) {
		t.Fatal("must not match GitHub-hosted label")
	}
	if JobMatchesRunner([]string{"self-hosted", "linux", "arm64"}, runner) {
		t.Fatal("must not match missing label")
	}
	if JobMatchesRunner(nil, runner) {
		t.Fatal("must not match empty labels")
	}
}

func TestDedupeTracker(t *testing.T) {
	d := NewDedupeTracker(time.Minute)
	if !d.TryClaim(100) {
		t.Fatal("expected first claim to succeed")
	}
	if d.TryClaim(100) {
		t.Fatal("expected duplicate claim while active to fail")
	}
	d.Finish(100)
	if d.TryClaim(100) {
		t.Fatal("expected claim during cooldown to fail")
	}
	if !d.TryClaim(101) {
		t.Fatal("expected different job id to succeed")
	}
}
