package backend

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/xxnuo/RunnerKit/internal/config"
	"github.com/xxnuo/RunnerKit/internal/github"
)

type TartBackend struct {
	cfg   *config.RunnerConfig
	paths config.RunnerPaths
}

func tartBin() (string, error) {
	for _, p := range []string{"tart", "/opt/homebrew/bin/tart", "/usr/local/bin/tart"} {
		if resolved, err := exec.LookPath(p); err == nil {
			return resolved, nil
		}
	}
	return "", fmt.Errorf("tart CLI not found; install via `brew install cirruslabs/cli/tart`")
}

func (t *TartBackend) Prepare(ctx context.Context) error {
	tart, err := tartBin()
	if err != nil {
		return err
	}
	for slot := 0; slot < t.cfg.Concurrency; slot++ {
		if err := os.MkdirAll(t.paths.SlotCacheDir(slot), 0o755); err != nil {
			return err
		}
	}

	// Ensure base VM exists.
	out, err := exec.CommandContext(ctx, tart, "list", "-q").Output()
	if err != nil {
		return fmt.Errorf("tart list failed: %w", err)
	}
	exists := false
	for _, line := range strings.Split(string(out), "\n") {
		if strings.TrimSpace(line) == t.cfg.Tart.BaseVM {
			exists = true
			break
		}
	}
	if !exists {
		if t.cfg.Tart.BaseImage == "" {
			return fmt.Errorf("tart base_vm %q does not exist and tart.base_image is empty", t.cfg.Tart.BaseVM)
		}
		log.Printf("[tart:%s] cloning base image %s -> %s (this may take a few minutes)...",
			t.cfg.Name, t.cfg.Tart.BaseImage, t.cfg.Tart.BaseVM)
		cmd := exec.CommandContext(ctx, tart, "clone", t.cfg.Tart.BaseImage, t.cfg.Tart.BaseVM)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("tart clone failed: %w", err)
		}
	}

	// Download official osx-arm64 actions-runner once into RunnerBinDir.
	if _, err := os.Stat(filepath.Join(t.paths.RunnerBinDir, "run.sh")); err != nil {
		if err := downloadTarGzRunner(ctx, "osx", "arm64", t.cfg.RunnerVersion, t.paths.RunnerBinDir); err != nil {
			return err
		}
	}
	return nil
}

func (t *TartBackend) RunJob(ctx context.Context, slot int, job github.QueuedJob, jitConfig string) error {
	tart, err := tartBin()
	if err != nil {
		return err
	}
	cacheDir := t.paths.SlotCacheDir(slot)
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		return err
	}

	vmName := fmt.Sprintf("rk-%s-s%d-j%d", t.cfg.Name, slot, job.ID)
	_ = exec.Command(tart, "delete", vmName).Run()

	log.Printf("[tart:%s] cloning %s -> %s", t.cfg.Name, t.cfg.Tart.BaseVM, vmName)
	cloneCmd := exec.CommandContext(ctx, tart, "clone", t.cfg.Tart.BaseVM, vmName)
	cloneCmd.Stdout = os.Stdout
	cloneCmd.Stderr = os.Stderr
	if err := cloneCmd.Run(); err != nil {
		return fmt.Errorf("tart clone %s: %w", vmName, err)
	}

	defer func() {
		log.Printf("[tart:%s] destroying ephemeral VM %s", t.cfg.Name, vmName)
		_ = exec.Command(tart, "stop", vmName).Run()
		_ = exec.Command(tart, "delete", vmName).Run()
	}()

	if t.cfg.Tart.CPU > 0 || t.cfg.Tart.MemoryMB > 0 {
		setArgs := []string{"set", vmName}
		if t.cfg.Tart.CPU > 0 {
			setArgs = append(setArgs, "--cpu", strconv.Itoa(t.cfg.Tart.CPU))
		}
		if t.cfg.Tart.MemoryMB > 0 {
			setArgs = append(setArgs, "--memory", strconv.Itoa(t.cfg.Tart.MemoryMB))
		}
		if err := exec.CommandContext(ctx, tart, setArgs...).Run(); err != nil {
			return fmt.Errorf("tart set %s: %w", vmName, err)
		}
	}

	runArgs := []string{
		"run", "--no-graphics",
		"--dir=cache:" + cacheDir,
		"--dir=rkbin:" + t.paths.RunnerBinDir + ":ro",
		vmName,
	}
	vmCmd := exec.Command(tart, runArgs...)
	if err := vmCmd.Start(); err != nil {
		return fmt.Errorf("tart run %s: %w", vmName, err)
	}
	defer func() {
		if vmCmd.Process != nil {
			_ = vmCmd.Process.Kill()
			_ = vmCmd.Wait()
		}
	}()

	ipBytes, err := exec.CommandContext(ctx, tart, "ip", "--wait", "90", vmName).Output()
	if err != nil {
		return fmt.Errorf("tart ip %s: %w", vmName, err)
	}
	ip := strings.TrimSpace(string(ipBytes))
	log.Printf("[tart:%s] VM %s booted at %s, waiting for SSH...", t.cfg.Name, vmName, ip)

	askpassPath, cleanupAskpass, err := createAskpassScript(t.cfg.Tart.SSHPassword)
	if err != nil {
		return err
	}
	defer cleanupAskpass()

	sshEnv := append(os.Environ(),
		"SSH_ASKPASS="+askpassPath,
		"SSH_ASKPASS_REQUIRE=force",
		"DISPLAY=none",
	)
	sshTarget := fmt.Sprintf("%s@%s", t.cfg.Tart.SSHUser, ip)
	sshBaseArgs := []string{
		"-o", "StrictHostKeyChecking=no",
		"-o", "UserKnownHostsFile=/dev/null",
		"-o", "ConnectTimeout=5",
		"-o", "LogLevel=ERROR",
		sshTarget,
	}

	ready := false
	for i := 0; i < 45; i++ {
		check := exec.CommandContext(ctx, "ssh", append(sshBaseArgs, "true")...)
		check.Env = sshEnv
		if err := check.Run(); err == nil {
			ready = true
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	if !ready {
		return fmt.Errorf("SSH did not become ready on VM %s (%s)", vmName, ip)
	}

	var extraExports strings.Builder
	for k, v := range t.cfg.Tart.Env {
		fmt.Fprintf(&extraExports, "export %s=%q\n", k, v)
	}

	remoteScript := fmt.Sprintf(`set -euo pipefail
IFS= read -r JIT
CACHE="/Volumes/My Shared Files/cache"
RKBIN="/Volumes/My Shared Files/rkbin"
mkdir -p "$CACHE/toolcache" "$CACHE/cargo" "$CACHE/rustup" "$CACHE/pub-cache" "$CACHE/go-mod" "$CACHE/go-build" "$CACHE/homebrew"

export PATH="$CACHE/cargo/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"
export RUNNER_TOOL_CACHE="$CACHE/toolcache"
export CARGO_HOME="$CACHE/cargo"
export RUSTUP_HOME="$CACHE/rustup"
export PUB_CACHE="$CACHE/pub-cache"
export GOMODCACHE="$CACHE/go-mod"
export GOCACHE="$CACHE/go-build"
export HOMEBREW_CACHE="$CACHE/homebrew"
%s

if [ ! -x "$CACHE/cargo/bin/rustup" ]; then
  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --no-modify-path --default-toolchain stable --component rustfmt,clippy
fi

rm -rf /tmp/actions-runner
cp -R "$RKBIN" /tmp/actions-runner
cd /tmp/actions-runner
exec ./run.sh --jitconfig "$JIT"
`, extraExports.String())

	sshCmd := exec.CommandContext(ctx, "ssh", append(sshBaseArgs, "bash", "-s")...)
	sshCmd.Env = sshEnv
	sshCmd.Stdin = bytes.NewBufferString(jitConfig + "\n" + remoteScript)
	sshCmd.Stdout = os.Stdout
	sshCmd.Stderr = os.Stderr
	return sshCmd.Run()
}

func (t *TartBackend) Cleanup(ctx context.Context, _ bool) error {
	tart, err := tartBin()
	if err != nil {
		return nil
	}
	out, err := exec.CommandContext(ctx, tart, "list", "-q").Output()
	if err != nil {
		return nil
	}
	prefix := fmt.Sprintf("rk-%s-", t.cfg.Name)
	for _, line := range strings.Split(string(out), "\n") {
		vm := strings.TrimSpace(line)
		if strings.HasPrefix(vm, prefix) {
			_ = exec.CommandContext(ctx, tart, "stop", vm).Run()
			_ = exec.CommandContext(ctx, tart, "delete", vm).Run()
		}
	}
	return nil
}

func createAskpassScript(password string) (string, func(), error) {
	f, err := os.CreateTemp("", "rk-askpass-*")
	if err != nil {
		return "", func() {}, err
	}
	path := f.Name()
	script := fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' %q\n", password)
	if _, err := f.WriteString(script); err != nil {
		f.Close()
		_ = os.Remove(path)
		return "", func() {}, err
	}
	if err := f.Chmod(0o700); err != nil {
		f.Close()
		_ = os.Remove(path)
		return "", func() {}, err
	}
	f.Close()
	return path, func() { _ = os.Remove(path) }, nil
}

func downloadTarGzRunner(ctx context.Context, osName, arch, version, destDir string) error {
	url := fmt.Sprintf("https://github.com/actions/runner/releases/download/v%s/actions-runner-%s-%s-%s.tar.gz",
		version, osName, arch, version)
	log.Printf("[runnerkit] downloading %s ...", url)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := (&http.Client{Timeout: 5 * time.Minute}).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("download runner archive failed: HTTP %d", resp.StatusCode)
	}
	tmp, err := os.CreateTemp("", "actions-runner-*.tar.gz")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if _, err := io.Copy(tmp, resp.Body); err != nil {
		tmp.Close()
		return err
	}
	tmp.Close()

	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, "tar", "-xzf", tmpPath, "-C", destDir)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}
