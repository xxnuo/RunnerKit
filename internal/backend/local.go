package backend

import (
	"archive/zip"
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/xxnuo/RunnerKit/internal/config"
	"github.com/xxnuo/RunnerKit/internal/github"
)

type LocalBackend struct {
	cfg   *config.RunnerConfig
	paths config.RunnerPaths
}

func (l *LocalBackend) Prepare(ctx context.Context) error {
	for slot := 0; slot < l.cfg.Concurrency; slot++ {
		if err := ensureCacheSubdirs(l.paths.SlotCacheDir(slot)); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(l.paths.WorkRoot, 0o755); err != nil {
		return err
	}

	entryName := "run.sh"
	if runtime.GOOS == "windows" {
		entryName = "run.cmd"
	}
	if _, err := os.Stat(filepath.Join(l.paths.RunnerBinDir, entryName)); err == nil {
		return nil
	}

	arch := "x64"
	if runtime.GOARCH == "arm64" {
		arch = "arm64"
	}
	switch runtime.GOOS {
	case "windows":
		return downloadZipRunner(ctx, "win", arch, l.cfg.RunnerVersion, l.paths.RunnerBinDir)
	case "darwin":
		return downloadTarGzRunner(ctx, "osx", arch, l.cfg.RunnerVersion, l.paths.RunnerBinDir)
	default:
		return downloadTarGzRunner(ctx, "linux", arch, l.cfg.RunnerVersion, l.paths.RunnerBinDir)
	}
}

func (l *LocalBackend) RunJob(ctx context.Context, slot int, job github.QueuedJob, jitConfig string) error {
	cacheDir := l.paths.SlotCacheDir(slot)
	if err := ensureCacheSubdirs(cacheDir); err != nil {
		return err
	}

	jobDir := filepath.Join(l.paths.WorkRoot, fmt.Sprintf("s%d-j%d", slot, job.ID))
	runnerDir := filepath.Join(jobDir, "runner")
	tempDir := filepath.Join(jobDir, "_tmp")
	_ = os.RemoveAll(jobDir)
	if err := os.MkdirAll(tempDir, 0o755); err != nil {
		return err
	}
	defer func() {
		if err := os.RemoveAll(jobDir); err != nil {
			log.Printf("[local:%s] warning: failed to remove job dir %s: %v", l.cfg.Name, jobDir, err)
		}
	}()

	if err := copyRunnerDir(ctx, l.paths.RunnerBinDir, runnerDir); err != nil {
		return fmt.Errorf("copy runner dir: %w", err)
	}

	env := os.Environ()
	env = setEnv(env, "RUNNER_TOOL_CACHE", filepath.Join(cacheDir, "toolcache"))
	env = setEnv(env, "CARGO_HOME", filepath.Join(cacheDir, "cargo"))
	env = setEnv(env, "RUSTUP_HOME", filepath.Join(cacheDir, "rustup"))
	env = setEnv(env, "PUB_CACHE", filepath.Join(cacheDir, "pub-cache"))
	env = setEnv(env, "GRADLE_USER_HOME", filepath.Join(cacheDir, "gradle"))
	env = setEnv(env, "GOMODCACHE", filepath.Join(cacheDir, "go-mod"))
	env = setEnv(env, "GOCACHE", filepath.Join(cacheDir, "go-build"))
	env = setEnv(env, "RUNNER_TEMP", tempDir)
	env = setEnv(env, "TEMP", tempDir)
	env = setEnv(env, "TMP", tempDir)

	cargoBin := filepath.Join(cacheDir, "cargo", "bin")
	pathVal := os.Getenv("PATH")
	if runtime.GOOS == "windows" {
		extraPaths := []string{
			cargoBin,
			`C:\Program Files\Git\cmd`,
			`C:\Program Files\Git\usr\bin`,
			`C:\Program Files\LLVM\bin`,
			`C:\Program Files\NASM`,
			`C:\Program Files (x86)\Inno Setup 6`,
			`C:\Program Files\CMake\bin`,
			`C:\ProgramData\chocolatey\bin`,
		}
		pathVal = strings.Join(extraPaths, ";") + ";" + pathVal
		env = setEnv(env, "LIBCLANG_PATH", `C:\Program Files\LLVM\bin`)
	} else {
		pathVal = cargoBin + ":" + pathVal
	}
	env = setEnv(env, "PATH", pathVal)

	if l.cfg.Local != nil {
		for k, v := range l.cfg.Local.Env {
			env = setEnv(env, k, v)
		}
	}

	var cmd *exec.Cmd
	if runtime.GOOS == "windows" {
		cmd = exec.CommandContext(ctx, "cmd.exe", "/C", filepath.Join(runnerDir, "run.cmd"), "--jitconfig", jitConfig)
	} else {
		cmd = exec.CommandContext(ctx, filepath.Join(runnerDir, "run.sh"), "--jitconfig", jitConfig)
	}
	cmd.Dir = runnerDir
	cmd.Env = env
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func (l *LocalBackend) Cleanup(_ context.Context, _ bool) error {
	return os.RemoveAll(l.paths.WorkRoot)
}

func ensureCacheSubdirs(cacheDir string) error {
	for _, sub := range []string{"toolcache", "cargo", "rustup", "pub-cache", "gradle", "go-mod", "go-build"} {
		if err := os.MkdirAll(filepath.Join(cacheDir, sub), 0o755); err != nil {
			return err
		}
	}
	return nil
}

func copyRunnerDir(ctx context.Context, src, dst string) error {
	if runtime.GOOS == "windows" {
		if err := os.MkdirAll(dst, 0o755); err != nil {
			return err
		}
		cmd := exec.CommandContext(ctx, "robocopy", src, dst, "/E", "/NFL", "/NDL", "/NJH", "/NJS", "/NC", "/NS", "/MT:8")
		err := cmd.Run()
		if err != nil {
			if exitErr, ok := err.(*exec.ExitError); ok && exitErr.ExitCode() < 8 {
				return nil
			}
			return err
		}
		return nil
	}
	return exec.CommandContext(ctx, "cp", "-a", src, dst).Run()
}

func downloadZipRunner(ctx context.Context, osName, arch, version, destDir string) error {
	url := fmt.Sprintf("https://github.com/actions/runner/releases/download/v%s/actions-runner-%s-%s-%s.zip",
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
		return fmt.Errorf("download runner zip failed: HTTP %d", resp.StatusCode)
	}
	tmp, err := os.CreateTemp("", "actions-runner-*.zip")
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

	return unzipToDir(tmpPath, destDir)
}

func unzipToDir(zipPath, destDir string) error {
	r, err := zip.OpenReader(zipPath)
	if err != nil {
		return err
	}
	defer r.Close()
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return err
	}
	cleanDest := filepath.Clean(destDir) + string(os.PathSeparator)
	for _, f := range r.File {
		target := filepath.Join(destDir, f.Name)
		if !strings.HasPrefix(filepath.Clean(target)+string(os.PathSeparator), cleanDest) && filepath.Clean(target) != filepath.Clean(destDir) {
			return fmt.Errorf("illegal zip path: %s", f.Name)
		}
		if f.FileInfo().IsDir() {
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		rc, err := f.Open()
		if err != nil {
			return err
		}
		out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, f.Mode())
		if err != nil {
			rc.Close()
			return err
		}
		_, copyErr := io.Copy(out, rc)
		out.Close()
		rc.Close()
		if copyErr != nil {
			return copyErr
		}
	}
	return nil
}
