package backend

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	dockerassets "github.com/xxnuo/RunnerKit/docker"
	"github.com/xxnuo/RunnerKit/internal/config"
	"github.com/xxnuo/RunnerKit/internal/github"
)

type DockerBackend struct {
	cfg   *config.RunnerConfig
	paths config.RunnerPaths
}

func (d *DockerBackend) dockerEnv() ([]string, string, error) {
	env := os.Environ()
	dc := d.cfg.Docker
	userHome, _ := os.UserHomeDir()
	pathVal := os.Getenv("PATH")

	if runtime.GOOS == "darwin" {
		extra := []string{
			filepath.Join(userHome, ".orbstack", "bin"),
			"/opt/homebrew/bin",
			"/usr/local/bin",
		}
		pathVal = strings.Join(extra, ":") + ":" + pathVal
	}

	useOrb := dc.OrbStack
	if !useOrb && runtime.GOOS == "darwin" {
		if _, err := os.Stat(filepath.Join(userHome, ".orbstack", "run", "docker.sock")); err == nil {
			useOrb = true
		}
	}

	if useOrb {
		anonDir := filepath.Join(d.paths.Home, "docker-anon")
		binDir := filepath.Join(anonDir, "bin")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			return nil, "", err
		}
		helperPath := filepath.Join(binDir, "docker-credential-none")
		helper := "#!/bin/sh\ncase \"$1\" in\n  get) echo '{\"Username\":\"\",\"Secret\":\"\"}' ;;\n  list) echo '{}' ;;\nesac\nexit 0\n"
		_ = os.WriteFile(helperPath, []byte(helper), 0o755)
		_ = os.WriteFile(filepath.Join(anonDir, "config.json"), []byte("{\"auths\":{},\"credsStore\":\"none\"}\n"), 0o600)

		pathVal = binDir + ":" + pathVal
		env = setEnv(env, "DOCKER_CONFIG", anonDir)
		if dc.DockerHost == "" {
			env = setEnv(env, "DOCKER_HOST", "unix://"+filepath.Join(userHome, ".orbstack", "run", "docker.sock"))
		}
	}

	if dc.DockerHost != "" {
		env = setEnv(env, "DOCKER_HOST", dc.DockerHost)
	}
	env = setEnv(env, "PATH", pathVal)
	return env, pathVal, nil
}

func resolveBinInPath(name, pathVal string) string {
	for _, dir := range filepath.SplitList(pathVal) {
		if dir == "" {
			continue
		}
		cand := filepath.Join(dir, name)
		if info, err := os.Stat(cand); err == nil && !info.IsDir() {
			return cand
		}
	}
	return name
}

func (d *DockerBackend) ensureDaemon(ctx context.Context, env []string, pathVal string) error {
	if d.cfg.Docker.OrbStack || runtime.GOOS == "darwin" {
		orbBin := resolveBinInPath("orb", pathVal)
		orbCmd := exec.CommandContext(ctx, orbBin, "start")
		orbCmd.Env = env
		_ = orbCmd.Run()
	}
	dockerBin := resolveBinInPath("docker", pathVal)
	for i := 0; i < 30; i++ {
		cmd := exec.CommandContext(ctx, dockerBin, "info")
		cmd.Env = env
		if err := cmd.Run(); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	return fmt.Errorf("docker daemon is not reachable (tried %s)", dockerBin)
}

func (d *DockerBackend) Prepare(ctx context.Context) error {
	env, pathVal, err := d.dockerEnv()
	if err != nil {
		return err
	}
	if err := d.ensureDaemon(ctx, env, pathVal); err != nil {
		return err
	}
	dockerBin := resolveBinInPath("docker", pathVal)
	for slot := 0; slot < d.cfg.Concurrency; slot++ {
		if err := os.MkdirAll(d.paths.SlotCacheDir(slot), 0o755); err != nil {
			return err
		}
	}

	tpl := strings.TrimSpace(d.cfg.Docker.Template)
	if tpl == "" {
		return nil
	}

	var dockerfile string
	switch tpl {
	case "linux-x64":
		dockerfile = dockerassets.LinuxX64Dockerfile
	case "linux-arm64":
		dockerfile = dockerassets.LinuxARM64Dockerfile
	default:
		return fmt.Errorf("unknown docker template %q (supported: linux-x64, linux-arm64)", tpl)
	}

	if err := os.MkdirAll(d.paths.BuildDir, 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(d.paths.BuildDir, "Dockerfile"), []byte(dockerfile), 0o644); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(d.paths.BuildDir, "entrypoint.sh"), []byte(dockerassets.EntrypointSh), 0o755); err != nil {
		return err
	}

	log.Printf("[docker:%s] building image %s (template=%s, runner=%s)...", d.cfg.Name, d.cfg.Docker.Image, tpl, d.cfg.RunnerVersion)
	cmd := exec.CommandContext(ctx, dockerBin, "build",
		"--build-arg", "RUNNER_VERSION="+d.cfg.RunnerVersion,
		"-t", d.cfg.Docker.Image,
		d.paths.BuildDir,
	)
	cmd.Env = env
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func (d *DockerBackend) RunJob(ctx context.Context, slot int, job github.QueuedJob, jitConfig string) error {
	env, pathVal, err := d.dockerEnv()
	if err != nil {
		return err
	}
	if err := d.ensureDaemon(ctx, env, pathVal); err != nil {
		return err
	}
	dockerBin := resolveBinInPath("docker", pathVal)

	cacheDir := d.paths.SlotCacheDir(slot)
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		return err
	}

	containerName := fmt.Sprintf("runnerkit-%s-s%d-j%d", d.cfg.Name, slot, job.ID)
	rmOld := exec.Command(dockerBin, "rm", "-f", containerName)
	rmOld.Env = env
	_ = rmOld.Run()

	args := []string{
		"run", "--rm", "--init",
		"--name", containerName,
		"-v", cacheDir + ":/cache",
		"-e", "RUNNER_JIT_CONFIG=" + jitConfig,
	}
	for k, v := range d.cfg.Docker.Env {
		args = append(args, "-e", k+"="+v)
	}
	args = append(args, d.cfg.Docker.ExtraArgs...)
	args = append(args, d.cfg.Docker.Image)

	cmd := exec.CommandContext(ctx, dockerBin, args...)
	cmd.Env = env
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	err = cmd.Run()
	if ctx.Err() != nil {
		killCmd := exec.Command(dockerBin, "rm", "-f", containerName)
		killCmd.Env = env
		_ = killCmd.Run()
	}
	return err
}

func (d *DockerBackend) Cleanup(ctx context.Context, purgeCache bool) error {
	env, pathVal, err := d.dockerEnv()
	if err != nil {
		return err
	}
	dockerBin := resolveBinInPath("docker", pathVal)
	prefix := fmt.Sprintf("runnerkit-%s-", d.cfg.Name)
	ps := exec.CommandContext(ctx, dockerBin, "ps", "-aq", "--filter", "name="+prefix)
	ps.Env = env
	if out, err := ps.Output(); err == nil {
		for _, id := range strings.Fields(string(out)) {
			rm := exec.CommandContext(ctx, dockerBin, "rm", "-f", id)
			rm.Env = env
			_ = rm.Run()
		}
	}
	if purgeCache && d.cfg.Docker.Template != "" {
		rmi := exec.CommandContext(ctx, dockerBin, "rmi", "-f", d.cfg.Docker.Image)
		rmi.Env = env
		_ = rmi.Run()
	}
	return nil
}

func setEnv(env []string, key, val string) []string {
	prefix := key + "="
	for i, e := range env {
		if strings.HasPrefix(e, prefix) {
			env[i] = prefix + val
			return env
		}
	}
	return append(env, prefix+val)
}
