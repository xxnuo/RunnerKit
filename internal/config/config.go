package config

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
)

const DefaultRunnerVersion = "2.339.1"

type ScopeMode string

const (
	ScopeAll   ScopeMode = "all"
	ScopeRepos ScopeMode = "repos"
	ScopeOrg   ScopeMode = "org"
)

type ScopeConfig struct {
	Mode         ScopeMode `json:"mode"`
	RecentRepos  int       `json:"recent_repos"`
	IncludeOrgs  bool      `json:"include_orgs"`
	ExtraRepos   []string  `json:"extra_repos,omitempty"`
	ExcludeRepos []string  `json:"exclude_repos,omitempty"`
	Org          string    `json:"org,omitempty"`
}

type AuthConfig struct {
	GHCLI     bool   `json:"gh_cli"`
	TokenEnv  string `json:"token_env,omitempty"`
	TokenFile string `json:"token_file,omitempty"`
}

type DockerConfig struct {
	Image      string            `json:"image"`
	Template   string            `json:"template,omitempty"`
	DockerHost string            `json:"docker_host,omitempty"`
	OrbStack   bool              `json:"orbstack,omitempty"`
	ExtraArgs  []string          `json:"extra_args,omitempty"`
	Env        map[string]string `json:"env,omitempty"`
}

type TartConfig struct {
	BaseImage   string            `json:"base_image"`
	BaseVM      string            `json:"base_vm"`
	SSHUser     string            `json:"ssh_user"`
	SSHPassword string            `json:"ssh_password"`
	CPU         int               `json:"cpu,omitempty"`
	MemoryMB    int               `json:"memory_mb,omitempty"`
	Env         map[string]string `json:"env,omitempty"`
}

type LocalConfig struct {
	Env map[string]string `json:"env,omitempty"`
}

type BackendType string

const (
	BackendDocker BackendType = "docker"
	BackendTart   BackendType = "tart"
	BackendLocal  BackendType = "local"
)

type RunnerConfig struct {
	Name             string        `json:"name"`
	Labels           []string      `json:"labels"`
	Concurrency      int           `json:"concurrency"`
	PollIntervalSecs int           `json:"poll_interval_secs"`
	RunnerVersion    string        `json:"runner_version"`
	Scope            ScopeConfig   `json:"scope"`
	Auth             AuthConfig    `json:"auth"`
	Backend          BackendType   `json:"backend"`
	Docker           *DockerConfig `json:"docker,omitempty"`
	Tart             *TartConfig   `json:"tart,omitempty"`
	Local            *LocalConfig  `json:"local,omitempty"`
}

type RunnerPaths struct {
	Home         string
	Root         string
	ConfigFile   string
	CacheRoot    string
	WorkRoot     string
	BuildDir     string
	RunnerBinDir string
	LogFile      string
}

func DefaultHomeDir() (string, error) {
	if env := strings.TrimSpace(os.Getenv("RUNNERKIT_HOME")); env != "" {
		return env, nil
	}
	if runtime.GOOS == "windows" {
		return `C:\RunnerKit`, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("cannot determine home directory: %w", err)
	}
	return filepath.Join(home, ".runnerkit"), nil
}

func PathsForRunner(home, name string) RunnerPaths {
	root := filepath.Join(home, "runners", name)
	return RunnerPaths{
		Home:         home,
		Root:         root,
		ConfigFile:   filepath.Join(root, "config.json"),
		CacheRoot:    filepath.Join(root, "cache"),
		WorkRoot:     filepath.Join(root, "work"),
		BuildDir:     filepath.Join(root, "build"),
		RunnerBinDir: filepath.Join(root, "runner-bin"),
		LogFile:      filepath.Join(root, "runnerkit.log"),
	}
}

func (p RunnerPaths) SlotCacheDir(slot int) string {
	return filepath.Join(p.CacheRoot, fmt.Sprintf("slot-%d", slot))
}

func ValidateName(name string) error {
	if len(name) == 0 || len(name) > 48 {
		return fmt.Errorf("runner name must be 1..48 characters")
	}
	for _, r := range name {
		ok := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_'
		if !ok {
			return fmt.Errorf("runner name %q may only contain ASCII letters, digits, '-' and '_'", name)
		}
	}
	return nil
}

func (c *RunnerConfig) ApplyDefaults() {
	if c.Concurrency <= 0 {
		c.Concurrency = 1
	}
	if c.PollIntervalSecs <= 0 {
		c.PollIntervalSecs = 10
	}
	if c.RunnerVersion == "" {
		c.RunnerVersion = DefaultRunnerVersion
	}
	if c.Scope.Mode == "" {
		c.Scope.Mode = ScopeAll
	}
	if c.Scope.RecentRepos <= 0 {
		c.Scope.RecentRepos = 25
	}
	if c.Backend == BackendTart && c.Tart != nil {
		if c.Tart.SSHUser == "" {
			c.Tart.SSHUser = "admin"
		}
		if c.Tart.SSHPassword == "" {
			c.Tart.SSHPassword = "admin"
		}
	}
}

func (c *RunnerConfig) Validate() error {
	if err := ValidateName(c.Name); err != nil {
		return err
	}
	if c.Concurrency < 1 {
		return fmt.Errorf("concurrency must be >= 1")
	}
	switch c.Backend {
	case BackendDocker:
		if c.Docker == nil || c.Docker.Image == "" {
			return fmt.Errorf("docker.image is required for docker backend")
		}
	case BackendTart:
		if c.Tart == nil || c.Tart.BaseVM == "" {
			return fmt.Errorf("tart.base_vm is required for tart backend")
		}
	case BackendLocal:
		if c.Local == nil {
			c.Local = &LocalConfig{}
		}
	default:
		return fmt.Errorf("unsupported backend %q", c.Backend)
	}
	return nil
}

func (c *RunnerConfig) NormalizedLabels() []string {
	hasSelfHosted := false
	out := make([]string, 0, len(c.Labels)+1)
	seen := make(map[string]struct{}, len(c.Labels)+1)
	for _, raw := range c.Labels {
		l := strings.TrimSpace(raw)
		if l == "" {
			continue
		}
		lower := strings.ToLower(l)
		if lower == "self-hosted" {
			hasSelfHosted = true
		}
		if _, dup := seen[lower]; !dup {
			seen[lower] = struct{}{}
			out = append(out, l)
		}
	}
	if !hasSelfHosted {
		out = append([]string{"self-hosted"}, out...)
	}
	return out
}

func Load(path string) (*RunnerConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	var cfg RunnerConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func Save(path string, cfg *RunnerConfig) error {
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o600)
}

func ListConfiguredRunners(home string) ([]string, error) {
	dir := filepath.Join(home, "runners")
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		if _, err := os.Stat(filepath.Join(dir, e.Name(), "config.json")); err == nil {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	return names, nil
}
