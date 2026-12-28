package backend

import (
	"context"
	"fmt"

	"github.com/xxnuo/RunnerKit/internal/config"
	"github.com/xxnuo/RunnerKit/internal/github"
)

type Backend interface {
	Prepare(ctx context.Context) error
	RunJob(ctx context.Context, slot int, job github.QueuedJob, jitConfig string) error
	Cleanup(ctx context.Context, purgeCache bool) error
}

func New(cfg *config.RunnerConfig, paths config.RunnerPaths) (Backend, error) {
	switch cfg.Backend {
	case config.BackendDocker:
		return &DockerBackend{cfg: cfg, paths: paths}, nil
	case config.BackendTart:
		return &TartBackend{cfg: cfg, paths: paths}, nil
	case config.BackendLocal:
		return &LocalBackend{cfg: cfg, paths: paths}, nil
	default:
		return nil, fmt.Errorf("unsupported backend: %s", cfg.Backend)
	}
}
