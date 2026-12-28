package scheduler

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/xxnuo/RunnerKit/internal/backend"
	"github.com/xxnuo/RunnerKit/internal/config"
	"github.com/xxnuo/RunnerKit/internal/github"
)

type Options struct {
	Once   bool
	DryRun bool
}

func Run(ctx context.Context, cfg *config.RunnerConfig, paths config.RunnerPaths, be backend.Backend, opts Options) error {
	gh, err := github.NewClient(ctx, cfg.Auth)
	if err != nil {
		return err
	}

	labels := cfg.NormalizedLabels()
	dedupe := github.NewDedupeTracker(5 * time.Minute)
	slots := make(chan int, cfg.Concurrency)
	for i := 0; i < cfg.Concurrency; i++ {
		slots <- i
	}

	var (
		repos           []string
		lastDiscover    time.Time
		lastTokenRefresh = time.Now()
		wg              sync.WaitGroup
	)

	pollInterval := time.Duration(cfg.PollIntervalSecs) * time.Second
	log.Printf("[runnerkit:%s] started (backend=%s, concurrency=%d, poll=%s, labels=%v)",
		cfg.Name, cfg.Backend, cfg.Concurrency, pollInterval, labels)

	for {
		if ctx.Err() != nil {
			break
		}

		if time.Since(lastTokenRefresh) > 30*time.Minute {
			if err := gh.RefreshToken(ctx); err != nil {
				log.Printf("[runnerkit:%s] token refresh warning: %v", cfg.Name, err)
			} else {
				lastTokenRefresh = time.Now()
			}
		}

		if len(repos) == 0 || time.Since(lastDiscover) >= 60*time.Second {
			discovered, err := gh.DiscoverRepos(ctx, cfg.Scope)
			if err != nil {
				log.Printf("[runnerkit:%s] repo discovery failed: %v", cfg.Name, err)
			} else {
				repos = discovered
				lastDiscover = time.Now()
				log.Printf("[runnerkit:%s] watching %d repositories", cfg.Name, len(repos))
			}
		}

		dispatchedAny := false
		for _, repo := range repos {
			if ctx.Err() != nil {
				break
			}
			// Skip polling while all slots are busy.
			if len(slots) == 0 {
				break
			}

			jobs, err := gh.ListQueuedJobsForRepo(ctx, repo)
			if err != nil {
				log.Printf("[runnerkit:%s] poll %s error: %v", cfg.Name, repo, err)
				continue
			}

			for _, job := range jobs {
				if !github.JobMatchesRunner(job.Labels, labels) {
					continue
				}
				if !dedupe.TryClaim(job.ID) {
					continue
				}

				if opts.DryRun {
					log.Printf("[runnerkit:%s] [dry-run] matched job #%d (%s) in %s labels=%v",
						cfg.Name, job.ID, job.Name, job.Repo, job.Labels)
					dedupe.Finish(job.ID)
					dispatchedAny = true
					continue
				}

				var slot int
				select {
				case slot = <-slots:
				default:
					dedupe.Finish(job.ID)
					continue
				}

				runnerName := fmt.Sprintf("rk-%s-s%d-%d", cfg.Name, slot, job.ID%100000)
				jit, err := gh.GenerateJITConfig(ctx, cfg.Scope, job.Repo, runnerName, labels, "_work")
				if err != nil {
					log.Printf("[runnerkit:%s] generate-jitconfig failed for %s#%d: %v", cfg.Name, job.Repo, job.ID, err)
					slots <- slot
					dedupe.Finish(job.ID)
					continue
				}

				dispatchedAny = true
				log.Printf("[runnerkit:%s] dispatching slot %d -> %s job #%d (%s)",
					cfg.Name, slot, job.Repo, job.ID, job.Name)

				wg.Add(1)
				go func(slot int, job github.QueuedJob, jit string) {
					defer wg.Done()
					defer func() {
						slots <- slot
						dedupe.Finish(job.ID)
					}()

					start := time.Now()
					if err := be.RunJob(ctx, slot, job, jit); err != nil {
						log.Printf("[runnerkit:%s] slot %d job #%d (%s) ended with error after %s: %v",
							cfg.Name, slot, job.ID, job.Repo, time.Since(start).Round(time.Second), err)
					} else {
						log.Printf("[runnerkit:%s] slot %d job #%d (%s) completed cleanly in %s",
							cfg.Name, slot, job.ID, job.Repo, time.Since(start).Round(time.Second))
					}
				}(slot, job, jit)

				if opts.Once {
					break
				}
			}
			if opts.Once && dispatchedAny {
				break
			}
		}

		if opts.Once {
			break
		}

		select {
		case <-ctx.Done():
		case <-time.After(pollInterval):
		}
	}

	log.Printf("[runnerkit:%s] shutting down, waiting for active jobs...", cfg.Name)
	wg.Wait()
	log.Printf("[runnerkit:%s] stopped", cfg.Name)
	return nil
}
