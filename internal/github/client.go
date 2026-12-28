package github

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/xxnuo/RunnerKit/internal/config"
)

type QueuedJob struct {
	ID      int64
	RunID   int64
	Repo    string
	Name    string
	Labels  []string
	HTMLURL string
}

func ResolveToken(ctx context.Context, auth config.AuthConfig) (string, error) {
	if t := strings.TrimSpace(os.Getenv("RUNNERKIT_TOKEN")); t != "" {
		return t, nil
	}
	if auth.TokenEnv != "" {
		if t := strings.TrimSpace(os.Getenv(auth.TokenEnv)); t != "" {
			return t, nil
		}
	}
	if auth.TokenFile != "" {
		if data, err := os.ReadFile(auth.TokenFile); err == nil {
			if t := strings.TrimSpace(string(data)); t != "" {
				return t, nil
			}
		}
	}
	if auth.GHCLI {
		if t := tryGHAuthToken(ctx); t != "" {
			return t, nil
		}
	}
	for _, key := range []string{"GITHUB_TOKEN", "GH_TOKEN"} {
		if t := strings.TrimSpace(os.Getenv(key)); t != "" {
			return t, nil
		}
	}
	return "", fmt.Errorf("no GitHub token available: login with `gh auth login`, set RUNNERKIT_TOKEN / GITHUB_TOKEN, or set auth.token_file")
}

func tryGHAuthToken(ctx context.Context) string {
	var candidates []string
	switch runtime.GOOS {
	case "darwin":
		candidates = []string{"gh", "/opt/homebrew/bin/gh", "/usr/local/bin/gh"}
	case "windows":
		candidates = []string{"gh", `C:\Program Files\GitHub CLI\gh.exe`}
	default:
		candidates = []string{"gh", "/usr/bin/gh", "/usr/local/bin/gh"}
	}
	for _, bin := range candidates {
		cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		out, err := exec.CommandContext(cctx, bin, "auth", "token").Output()
		cancel()
		if err == nil {
			if t := strings.TrimSpace(string(out)); t != "" {
				return t
			}
		}
	}
	return ""
}

type Client struct {
	http  *http.Client
	auth  config.AuthConfig
	mu    sync.Mutex
	token string
	etags map[string]string
}

func NewClient(ctx context.Context, auth config.AuthConfig) (*Client, error) {
	token, err := ResolveToken(ctx, auth)
	if err != nil {
		return nil, err
	}
	return &Client{
		http:  &http.Client{Timeout: 25 * time.Second},
		auth:  auth,
		token: token,
		etags: make(map[string]string),
	}, nil
}

func (c *Client) RefreshToken(ctx context.Context) error {
	t, err := ResolveToken(ctx, c.auth)
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.token = t
	c.mu.Unlock()
	return nil
}

func (c *Client) getToken() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.token
}

func (c *Client) newRequest(ctx context.Context, method, url string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.getToken())
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	req.Header.Set("User-Agent", "RunnerKit/0.1")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return req, nil
}

func (c *Client) DiscoverRepos(ctx context.Context, scope config.ScopeConfig) ([]string, error) {
	excluded := make(map[string]struct{}, len(scope.ExcludeRepos))
	for _, r := range scope.ExcludeRepos {
		excluded[strings.ToLower(strings.TrimSpace(r))] = struct{}{}
	}
	seen := make(map[string]struct{})
	var out []string
	add := func(repo string) {
		repo = strings.TrimSpace(repo)
		if repo == "" {
			return
		}
		key := strings.ToLower(repo)
		if _, ex := excluded[key]; ex {
			return
		}
		if _, dup := seen[key]; dup {
			return
		}
		seen[key] = struct{}{}
		out = append(out, repo)
	}

	for _, r := range scope.ExtraRepos {
		add(r)
	}

	limit := scope.RecentRepos
	if limit < 1 {
		limit = 25
	}
	if limit > 100 {
		limit = 100
	}

	switch scope.Mode {
	case config.ScopeRepos:
		return out, nil
	case config.ScopeOrg:
		if scope.Org == "" {
			return nil, fmt.Errorf("scope.org is required when scope.mode == org")
		}
		url := fmt.Sprintf("https://api.github.com/orgs/%s/repos?sort=pushed&direction=desc&per_page=%d", scope.Org, limit)
		req, err := c.newRequest(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, err
		}
		resp, err := c.http.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 300 {
			return nil, fmt.Errorf("list org repos %s: HTTP %d", scope.Org, resp.StatusCode)
		}
		var items []struct {
			FullName string `json:"full_name"`
			Archived bool   `json:"archived"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&items); err != nil {
			return nil, err
		}
		for _, it := range items {
			if !it.Archived {
				add(it.FullName)
			}
		}
	default:
		aff := "[OWNER]"
		if scope.IncludeOrgs {
			aff = "[OWNER, ORGANIZATION_MEMBER]"
		}
		query := fmt.Sprintf(
			`query { viewer { repositories(first: %d, affiliations: %s, isArchived: false, orderBy: {field: PUSHED_AT, direction: DESC}) { nodes { nameWithOwner } } } }`,
			limit, aff,
		)
		payload, _ := json.Marshal(map[string]string{"query": query})
		req, err := c.newRequest(ctx, http.MethodPost, "https://api.github.com/graphql", bytes.NewReader(payload))
		if err != nil {
			return nil, err
		}
		resp, err := c.http.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 300 {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
			return nil, fmt.Errorf("GraphQL repo discovery failed (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(body)))
		}
		var gql struct {
			Data struct {
				Viewer struct {
					Repositories struct {
						Nodes []struct {
							NameWithOwner string `json:"nameWithOwner"`
						} `json:"nodes"`
					} `json:"repositories"`
				} `json:"viewer"`
			} `json:"data"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&gql); err != nil {
			return nil, err
		}
		for _, n := range gql.Data.Viewer.Repositories.Nodes {
			add(n.NameWithOwner)
		}
	}

	return out, nil
}

func (c *Client) ListQueuedJobsForRepo(ctx context.Context, repo string) ([]QueuedJob, error) {
	url := fmt.Sprintf("https://api.github.com/repos/%s/actions/runs?per_page=10", repo)
	req, err := c.newRequest(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	etag := c.etags[repo]
	c.mu.Unlock()
	if etag != "" {
		req.Header.Set("If-None-Match", etag)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotModified || resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusForbidden {
		return nil, nil
	}
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("list runs for %s: HTTP %d", repo, resp.StatusCode)
	}

	newETag := resp.Header.Get("ETag")

	var runsResp struct {
		WorkflowRuns []struct {
			ID     int64  `json:"id"`
			Status string `json:"status"`
		} `json:"workflow_runs"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&runsResp); err != nil {
		return nil, err
	}

	var activeRunIDs []int64
	for _, r := range runsResp.WorkflowRuns {
		switch strings.ToLower(r.Status) {
		case "queued", "in_progress", "waiting", "requested":
			activeRunIDs = append(activeRunIDs, r.ID)
		}
		if len(activeRunIDs) >= 5 {
			break
		}
	}

	c.mu.Lock()
	if len(activeRunIDs) == 0 && newETag != "" {
		c.etags[repo] = newETag
	} else {
		// While a run is active, skip ETag so newly queued matrix jobs are picked up promptly.
		delete(c.etags, repo)
	}
	c.mu.Unlock()

	if len(activeRunIDs) == 0 {
		return nil, nil
	}

	var queued []QueuedJob
	for _, runID := range activeRunIDs {
		jobsURL := fmt.Sprintf("https://api.github.com/repos/%s/actions/runs/%d/jobs?filter=latest&per_page=100", repo, runID)
		jreq, err := c.newRequest(ctx, http.MethodGet, jobsURL, nil)
		if err != nil {
			continue
		}
		jresp, err := c.http.Do(jreq)
		if err != nil {
			continue
		}
		var jobsBody struct {
			Jobs []struct {
				ID      int64    `json:"id"`
				Name    string   `json:"name"`
				Status  string   `json:"status"`
				Labels  []string `json:"labels"`
				HTMLURL string   `json:"html_url"`
			} `json:"jobs"`
		}
		if jresp.StatusCode == http.StatusOK {
			_ = json.NewDecoder(jresp.Body).Decode(&jobsBody)
		}
		jresp.Body.Close()

		for _, j := range jobsBody.Jobs {
			if strings.EqualFold(j.Status, "queued") {
				queued = append(queued, QueuedJob{
					ID:      j.ID,
					RunID:   runID,
					Repo:    repo,
					Name:    j.Name,
					Labels:  j.Labels,
					HTMLURL: j.HTMLURL,
				})
			}
		}
	}

	return queued, nil
}

func (c *Client) GenerateJITConfig(ctx context.Context, scope config.ScopeConfig, repo, runnerName string, labels []string, workFolder string) (string, error) {
	url := fmt.Sprintf("https://api.github.com/repos/%s/actions/runners/generate-jitconfig", repo)
	if scope.Mode == config.ScopeOrg && scope.Org != "" {
		url = fmt.Sprintf("https://api.github.com/orgs/%s/actions/runners/generate-jitconfig", scope.Org)
	}
	payload, _ := json.Marshal(map[string]any{
		"name":            runnerName,
		"runner_group_id": 1,
		"labels":          labels,
		"work_folder":     workFolder,
	})
	req, err := c.newRequest(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return "", fmt.Errorf("generate-jitconfig for %s failed (HTTP %d): %s", repo, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var out struct {
		EncodedJITConfig string `json:"encoded_jit_config"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", err
	}
	if out.EncodedJITConfig == "" {
		return "", fmt.Errorf("generate-jitconfig returned empty config")
	}
	return out.EncodedJITConfig, nil
}
