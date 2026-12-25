package harness

import (
	"context"
	"log"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/cli"
	sourcegit "github.com/home-operations/flate/internal/engine/source/git"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

// cli.Run and SIGTERM MUST remain serial because they change process state.
func TestRunCLI_CancellationJoins(t *testing.T) {
	t.Setenv("FLATE_CACHE_DIR", t.TempDir())
	root := t.TempDir()
	source := manifesttest.GitRepository("apps", "remote", "git://cancellation.invalid/repo.git")
	source.Spec.Reference = &sourcev1.GitRepositoryRef{Branch: plumbing.Main.Short()}
	app := manifesttest.KustomizationFrom(
		source.Namespace,
		source.Name,
		"./work",
		manifesttest.GitSource("", source.Name),
	)
	testutil.WriteFile(t, root, "flux/kustomization.yaml", manifesttest.Resources("source.yaml", "app.yaml"))
	testutil.WriteFile(t, root, "flux/source.yaml", manifesttest.Manifests(source))
	testutil.WriteFile(t, root, "flux/app.yaml", manifesttest.Manifests(app))
	entered := make(chan context.Context, 1)
	routes := sourcegit.Transports{
		"git": func(ctx context.Context, _ sourcegit.TransportRequest) (sourcegit.Connection, error) {
			entered <- ctx
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	previous, writer := slog.Default(), log.Writer()
	defer func() { slog.SetDefault(previous); log.SetOutput(writer) }()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	joined := make(chan struct{})
	go func() {
		defer close(joined)
		select {
		case <-entered:
			cancel()
		case <-ctx.Done():
		}
	}()
	result, canceled := runCLI(ctx, t, []string{
		"build", "all", "--path", filepath.Join(root, "flux"),
		"--concurrency", "2", "--no-progress",
	}, cli.RunConfig{GitTransports: routes})
	cancel()
	<-joined
	assert.Equal(t, canceled, true)
	assert.Equal(t, result.Code, 1)
	assert.Equal(t, strings.Contains(result.Stderr, "context canceled"), true)
}

//nolint:paralleltest // CLI signals and logging change process state.
func TestRunCLI_ExpiredGuardRejectsCompletion(t *testing.T) {
	previous, writer := slog.Default(), log.Writer()
	defer func() { slog.SetDefault(previous); log.SetOutput(writer) }()
	ctx, cancel := context.WithDeadline(t.Context(), time.Time{})
	defer cancel()
	assert.Equal(t, ctx.Err(), context.DeadlineExceeded)
	result, canceled := runCLI(ctx, t, []string{"--help"}, cli.RunConfig{})
	assert.Equal(t, result.Code, 0)
	assert.Equal(t, canceled, true)
}
