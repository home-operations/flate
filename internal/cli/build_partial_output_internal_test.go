package cli

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

//nolint:paralleltest // CLI invocations call setLogLevel, which replaces slog.Default and log output.
func TestRun_Build_PartialRenderAndDocumentWriteFailure(t *testing.T) {
	root := writeMultiNamespaceFixture(t)
	testutil.WriteFile(
		t,
		root,
		"apps-a/stray.yaml",
		manifesttest.Manifests(
			manifesttest.KustomizationFrom(
				"alpha",
				"stray",
				"./missing-stray",
				manifesttest.GitSource("flux-system", "flux-system"),
			),
		),
	)
	testutil.WriteFile(t, root, "apps-b/kustomization.yaml", manifesttest.Resources("missing.yaml"))
	args := []string{"build", "ks", "--path", root, "--cache-dir", t.TempDir(), "--concurrency", "2", "-o", "json"}
	cli := runCLI(t, args...)
	full, stderr, code := cli.stdout, cli.stderr, cli.code
	assert.Equal(t, code, 1)
	assert.FatalIf(
		t,
		!strings.Contains(stderr, "apps-b") || !strings.Contains(full, "apps-a"),
		"fixture did not preserve the healthy render: stdout=%s stderr=%s",
		full,
		stderr,
	)
	limit := len(full) - 1
	writeErr := errors.New("document write failed")
	writer := &outputFailWriter{remaining: limit, err: writeErr}
	var errOut bytes.Buffer
	cmd := New("test", RunConfig{})
	cmd.SetArgs(args)
	cmd.SetOut(writer)
	cmd.SetErr(&errOut)
	got := cmd.ExecuteContext(t.Context())
	{
		_, ok := errors.AsType[*selection.FailuresError](got)
		assert.FatalIf(t, !ok || !errors.Is(got, writeErr), "render or writer error lost: %v", got)
	}
	{
		_, ok := errors.AsType[reportedError](got)
		assert.FatalIf(t, !ok, "completed diagnostic was not marked reported: %v", got)
	}
	assert.Equal(t, writer.buf.String(), full[:limit])
	assert.Equal(t, strings.Count(errOut.String(), writeErr.Error()), 1)
	assert.Equal(t, strings.Count(errOut.String(), "[OrphanedResource]"), 0)
	writer = &outputFailWriter{remaining: limit, err: writeErr}
	errOut.Reset()
	assert.Equal(t, Run(args, writer, &errOut, RunConfig{}), 1)
	assert.Equal(t, writer.buf.String(), full[:limit])
	assert.Equal(t, strings.Count(errOut.String(), writeErr.Error()), 1)
	assert.Equal(t, strings.Count(errOut.String(), "[OrphanedResource]"), 0)
}
