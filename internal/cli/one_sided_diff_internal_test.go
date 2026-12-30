package cli

import (
	"errors"
	"io"
	"testing"

	"github.com/spf13/cobra"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/cli/output"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

//nolint:paralleltest // runSelected sets the process-wide egress policy.
func TestRunDiffImages_SuppressionWriteError(t *testing.T) {
	current, original := testutil.TempDir(t), testutil.TempDir(t)
	source := manifest.BootstrapSourceID
	owner := manifesttest.KustomizationFrom(source.Namespace, "app", "./app", manifesttest.GitSource("", source.Name))
	for _, dir := range []string{original, current} {
		owner.Spec.Suspend = dir == current
		testutil.WriteFile(t, dir, "owner.yaml", manifesttest.YAML(owner))
		testutil.WriteFile(t, dir, "kustomization.yaml", manifesttest.Resources("owner.yaml"))
		testutil.WriteFile(t, dir, "app/kustomization.yaml", manifesttest.Resources("image.yaml"))
		pod := &corev1.Pod{Name: owner.Name, Namespace: owner.Namespace}
		pod.Spec.Containers = []corev1.Container{{Name: owner.Name, Image: "registry.invalid/app:v1"}}
		testutil.WriteFile(t, dir, "app/image.yaml", manifesttest.YAML(pod))
	}
	writer := &phaseFailWriter{
		token: string(manifest.WarnDiffSuppressed),
		err:   errors.New("image disclosure write failed"),
	}
	cmd := &cobra.Command{}
	cmd.SetContext(t.Context())
	cmd.SetOut(io.Discard)
	cmd.SetErr(writer)
	flags := commonFlags{path: current, pathOrig: original, concurrency: 2, output: string(output.FormatName)}
	err := runDiffImages(cmd, &flags, false)
	assert.FatalIf(
		t,
		!writer.failed || !errors.Is(err, writer.err),
		"suppression error: %v, diagnostics: %s",
		err,
		writer.String(),
	)
}
