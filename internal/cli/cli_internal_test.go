package cli

import (
	"bytes"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

type cliResult struct {
	stdout, stderr string
	code           int
}

func runCLI(t *testing.T, args ...string) cliResult {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := Run(args, &stdout, &stderr, RunConfig{})
	return cliResult{stdout: stdout.String(), stderr: stderr.String(), code: code}
}

func writeFixture(t *testing.T) string {
	t.Helper()
	k8s := filepath.Join(t.TempDir(), "kubernetes")
	owner := manifesttest.KustomizationFrom(
		"flux-system",
		"apps",
		"./apps",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	owner.Labels = map[string]string{"app.kubernetes.io/name": "apps"}
	owner.Spec.Interval.Duration = 10 * time.Minute
	testutil.WriteFile(t, k8s, "flux/cluster.yaml", manifesttest.Manifests(owner))
	testutil.WriteFile(t, k8s, "apps/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteFile(t, k8s, "apps/cm.yaml", manifesttest.Manifests(
		manifesttest.ConfigMap("apps", "hello", map[string]string{"greeting": "hi"}),
	))
	return k8s
}

func writeMultiNamespaceFixture(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	k8s := filepath.Join(root, "kubernetes")
	testutil.WriteFile(t, k8s, "kustomization.yaml", manifesttest.Resources("flux/apps-a.yaml", "flux/apps-b.yaml"))
	for _, tc := range []struct {
		name      string
		namespace string
		path      string
	}{
		{name: "apps-a", namespace: "alpha", path: "apps-a"},
		{name: "apps-b", namespace: "beta", path: "apps-b"},
	} {
		appKS := manifesttest.KustomizationFrom(
			tc.namespace,
			tc.name,
			"./"+tc.path,
			manifesttest.GitSource("flux-system", "flux-system"),
		)
		appKS.Spec.Interval.Duration = 10 * time.Minute
		testutil.WriteFileAt(
			t,
			filepath.Join(k8s, "flux", tc.name+".yaml"),
			manifesttest.Manifests(appKS),
		)
		testutil.WriteFileAt(t, filepath.Join(k8s, tc.path, "kustomization.yaml"), manifesttest.Resources("cm.yaml"))
		testutil.WriteFile(t, k8s, tc.path+"/cm.yaml", manifesttest.Manifests(
			manifesttest.ConfigMap(tc.namespace, tc.name, map[string]string{"greeting": "hi"}),
		))
	}
	return k8s
}

func writePermittedMissingSecretFixture(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	k8s := filepath.Join(root, "kubernetes")
	appsKS := manifesttest.KustomizationFrom(
		"flux-system",
		"apps",
		"./apps",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	appsKS.Spec.Interval.Duration = 10 * time.Minute
	appsKS.Spec.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "Secret", Name: "cluster-secrets"}},
	}
	testutil.WriteFileAt(
		t,
		filepath.Join(k8s, "flux", "cluster.yaml"),
		manifesttest.Manifests(appsKS),
	)
	testutil.WriteFileAt(
		t,
		filepath.Join(k8s, "apps", "kustomization.yaml"),
		manifesttest.Resources("cm.yaml"),
	)
	testutil.WriteFileAt(
		t,
		filepath.Join(k8s, "apps", "cm.yaml"),
		manifesttest.Manifests(manifesttest.ConfigMap("flux-system", "hello", map[string]string{"greeting": "hi"})),
	)
	return k8s
}

//nolint:paralleltest // CLI invocations call setLogLevel, which replaces slog.Default and log output.
func TestRun_TestAll_ReturnsStdoutWriteError(t *testing.T) {
	path := writePermittedMissingSecretFixture(t)
	want := errors.New("stdout closed")
	var stderr bytes.Buffer
	code := Run(
		[]string{"test", "all", "--path", path, "--allow-missing-kinds", "Secret"},
		failingWriter{err: want},
		&stderr,
		RunConfig{},
	)
	assert.FatalIf(t, code == 0, "%v", "expected non-zero for stdout write failure")
	assert.ErrorIf(
		t,
		!strings.Contains(stderr.String(), want.Error()),
		"stderr should include writer error %q: %q",
		want,
		stderr.String(),
	)
	assert.FatalIf(
		t,
		strings.Count(stderr.String(), "[UnresolvedSubstitution]") != 1,
		"stdout failure skipped warning report: %s",
		stderr.String(),
	)
}

//nolint:paralleltest // preservePersistenceNoticeState changes FLATE_* variables and restores shared CLI logging and persistence state.
func TestRun_RenderPersistenceNoticeInvocationScope(t *testing.T) {
	preservePersistenceNoticeState(t)
	current := writeFixture(t)
	orig := t.TempDir()
	testutil.CopyTree(t, current, orig)
	args := []string{
		"diff",
		"ks",
		"--path",
		current,
		"--path-orig",
		orig,
		"--cache-dir",
		t.TempDir(),
		"--concurrency",
		"2",
	}
	renderPersistenceDisabledReason = ""
	runCLIResult29 := runCLI(t, args...)
	stdout, stderr, code := runCLIResult29.stdout, runCLIResult29.stderr, runCLIResult29.code
	assert.FatalIf(t, code != 0, "identical-tree diff exited %d: %s", code, stderr)
	assert.ErrorIf(t, strings.Contains(stdout, "@@"), "identical tree should produce no hunks:\n%s", stdout)
	renderPersistenceDisabledReason = persistenceReason
	for range 2 {
		runCLIResult30 := runCLI(t, args...)
		got, gotErr, gotCode := runCLIResult30.stdout, runCLIResult30.stderr, runCLIResult30.code
		assert.Equal(t, gotCode, code)
		assert.Equal(t, got, stdout)
		assert.Equal(
			t,
			gotErr,
			strings.Replace(stderr, "warnings (2)\n", "warnings (3)\n    "+persistenceMessage+"\n", 1),
		)
	}
}
