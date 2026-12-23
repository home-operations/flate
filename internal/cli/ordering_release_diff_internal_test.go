package cli

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
)

//nolint:paralleltest // runCLI changes process-global logging.
func TestRun_DiffHelmReleaseFindsOrderingPrerequisite(t *testing.T) {
	root := t.TempDir()
	const source = "  sourceRef: {kind: GitRepository, name: flux-system, namespace: flux-system}\n"
	const release = "apiVersion: helm.toolkit.fluxcd.io/v2\nkind: HelmRelease\n"
	const chart = "  chart: {spec: {chart: charts/local, sourceRef: {kind: GitRepository, name: flux-system, namespace: flux-system}}}\n"
	const reader = release + "metadata: {name: reader}\nspec:\n" + chart +
		"  dependsOn: [{name: prerequisite}]\n  values: {greeting: before}\n"
	const readerPath = "work/reader/release.yaml"
	for name, content := range map[string]string{
		"cluster/apps.yaml":       testutil.KustomizationYAML("apps", "flux-system", "  path: ./apps\n"+source),
		"apps/kustomization.yaml": "resources: [reader.yaml, prerequisite.yaml, settings.yaml]\n",
		"apps/reader.yaml": testutil.KustomizationYAML("reader", "flux-system",
			"  path: ./work/reader\n  targetNamespace: default\n"+source+"  dependsOn: [{name: prerequisite}]\n"),
		"apps/prerequisite.yaml": testutil.KustomizationYAML("prerequisite", "flux-system",
			"  path: ./work/prerequisite\n  targetNamespace: default\n"+source+
				"  postBuild: {substituteFrom: [{kind: ConfigMap, name: settings}]}\n"),
		"apps/settings.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: settings, namespace: flux-system}\n" +
			"data: {RELEASE: prerequisite}\n",
		readerPath:                       reader,
		"work/prerequisite/release.yaml": release + "metadata: {name: '${RELEASE}'}\nspec:\n" + chart,
		"charts/local/Chart.yaml":        "apiVersion: v2\nname: local\nversion: 0.1.0\n",
		"charts/local/templates/map.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: {{ .Release.Name }}}\n" +
			"data: {greeting: {{ .Values.greeting | default \"prerequisite\" | quote }}}\n",
	} {
		testutil.WriteFile(t, root, name, content)
	}
	base := testutil.GitCommitAll(t, testutil.GitInit(t, root), "base", &git.CommitOptions{
		Author: &object.Signature{Name: "Fixture", Email: "fixture@example.test"},
	})
	testutil.WriteFile(t, root, readerPath, strings.Replace(reader, "greeting: before", "greeting: after", 1))

	result := runCLI(t, "diff", "hr", "--base", base.String(), "--path", filepath.Join(root, "cluster"),
		"--no-progress", "--concurrency", "2", "--cache-dir", "")
	assert.Equal(t, result.code, 0)
	assert.Equal(t, result.stderr, "")
	assert.Diff(t, result.stdout, "\ndata.greeting\n  ± value change\n    - before\n    + after\n\n")
}
