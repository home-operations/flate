package cli

import (
	"path/filepath"
	"testing"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
)

//nolint:paralleltest // runCLI changes process-global logging.
func TestRun_HelmReleaseScopeIncludesGeneratedArtifact(t *testing.T) {
	root := t.TempDir()
	testutil.GitInit(t, root)
	const chart = "  chart: {spec: {chart: charts/local, sourceRef: {kind: GitRepository, name: flux-system, namespace: flux-system}}}\n"
	const release = "apiVersion: helm.toolkit.fluxcd.io/v2\nkind: HelmRelease\n"
	for name, content := range map[string]string{
		"kubernetes/apps/default/kustomization.yaml": "namespace: default\nresources: [./demo/ks.yaml, ./direct.yaml]\n",
		"kubernetes/apps/default/direct.yaml":        release + "metadata: {name: direct}\nspec:\n" + chart,
		"kubernetes/apps/default/demo/ks.yaml": testutil.KustomizationYAML("demo", "",
			"  path: ./kubernetes/apps/default/demo/app\n  targetNamespace: default\n"+
				"  sourceRef: {kind: ExternalArtifact, name: demo}\n"),
		"kubernetes/apps/default/demo/app/release.yaml":  release + "metadata: {name: demo}\nspec:\n" + chart,
		"kubernetes/apps/flux-system/kustomization.yaml": "namespace: flux-system\nresources: [./generator.yaml]\n",
		"kubernetes/apps/flux-system/generator.yaml": `apiVersion: source.extensions.fluxcd.io/v1beta1
kind: ArtifactGenerator
metadata: {name: apps}
spec:
  sources:
    - alias: repo
      kind: GitRepository
      name: flux-system
  pathPattern: "@repo/kubernetes/apps/{namespace}/{app}"
  artifacts:
    - name: "{app}"
      namespace: "{namespace}"
      originRevision: "@repo"
      copy:
        - from: "@repo/kubernetes/apps/{namespace}/{app}/**"
          to: "@artifact/kubernetes/apps/{namespace}/{app}/"
`,
		"charts/local/Chart.yaml":         "apiVersion: v2\nname: local\nversion: 0.1.0\n",
		"charts/local/templates/map.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: {{ .Release.Name }}}\n",
	} {
		testutil.WriteFile(t, root, name, content)
	}

	result := runCLI(t, "get", "hr", "--path", filepath.Join(root, "kubernetes", "apps"),
		"--no-progress", "--concurrency", "2", "--cache-dir", "")
	assert.Equal(t, result.code, 0)
	assert.Equal(t, result.stderr, "")
	assert.Diff(t, result.stdout, "NAMESPACE    NAME      CHART                                   VERSION    SOURCE\n"+
		"default      demo      flux-system-flux-system/charts/local    *          flux-system\n"+
		"default      direct    flux-system-flux-system/charts/local    *          flux-system\n")
}
