package cli

import (
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
)

func newOwnedChartRegistry(t *testing.T, template string) *testutil.ChartRegistry {
	t.Helper()
	t.Setenv("DOCKER_CONFIG", t.TempDir())
	registry := testutil.NewChartRegistry(t, []map[string]string{{
		"demo/Chart.yaml":            "apiVersion: v2\nname: demo\nversion: 0.1.0\n",
		"demo/templates/object.yaml": template,
	}}, false)
	previous, ok := http.DefaultTransport.(*http.Transport)
	assert.FatalIf(t, !ok, "registry fixture requires a concrete HTTP transport")
	transport := previous.Clone()
	transport.DialTLSContext = registry.TLS.DialContext
	http.DefaultTransport = transport
	t.Cleanup(func() { http.DefaultTransport = previous })
	return registry
}

//nolint:paralleltest // The registry fixture replaces http.DefaultTransport and sets DOCKER_CONFIG.
func TestRun_DiffImages_OwnedOCIRepository(t *testing.T) {
	preservePersistenceNoticeState(t)
	registry := newOwnedChartRegistry(t, `apiVersion: apps/v1
kind: Deployment
metadata: {name: demo}
spec:
  selector: {matchLabels: {app: demo}}
  template:
    metadata: {labels: {app: demo}}
    spec:
      containers: [{name: demo, image: example.invalid/demo:0.1.0}]
`)

	root := t.TempDir()
	const apps = "manifests/apps/demo/ks.yaml"
	const children = `apiVersion: kustomize.toolkit.fluxcd.io/v1
kind: Kustomization
metadata: {name: backend}
spec:
  interval: 1h
  path: ./manifests/apps/demo/backend
  targetNamespace: demo
  prune: true
  sourceRef: {kind: GitRepository, name: flux-system, namespace: flux-system}
---
apiVersion: kustomize.toolkit.fluxcd.io/v1
kind: Kustomization
metadata: {name: frontend}
spec:
  interval: 1h
  path: ./manifests/apps/demo/frontend
  targetNamespace: demo
  prune: true
  sourceRef: {kind: GitRepository, name: flux-system, namespace: flux-system}
  dependsOn: [{name: backend}]
`
	testutil.WriteFile(t, root, apps, children)
	testutil.WriteFile(t, root, "manifests/cluster/ks.yaml", `apiVersion: kustomize.toolkit.fluxcd.io/v1
kind: Kustomization
metadata: {name: vars, namespace: flux-system}
spec:
  interval: 1h
  path: ./manifests/vars
  prune: true
  sourceRef: {kind: GitRepository, name: flux-system}
---
apiVersion: kustomize.toolkit.fluxcd.io/v1
kind: Kustomization
metadata: {name: apps, namespace: flux-system}
spec:
  interval: 1h
  path: ./manifests/apps
  prune: true
  sourceRef: {kind: GitRepository, name: flux-system}
  dependsOn: [{name: vars}]
  postBuild:
    substituteFrom: [{kind: ConfigMap, name: settings}]
  patches:
    - target: {group: kustomize.toolkit.fluxcd.io, kind: Kustomization}
      patch: |
        apiVersion: kustomize.toolkit.fluxcd.io/v1
        kind: Kustomization
        metadata: {name: unused, namespace: unused}
        spec:
          patches:
            - target: {group: helm.toolkit.fluxcd.io, kind: HelmRelease}
              patch: |
                apiVersion: helm.toolkit.fluxcd.io/v2
                kind: HelmRelease
                metadata: {name: unused}
                spec: {interval: 2h}
`)
	testutil.WriteFile(t, root, "manifests/vars/settings.yaml", `apiVersion: v1
kind: ConfigMap
metadata: {name: settings, namespace: flux-system}
data: {EXAMPLE: value}
`)
	testutil.WriteFile(t, root, "manifests/apps/demo/backend/config.yaml", `apiVersion: v1
kind: ConfigMap
metadata: {name: backend}
data: {example: x}
`)
	testutil.WriteFile(t, root, "manifests/apps/demo/frontend/source.yaml", `apiVersion: source.toolkit.fluxcd.io/v1
kind: OCIRepository
metadata: {name: frontend}
spec:
  interval: 1h
  url: `+registry.URL+`
  ref: {tag: 0.1.0}
  layerSelector: {mediaType: application/vnd.cncf.helm.chart.content.v1.tar+gzip, operation: copy}
`)
	testutil.WriteFile(t, root, "manifests/apps/demo/frontend/release.yaml", `apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata: {name: frontend}
spec:
  interval: 1h
  chartRef: {kind: OCIRepository, name: frontend}
`)
	const kustomization = "apiVersion: kustomize.config.k8s.io/v1beta1\nkind: Kustomization\n"
	testutil.WriteFile(t, root, "manifests/apps/kustomization.yaml", kustomization+"resources: [./demo]\n")
	testutil.WriteFile(t, root, "manifests/apps/demo/kustomization.yaml",
		kustomization+"resources: [./ks.yaml]\nnamespace: demo\n")
	testutil.WriteFile(t, root, "manifests/apps/demo/backend/kustomization.yaml",
		kustomization+"resources: [./config.yaml]\n")
	testutil.WriteFile(t, root, "manifests/apps/demo/frontend/kustomization.yaml",
		kustomization+"resources: [./release.yaml, ./source.yaml]\n")

	base := testutil.GitCommitAll(t, testutil.GitInit(t, root), "base", &git.CommitOptions{
		Author: &object.Signature{Name: "Fixture", Email: "fixture@example.test"},
	})
	testutil.WriteFile(t, root, apps, strings.Replace(children, "interval: 1h", "interval: 2h", 1))
	result := runCLI(t, "diff", "images", "--base", base.String(), "--path", filepath.Join(root, "manifests"),
		"--output", "json", "--no-progress", "--concurrency", "2", "--cache-dir", "")
	assert.ErrorIf(t, result.code != 0, "diff images exited %d:\n%s", result.code, result.stderr)
	assert.Equal(t, result.stdout, "[]\n")
	assert.Equal(t, result.stderr, "")
	assert.Equal(t, registry.Requests.Load() > 0, true)
}

// The settings come from Helm output. Only the upstream patch reveals its chart source during publication.
//
//nolint:paralleltest // The registry fixture replaces http.DefaultTransport and sets DOCKER_CONFIG.
func TestRun_ChangedOnlyKustomizationChainAdmitsChartSource(t *testing.T) {
	preservePersistenceNoticeState(t)
	registry := newOwnedChartRegistry(t, `apiVersion: v1
kind: ConfigMap
metadata: {name: {{ .Release.Name }}-settings}
data: {ENV: ok}
`)
	root := t.TempDir()
	const source = "  sourceRef: {kind: GitRepository, name: flux-system, namespace: flux-system}\n"
	const spec = source + "  wait: true\n  targetNamespace: apps\n"
	const release = "apiVersion: helm.toolkit.fluxcd.io/v2\nkind: HelmRelease\n"
	const chart = "spec:\n  chartRef: {kind: OCIRepository, name: shared}\n"
	const reader = release + "metadata: {name: reader}\n" + chart
	const repo = "apiVersion: source.toolkit.fluxcd.io/v1\nkind: OCIRepository\n"
	fetch := "spec:\n  url: " + registry.URL + "\n  ref: {tag: 0.1.0}\n" +
		"  layerSelector: {mediaType: application/vnd.cncf.helm.chart.content.v1.tar+gzip, operation: copy}\n"
	for name, content := range map[string]string{
		"cluster/apps.yaml":       testutil.KustomizationYAML("apps", "flux-system", source+"  path: ./apps\n"),
		"apps/kustomization.yaml": "resources: [reader.yaml, provider.yaml, upstream.yaml]\n",
		"apps/reader.yaml": testutil.KustomizationYAML("reader", "apps", spec+`  path: ./reader
  dependsOn: [{name: provider}]
  postBuild: {substituteFrom: [{kind: ConfigMap, name: provider-settings}]}
`),
		"apps/provider.yaml": testutil.KustomizationYAML("provider", "apps",
			spec+"  path: ./provider\n  dependsOn: [{name: upstream}]\n"),
		"apps/upstream.yaml": testutil.KustomizationYAML("upstream", "apps", spec+`  path: ./upstream
  patches:
    - target: {kind: HelmRelease}
      patch: |-
        - {op: replace, path: /spec/chartRef/name, value: upstream}
`),
		"reader/release.yaml":   reader,
		"provider/release.yaml": release + "metadata: {name: provider}\n" + chart,
		"provider/source.yaml":  repo + "metadata: {name: shared}\n" + fetch,
		"upstream/release.yaml": release + "metadata: {name: upstream}\n" + chart,
		"upstream/source.yaml":  repo + "metadata: {name: upstream}\n" + fetch,
	} {
		testutil.WriteFile(t, root, name, content)
	}
	base := testutil.GitCommitAll(t, testutil.GitInit(t, root), "base", &git.CommitOptions{
		Author: &object.Signature{Name: "Fixture", Email: "fixture@example.test"},
	})
	testutil.WriteFile(t, root, "reader/release.yaml", reader+"# changed\n")
	result := runCLI(t, "test", "all", "--base", base.String(), "--path", root,
		"--cache-dir", "", "--concurrency", "2", "--no-progress")
	assert.Equal(t, result.code, 0)
	assert.Equal(t, result.stderr, "")
	assert.Diff(t, testutil.NormalizeTestDuration(result.stdout), `
  ✓  Kustomization  apps/provider
  ✓  Kustomization  apps/reader
  ✓  Kustomization  apps/upstream
  ‒  HelmRelease    apps/reader  unchanged
  ✓  OCIRepository  apps/shared
  ✓  OCIRepository  apps/upstream

  ✓ 5 passed · 1 skipped   <DUR>
`)
}
