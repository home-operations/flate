package cli

import (
	"testing"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
)

//nolint:paralleltest // cli.Run changes process-global logging.
func TestE2E_PatchedSelfSyncEntry(t *testing.T) {
	const origin = "https://example.invalid/fleet.git"
	const sourceRef = "  sourceRef: {kind: GitRepository, name: fluxcd-sync}\n"
	const entry = "resources: [fluxcd/ks.yaml, app/ks.yaml]\npatches:\n"
	const wantValidation = `
  ✓  Kustomization  flux-system/app
  ✓  Kustomization  flux-system/fluxcd
  ✓  Kustomization  flux-system/fluxcd-sync
  ✓  HelmRelease    flux-system/flux
  ✓  GitRepository  flux-system/fluxcd-sync

  ✓ 5 passed   <DUR>
`
	for _, tc := range []struct {
		name, patch, inline string
	}{
		{
			name: "source reference",
			patch: `- target: {group: kustomize.toolkit.fluxcd.io, version: v1, kind: Kustomization}
  patch: |
    apiVersion: kustomize.toolkit.fluxcd.io/v1
    kind: Kustomization
    metadata: {name: _}
    spec:
      sourceRef: {kind: GitRepository, name: fluxcd-sync}
`,
		},
		{
			name:   "application label",
			inline: sourceRef,
			patch: `- target: {kind: Kustomization, name: app}
  patch: |
    - op: add
      path: /metadata/labels
      value: {app: demo}
`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			repo := testutil.GitInit(t, root)
			_, err := repo.CreateRemote(&config.RemoteConfig{Name: "origin", URLs: []string{origin}})
			assert.NoError(t, err)
			for name, body := range map[string]string{
				"kustomization.yaml":        entry + tc.patch,
				"fluxcd/ks.yaml":            testutil.KustomizationYAML("fluxcd", "flux-system", "  interval: 10m\n  prune: true\n  path: ./fluxcd\n"+tc.inline),
				"app/ks.yaml":               testutil.KustomizationYAML("app", "flux-system", "  interval: 10m\n  prune: true\n  path: ./app\n"+tc.inline),
				"fluxcd/kustomization.yaml": "namespace: flux-system\nresources: [helmrelease.yaml]\n",
				"app/kustomization.yaml":    "namespace: default\nresources: [cm.yaml]\n",
				"chart/Chart.yaml":          "apiVersion: v2\nname: flux-instance\nversion: 0.1.0\n",
				"fluxcd/helmrelease.yaml": `apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata: {name: flux}
spec:
  interval: 5m
  chart:
    spec:
      chart: ./chart
      sourceRef: {kind: GitRepository, name: fluxcd-sync, namespace: flux-system}
`,
				"chart/templates/fluxinstance.yaml": `apiVersion: fluxcd.controlplane.io/v1
kind: FluxInstance
metadata: {name: flux, namespace: flux-system}
spec:
  distribution: {version: "2.x", registry: ghcr.io/fluxcd}
  sync: {kind: GitRepository, name: fluxcd-sync, url: ` + origin + `, ref: refs/heads/main, path: ./}
  kustomize:
    patches:
    - target: {kind: Kustomization, name: fluxcd-sync}
      patch: |
        - op: add
          path: /spec/retryInterval
          value: 1m
`,
			} {
				testutil.WriteFile(t, root, name, body)
			}
			const cm = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: demo}\ndata: {v: "
			testutil.WriteFile(t, root, "app/cm.yaml", cm+`"1"}`+"\n")
			base := testutil.GitCommitAll(t, repo, "base", &git.CommitOptions{
				Author: &object.Signature{Name: "Fixture", Email: "fixture@example.invalid"},
			})
			testutil.WriteFile(t, root, "app/cm.yaml", cm+`"2"}`+"\n")

			validation := runCLI(t, "test", "all", "--base", base.String(), "--path", root,
				"--concurrency", "2", "--cache-dir", "", "--no-progress")
			assert.ErrorIf(
				t,
				validation.code != 0,
				"test exit code %d:\n%s%s",
				validation.code,
				validation.stdout,
				validation.stderr,
			)
			assert.Diff(t, testutil.NormalizeTestDuration(validation.stdout), wantValidation)
			assert.Diff(t, validation.stderr, "")
			diff := runCLI(t, "diff", "all", "--base", base.String(), "--path", root,
				"--concurrency", "2", "--cache-dir", "", "--no-progress")
			assert.ErrorIf(t, diff.code != 0, "diff exit code %d:\n%s%s", diff.code, diff.stdout, diff.stderr)
			assert.Diff(t, diff.stdout, "\ndata.v  (v1/ConfigMap/default/demo)\n  ± value change\n    - 1\n    + 2\n\n")
			assert.Diff(t, diff.stderr, "")
		})
	}
}
