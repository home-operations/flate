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
func TestRun_ResourceSetUsesGeneratedArtifactInputs(t *testing.T) {
	root := t.TempDir()
	for file, content := range map[string]string{
		"entry/root.yaml":         testutil.KustomizationYAML("flux", "flux-system", "  path: ./flux\n  sourceRef: {kind: GitRepository, name: flux-system}\n"),
		"flux/kustomization.yaml": "resources: [generator.yaml, provider.yaml, set.yaml]\n",
		"flux/generator.yaml": `apiVersion: source.extensions.fluxcd.io/v1beta1
kind: ArtifactGenerator
metadata: {name: generator, namespace: flux-system}
spec:
  commonMetadata:
    labels: {role: app}
  sources: [{alias: repo, kind: GitRepository, name: flux-system}]
  pathPattern: "@repo/apps/{team}"
  artifacts:
    - name: "{team}-apps"
      inputsFrom: "@repo/apps/{team}/values.yaml"
      copy: [{from: "@repo/apps/{team}/**", to: "@artifact/"}]
`,
		"deploy/map.yaml":      "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: deployment}\ndata: {message: '${GREETING}'}\n",
		"apps/red/values.yaml": "greeting: before\nrole: ignored\n",
		"flux/provider.yaml": `apiVersion: fluxcd.controlplane.io/v1
kind: ResourceSetInputProvider
metadata: {name: apps, namespace: flux-system}
spec:
  type: ExternalArtifact
  selectors:
    - matchLabels: {role: app}
      matchExpressions: [{key: team, operator: Exists}]
  defaultValues: {greeting: ignored, suffix: local}
`,
		"flux/set.yaml": `apiVersion: fluxcd.controlplane.io/v1
kind: ResourceSet
metadata: {name: apps, namespace: flux-system}
spec:
  inputsFrom: [{kind: ResourceSetInputProvider, name: apps}]
  resources:
    - apiVersion: v1
      kind: ConfigMap
      metadata: {name: '<< inputs.name >>-<< inputs.suffix >>'}
      data: {message: '<< inputs.greeting >>-<< inputs.role >>-<< inputs.team >>'}
    - apiVersion: kustomize.toolkit.fluxcd.io/v1
      kind: Kustomization
      metadata: {name: '<< inputs.team >>', namespace: flux-system}
      spec:
        path: ./deploy
        sourceRef: {kind: GitRepository, name: flux-system}
        postBuild: {substitute: {GREETING: '<< inputs.greeting >>'}}
`,
	} {
		testutil.WriteFile(t, root, file, content)
	}
	base := testutil.GitCommitAll(
		t,
		testutil.GitInit(t, root),
		"base",
		&git.CommitOptions{Author: &object.Signature{Name: "fixture", Email: "fixture@example.test"}},
	)
	common := []string{"--path", filepath.Join(root, "entry"), "--no-progress", "--cache-dir", "", "--concurrency", "2"}
	build := runCLI(t, append([]string{"build", "all", "--only-kinds", "ConfigMap"}, common...)...)
	assert.Equal(t, build.stderr, "")
	assert.Equal(t, build.code, 0)
	assert.FatalIf(
		t,
		strings.Count(build.stdout, "name: red-apps-local") != 1 ||
			!strings.Contains(build.stdout, "message: before-app-red"),
		"generated inputs: %s",
		build.stdout,
	)
	testutil.WriteFile(t, root, "apps/red/values.yaml", "greeting: after\nrole: ignored\n")
	diff := runCLI(t, append([]string{"diff", "all", "--base", base.String()}, common...)...)
	assert.Equal(t, diff.stderr, "")
	assert.Equal(t, diff.code, 0)
	assert.FatalIf(
		t,
		!strings.Contains(diff.stdout, "    - before-app-red\n    + after-app-red\n"),
		"dependent ResourceSet diff: %s",
		diff.stdout,
	)
	changed := runCLI(
		t,
		append([]string{"build", "all", "--only-kinds", "ConfigMap", "--base", base.String()}, common...)...)
	assert.Equal(t, changed.stderr, "")
	assert.Equal(t, changed.code, 0)
	assert.FatalIf(
		t,
		!strings.Contains(changed.stdout, "message: after-app-red") ||
			!strings.Contains(changed.stdout, "message: after\n"),
		"changed outputs: %s",
		changed.stdout,
	)
}

//nolint:paralleltest // runCLI changes process-global logging.
func TestRun_ResourceSetNamespaceRelabel(t *testing.T) {
	root := t.TempDir()
	for _, path := range []string{"namespaces", "apps", "producer"} {
		testutil.WriteFile(t, root, "entry/"+path+".yaml", testutil.KustomizationYAML(path, "flux-system",
			"  path: ./"+path+"\n  sourceRef: {kind: GitRepository, name: flux-system}\n"))
	}
	const prod = ", labels: {env: prod}"
	testutil.WriteFile(
		t,
		root,
		"namespaces/blue.yaml",
		"apiVersion: v1\nkind: Namespace\nmetadata: {name: blue"+prod+"}\n",
	)
	for _, name := range []string{"red", "blue"} {
		testutil.WriteFile(t, root, "payload/"+name+"/value", name)
	}
	testutil.WriteFile(t, root, "producer/generator.yaml", `apiVersion: source.extensions.fluxcd.io/v1beta1
kind: ArtifactGenerator
metadata: {name: generator, namespace: flux-system}
spec:
  sources: [{alias: repo, kind: GitRepository, name: flux-system}]
  pathPattern: "@repo/payload/{team}"
  artifacts:
    - name: app
      namespace: "{team}"
      copy: [{from: "@repo/payload/{team}/**", to: "@artifact/"}]
`)
	testutil.WriteFile(t, root, "entry/generator.yaml", `apiVersion: source.extensions.fluxcd.io/v1beta1
kind: ArtifactGenerator
metadata: {name: fixed, namespace: flux-system}
spec:
  sources: [{alias: repo, kind: GitRepository, name: flux-system}]
  artifacts:
    - name: fixed
      namespace: blue
      copy: [{from: "@repo/bootstrap/**", to: "@artifact/"}]
`)
	testutil.WriteFile(t, root, "entry/consumer.yaml", testutil.KustomizationYAML("initial", "blue",
		"  path: ./\n  sourceRef: {kind: ExternalArtifact, name: fixed}\n"))
	testutil.WriteFile(
		t,
		root,
		"bootstrap/service.yaml",
		"apiVersion: v1\nkind: ServiceAccount\nmetadata: {name: fixture}\n",
	)
	testutil.WriteFile(t, root, "apps/set.yaml", `apiVersion: fluxcd.controlplane.io/v1
kind: ResourceSetInputProvider
metadata: {name: apps, namespace: flux-system}
spec:
  type: ExternalArtifact
  selectors:
    - namespaceSelector: {matchLabels: {env: prod}}
---
apiVersion: fluxcd.controlplane.io/v1
kind: ResourceSet
metadata: {name: apps, namespace: flux-system}
spec:
  inputsFrom: [{kind: ResourceSetInputProvider, name: apps}]
  resources:
    - apiVersion: v1
      kind: ConfigMap
      metadata: {name: 'cfg-<< inputs.name >>-<< inputs.namespace >>'}
`)
	repo := testutil.GitInit(t, root)
	args := []string{
		"build", "all", "--only-kinds", "ConfigMap", "--path", filepath.Join(root, "entry"),
		"--no-progress", "--cache-dir", "", "--concurrency", "2",
	}
	for _, tc := range []struct {
		name, before, after string
	}{
		{name: "removed", before: prod},
		{name: "added", after: prod},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writeRed := func(labels string) {
				testutil.WriteFile(
					t,
					root,
					"namespaces/red.yaml",
					"apiVersion: v1\nkind: Namespace\nmetadata: {name: red"+labels+"}\n",
				)
			}
			writeRed(tc.before)
			base := testutil.GitCommitAll(t, repo, "base",
				&git.CommitOptions{Author: &object.Signature{Name: "fixture", Email: "fixture@example.test"}})
			writeRed(tc.after)
			full := runCLI(t, args...)
			assert.Equal(t, full.stderr, "")
			assert.Equal(t, full.code, 0)
			assert.Equal(t, strings.Contains(full.stdout, "name: cfg-app-blue"), true)
			assert.Equal(t, strings.Contains(full.stdout, "name: cfg-fixed-blue"), true)
			assert.Equal(t, strings.Contains(full.stdout, "name: cfg-app-red"), tc.after == prod)
			changed := runCLI(t, append(args, "--base", base.String())...)
			assert.Equal(t, changed.stderr, "")
			assert.Equal(t, changed.code, 0)
			assert.Diff(t, changed.stdout, full.stdout)
		})
	}
}
