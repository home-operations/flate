package orchestrator

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6"
	gitconfig "github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing/object"
	"helm.sh/helm/v4/pkg/chart/common"
	chartv2 "helm.sh/helm/v4/pkg/chart/v2"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	"helm.sh/helm/v4/pkg/ignore"

	"github.com/home-operations/flate/internal/engine/baseline"
	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/engine/selection"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/networktest"

	"github.com/home-operations/flate/pkg/manifest"
)

const scopeOrigin = "https://example.test/cluster.git"

func TestRenderTrees_ScopeInputCorpus(t *testing.T) {
	t.Parallel()
	for _, name := range []string{
		"chart-input-template-committed",
		"chart-input-template-directories",
		"chart-input-template-added-directories",
		"chart-input-template-added-committed",
		"chart-input-template-deleted-directories",
		"chart-input-template-deleted-committed",
		"chart-input-default-values",
		"chart-input-packaged-subchart",
		"chart-input-root-chart",
		"chart-input-policy-admits-template",
		"chart-input-policy-removes-template",
		"chart-input-policy-created",
		"chart-input-policy-deleted",
		"chart-input-excluded-payload",
		"chart-input-unchanged",
		"chart-input-remote-chart-excludes-local-payload",
		"optional-changed-directory",
		"optional-changed-committed",
		"optional-sides-appear",
		"optional-sides-remove",
		"optional-sides-projected-appear",
		"optional-sides-projected-remove",
		"cross-source-optional-removal",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			snapshots := scopeInputPaths(t, name)
			paths, revision := snapshots.paths, snapshots.revision
			cache := cachetest.New(t, "", sourcecache.New)
			universal, want := scopeInputFullOracle(t, name, paths, cache)
			var resolved *baseline.Result
			var err error
			if revision != "" {
				resolved, err = baseline.AutoResolve(
					t.Context(),
					baseline.Config{
						Network: networktest.New(t),
						Path:    paths[1],
						Base:    revision,
						Cache:   cache,
					},
				)
			} else {
				resolved, err = baseline.ResolvePaths(t.Context(), paths[1], paths[0])
			}
			assert.NoError(t, err)
			var previous []byte
			for run := range 2 {
				trees := scopeInputTrees(resolved, []string{scopeOrigin})
				selected := testScopeInputRun(t, name, trees, cache)
				if strings.HasPrefix(name, "optional-changed-") {
					testScopeInputManifests(t, selected, universal)
				}
				got := scopeInputDiff(t, selected[0], selected[1], diff.FormatDiff)
				if !bytes.Equal(got, want) || run == 1 && !bytes.Equal(got, previous) {
					t.Fatalf(
						"scoped output differs from universal oracle: want %q, got %q, previous %q",
						want,
						got,
						previous,
					)
				}
				previous = slices.Clone(got)
			}
		})
	}
}

func scopeInputDiff(t *testing.T, before, after *selection.Result, format diff.Format) []byte {
	t.Helper()
	result, err := diff.Compare(
		[]diff.Group{{Orig: scopeInputSnapshot(before), Current: scopeInputSnapshot(after)}},
		diff.Options{Format: format},
	)
	assert.NoError(t, err)
	var buf bytes.Buffer
	assert.NoError(t, result.Write(&buf, nil))
	return buf.Bytes()
}

type scopeSnapshots struct {
	paths    [2]string
	revision string
}

func scopeInputPaths(t *testing.T, name string) scopeSnapshots {
	t.Helper()
	var s scopeSnapshots
	if name == "cross-source-optional-removal" {
		for side, root := range testutil.CrossSourceOptionalInputs(t) {
			s.paths[side] = filepath.Join(root, "flux")
		}
		return s
	}
	edit, chart := strings.CutPrefix(name, "chart-input-")
	committed := strings.HasSuffix(edit, "-committed")
	edit = strings.TrimSuffix(strings.TrimSuffix(edit, "-committed"), "-directories")
	for side := range s.paths {
		root := testutil.WriteTree(t, nil)
		repo := testutil.GitInit(t, root)
		_, err := repo.CreateRemote(&gitconfig.RemoteConfig{Name: "origin", URLs: []string{scopeOrigin}})
		assert.NoError(t, err)
		opts := &git.CommitOptions{Author: &object.Signature{Name: "fixture", Email: "fixture@example.test"}}
		s.paths[side] = filepath.Join(root, "flux")
		if chart && side == 1 && committed {
			writeScopeChart(t, root, edit, false)
			s.revision = testutil.GitCommitAll(t, repo, "base", opts).String()
		}
		if s.revision != "" && edit == "template-deleted" {
			wt, err := repo.Worktree()
			assert.NoError(t, err)
			_, err = wt.Remove("charts/demo/templates/extra.yaml")
			assert.NoError(t, err)
		}
		if chart {
			writeScopeChart(t, root, edit, side == 1)
		} else {
			present := (side == 1) != strings.HasSuffix(name, "remove")
			input := writeOptionalInput(t, root, strings.HasPrefix(name, "optional-sides-projected-"), present)
			if name == "optional-changed-committed" && present {
				s.revision = testutil.GitCommitAll(t, repo, "base", opts).String()
			}
			if input != "" {
				testutil.WriteFile(t, root, "flux/optional.yaml", input)
			}
		}
		testutil.GitCommitAll(t, repo, "checkout", opts)
	}
	return s
}

func writeScopeChart(t *testing.T, root, edit string, head bool) {
	t.Helper()
	source := manifest.BootstrapSourceID
	dir := "charts/demo"
	if edit == "root-chart" {
		dir = "."
	}
	if edit == "remote-chart-excludes-local-payload" {
		source = manifest.NamedResource{Kind: sourcev1.OCIRepositoryKind, Name: "remote"}
	}
	hr := testutil.HelmRelease("demo", "apps", dir, source)
	hr.Spec.Suspend = hr.Spec.ChartRef != nil
	other := manifesttest.Kustomization("flux-system", "unrelated", "./unrelated")
	testutil.WriteFile(t, root, "flux/kustomization.yaml", manifesttest.Resources("hr.yaml", "unrelated.yaml"))
	testutil.WriteFile(t, root, "flux/hr.yaml", manifesttest.YAML(hr))
	testutil.WriteFile(t, root, "flux/unrelated.yaml", manifesttest.YAML(other))
	testutil.WriteFile(t, root, "unrelated/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteFile(
		t,
		root,
		"unrelated/cm.yaml",
		manifesttest.YAML(manifesttest.ConfigMap("", other.Name, map[string]string{"value": "fixed"})),
	)
	write := func(file, content string) { testutil.WriteFile(t, root, filepath.Join(dir, file), content) }
	write(chartutil.ChartfileName, manifesttest.ChartMetadata(hr.Name, "1.0.0"))
	policy := ".git/\nflux/\nunrelated/\nexcluded/\n" + ignore.HelmIgnore + "\n"
	if strings.HasPrefix(edit, "policy-") && head == (edit == "policy-removes-template" || edit == "policy-created") {
		policy += "templates/cm.yaml\n"
	}
	if (edit != "policy-created" || head) && (edit != "policy-deleted" || !head) {
		write(ignore.HelmIgnore, policy)
	}
	before, after := "before", "after"
	value, unused, expression := before, before, "{{ .Values.value }}"
	if head {
		switch edit {
		case "default-values":
			value = after
		case "excluded-payload":
			unused = after
		case "template", "root-chart", "remote-chart-excludes-local-payload":
			expression = after
		}
	}
	write("excluded/unused", unused)
	write(chartutil.ValuesfileName, manifesttest.YAML(map[string]string{"value": value}))
	output := manifesttest.ConfigMap(hr.Namespace, "chart-input", map[string]string{"value": expression})
	if edit == "packaged-subchart" {
		output.Data["value"] = before
		if head {
			output.Data["value"] = after
		}
		archive := testutil.ArchiveChart(t, &chartv2.Chart{
			Metadata:  &chartv2.Metadata{APIVersion: chartv2.APIVersionV2, Name: "child", Version: "1.0.0"},
			Templates: []*common.File{{Name: "templates/cm.yaml", Data: []byte(manifesttest.YAML(output))}},
		})
		write(filepath.Join(chartutil.ChartsDir, archive.Name), string(archive.Data))
		return
	}
	write("templates/cm.yaml", manifesttest.YAML(output))
	if edit == "template-added" && head || edit == "template-deleted" && !head {
		output.Name += "-extra"
		write("templates/extra.yaml", manifesttest.YAML(output))
	}
}

func writeOptionalInput(t *testing.T, root string, projected, present bool) string {
	t.Helper()
	cluster := manifesttest.GitRepository("flux-system", "cluster", scopeOrigin)
	input := manifesttest.ConfigMap(cluster.Namespace, "optional", map[string]string{"VALUE": "available"})
	app := manifesttest.KustomizationFrom(
		cluster.Namespace,
		"app",
		"./apps/app",
		manifesttest.GitSource("", cluster.Name),
	)
	app.Spec.PostBuild = &kustomizev1.PostBuild{
		Substitute: map[string]string{"SENTINEL": "active"},
		SubstituteFrom: []kustomizev1.SubstituteReference{
			{Kind: manifest.KindConfigMap, Name: input.Name, Optional: true},
		},
	}
	output := manifesttest.ConfigMap(
		app.Namespace,
		"rendered",
		map[string]string{"sentinel": "${SENTINEL}", "value": "${VALUE:-fallback}"},
	)
	if projected {
		members := []string{"sentinel.yaml"}
		testutil.WriteFile(
			t,
			root,
			"inputs/sentinel.yaml",
			manifesttest.YAML(manifesttest.ConfigMap("", "input-sentinel", map[string]string{"value": "unchanged"})),
		)
		if present {
			members = append(members, "optional.yaml")
			testutil.WriteFile(t, root, "inputs/optional.yaml", manifesttest.YAML(input))
		}
		testutil.WriteFile(t, root, "inputs/kustomization.yaml", manifesttest.Resources(members...))
		provider := manifesttest.KustomizationFrom(
			cluster.Namespace,
			"inputs",
			"./inputs",
			manifesttest.GitSource(cluster.Namespace, cluster.Name),
		)
		provider.Spec.TargetNamespace = cluster.Namespace
		other := app.DeepCopy()
		other.Name, other.Namespace, other.Spec.Path = "other", "other", "./apps/other"
		other.Spec.SourceRef.Namespace = cluster.Namespace
		testutil.WriteFile(t, root, "flux/other.yaml", manifesttest.YAML(other))
		testutil.WriteFile(t, root, "apps/other/kustomization.yaml", manifesttest.Resources("output.yaml"))
		testutil.WriteFile(
			t,
			root,
			"apps/other/output.yaml",
			manifesttest.YAML(
				manifesttest.ConfigMap(
					other.Namespace,
					"unaffected",
					map[string]string{"value": output.Data["value"]},
				),
			),
		)
		app.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: provider.Name}}
		testutil.WriteFile(t, root, "flux/inputs.yaml", manifesttest.YAML(provider))
	}
	testutil.WriteFile(t, root, "flux/cluster.yaml", manifesttest.Manifests(cluster, app))
	testutil.WriteFile(t, root, "apps/app/kustomization.yaml", manifesttest.Resources("output.yaml"))
	testutil.WriteFile(t, root, "apps/app/output.yaml", manifesttest.YAML(output))
	if present && !projected {
		return manifesttest.YAML(input)
	}
	return ""
}

//nolint:nonamedreturns // gocritic requires names for these distinct oracle results.
func scopeInputFullOracle(
	t *testing.T,
	name string,
	paths [2]string,
	cache *sourcecache.Cache,
) (universal [2]*selection.Result, changes []byte) {
	t.Helper()
	roots := []manifest.NamedResource{
		testutil.KustomizationID("", ""), testutil.HelmReleaseID("", ""),
	}
	for side, path := range paths {
		runs, err := renderTreesForTest(t.Context(), t, []Tree{{
			Path: path, RepoRoot: filepath.Dir(path),
			SelfURLs: []string{scopeOrigin},
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
		}}, Config{Cache: cache, Concurrency: 2})
		assert.NoError(t, err)
		selected, failures := Select(runs, err, roots, nil)
		assert.NoError(t, failures.Selected)
		assert.NoError(t, failures.Remaining)
		assert.Equal(t, len(selected), 1)
		universal[side] = selected[0]
	}
	changes = scopeInputDiff(t, universal[0], universal[1], diff.FormatDiff)
	if strings.HasPrefix(name, "chart-input-") {
		testScopeChartOracle(t, name, universal, changes)
	} else {
		testScopeOptionalOracle(t, name, universal)
	}
	return universal, changes
}

func scopeInputTrees(resolved *baseline.Result, selfURLs []string) []Tree {
	return []Tree{
		{
			Path: resolved.BaseScanPath, RepoRoot: resolved.BaseInput.LocalPath,
			Input: resolved.BaseInput, BaseInput: resolved.Source, ExternalChanges: resolved.Changes,
			SelfURLs: selfURLs, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeBase},
		},
		{
			Path: resolved.ScanPath, RepoRoot: resolved.Source.LocalPath,
			Input: resolved.Source, BaseInput: resolved.BaseInput, ExternalChanges: resolved.Changes,
			SelfURLs: selfURLs, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
		},
	}
}

func testScopeInputRun(t *testing.T, name string, trees []Tree, cache *sourcecache.Cache) []*selection.Result {
	t.Helper()
	runs, err := renderTreesForTest(t.Context(), t, trees, Config{Cache: cache, Concurrency: 2, RecordWork: true})
	assert.NoError(t, err)
	selected, failures := Select(runs, err, []manifest.NamedResource{
		testutil.KustomizationID("", ""), testutil.HelmReleaseID("", ""),
	}, nil)
	assert.NoError(t, failures.Selected)
	assert.NoError(t, failures.Remaining)
	assert.Equal(t, len(selected), 2)
	for side, rendered := range runs {
		testScopeInputWork(t, name, side, rendered)
	}
	return selected
}

func testScopeInputManifests(t *testing.T, selected []*selection.Result, universal [2]*selection.Result) {
	t.Helper()
	for side := range selected {
		assert.Diff(t, outputByParent(selected[side].Manifests), outputByParent(universal[side].Manifests))
	}
}

func testScopeChartOracle(t *testing.T, name string, universal [2]*selection.Result, body []byte) {
	t.Helper()
	precision := slices.Contains([]string{
		"chart-input-excluded-payload", "chart-input-unchanged", "chart-input-remote-chart-excludes-local-payload",
	}, name)
	if (len(body) == 0) != precision {
		t.Fatalf("full chart oracle changed=%t, want %t: %s", len(body) != 0, !precision, body)
	}
	if strings.Contains(name, "template-added") || strings.Contains(name, "template-deleted") {
		testScopeChartLifecycle(t, name, universal)
	}
}

func testScopeChartLifecycle(t *testing.T, name string, universal [2]*selection.Result) {
	t.Helper()
	document := scopeInputDiff(t, universal[0], universal[1], diff.FormatJSON)
	var got struct {
		Changes []diff.Change `json:"changes"`
	}
	assert.NoError(t, json.Unmarshal(document, &got))
	if len(got.Changes) != 1 || got.Changes[0].Kind != manifest.KindConfigMap ||
		got.Changes[0].Name != "chart-input-extra" || got.Changes[0].Namespace != "apps" {
		t.Fatalf("template lifecycle changes another resource: %s", document)
	}
	want := diff.ChangeStatus("added")
	if strings.Contains(name, "template-deleted") {
		want = diff.StatusRemoved
	}
	assert.Equal(t, got.Changes[0].Status, want)
}

func testScopeOptionalOracle(t *testing.T, name string, universal [2]*selection.Result) {
	t.Helper()
	app := testutil.KustomizationID("flux-system", "app")
	for side, result := range universal {
		docs := outputByParent(result.Manifests)[app]
		if len(docs) != 1 {
			t.Fatalf("side %d full app output has %d documents", side, len(docs))
		}
		data, ok := docs[0]["data"].(map[string]any)
		if !ok || data["sentinel"] != "active" {
			t.Fatalf("side %d loses its substitution sentinel: %+v", side, docs)
		}
		present := side == 1
		if strings.HasSuffix(name, "remove") || name == "cross-source-optional-removal" {
			present = side == 0
		}
		value := "fallback"
		if present {
			value = "available"
		}
		assert.Equal(t, data["value"], any(value))
		if strings.HasPrefix(name, "optional-sides-projected-") || name == "cross-source-optional-removal" {
			testScopeOptionalProjection(t, result.Manifests, present)
		}
	}
}

func testScopeOptionalProjection(t *testing.T, batches []manifest.DocumentBatch, present bool) {
	t.Helper()
	input := false
	for _, batch := range batches {
		for _, document := range batch.Documents {
			input = input ||
				manifest.DocKind(document) == manifest.KindConfigMap &&
					manifest.DocMetadata(document).Name == "optional"
		}
	}
	assert.Equal(t, input, present)
}

func TestRenderTrees_CacheReuse(t *testing.T) {
	t.Parallel()
	for _, source := range []string{"implicit", "self"} {
		for _, state := range []string{"unchanged", "changed", "suspended-current", "suspended-orig"} {
			layouts := []string{"external"}
			if source == "self" && state == "changed" {
				layouts = append(layouts, "relative", "absolute")
			}
			for _, layout := range layouts {
				name := "cache-" + source + "-" + state + "-" + layout
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					testScopeInputCacheLifecycle(t, source, state, layout)
				})
			}
		}
	}
}

func testScopeInputCacheLifecycle(t *testing.T, source, state, layout string) {
	t.Helper()
	root := t.TempDir()
	repo := testutil.GitInit(t, root)
	const origin = "https://cluster.invalid/repo.git"
	_, err := repo.CreateRemote(&gitconfig.RemoteConfig{Name: "origin", URLs: []string{origin}})
	assert.NoError(t, err)
	ref := manifest.BootstrapSourceID
	files := []string{"owner.yaml"}
	if source == "self" {
		ref.Name = "cluster"
		files = append(files, "source.yaml")
		testutil.WriteFile(
			t,
			root,
			"flux/source.yaml",
			manifesttest.YAML(manifesttest.GitRepository(ref.Namespace, ref.Name, origin)),
		)
	}
	testutil.WriteFile(t, root, "flux/kustomization.yaml", manifesttest.Resources(files...))
	testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources("config.yaml"))
	owner := manifesttest.KustomizationFrom(
		ref.Namespace,
		"apps",
		"./apps",
		manifesttest.GitSource(ref.Namespace, ref.Name),
	)
	owner.Spec.Suspend = state == "suspended-orig"
	config := manifesttest.ConfigMap("apps", "settings", map[string]string{"value": "before"})
	testutil.WriteFile(t, root, "flux/owner.yaml", manifesttest.YAML(owner))
	testutil.WriteFile(t, root, "apps/config.yaml", manifesttest.YAML(config))
	base := testutil.GitCommitAll(t, repo, "base", &git.CommitOptions{
		Author: &object.Signature{Name: "fixture", Email: "fixture@example.test"},
	})
	switch state {
	case "changed":
		config.Data["value"] = "after"
		testutil.WriteFile(t, root, "apps/config.yaml", manifesttest.YAML(config))
	case "suspended-orig", "suspended-current":
		owner.Spec.Suspend = state == "suspended-current"
		testutil.WriteFile(t, root, "flux/owner.yaml", manifesttest.YAML(owner))
	}
	cachePath := filepath.Join(t.TempDir(), "cache")
	switch layout {
	case "relative":
		cachePath = filepath.Join(root, ".cache")
	case "absolute":
		cachePath = filepath.Join(root, ".absolute-cache")
	}
	_, err = os.Stat(cachePath)
	assert.Equal(t, os.IsNotExist(err), true)
	var prior []byte
	for run := range 2 {
		cache := cachetest.New(t, cachePath, sourcecache.New)
		resolved, err := baseline.AutoResolve(
			t.Context(),
			baseline.Config{
				Network: networktest.New(t),
				Path:    filepath.Join(root, "flux"),
				Base:    base.String(),
				Cache:   cache,
			},
		)
		assert.NoError(t, err)
		trees := scopeInputTrees(resolved, resolved.SelfURLs)
		rendered, renderErr := renderTreesForTest(t.Context(), t, trees, Config{Cache: cache, Concurrency: 2})
		assert.NoError(t, renderErr)
		selected, failures := Select(rendered, renderErr, []manifest.NamedResource{
			testutil.KustomizationID("", ""), testutil.HelmReleaseID("", ""),
		}, nil)
		assert.NoError(t, failures.Selected)
		assert.NoError(t, failures.Remaining)
		body := scopeInputDiff(t, selected[0], selected[1], diff.FormatDiff)
		assert.Equal(t, len(body) != 0, state != "unchanged")
		if run == 1 && !bytes.Equal(body, prior) {
			t.Fatalf("cache output changes after reuse: first %q, second %q", prior, body)
		}
		prior = slices.Clone(body)
		_, err = os.Stat(cachePath)
		assert.NoError(t, err)
	}
}

func scopeInputSnapshot(selected *selection.Result) diff.Snapshot {
	return diff.Snapshot{
		Subjects: selected.Subjects, Manifests: selected.Manifests,
		Bindings: selected.Bindings, Unavailable: selected.Unavailable,
	}
}

func testScopeInputWork(t *testing.T, name string, side int, rendered Rendered) {
	t.Helper()
	if strings.HasPrefix(name, "chart-input-") {
		if slices.Contains([]string{
			"chart-input-excluded-payload", "chart-input-unchanged", "chart-input-remote-chart-excludes-local-payload",
		}, name) {
			return
		}
		keep := selectionNamesForTest(rendered.selection, rendered.store, rendered.index)
		for _, id := range []manifest.NamedResource{
			testutil.HelmReleaseID("apps", "demo"),
			{Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "flux-system", Name: "flux-system"},
		} {
			if !slices.Contains(keep, id.String()) {
				t.Fatalf("side %d selected set omits %s: %v", side, id, keep)
			}
		}
		if slices.Contains(keep, testutil.KustomizationID("flux-system", "unrelated").String()) {
			t.Fatalf("side %d selects unrelated Kustomization: %v", side, keep)
		}
		return
	}
	keep := selectionNamesForTest(rendered.selection, rendered.store, rendered.index)
	if !slices.Contains(keep, testutil.KustomizationID("flux-system", "app").String()) {
		t.Fatalf("side %d omits optional-data consumer: %v", side, keep)
	}
	if strings.HasPrefix(name, "optional-changed-") {
		source := manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindGitRepository,
			Namespace: "flux-system",
			Name:      "cluster",
		}
		if !slices.Contains(keep, source.String()) {
			t.Fatalf("side %d omits the optional-data source: %v", side, keep)
		}
		app := testutil.KustomizationID("flux-system", "app")
		if got := outputByParent(rendered.Result.Manifests)[app]; len(got) != 1 ||
			got[0]["data"].(map[string]any)["value"] != []string{"fallback", "available"}[side] {
			t.Fatalf("side %d loses optional substitution output: %+v", side, got)
		}
	}
}
