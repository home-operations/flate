package orchestrator

import (
	"encoding/json"
	"maps"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	"github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	helmregistry "helm.sh/helm/v4/pkg/registry"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/helm"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func inlineChartFiles(t *testing.T) map[string]string {
	t.Helper()
	return map[string]string{
		"demo/Chart.yaml":               manifesttest.ChartMetadata("demo", "0.1.0"),
		"demo/templates/configmap.yaml": inlineChartTemplate("first"),
	}
}

func inlineChartTemplate(payload string) string {
	return manifesttest.YAML(manifesttest.ConfigMap("", "chart-output", map[string]string{
		"version": "{{ .Chart.Version }}", "release": "{{ .Release.Name }}", "payload": payload,
	}))
}

func inlineChartRepository(t *testing.T, remote string) (string, *helmv2.HelmRelease) {
	t.Helper()
	root := t.TempDir()
	owner := manifesttest.KustomizationFrom("flux-system", "apps", "./apps", manifesttest.GitSource("", "flux-system"))
	owner.Spec.Interval.Duration = 5 * time.Minute
	testutil.WriteFile(t, root, "cluster/apps.yaml", manifesttest.YAML(owner))
	chart := &helmv2.HelmChartTemplate{
		Kind: sourcev1.OCIRepositoryKind,
		ObjectMeta: &helmv2.HelmChartTemplateObjectMeta{
			Labels: map[string]string{"custom": "retained"}, Annotations: map[string]string{"custom": "retained"},
		},
		Spec: helmv2.HelmChartTemplateSpec{OCIRepositorySpec: sourcev1.OCIRepositorySpec{
			Interval: &metav1.Duration{Duration: time.Minute}, URL: remote, Insecure: true,
			Reference: &sourcev1.OCIRepositoryRef{Tag: "0.1.0"},
		}},
	}
	return root, &helmv2.HelmRelease{Name: "demo", Namespace: "apps", Spec: helmv2.HelmReleaseSpec{
		Interval: owner.Spec.Interval, ReleaseName: "visible-release", TargetNamespace: "rendered", Chart: chart,
	}}
}

func TestRender_InlineOCIRegistryParity(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                                 string
		digest, extract, auth, disable, fail bool
	}{
		{name: "tag"},
		{name: "digest", digest: true},
		{name: "extract", extract: true},
		{name: "credentials", auth: true},
		{name: "tracking_disabled", disable: true},
		{name: "registry_failure", fail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testRenderInlineOCIRegistryParityCase(t, &tc)
		})
	}
}

func TestRenderTrees_InlineOCIIndependentGenerations(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name               string
		helm               uint64
		cache, acquisition manifest.WorkCounts
	}{
		{
			name: "tag",

			helm: 2,

			cache: manifest.WorkCounts{
				Attempts: 2,

				Completed: 2,
			},

			acquisition: manifest.WorkCounts{
				Attempts:        2,
				Completed:       2,
				RemoteTransfers: 2,
			},
		},

		{
			name: "digest",
			helm: 2,
			cache: manifest.WorkCounts{
				Attempts:  2,
				Completed: 2,
			},
			acquisition: manifest.WorkCounts{
				Attempts:        2,
				Completed:       2,
				RemoteTransfers: 2,
			},
		},

		{
			name: "failed_head",

			helm: 1,

			cache: manifest.WorkCounts{
				Attempts:  2,
				Completed: 1,
				Failures:  1,
			},

			acquisition: manifest.WorkCounts{
				Attempts: 2,

				Completed: 1,

				Failures: 1,

				RemoteTransfers: 1,
			},
		},

		{
			name: "url",
			helm: 1,
			cache: manifest.WorkCounts{
				Attempts:  2,
				Completed: 2,
			},
			acquisition: manifest.WorkCounts{
				Attempts:        2,
				Completed:       2,
				RemoteTransfers: 2,
			},
		},

		{
			name: "layer_selector",
			helm: 2,
			cache: manifest.WorkCounts{
				Attempts:  2,
				Completed: 2,
			},
			acquisition: manifest.WorkCounts{
				Attempts:        2,
				Completed:       2,
				RemoteTransfers: 2,
			},
		},

		{
			name: "metadata",

			helm: 1,

			cache: manifest.WorkCounts{
				Attempts:     2,
				Completed:    2,
				CacheService: 1,
			},

			acquisition: manifest.WorkCounts{
				Attempts: 1,

				Completed: 1,

				RemoteTransfers: 1,
			},
		},

		{
			name: "interval",

			helm: 1,

			cache: manifest.WorkCounts{
				Attempts:     2,
				Completed:    2,
				CacheService: 1,
			},

			acquisition: manifest.WorkCounts{
				Attempts: 1,

				Completed: 1,

				RemoteTransfers: 1,
			},
		},

		{
			name: "helm_chart",

			helm: 2,

			cache: manifest.WorkCounts{
				Attempts:  1,
				Completed: 1,
			},

			acquisition: manifest.WorkCounts{
				Attempts: 1,

				Completed: 1,

				RemoteTransfers: 1,
			},
		},

		{
			name: "chart_ref", helm: 1,
			cache:       manifest.WorkCounts{Attempts: 2, Completed: 2, CacheService: 1},
			acquisition: manifest.WorkCounts{Attempts: 1, Completed: 1, RemoteTransfers: 1},
		},

		{name: "no_op"},

		{name: "upstream"},
	} {
		t.Run(

			tc.name,

			func(t *testing.T) {
				t.Parallel()
				testRenderTreesInlineOCIIndependentGenerationsCase(t, &tc)
			},
		)
	}
}

func testRenderInlineOCIRegistryParityCase(t *testing.T, tc *struct {
	name                                 string
	digest, extract, auth, disable, fail bool
},
) {
	t.Helper()

	registry := testutil.NewChartRegistry(t, []map[string]string{inlineChartFiles(t)}, tc.auth)
	remote, err := url.Parse(registry.URL)
	assert.NoError(t, err)
	config := testutil.AnonymousRegistry(t, remote.Host)
	var selector *sourcev1.OCILayerSelector
	if tc.extract {
		selector = &sourcev1.OCILayerSelector{
			MediaType: helmregistry.ChartLayerMediaType, Operation: sourcev1.OCILayerExtract,
		}
	}
	if tc.fail {
		remote = remote.JoinPath("missing")
	}
	var expected []map[string]any
	for _, entry := range []string{"template", "chartRef"} {
		root, release := inlineChartRepository(t, remote.String())
		source := &release.Spec.Chart.Spec.OCIRepositorySpec
		resources := []string{"release.yaml"}
		if tc.digest {
			source.Reference = &sourcev1.OCIRepositoryRef{Digest: registry.Digest}
		}
		source.LayerSelector = selector
		if tc.auth {
			source.SecretRef = &meta.LocalObjectReference{Name: "pull"}
			creds := manifesttest.JSON(map[string]map[string]map[string]string{
				"auths": {remote.Host: {"username": "fixture", "password": "fixture-password"}},
			})
			secret := &corev1.Secret{
				Name: source.SecretRef.Name, Namespace: release.Namespace,
				StringData: map[string]string{corev1.DockerConfigJsonKey: string(creds.Raw)},
				Type:       corev1.SecretTypeDockerConfigJson,
			}
			resources = append(resources, "pull.yaml")
			testutil.WriteFile(t, root, "apps/pull.yaml", manifesttest.YAML(secret))
		}
		if entry == "chartRef" {
			writeInlineChartReference(t, root, "chart", release)
			resources = append(resources, "source.yaml")
		}
		testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources(resources...))
		testutil.WriteFile(t, root, "apps/release.yaml", manifesttest.YAML(release))
		cfg := Config{
			RegistryConfig: config,
			Concurrency:    2,
			CacheDir:       t.TempDir(),
			HelmOptions:    helm.Options{DisableChartDigestTracking: tc.disable},
			SourceRetry:    sourcecache.RetryConfig{Attempts: 1},
		}
		o, err := newTestOrchestrator(t, Tree{Path: filepath.Join(root, "cluster"), RepoRoot: root}, cfg)
		assert.NoError(t, err)
		result, renderErr := o.render(t.Context(), t)
		id := testutil.HelmReleaseID("apps", "demo")
		sourceID := manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindOCIRepository,
			Namespace: "apps",
			Name:      "apps-demo",
		}
		if entry == "chartRef" {
			sourceID.Name = "chart"
		}
		assert.FatalIf(
			t,
			o.store.ReportHidden(sourceID) != (entry == "template"),
			"%v",
			"source visibility lost publication provenance",
		)
		if tc.fail {
			assert.FatalIf(
				t,
				renderErr == nil || result.Failed[id].Status != store.StatusFailed,
				"registry failure lost release diagnostic: %v %+v",
				renderErr,
				result.Failed,
			)
			continue
		}
		assert.NoError(t, renderErr)
		docs := outputByParent(result.Manifests)[id]
		assert.FatalIf(t, len(docs) != 1, "chart output=%+v", docs)
		data := docs[0]["data"].(map[string]any)
		version := "0.1.0"
		if !tc.disable {
			version += "+" + strings.TrimPrefix(registry.Digest, "sha256:")[:12]
		}
		assert.Equal(t, data["version"], any(version))
		assert.Equal(t, data["release"], any("visible-release"))
		assert.Equal(t, data["payload"], any("first"))
		if entry == "template" {
			expected = docs
		} else {
			assert.Diff(t, docs, expected)
		}
		assert.FatalIf(
			t,
			len(o.store.ListObjects(manifest.SourceDomain, manifest.KindHelmChart)) != 0,
			"%v",
			"OCI render synthesized a HelmChart",
		)
	}
	assert.FatalIf(
		t,
		tc.auth && registry.Authenticated.Load() == 0,
		"%v",
		"inline credentials were not used by acquisition",
	)
}

func testRenderTreesInlineOCIIndependentGenerationsCase(t *testing.T, tc *struct {
	name               string
	helm               uint64
	cache, acquisition manifest.WorkCounts
},
) {
	t.Helper()

	mode := tc.name

	first := inlineChartFiles(t)
	second := maps.Clone(first)
	second["demo/templates/configmap.yaml"] = inlineChartTemplate("second")
	registry := testutil.NewChartRegistry(t, []map[string]string{first, second}, false)
	trees := inlineGenerationTrees(t, mode, registry)
	remote, err := url.Parse(registry.URL)
	assert.NoError(t, err)
	config := testutil.AnonymousRegistry(t, remote.Host)
	id := testutil.HelmReleaseID("apps", "demo")
	sourceID := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindOCIRepository,
		Namespace: "apps",
		Name:      "apps-demo",
	}
	var expected [2][]map[string]any
	for i, tree := range trees {
		if mode == "upstream" && i == 1 {
			registry.TagGeneration.Store(1)
		}
		tree.ID.Side = manifest.TreeHead
		full, err := renderTreesForTest(t.Context(), t,
			[]Tree{
				tree,
			},
			Config{
				RegistryConfig: config,
				RecordWork:     true,
				Concurrency:    2,
				CacheDir:       t.TempDir(),
				SourceRetry: sourcecache.RetryConfig{
					Attempts: 1,
				},
			},
		)
		assert.Equal(t, err != nil, mode == "failed_head" && i == 1)
		expected[i] = outputByParent(full[0].Result.Manifests)[id]
	}
	if mode == "upstream" {
		assert.Equal(t, expected[0][0]["data"].(map[string]any)["payload"], any("first"))
		assert.Equal(t, expected[1][0]["data"].(map[string]any)["payload"], any("second"))
	}
	assertions := inlineGenerationAssertions{
		mode:     mode,
		registry: registry,
		owner:    id,
		source:   sourceID,
		expected: expected,
	}
	var previous []byte
	for round := range 2 {
		requests := registry.Requests.Load()
		runs, err := renderTreesForTest(t.Context(), t,
			trees,
			Config{
				RegistryConfig: config,
				RecordWork:     true,
				Concurrency:    2,
				CacheDir:       t.TempDir(),
				SourceRetry: sourcecache.RetryConfig{
					Attempts: 1,
				},
			},
		)
		assert.FatalIf(t, (err != nil) != (mode == "failed_head"), "paired render error=%v", err)
		assert.Equal(t, len(runs), 2)
		var joint manifest.WorkSummary
		for i, run := range runs {
			joint = append(joint, run.Result.Work...)
			assertions.assertSide(t, &run, i)
		}
		switch mode {
		case "no_op", "upstream":
			assert.Equal(t, registry.Requests.Load(), requests)
		}
		assert.Equal(
			t,
			workCounts(joint, id, manifest.WorkHelm),
			manifest.WorkCounts{Attempts: tc.helm, Completed: tc.helm},
		)
		assertions.assertSourceWork(t, joint, &tc.cache, &tc.acquisition)
		body, err := json.Marshal(
			[][]manifest.DocumentBatch{runs[0].Result.Manifests, runs[1].Result.Manifests},
		)
		assert.NoError(t, err)
		if round != 0 {
			assert.Equal(t, string(body), string(previous))
		}
		previous = body
		if mode == "metadata" || mode == "interval" {
			assert.Diff(t, expected[0], expected[1])
		}
		assert.FatalIf(t, mode != "no_op" && mode != "upstream" &&
			runs[0].store.
				GetObject(sourceID) ==
				runs[1].store.
					GetObject(sourceID),
			"%v", "comparison sides shared a generated declaration")
	}
}

func writeInlineChartReference(t *testing.T, root, name string, release *helmv2.HelmRelease) {
	t.Helper()
	source := &sourcev1.OCIRepository{
		Name:      name,
		Namespace: release.Namespace,
		Spec:      release.Spec.Chart.Spec.OCIRepositorySpec,
	}
	if source.Spec.LayerSelector == nil {
		source.Spec.LayerSelector = &sourcev1.OCILayerSelector{
			MediaType: helmregistry.ChartLayerMediaType, Operation: sourcev1.OCILayerCopy,
		}
	}
	testutil.WriteFile(t, root, "apps/source.yaml", manifesttest.YAML(source))
	release.Spec.Chart = nil
	release.Spec.ChartRef = &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: source.Name}
}

func inlineGenerationTrees(t *testing.T, mode string, registry *testutil.ChartRegistry) []Tree {
	t.Helper()
	trees := make([]Tree, 0, 2)
	for i, side := range []manifest.TreeSide{manifest.TreeBase, manifest.TreeHead} {
		root, release := inlineChartRepository(t, registry.URL)
		sibling := release.DeepCopy()
		sibling.Name, sibling.Spec.ReleaseName = "sibling", "unchanged"
		testutil.WriteFile(t, root, "cluster/sibling.yaml", manifesttest.YAML(sibling))
		chart := release.Spec.Chart
		source := &chart.Spec.OCIRepositorySpec
		files := []string{"release.yaml"}
		switch mode {
		case "tag":
			source.Reference.Tag = []string{"0.1.0", "next"}[i]
		case "digest":
			source.Reference = &sourcev1.OCIRepositoryRef{Digest: registry.Digests[i]}
		case "layer_selector":
			source.LayerSelector = &sourcev1.OCILayerSelector{
				MediaType: helmregistry.ChartLayerMediaType,
				Operation: []string{sourcev1.OCILayerCopy, sourcev1.OCILayerExtract}[i],
			}
		case "helm_chart":
			repo := &sourcev1.HelmRepository{
				Name: "repository", Namespace: release.Namespace,
				Spec: sourcev1.HelmRepositorySpec{
					Insecure: true, Type: sourcev1.HelmRepositoryTypeOCI,
					URL: strings.TrimSuffix(registry.URL, "/"+release.Name),
				},
			}
			testutil.WriteFile(t, root, "apps/source.yaml", manifesttest.YAML(repo))
			files = append(files, "source.yaml")
			if side == manifest.TreeBase {
				chart.Kind = sourcev1.HelmChartKind
				chart.Spec = helmv2.HelmChartTemplateSpec{
					Chart:    release.Name,
					Version:  source.Reference.Tag,
					Interval: source.Interval,
					SourceRef: &helmv2.CrossNamespaceObjectReference{
						Kind: sourcev1.HelmRepositoryKind,
						Name: repo.Name,
					},
				}
			}
		}
		if side == manifest.TreeHead {
			switch mode {
			case "failed_head":
				source.Reference.Tag = "missing"
			case "url":
				source.URL += "-other"
			case "metadata":
				chart.ObjectMeta.Labels["custom"] = "changed"
			case "interval":
				source.Interval.Duration = 2 * time.Minute
			case "chart_ref":
				writeInlineChartReference(t, root, "chart", release)
				files = append(files, "source.yaml")
			}
		}
		testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources(files...))
		testutil.WriteFile(t, root, "apps/release.yaml", manifesttest.YAML(release))
		trees = append(trees, Tree{
			ID:   manifest.TreeID{Cluster: ".", Side: side},
			Path: filepath.Join(root, "cluster"), RepoRoot: root,
		})
	}
	return trees
}

type inlineGenerationAssertions struct {
	mode          string
	registry      *testutil.ChartRegistry
	owner, source manifest.NamedResource
	expected      [2][]map[string]any
}

func (f *inlineGenerationAssertions) assertSourceWork(
	t *testing.T,
	summary manifest.WorkSummary,
	wantCache, wantAcquisition *manifest.WorkCounts,
) {
	t.Helper()
	sources := []manifest.NamedResource{f.source}
	if f.mode == "chart_ref" {
		reference := f.source
		reference.Name = "chart"
		sources = append(sources, reference)
	}
	var cached, acquired manifest.WorkCounts
	for _, source := range sources {
		lookup := workCounts(summary, source, manifest.WorkCache)
		acquisition := workCounts(summary, source, manifest.WorkAcquisition)
		cached.Add(&lookup)
		acquired.Add(&acquisition)
		if f.mode != "chart_ref" {
			continue
		}
		// Both owners share one content key, so the first caller owns the acquisition.
		if acquisition.Attempts == 0 {
			assert.Equal(t, acquisition, manifest.WorkCounts{})
			assert.Equal(t, lookup, manifest.WorkCounts{Attempts: 1, Completed: 1, CacheService: 1})
		} else {
			assert.Equal(t, acquisition, manifest.WorkCounts{Attempts: 1, Completed: 1, RemoteTransfers: 1})
			assert.Equal(t, lookup, manifest.WorkCounts{Attempts: 1, Completed: 1})
		}
	}
	assert.Equal(t, cached, *wantCache)
	assert.Equal(t, acquired, *wantAcquisition)
}

func (f *inlineGenerationAssertions) assertSide(t *testing.T, run *Rendered, i int) {
	t.Helper()
	mode, registry, id, sourceID, expected := f.mode, f.registry, f.owner, f.source, f.expected

	assert.Equal(t, run.selection.Snapshot().Reconcile(id), mode != "no_op" && mode != "upstream")
	assert.FatalIf(
		t,
		run.selection.Snapshot().Reconcile(testutil.HelmReleaseID("apps", "sibling")),
		"%v",
		"template declaration selected unchanged sibling",
	)
	if mode == "no_op" || mode == "upstream" {
		f.assertSkipped(t, run)
		return
	}
	currentSource := sourceID
	if mode == "helm_chart" && i == 0 {
		currentSource.Kind = manifest.KindHelmChart
	}
	if mode == "chart_ref" && i == 1 {
		currentSource.Name = "chart"
	}
	source := run.store.GetObject(currentSource)
	assert.FatalIf(
		t,
		source == nil || run.store.ReportHidden(currentSource) != (mode != "chart_ref" || i != 1),
		"%v",
		"side lost generated declaration or provenance",
	)
	if mode == "failed_head" && i == 1 {
		assert.FatalIf(
			t,
			run.Err == nil || run.Result.Failed[id].Status != store.StatusFailed,
			"%v",
			"head failure did not remain side-local",
		)
		return
	}
	assert.NoError(t, run.Err)
	content := 0
	if mode == "tag" || mode == "digest" {
		content = i
	}
	artifact, ok := run.store.GetArtifact(currentSource, store.ArtifactContent).(*store.SourceArtifact)
	assert.FatalIf(t, !ok ||
		currentSource.Kind == manifest.KindOCIRepository &&
			artifact.Digest != registry.Digests[content], "side %d borrowed another generation: %+v", i, artifact)
	docs := outputByParent(run.Result.Manifests)[id]
	assert.FatalIf(t, len(docs) != 1, "side %d output=%v", i, docs)
	data := docs[0]["data"].(map[string]any)
	assert.Equal(t, data["payload"], any([]string{"first", "second"}[content]))
	version := "0.1.0"
	if currentSource.Kind == manifest.KindOCIRepository {
		version += "+" + strings.TrimPrefix(registry.Digests[content], "sha256:")[:12]
	}
	assert.Equal(t, data["version"], any(version))
	assert.Diff(t, docs, expected[i])
	f.assertRecords(t, run, currentSource)
	assert.Equal(
		t,
		workCounts(
			run.Result.Work,
			testutil.HelmReleaseID(
				"apps",
				"sibling",
			),
			manifest.WorkHelm,
		),
		manifest.WorkCounts{},
	)
}

func (f *inlineGenerationAssertions) assertRecords(t *testing.T, run *Rendered, currentSource manifest.NamedResource) {
	t.Helper()
	id := f.owner
	for recordIndex := range run.Result.Work {
		record := &run.Result.Work[recordIndex]
		assert.Equal(t, record.Key.Tree, run.ID)
		if f.mode == "chart_ref" && record.Key.Owner == currentSource &&
			(record.Key.Phase == manifest.WorkCache || record.Key.Phase == manifest.WorkAcquisition) {
			assert.Equal(t, record.Key.Source, currentSource)
			assert.Equal(t, record.Key.Input != "", true)
		}
		if record.Key.Phase == manifest.WorkHelm ||
			record.Key.Phase == manifest.WorkChartDecode ||
			record.Key.Phase == manifest.WorkPostRender {
			assert.Equal(t, record.Key.Owner, id)
			assert.Equal(t, record.Key.Source, currentSource)
			assert.Equal(t, record.Key.Input != "", true)
		}
	}
}

func (f *inlineGenerationAssertions) assertSkipped(t *testing.T, run *Rendered) {
	t.Helper()
	id := f.owner

	assert.FatalIf(t, len(outputByParent(run.Result.Manifests)[id]) != 0 ||
		run.store.GetObject(f.source) != nil, "%v", "unchanged template published generated or rendered output")
	for _, phase := range []manifest.WorkPhase{
		manifest.WorkHelm,
		manifest.WorkPostRender,
		manifest.WorkChartDecode,
		manifest.WorkIndexDecode,
		manifest.WorkEvaluation,
	} {
		assert.Diff(t, witnessWork(run.Result.Work, phase), map[manifest.NamedResource]uint64{})
	}
	for recordIndex := range run.Result.Work {
		record := &run.Result.Work[recordIndex]
		assert.Equal(t, record.Counts.RemoteTransfers, uint64(0))
	}
}
