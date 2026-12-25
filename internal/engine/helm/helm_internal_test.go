package helm

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/runtime"

	corev1 "k8s.io/api/core/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	"helm.sh/helm/v4/pkg/chart/common"
	chart "helm.sh/helm/v4/pkg/chart/v2"
	release "helm.sh/helm/v4/pkg/release/v1"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestTemplate_LocalChart(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(
		t,
		dir,
		"mychart/Chart.yaml",
		manifesttest.YAML(
			chart.Metadata{APIVersion: chart.APIVersionV2, Name: "mychart", Version: "0.1.0", Description: "test"},
		),
	)
	testutil.WriteFile(t, dir, "mychart/values.yaml", manifesttest.YAML(map[string]string{"greeting": "hi"}))
	testutil.WriteFile(
		t,
		dir,
		"mychart/templates/configmap.yaml",
		manifesttest.YAML(
			manifesttest.ConfigMap(
				"",
				"{{ .Release.Name }}-cm",
				map[string]string{"greeting": "{{ .Values.greeting }}"},
			),
		),
	)

	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)
	cliSources := localChartResolver(t, "chart-repo", "flux-system", dir)

	hr := &manifest.HelmRelease{
		Name:      "demo",
		Namespace: "default",
		Chart: manifest.HelmChart{
			Name: "mychart",
			Source: manifest.NamedResource{
				Name:      "chart-repo",
				Namespace: "flux-system",
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindGitRepository,
			},
		},
	}

	out, _, err := testutil.RenderMaps(
		cli.Template(
			context.Background(),
			hr,
			map[string]any{"greeting": "hello"},
			RenderOptions{Options: Options{}, Sources: cliSources},
		),
	)
	assert.FatalIf(t, err != nil, "Template: %v", err)
	assert.ErrorIf(t, !hasRenderField(out, "name", "demo-cm"), "rendered output missing expected name: %s", out)
	assert.ErrorIf(t, !hasRenderField(out, "greeting", "hello"), "values not applied: %s", out)
}

func TestTemplate_DoesNotMutateInputValues(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(
		t,
		dir,
		"mychart/Chart.yaml",
		manifesttest.YAML(
			chart.Metadata{APIVersion: chart.APIVersionV2, Name: "mychart", Version: "0.1.0", Description: "t"},
		),
	)
	testutil.WriteFile(
		t,
		dir,
		"mychart/values.yaml",
		manifesttest.YAML(common.Values{"image": map[string]string{"tag": "default"}}),
	)
	testutil.WriteFile(
		t,
		dir,
		"mychart/first.yaml",
		manifesttest.YAML(
			common.Values{
				"image": map[string]string{"tag": "first", "repository": "file-repo", "pullPolicy": "Always"},
			},
		),
	)
	testutil.WriteFile(
		t,
		dir,
		"mychart/second.yaml",
		manifesttest.YAML(common.Values{"image": map[string]string{"tag": "second", "repository": "nginx-file"}}),
	)
	testutil.WriteFile(
		t,
		dir,
		"mychart/templates/cm.yaml",
		manifesttest.YAML(
			manifesttest.ConfigMap(
				"",
				"{{ .Release.Name }}-cm",
				map[string]string{
					"tag":        "{{ .Values.image.tag }}",
					"repository": "{{ .Values.image.repository }}",
					"pullPolicy": "{{ .Values.image.pullPolicy }}",
				},
			),
		),
	)

	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)
	cliSources := localChartResolver(t, "chart-repo", "flux-system", dir)

	hr := &manifest.HelmRelease{
		Name:      "demo",
		Namespace: "default",
		Chart: manifest.HelmChart{
			Name: "mychart",
			Source: manifest.NamedResource{
				Name:      "chart-repo",
				Namespace: "flux-system",
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindGitRepository,
			},
		},
	}
	vals := map[string]any{
		"image": map[string]any{"tag": "v1", "repository": "nginx"},
		"env":   []any{map[string]any{"name": "A", "value": "1"}},
	}
	hr.ChartValuesFiles = []string{"mychart/values.yaml", "mychart/first.yaml", "mychart/second.yaml"}
	snapshot := manifest.DeepCopyMap(vals)
	hrBefore := hr.Clone()
	canonical, err := loadDecodedChart(t.Context(), cli, hr, cliSources)
	assert.NoError(t, err)
	chartSnapshot := manifest.DeepCopyMap(canonical.chart.Values)
	start := make(chan struct{})
	var ready, done sync.WaitGroup
	outputs := make([][]map[string]any, 2)
	ready.Add(2)
	for i := range 2 {
		done.Go(func() {
			ready.Done()
			<-start
			var errResult error
			outputs[i], _, errResult = testutil.RenderMaps(
				cli.Template(t.Context(), hr, vals, RenderOptions{Options: Options{}, Sources: cliSources}),
			)
			assert.ErrorIf(t, errResult != nil, "%v", errResult)
		})
	}
	ready.Wait()
	close(start)
	done.Wait()
	assert.Diff(t, canonical.chart.Values, chartSnapshot)
	assert.Diff(t, vals, snapshot)
	assert.Diff(t, hr.HelmReleaseSpec, hrBefore.HelmReleaseSpec)
	assert.Equal(t, hr.Chart, hrBefore.Chart)
	assert.Diff(t, outputs[1], outputs[0])
	for _, want := range []string{"tag: v1", "repository: nginx", "pullPolicy: Always"} {
		key, value, _ := strings.Cut(want, ": ")
		if !hasRenderField(outputs[0], key, value) {
			t.Errorf("missing %q in render: %s", want, outputs[0])
		}
	}
	cachedBefore := make(map[string]map[string]any, len(cli.chartValuesCache))
	for key, value := range cli.chartValuesCache {
		cachedBefore[key] = manifest.DeepCopyMap(value.merged)
	}
	repeated, _, err := testutil.RenderMaps(
		cli.Template(t.Context(), hr, vals, RenderOptions{Options: Options{}, Sources: cliSources}),
	)
	assert.NoError(t, err)
	assert.Diff(t, repeated, outputs[0])
	assert.Equal(t, len(cli.chartValuesCache), len(cachedBefore))
	for key, before := range cachedBefore {
		assert.Diff(t, cli.chartValuesCache[key].merged, before)
	}
}

func helmChartFixture(t *testing.T) (*Client, Sources) {
	t.Helper()
	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)
	cliSources := localChartResolver(t, "chart-repo", "flux-system", helmChartDirectory(t))
	return cli, cliSources
}

func helmChartDirectory(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	testutil.WriteFile(
		t,
		dir,
		"mychart/Chart.yaml",
		manifesttest.YAML(
			chart.Metadata{APIVersion: chart.APIVersionV2, Name: "mychart", Version: "0.1.0", Description: "t"},
		),
	)
	testutil.WriteFile(t, dir, "mychart/templates/configmap.yaml",
		manifesttest.YAML(manifesttest.ConfigMap("", "{{ .Release.Name }}-cm", map[string]string{"k": "v"})))
	testutil.WriteFile(
		t,
		dir,
		"mychart/templates/pre-install-hook.yaml",
		manifesttest.YAML(
			&corev1.ConfigMap{
				Name:        "{{ .Release.Name }}-pre",
				Annotations: map[string]string{"helm.sh/hook": "pre-install"},
				Data:        map[string]string{"k": "v"},
			},
		),
	)
	testutil.WriteFile(
		t,
		dir,
		"mychart/templates/test-hook.yaml",
		manifesttest.YAML(
			&corev1.ConfigMap{
				Name:        "{{ .Release.Name }}-test",
				Annotations: map[string]string{"helm.sh/hook": "test"},
				Data:        map[string]string{"k": "v"},
			},
		),
	)

	return dir
}

// localChartResolver wires a *store.Store containing a single
// GitRepository with its on-disk artifact, then returns a
// StoreSourceResolver backed by it.
func localChartResolver(t *testing.T, name, namespace, dir string) Sources {
	t.Helper()
	st := store.New()
	gr := &manifest.GitRepository{Name: name, Namespace: namespace}
	st.AddObject(gr)
	st.SetArtifact(gr.Named(), &store.SourceArtifact{
		Kind: manifest.KindGitRepository, URL: "file://" + dir, FS: os.DirFS(dir), LocalPath: dir,
	})
	return NewSources(st, nil)
}

func newHR() *manifest.HelmRelease {
	return &manifest.HelmRelease{
		Name:      "demo",
		Namespace: "default",
		Chart: manifest.HelmChart{
			Name: "mychart",
			Source: manifest.NamedResource{
				Name:      "chart-repo",
				Namespace: "flux-system",
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindGitRepository,
			},
		},
	}
}

func TestTemplate_TestHooksSkippedByDefault(t *testing.T) {
	t.Parallel()
	cli, cliSources := helmChartFixture(t)
	hr := newHR()

	out, _, err := testutil.RenderMaps(
		cli.Template(context.Background(), hr, nil, RenderOptions{Options: Options{}, Sources: cliSources}),
	)
	assert.FatalIf(t, err != nil, "Template: %v", err)
	// pre-install hook should render; test hook should not when
	// spec.test.enable is unset (default behavior matches helm-controller).
	assert.ErrorIf(t, !hasRenderField(out, "name", "demo-pre"), "expected pre-install hook in output: %s", out)
	assert.ErrorIf(t, hasRenderField(out, "name", "demo-test"), "test hook should be skipped by default: %s", out)
}

func templateResources(t *testing.T, docs []map[string]any) []string {
	t.Helper()
	resources := make([]string, 0, len(docs))
	for _, doc := range docs {
		metadata := manifest.DocMetadata(doc)
		name := metadata.Name
		resources = append(resources, manifest.DocKind(doc)+"/"+name)
	}
	return resources
}

func TestTemplate_TestEnableIncludesTestHook(t *testing.T) {
	t.Parallel()
	cli, cliSources := helmChartFixture(t)
	for _, tc := range []struct {
		name string
		skip bool
		want []string
	}{
		{"enabled", false, []string{"ConfigMap/demo-cm", "ConfigMap/demo-pre", "ConfigMap/demo-test"}},
		{"explicit-skip", true, []string{"ConfigMap/demo-cm", "ConfigMap/demo-pre"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			hr := newHR()
			hr.Test = &helmv2.Test{Enable: true}
			out, _, err := testutil.RenderMaps(
				cli.Template(t.Context(), hr, nil, RenderOptions{SkipTests: tc.skip, Sources: cliSources}),
			)
			assert.NoError(t, err)
			assert.Diff(t, templateResources(t, out), tc.want)
		})
	}
}

func TestTemplate_ActionHookPolicy(t *testing.T) {
	t.Parallel()
	cli, cliSources := helmChartFixture(t)
	on, off := true, false
	for _, tc := range []struct {
		name             string
		install, upgrade *bool
		wantHook         bool
	}{
		{"both allow", &off, &off, true},
		{"upgrade disables", &off, &on, true},
		{"install disables", &on, &off, false},
		{"both disable", &on, &on, false},
		{"nil install", nil, &on, true},
		{"absent", nil, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			hr := newHR()
			if tc.install != nil {
				hr.Install = &helmv2.Install{DisableHooks: *tc.install}
			}
			if tc.upgrade != nil {
				hr.Upgrade = &helmv2.Upgrade{DisableHooks: *tc.upgrade}
			}
			out, _, err := testutil.RenderMaps(cli.Template(t.Context(), hr, nil, RenderOptions{Sources: cliSources}))
			assert.NoError(t, err)
			want := []string{"ConfigMap/demo-cm"}
			if tc.wantHook {
				want = append(want, "ConfigMap/demo-pre")
			}
			assert.Diff(t, templateResources(t, out), want)
		})
	}
}

func TestReleaseManifest_HookSeparators(t *testing.T) {
	t.Parallel()
	main := strings.TrimSuffix(manifesttest.YAML(manifesttest.ConfigMap("", "body", nil)), "\n")
	job := strings.TrimSuffix(manifesttest.YAML(&batchv1.Job{Name: "setup"}), "\n")
	secret := manifesttest.YAML(&corev1.Secret{Name: "hook"})
	rel := &release.Release{Manifest: main, Hooks: []*release.Hook{
		{Path: "hooks/a.yaml", Manifest: job, Events: []release.HookEvent{release.HookPreInstall}},
		{Path: "hooks/b.yaml", Manifest: secret, Events: []release.HookEvent{release.HookPreInstall}},
	}}
	got := releaseManifest(rel, false, false)
	want := main + "\n---\n# Source: hooks/a.yaml\n" + job + "\n---\n# Source: hooks/b.yaml\n" + secret
	assert.ErrorIf(t, got != want, "releaseManifest hook separators mismatch\nwant:\n%q\ngot:\n%q", want, got)
}

func TestStamp_HelmMetadata(t *testing.T) {
	t.Parallel()
	label := helmv2.GroupVersion.Group + "/name"
	namespace := helmv2.GroupVersion.Group + "/namespace"
	owner := map[string]string{label: "demo", namespace: "default"}
	platform := &helmv2.CommonMetadata{
		Labels:      map[string]string{"team": "platform"},
		Annotations: map[string]string{"owner": "platform"},
	}
	hook := map[string]string{release.HookAnnotation: release.HookPreInstall.String()}
	crd := &apix.CustomResourceDefinition{Name: "things.example.com"}
	job := &batchv1.Job{Name: "hook-job", Annotations: hook}
	hookConfig := &corev1.ConfigMap{Name: "hook-cm", Annotations: hook}
	deploy := &appsv1.Deployment{Name: "real"}
	labeled := deploy.DeepCopy()
	labeled.Labels = map[string]string{"app": "retained"}
	expected := &appsv1.Deployment{
		Name:        deploy.Name,
		Labels:      map[string]string{"app": "retained", "team": "platform", label: "demo", namespace: "default"},
		Annotations: platform.Annotations,
	}
	owned := crd.DeepCopy()
	owned.Labels = owner
	docs := func(objects ...runtime.Object) []map[string]any {
		result := make([]map[string]any, len(objects))
		for i, obj := range objects {
			result[i] = manifesttest.Document(obj)
		}
		return result
	}
	missing := docs(&appsv1.Deployment{})
	delete(missing[0], "metadata")
	x := manifesttest.ConfigMap("", "x", nil)
	labelOnly := &helmv2.CommonMetadata{Labels: map[string]string{"team": "flate"}}
	for _, tc := range []struct {
		name   string
		input  []map[string]any
		common *helmv2.CommonMetadata
		origin bool
		want   []map[string]any
	}{
		{"RenderedChart", nil, &helmv2.CommonMetadata{Labels: map[string]string{"team": "flate", "managed-by": "override", label: "user-override-should-lose", namespace: "user-override-should-lose"}, Annotations: platform.Annotations}, true, docs(&corev1.ConfigMap{Name: "demo-cm", Data: map[string]string{"k": "v"}, Labels: map[string]string{"team": "flate", "managed-by": "override", label: "demo", namespace: "default"}, Annotations: platform.Annotations})},
		{"LabelsOnly", docs(x), labelOnly, false, docs(&corev1.ConfigMap{Name: x.Name, Labels: labelOnly.Labels})},
		{"AnnotationsOnly", docs(x), &helmv2.CommonMetadata{Annotations: platform.Annotations}, false, docs(&corev1.ConfigMap{Name: x.Name, Annotations: platform.Annotations})},
		{"NilMetadata", docs(x), nil, false, docs(x)},
		{"EmptyMetadata", docs(x), &helmv2.CommonMetadata{}, false, docs(x)},
		{"CreatesMetadataWhenMissing", missing, labelOnly, false, docs(&appsv1.Deployment{Labels: labelOnly.Labels})},
		{"CommonMetadataSkipsHooksAndCRDs", docs(deploy, hookConfig, crd), platform, false, docs(&appsv1.Deployment{Name: deploy.Name, Labels: platform.Labels, Annotations: platform.Annotations}, hookConfig, crd)},
		{"OriginLabelsSkipHooks", docs(deploy, job), nil, true, docs(&appsv1.Deployment{Name: deploy.Name, Labels: owner}, job)},
		{"CommonThenOrigin", docs(labeled, job, crd), platform, true, docs(expected, job, owned)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			hr := newHR()
			hr.CommonMetadata = tc.common
			got := tc.input
			if got == nil {
				var err error
				cli, cliSources := helmChartFixture(t)
				hr.Install = &helmv2.Install{DisableHooks: true}
				got, _, err = testutil.RenderMaps(
					cli.Template(t.Context(), hr, nil, RenderOptions{Sources: cliSources}),
				)
				assert.NoError(t, err)
			}
			policy := hr.EmissionPolicy()
			policy.Owner = tc.origin
			policy.Stamp(testutil.DocumentOccurrences(got))
			assert.Diff(t, got, tc.want)
		})
	}
}

func TestMergeChartValuesFiles(t *testing.T) {
	t.Parallel()
	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)
	chartWith := func(files map[string]string) *chart.Chart {
		c := &chart.Chart{}
		for name, body := range files {
			c.Files = append(c.Files, &common.File{Name: name, Data: []byte(body)})
		}
		return c
	}

	t.Run("LayersInOrderOverridesEarlier", func(t *testing.T) {
		t.Parallel()
		c := chartWith(map[string]string{
			"first.yaml":  manifesttest.YAML(map[string]string{"a": "first-only", "b": "from-first"}),
			"second.yaml": manifesttest.YAML(map[string]string{"b": "from-second", "c": "second-only"}),
		})
		got, err := cli.mergeChartValuesFiles(
			t.Context(), &chartDescription{chart: c}, []string{"first.yaml", "second.yaml"},
			false,
		)
		assert.FatalIf(t, err != nil, "merge: %v", err)
		assert.ErrorIf(
			t,
			got["a"] != "first-only" || got["b"] != "from-second" || got["c"] != "second-only",
			"layering failed: %v",
			got,
		)
	})

	t.Run("MissingFileIgnored", func(t *testing.T) {
		t.Parallel()
		c := chartWith(map[string]string{"a.yaml": manifesttest.YAML(map[string]string{"k": "v"})})
		got, err := cli.mergeChartValuesFiles(
			t.Context(), &chartDescription{chart: c}, []string{"a.yaml", "missing.yaml"},
			true,
		)
		assert.FatalIf(t, err != nil, "merge: %v", err)
		assert.ErrorIf(t, got["k"] != "v", "present file should still merge: %v", got)
	})

	t.Run("MissingFileErrorsWhenStrict", func(t *testing.T) {
		t.Parallel()
		c := chartWith(map[string]string{"a.yaml": manifesttest.YAML(map[string]string{"k": "v"})})
		_, err := cli.mergeChartValuesFiles(t.Context(), &chartDescription{chart: c}, []string{"missing.yaml"}, false)
		assert.FatalIf(t, err == nil, "%s", "expected error for missing file when ignoreMissing=false")
		assert.ErrorIf(
			t,
			!strings.Contains(err.Error(), "missing.yaml"),
			"error should name the missing file: %v",
			err,
		)
	})

	t.Run("InvalidYAMLErrors", func(t *testing.T) {
		t.Parallel()
		c := chartWith(map[string]string{"bad.yaml": "key: : not-yaml\n"})
		_, err := cli.mergeChartValuesFiles(t.Context(), &chartDescription{chart: c}, []string{"bad.yaml"}, false)
		assert.FatalIf(t, err == nil, "%s", "expected error for invalid YAML")
		assert.ErrorIf(t, !strings.Contains(err.Error(), "bad.yaml"), "error should name the bad file: %v", err)
	})

	t.Run("EmptyNamesReturnsEmpty", func(t *testing.T) {
		t.Parallel()
		c := chartWith(map[string]string{"a.yaml": manifesttest.YAML(map[string]string{"k": "v"})})
		got, err := cli.mergeChartValuesFiles(t.Context(), &chartDescription{chart: c}, nil, false)
		assert.FatalIf(t, err != nil, "merge: %v", err)
		assert.ErrorIf(t, len(got) != 0, "expected empty result for nil names: %v", got)
	})
}
