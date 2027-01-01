package helm

import (
	"errors"
	"fmt"
	"math"
	"testing"
	"testing/fstest"

	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	"helm.sh/helm/v4/pkg/action"
	chartcommon "helm.sh/helm/v4/pkg/chart/common"
	chart "helm.sh/helm/v4/pkg/chart/v2"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestTemplate_CRDsPolicy(t *testing.T) {
	t.Parallel()
	crd := manifesttest.YAML(
		&apix.CustomResourceDefinition{
			Name: "widgets.example.com",
			Spec: apix.CustomResourceDefinitionSpec{
				Group: "example.com",
				Names: apix.CustomResourceDefinitionNames{Kind: "Widget", Plural: "widgets"},
				Scope: "Namespaced",
				Versions: []apix.CustomResourceDefinitionVersion{
					{
						Name:    "v1",
						Served:  true,
						Storage: true,
						Schema:  &apix.CustomResourceValidation{OpenAPIV3Schema: &apix.JSONSchemaProps{Type: "object"}},
					},
				},
			},
		},
	)
	cm := manifesttest.YAML(manifesttest.ConfigMap("default", "demo-cm", map[string]string{"greeting": "hello"}))
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "0.1.0"))
	testutil.WriteFile(t, dir, "mychart/crds/widgets.yaml", crd)
	testutil.WriteFile(t, dir, "mychart/templates/configmap.yaml", cm)
	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)

	wantAll, err := testutil.SplitDocs([]byte(crd + "---\n" + cm))
	assert.NoError(t, err)

	for _, tc := range []struct {
		name    string
		policy  *helmv2.CRDsPolicy
		include bool
	}{
		{"nil", nil, true},
		{"empty", new(helmv2.CRDsPolicy("")), true},
		{"create", new(helmv2.Create), true},
		{"replace", new(helmv2.CreateReplace), true},
		{"skip", new(helmv2.Skip), false},
	} {
		for _, skip := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/skip=%t", tc.name, skip), func(t *testing.T) {
				t.Parallel()
				testTemplateCRDsPolicyCase(
					t,
					&testTemplateCRDsPolicyCaseInputs{dir: &dir, cli: &cli, wantAll: &wantAll, tc: &tc, skip: &skip},
				)
			},
			)
		}
	}
}

func TestTemplate_ReleaseName(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "0.1.0"))
	testutil.WriteManifests(
		t,
		dir,
		"mychart/templates/cm.yaml",
		manifesttest.ConfigMap("{{ .Release.Namespace }}", "{{ .Release.Name }}", nil),
	)
	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)
	for _, tc := range []struct{ name, target, explicit, want string }{
		{"metadata namespace only", "", "", "demo"},
		{"target namespace", "apps", "", "apps-demo"},
		{"override", "apps", "chosen", "chosen"},
		{"long composed", "namespace-with-a-very-long-name-for-release-composition", "", "namespace-with-a-very-long-name-for-rele-e5340b09d048"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			hr := newHR()
			hr.TargetNamespace, hr.HelmReleaseSpec.ReleaseName = tc.target, tc.explicit
			for range 2 {
				docs, _, err := testutil.RenderMaps(
					cli.Template(
						t.Context(),
						hr,
						nil,
						RenderOptions{Sources: localChartResolver(t, "chart-repo", "flux-system", dir)},
					),
				)
				assert.NoError(t, err)
				assert.Equal(t, len(docs), 1)
				metadata := manifest.DocMetadata(docs[0])
				name := metadata.Name
				assert.Equal(t, name, tc.want)
			}
		})
	}
}

func TestTemplate_SelectedActionPolicy(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name                           string
		install, upgrade               helmv2.CRDsPolicy
		installOpenAPI, upgradeOpenAPI bool
	}{
		{"opposite install create", helmv2.Create, helmv2.Skip, false, true},
		{"opposite upgrade create", helmv2.Skip, helmv2.CreateReplace, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			demo := testutil.HelmRelease(
				"demo",
				"default",
				"mychart",
				manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "chart-repo"},
			)
			demo.Spec.Install = &helmv2.Install{CRDs: tc.install, DisableOpenAPIValidation: tc.installOpenAPI}
			demo.Spec.Upgrade = &helmv2.Upgrade{CRDs: tc.upgrade, DisableOpenAPIValidation: tc.upgradeOpenAPI}
			demo.Spec.Interval.Duration = 0
			parsed2, err := manifest.ParseDoc(
				manifesttest.Document(demo),
				manifest.ParseDocOptions{},
			)
			parsed := parsed2.Object
			assert.NoError(t, err)
			hr := parsed.(*manifest.HelmRelease)
			policy, openAPI := tc.install, tc.installOpenAPI

			inst, _ := newInstallAction(
				new(action.Configuration),
				hr,
				Options{},
				chartcommon.DefaultCapabilities.Copy(),
			)
			assert.Equal(t, inst.IncludeCRDs, policy != helmv2.Skip)
			assert.Equal(t, inst.DisableOpenAPIValidation, openAPI)
		})
	}
}

func TestTemplate_MalformedCRDsPolicy(t *testing.T) {
	t.Parallel()
	cm := manifesttest.YAML(manifesttest.ConfigMap("", "demo-cm", nil))
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "0.1.0"))
	testutil.WriteFile(t, dir, "mychart/crds/a-valid.yaml", cm)
	testutil.WriteFile(t, dir, "mychart/crds/bad.yaml", "apiVersion: [\n")
	testutil.WriteFile(t, dir, "mychart/templates/configmap.yaml", cm)
	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)

	want, err := testutil.SplitDocs([]byte(cm))
	assert.NoError(t, err)
	_, _, wantErr := testutil.RenderMaps(
		cli.Template(
			t.Context(),
			newHR(),
			nil,
			RenderOptions{Options: Options{}, Sources: localChartResolver(t, "chart-repo", "flux-system", dir)},
		),
	)
	assert.FatalIf(t, !errors.Is(wantErr, manifest.ErrInput), "got %v, want malformed CRD input error", wantErr)

	for _, tc := range []struct {
		name   string
		policy string
		skip   bool
	}{
		{"Create skip", "Create", true},
		{"Create include", "Create", false},
		{"CreateReplace skip", "CreateReplace", true},
		{"CreateReplace include", "CreateReplace", false},
		{"unset skip", "", true},
		{"unset include", "", false},
		{"Skip skip", "Skip", true},
		{"Skip include", "Skip", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			hr := newHR()

			hr.Install = &helmv2.Install{CRDs: helmv2.CRDsPolicy(tc.policy)}
			hr.Upgrade = &helmv2.Upgrade{CRDs: helmv2.Skip}

			docs, _, err := testutil.RenderMaps(
				cli.Template(
					t.Context(),
					hr,
					nil,
					RenderOptions{SkipCRDs: tc.skip, Sources: localChartResolver(t, "chart-repo", "flux-system", dir)},
				),
			)
			if tc.policy != "Skip" {
				assert.FatalIf(t, !errors.Is(err, manifest.ErrInput), "got %v, want malformed CRD input error", err)
				assert.Equal(t, err.Error(), wantErr.Error())
				return
			}
			assert.NoError(t, err)
			assert.Diff(t, docs, want)
		})
	}
}

func TestTemplate_MalformedSubchartCRDs(t *testing.T) {
	t.Parallel()
	cm := manifesttest.YAML(manifesttest.ConfigMap("", "demo-cm", nil))
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "0.1.0"))
	testutil.WriteFile(t, dir, "mychart/crds/valid.yaml", cm)
	testutil.WriteFile(t, dir, "mychart/charts/child/Chart.yaml", manifesttest.ChartMetadata("child", "0.1.0"))
	testutil.WriteFile(t, dir, "mychart/charts/child/crds/bad.yaml", cm+"---\napiVersion: [\n")
	testutil.WriteFile(t, dir, "mychart/templates/configmap.yaml", cm)
	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)
	_, _, wantErr := testutil.RenderMaps(
		cli.Template(
			t.Context(),
			newHR(),
			nil,
			RenderOptions{Options: Options{}, Sources: localChartResolver(t, "chart-repo", "flux-system", dir)},
		),
	)
	assert.FatalIf(t, !errors.Is(wantErr, manifest.ErrInput), "got %v, want malformed CRD input error", wantErr)
	for range 2 {
		_, _, err := testutil.RenderMaps(
			cli.Template(
				t.Context(),
				newHR(),
				nil,
				RenderOptions{SkipCRDs: true, Sources: localChartResolver(t, "chart-repo", "flux-system", dir)},
			),
		)
		assert.FatalIf(t, !errors.Is(err, manifest.ErrInput), "got %v, want malformed CRD input error", err)
		assert.Equal(t, err.Error(), wantErr.Error())
	}
}

func TestTemplate_MalformedDisabledSubchartCRDs(t *testing.T) {
	t.Parallel()
	cm := manifesttest.YAML(manifesttest.ConfigMap("", "demo-cm", nil))
	dir := t.TempDir()
	testutil.WriteFile(
		t,
		dir,
		"mychart/Chart.yaml",
		manifesttest.YAML(
			chart.Metadata{
				APIVersion:   chart.APIVersionV2,
				Name:         "mychart",
				Version:      "0.1.0",
				Dependencies: []*chart.Dependency{{Name: "child", Version: "0.1.0", Condition: "child.enabled"}},
			},
		),
	)
	testutil.WriteFile(
		t,
		dir,
		"mychart/values.yaml",
		manifesttest.YAML(chartcommon.Values{"child": map[string]bool{"enabled": false}}),
	)
	testutil.WriteFile(t, dir, "mychart/charts/child/Chart.yaml", manifesttest.ChartMetadata("child", "0.1.0"))
	testutil.WriteFile(t, dir, "mychart/charts/child/crds/bad.yaml", "apiVersion: [\n")
	testutil.WriteFile(t, dir, "mychart/templates/configmap.yaml", cm)
	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)

	want, err := testutil.SplitDocs([]byte(cm))
	assert.NoError(t, err)

	for _, tc := range []struct {
		name    string
		policy  string
		enabled bool
	}{
		{"disabled unset", "", false},
		{"disabled Create", "Create", false},
		{"enabled unset", "", true},
		{"enabled Create", "Create", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			hr := newHR()

			hr.Install = &helmv2.Install{CRDs: helmv2.CRDsPolicy(tc.policy)}
			hr.Upgrade = &helmv2.Upgrade{CRDs: helmv2.Skip}

			values := map[string]any{"child": map[string]any{"enabled": tc.enabled}}
			included, _, wantErr := testutil.RenderMaps(
				cli.Template(
					t.Context(),
					hr,
					values,
					RenderOptions{Sources: localChartResolver(t, "chart-repo", "flux-system", dir)},
				),
			)
			docs, _, err := testutil.RenderMaps(
				cli.Template(
					t.Context(),
					hr,
					values,
					RenderOptions{SkipCRDs: true, Sources: localChartResolver(t, "chart-repo", "flux-system", dir)},
				),
			)
			if tc.enabled {
				assert.FatalIf(
					t,
					!errors.Is(wantErr, manifest.ErrInput) || !errors.Is(err, manifest.ErrInput),
					"included: %v, omitted: %v; want malformed CRD input errors",
					wantErr,
					err,
				)
				assert.Equal(t, err.Error(), wantErr.Error())
				return
			}
			assert.FatalIf(t, wantErr != nil || err != nil, "included: %v, omitted: %v; want success", wantErr, err)
			assert.Diff(t, included, want)
			assert.Diff(t, docs, want)
		})
	}
}

func TestMergeChartValuesFiles_Cached(t *testing.T) {
	t.Parallel()
	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)
	ch := &chart.Chart{
		Metadata: &chart.Metadata{Name: "mychart", Version: "0.1.0"},
		Values:   map[string]any{"image": map[string]any{"tag": "default", "repository": "canonical"}},
		Files: []*chartcommon.File{
			{
				Name: "values-prod.yaml",
				Data: []byte(
					manifesttest.YAML(chartcommon.Values{"replicaCount": 3, "image": map[string]string{"tag": "v1"}}),
				),
			},
		},
	}
	loaded := chartDescription{chart: ch, fingerprint: chartFixtureDescription(t, ch).fingerprint}
	names := []string{"values.yaml", "values-prod.yaml"}

	first, err := cli.mergeChartValuesFiles(t.Context(), &loaded, names, false)
	assert.FatalIf(t, err != nil, "first call: %v", err)
	assert.FatalIf(t, first["replicaCount"] != float64(3), "first call missing replicaCount: %+v", first)

	loaded.chart.Files = nil
	second, err := cli.mergeChartValuesFiles(t.Context(), &loaded, names, false)
	assert.FatalIf(t, err != nil, "second call (cache hit expected): %v", err)
	assert.FatalIf(t, second["replicaCount"] != float64(3), "second call missing replicaCount: %+v", second)

	// Caller-mutation safety: mutating the first result must not
	// affect the second (defensive deep-clone on cache read).
	first["replicaCount"] = "stomped"
	first["image"].(map[string]any)["tag"] = "stomped"
	third, err := cli.mergeChartValuesFiles(t.Context(), &loaded, names, false)
	assert.FatalIf(t, err != nil, "third call: %v", err)
	assert.ErrorIf(t, third["replicaCount"] != float64(3), "cache aliased prior call's map: %+v", third)
	assert.Equal(t, third["image"].(map[string]any)["tag"], "v1")
	assert.Equal(t, ch.Values["image"].(map[string]any)["tag"], "default")
	assert.Equal(t, third["image"].(map[string]any)["repository"], "canonical")
}

// TestMergeChartValuesFiles_DifferentKeysDontShare pins that the key
// function distinguishes charts and valuesFiles lists — two cache
// entries for the same chart with different valuesFiles must not
// alias, and two different charts (different name OR version) must
// not alias even with identical valuesFiles.
func TestMergeChartValuesFiles_DifferentKeysDontShare(t *testing.T) {
	t.Parallel()
	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)
	chA := &chart.Chart{
		Metadata: &chart.Metadata{Name: "a", Version: "1.0.0"},
		Files: []*chartcommon.File{
			{Name: "prod.yaml", Data: []byte(manifesttest.YAML(map[string]string{"kind": "chartA"}))},
		},
	}
	chB := &chart.Chart{
		Metadata: &chart.Metadata{Name: "b", Version: "1.0.0"},
		Files: []*chartcommon.File{
			{Name: "prod.yaml", Data: []byte(manifesttest.YAML(map[string]string{"kind": "chartB"}))},
		},
	}

	a, err := cli.mergeChartValuesFiles(
		t.Context(),
		&chartDescription{chart: chA, fingerprint: chartFixtureDescription(t, chA).fingerprint},
		[]string{"prod.yaml"},
		false,
	)
	assert.FatalIf(t, err != nil, "chartA: %v", err)
	b, err := cli.mergeChartValuesFiles(
		t.Context(),
		&chartDescription{chart: chB, fingerprint: chartFixtureDescription(t, chB).fingerprint},
		[]string{"prod.yaml"},
		false,
	)
	assert.FatalIf(t, err != nil, "chartB: %v", err)
	assert.ErrorIf(
		t,
		a["kind"] != "chartA" || b["kind"] != "chartB",
		"distinct-chart cache aliased: a=%v b=%v",
		a,
		b,
	)
}

func TestMergeChartValuesFiles_UnfingerprintedChartsDontShare(t *testing.T) {
	t.Parallel()
	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)
	for _, name := range []string{"A", "B"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ch := &chart.Chart{
				Metadata: &chart.Metadata{Name: name, Version: "1.0.0"},
				Values:   map[string]any{"n": math.NaN()},
				Files: []*chartcommon.File{
					{Name: "prod.yaml", Data: []byte(manifesttest.YAML(map[string]string{"k": name}))},
				},
			}
			loaded := chartDescription{chart: ch, fingerprint: ""}
			assert.Equal(t, chartValuesCacheKey(&loaded, []string{"prod.yaml"}, false, ""), "")
			values, err := cli.mergeChartValuesFiles(t.Context(), &loaded, []string{"prod.yaml"}, false)
			assert.NoError(t, err)
			assert.Equal(t, values["k"], any(name))
		})
	}
}

func TestMergeChartValuesFiles_OrderedPolicy(t *testing.T) {
	t.Parallel()
	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)
	ch := &chart.Chart{Metadata: &chart.Metadata{Name: "fixture", Version: "1.0.0"}, Files: []*chartcommon.File{
		{Name: "first.yaml", Data: []byte(manifesttest.YAML(map[string]string{"marker": "first"}))},
		{Name: "second.yaml", Data: []byte(manifesttest.YAML(map[string]string{"marker": "second"}))},
		{Name: "empty.yaml"},
	}}
	ch.Values = map[string]any{"marker": "default"}
	loaded := chartDescription{chart: ch, fingerprint: chartFixtureDescription(t, ch).fingerprint}
	for _, tc := range []struct {
		name   string
		files  []string
		ignore bool
		want   map[string]any
	}{
		{"ordered", []string{"first.yaml", "second.yaml"}, false, map[string]any{"marker": "second"}},
		{"reversed", []string{"second.yaml", "first.yaml"}, false, map[string]any{"marker": "first"}},
		{"defaults", []string{"values.yaml", "first.yaml"}, false, map[string]any{"marker": "first"}},
		{"empty first", []string{"empty.yaml", "second.yaml"}, false, map[string]any{"marker": "second"}},
		{"ignore missing", []string{"first.yaml", "missing.yaml"}, true, map[string]any{"marker": "first"}},
		{"all missing", []string{"missing.yaml"}, true, map[string]any{}},
		{"require missing", []string{"first.yaml", "missing.yaml"}, false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			merged, err := cli.mergeChartValuesFiles(t.Context(), &loaded, tc.files, tc.ignore)
			if tc.want == nil {
				assert.FatalIf(t, err == nil, "%s", "required missing file was served from cache")
				return
			}
			assert.NoError(t, err)
			assert.Diff(t, merged, tc.want)
			assert.Diff(t, ch.Values, map[string]any{"marker": "default"})
		})
	}
}

func TestChartValuesCacheKey_DistinctInputs(t *testing.T) {
	t.Parallel()
	loaded := chartDescription{fingerprint: manifest.Fingerprint([]byte("k: f"))}
	changed := chartDescription{fingerprint: manifest.Fingerprint([]byte("k: g"))}
	source := loaded
	source.valuesFS = fstest.MapFS{}
	source.valuesPin = "pin"
	otherSource := source
	otherSource.valuesPin = "other-pin"
	unpinned := source
	unpinned.valuesPin = ""
	for _, tc := range []struct {
		name          string
		first, second string
	}{
		{
			"name boundaries",
			chartValuesCacheKey(&loaded, []string{"ab"}, false, ""),
			chartValuesCacheKey(&loaded, []string{"a", "b"}, false, ""),
		},
		{
			"empty trailing name",
			chartValuesCacheKey(&loaded, []string{"a", ""}, false, ""),
			chartValuesCacheKey(&loaded, []string{"a"}, false, ""),
		},
		{
			"missing file policy",
			chartValuesCacheKey(&loaded, []string{"a"}, true, ""),
			chartValuesCacheKey(&loaded, []string{"a"}, false, ""),
		},
		{
			"name order",
			chartValuesCacheKey(&loaded, []string{"a", "b"}, false, ""),
			chartValuesCacheKey(&loaded, []string{"b", "a"}, false, ""),
		},
		{
			"lookup domain",
			chartValuesCacheKey(&loaded, []string{"a"}, false, ""),
			chartValuesCacheKey(&unpinned, []string{"a"}, false, ""),
		},
		{
			"acquired source pin",
			chartValuesCacheKey(&source, []string{"a"}, false, ""),
			chartValuesCacheKey(&otherSource, []string{"a"}, false, ""),
		},
		{
			"missing versus empty source file",
			chartValuesCacheKey(&unpinned, []string{"a"}, true, manifest.Fingerprint([]chartValuesFile{{Missing: true}})),
			chartValuesCacheKey(&unpinned, []string{"a"}, true, manifest.Fingerprint([]chartValuesFile{{}})),
		},
		{
			"mutable source bytes",
			chartValuesCacheKey(&unpinned, []string{"a"}, false, manifest.Fingerprint([]chartValuesFile{{Data: []byte("one")}})),
			chartValuesCacheKey(&unpinned, []string{"a"}, false, manifest.Fingerprint([]chartValuesFile{{Data: []byte("two")}})),
		},
		{
			"chart fingerprint",
			chartValuesCacheKey(&loaded, []string{"a"}, false, ""),
			chartValuesCacheKey(&changed, []string{"a"}, false, ""),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.first != tc.second, true)
		})
	}
}

func TestOCIChartContent_DistinctInputs(t *testing.T) {
	t.Parallel()
	initial := chartRevisionContent{Digest: "xy", Revision: "z"}
	for _, tc := range []struct {
		name string
		next chartRevisionContent
	}{
		{"digest revision boundary", chartRevisionContent{Digest: "x", Revision: "yz"}},
		{"digest", chartRevisionContent{Digest: "x", Revision: "z"}},
		{"revision", chartRevisionContent{Digest: "xy", Revision: "zz"}},
		{"tracking", chartRevisionContent{Digest: "xy", Revision: "z", DisableTracking: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ch := minimalChart()
			first := chartDescription{
				chart:       ch,
				fingerprint: chartFixtureDescription(t, ch).fingerprint,
				revision:    &initial,
			}
			second := first
			second.revision = &tc.next
			assert.Equal(
				t,
				computeTemplateKey(
					&first,
					nil,
					Options{},
					minimalHR(),
				) != computeTemplateKey(
					&second,
					nil,
					Options{},
					minimalHR(),
				),
				true,
			)
			assert.Equal(
				t,
				chartValuesCacheKey(&first, []string{"values.yaml"},
					false,
					"",
				) != chartValuesCacheKey(&second, []string{"values.yaml"},
					false,
					"",
				),
				true,
			)
		})
	}
}

type testTemplateCRDsPolicyCaseInputs struct {
	dir     *string
	cli     **Client
	wantAll *[]map[string]any
	tc      *struct {
		name    string
		policy  *helmv2.CRDsPolicy
		include bool
	}
	skip *bool
}

func testTemplateCRDsPolicyCase(t *testing.T, testCaseInput *testTemplateCRDsPolicyCaseInputs) {
	t.Helper()

	hr := newHR()
	inactive := helmv2.Skip
	if !testCaseInput.tc.include {
		inactive = helmv2.Create
	}

	hr.Upgrade = &helmv2.Upgrade{CRDs: inactive, DisableOpenAPIValidation: true}
	if testCaseInput.tc.policy != nil {
		hr.Install = &helmv2.Install{CRDs: *testCaseInput.tc.policy}
	}

	opts := Options{SkipCRDs: (*testCaseInput.skip)}
	inst, _ := newInstallAction(new(action.Configuration), hr, opts, chartcommon.DefaultCapabilities.Copy())
	assert.Equal(t, inst.IncludeCRDs, testCaseInput.tc.include && !(*testCaseInput.skip))
	assert.Equal(t, inst.DisableOpenAPIValidation, false)
	want := (*testCaseInput.wantAll)[1:]
	if testCaseInput.tc.include && !(*testCaseInput.skip) {
		want = (*testCaseInput.wantAll)
	}
	for range 2 {
		docs, _, err := testutil.RenderMaps((*testCaseInput.cli).Template(
			t.Context(),
			hr,
			nil,
			RenderOptions{
				Options: opts,
				Sources: localChartResolver(t, "chart-repo", "flux-system", (*testCaseInput.dir)),
			},
		),
		)
		assert.NoError(t, err)
		assert.Diff(t, docs, want)
	}
	fresh := NewClient(cachetest.New(t, "", sourcecache.New), nil)
	cold, _, err := testutil.RenderMaps(
		fresh.Template(
			t.Context(),
			hr,
			nil,
			RenderOptions{
				Options: opts,
				Sources: localChartResolver(t, "chart-repo", "flux-system", (*testCaseInput.dir)),
			},
		),
	)
	assert.NoError(t, err)
	assert.Diff(t, cold, want)
}
