package helm

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"strconv"
	"strings"
	"testing"

	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	chartcommon "helm.sh/helm/v4/pkg/chart/common"
	chart "helm.sh/helm/v4/pkg/chart/v2"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func BenchmarkOCIChartVersion_DirectReference(b *testing.B) {
	const revision = "6.15.0@sha256:ff3d3e14728f75476ed4d43c14f80d52d81d36bc16906843463d464c6146f0d8"
	b.ReportAllocs()
	for b.Loop() {
		if _, err := revisionChartVersion("6.15.0", revision); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTemplate_AppTemplateChart(b *testing.B) {
	benchmarkTemplateAppTemplateChart(b, false)
}

func BenchmarkTemplate_AppTemplateChart_Acquired(b *testing.B) {
	benchmarkTemplateAppTemplateChart(b, true)
}

func benchmarkTemplateAppTemplateChart(b *testing.B, acquired bool) {
	b.Helper()
	if acquired && sourcecache.RenderPersistenceDisabledReason() != "" {
		b.Skip("acquired render benchmark requires identified build metadata from a clean checkout")
	}
	chartDir := stageBenchChartDir(b)
	cli := NewClient(cachetest.New(b, b.TempDir(), sourcecache.New), nil)
	input := os.DirFS(chartDir)
	if acquired {
		input = acquireChartFS(b, cli.cache, input)
	}
	cliSources := benchChartResolver(b, chartDir, input)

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
	values := map[string]any{"greeting": "hello"}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		out, receipt1, err := cli.Template(ctx, hr, values, RenderOptions{Options: Options{}, Sources: cliSources})
		if err == nil {
			if recordErr := cli.cache.RecordRender(
				ctx,
				sourcecache.RenderAcceptance{
					Owner:   hr.Named(),
					Receipt: receipt1,
					Records: emptyRenderInventory,
					Sources: []manifest.SourceEvidence{},
				},
			); recordErr != nil {
				b.Fatal(recordErr)
			}
		}

		if err != nil {
			b.Fatalf("Template: %v", err)
		}
		if len(out) == 0 || out[0].Document["metadata"].(map[string]any)["name"] != "demo-cm" {
			b.Fatalf("missing rendered name")
		}
	}
}

func BenchmarkTemplate_AppTemplateChartMemory(b *testing.B) {
	chartDir := stageBenchChartDir(b)
	cli := NewClient(cachetest.New(b, "", sourcecache.New), nil)
	cliSources := benchChartResolver(b, chartDir, os.DirFS(chartDir))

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
	values := map[string]any{"greeting": "hello"}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		out, receipt2, err := cli.Template(ctx, hr, values, RenderOptions{Options: Options{}, Sources: cliSources})
		if err == nil {
			if recordErr := cli.cache.RecordRender(
				ctx,
				sourcecache.RenderAcceptance{
					Owner:   hr.Named(),
					Receipt: receipt2,
					Records: emptyRenderInventory,
					Sources: []manifest.SourceEvidence{},
				},
			); recordErr != nil {
				b.Fatal(recordErr)
			}
		}

		if err != nil {
			b.Fatalf("Template: %v", err)
		}
		if len(out) == 0 || out[0].Document["metadata"].(map[string]any)["name"] != "demo-cm" {
			b.Fatalf("missing rendered name")
		}
	}
}

func BenchmarkTemplate_Cold(b *testing.B) {
	dir := b.TempDir()
	testutil.WriteFile(b, dir, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "0.1.0"))
	template := manifesttest.ConfigMap("", "example-{{ $i }}", map[string]string{
		"marker": "HELM_MARKER", "payload": "HELM_PAYLOAD",
	})
	// The template action must supply the quotes, or they become part of the rendered data.
	actions := strings.NewReplacer(
		"HELM_MARKER", "{{ $.Values.marker | quote }}",
		"HELM_PAYLOAD", "{{ $.Values.payload | quote }}",
	)
	testutil.WriteFile(
		b,
		dir,
		"mychart/templates/cm.yaml",
		"{{ range $i := until 64 }}\n---\n"+actions.Replace(manifesttest.YAML(template))+"{{ end }}\n",
	)
	sources := benchChartResolver(b, dir, os.DirFS(dir))
	hr := newHR()
	values := map[string]any{"marker": "fresh", "payload": strings.Repeat("x", 1024)}
	b.ReportAllocs()
	for b.Loop() {
		owner, err := sourcecache.New(b.Context(), "")
		if err != nil {
			b.Fatal(err)
		}
		cli := NewClient(owner, nil)
		docs, _, err := cli.Template(b.Context(), hr, values, RenderOptions{Sources: sources})
		closeErr := owner.Close()
		if err != nil {
			b.Fatal(err)
		}
		if closeErr != nil {
			b.Fatal(closeErr)
		}
		if len(docs) != 64 || docs[0].Document["data"].(map[string]any)["marker"] != "fresh" {
			b.Fatal("cold render omitted documents")
		}
	}
}

func BenchmarkTemplate_SourceValues(b *testing.B) {
	for _, tc := range []struct {
		name string
		disk bool
	}{
		{name: "WarmRender"},
		{name: "PersistedHit", disk: true},
	} {
		b.Run(tc.name, func(b *testing.B) { benchmarkTemplateSourceValuesName(b, &tc) })
	}
}

func BenchmarkTemplate_CRDsValidation(b *testing.B) {
	for _, count := range []int{1, 10} {
		for _, policy := range []string{"Create", "Skip"} {
			b.Run(
				fmt.Sprintf("%d/%s", count, policy),
				func(b *testing.B) { benchmarkTemplateCRDsValidationCase(b, &count, &policy) },
			)
		}
	}
}

func BenchmarkTemplate_CommonMetadataVariants(b *testing.B) {
	benchmarkTemplateCommonMetadataVariants(b, false)
}

func BenchmarkTemplate_CommonMetadataVariants_Acquired(b *testing.B) {
	benchmarkTemplateCommonMetadataVariants(b, true)
}

func benchmarkTemplateCommonMetadataVariants(b *testing.B, acquired bool) {
	b.Helper()
	if acquired && sourcecache.RenderPersistenceDisabledReason() != "" {
		b.Skip("acquired render benchmark requires identified build metadata from a clean checkout")
	}
	chartDir := stageBenchChartDir(b)
	cli := NewClient(cachetest.New(b, b.TempDir(), sourcecache.New), nil)
	input := os.DirFS(chartDir)
	if acquired {
		input = acquireChartFS(b, cli.cache, input)
	}
	cliSources := benchChartResolver(b, chartDir, input)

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
	values := map[string]any{"greeting": "hello"}
	ctx := context.Background()
	_, receipt8, err := cli.Template(ctx, hr, values, RenderOptions{Options: Options{}, Sources: cliSources})
	if err == nil {
		if recordErr := cli.cache.RecordRender(
			ctx,
			sourcecache.RenderAcceptance{
				Owner:   hr.Named(),
				Receipt: receipt8,
				Records: emptyRenderInventory,
				Sources: []manifest.SourceEvidence{},
			},
		); recordErr != nil {
			b.Fatal(recordErr)
		}
	}
	if err != nil {
		b.Fatalf("warm Template: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	i := 0
	for b.Loop() {
		i++
		// CommonMetadata MUST remain outside the completed-output key.
		hr.CommonMetadata = &helmv2.CommonMetadata{Labels: map[string]string{"rev": strconv.Itoa(i)}}
		out, receipt9, err := cli.Template(ctx, hr, values, RenderOptions{Options: Options{}, Sources: cliSources})
		if err == nil {
			if recordErr := cli.cache.RecordRender(
				ctx,
				sourcecache.RenderAcceptance{
					Owner:   hr.Named(),
					Receipt: receipt9,
					Records: emptyRenderInventory,
					Sources: []manifest.SourceEvidence{},
				},
			); recordErr != nil {
				b.Fatal(recordErr)
			}
		}

		if err != nil {
			b.Fatalf("Template: %v", err)
		}
		if len(out) == 0 || out[0].Document["metadata"].(map[string]any)["name"] != "demo-cm" {
			b.Fatalf("missing rendered name")
		}
	}
}

// BenchmarkLoadChart_Cached validates mutable content and reuses its canonical chart.
func BenchmarkLoadChart_Cached(b *testing.B) {
	benchmarkLoadChartCached(b, false)
}

func BenchmarkLoadChart_Cached_Acquired(b *testing.B) {
	benchmarkLoadChartCached(b, true)
}

func benchmarkLoadChartCached(b *testing.B, acquired bool) {
	b.Helper()
	chartDir := stageBenchChartDir(b)
	cli := NewClient(cachetest.New(b, "", sourcecache.New), nil)
	input := os.DirFS(chartDir)
	if acquired {
		input = acquireChartFS(b, cli.cache, input)
	}
	cliSources := benchChartResolver(b, chartDir, input)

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
	ctx := context.Background()
	if _, err := loadDecodedChart(ctx, cli, hr, cliSources); err != nil {
		b.Fatalf("warm loadChart: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := loadDecodedChart(ctx, cli, hr, cliSources); err != nil {
			b.Fatalf("loadChart: %v", err)
		}
	}
}

func benchmarkLayerValues(i int) string {
	return manifesttest.YAML(chartcommon.Values{
		fmt.Sprintf("layer-%d", i): map[string]string{"key": fmt.Sprintf("value-%d", i)},
		"shared":                   map[string]int{fmt.Sprintf("nested-%d", i): i},
	})
}

// BenchmarkMergeChartValuesFiles measures mergeChartValuesFiles for a
// chart with 10 named values files, simulating the Flux HR pattern
// where spec.chart.spec.valuesFiles enumerates a stack of values
// layers.
func BenchmarkMergeChartValuesFiles(b *testing.B) {
	cli := NewClient(cachetest.New(b, "", sourcecache.New), nil)
	const n = 10
	files := make([]*chartcommon.File, 0, n)
	names := make([]string, 0, n)
	for i := range n {
		name := fmt.Sprintf("values-%d.yaml", i)
		body := benchmarkLayerValues(i)
		files = append(files, &chartcommon.File{Name: name, Data: []byte(body)})
		names = append(names, name)
	}
	ch := &chart.Chart{
		Metadata: &chart.Metadata{Name: "mychart", Version: "0.1.0"},
		Files:    files,
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := cli.mergeChartValuesFiles(b.Context(), &chartDescription{chart: ch}, names, false); err != nil {
			b.Fatalf("mergeChartValuesFiles: %v", err)
		}
	}
}

func stageBenchChartDir(b *testing.B) string {
	b.Helper()
	dir := b.TempDir()
	testutil.WriteFile(
		b,
		dir,
		"mychart/Chart.yaml",
		manifesttest.YAML(
			chart.Metadata{
				APIVersion:  chart.APIVersionV2,
				Name:        "mychart",
				Description: "minimal local chart used for flate E2E tests",
				Version:     "0.1.0",
				AppVersion:  "1.0",
			},
		),
	)
	testutil.WriteFile(
		b,
		dir,
		"mychart/values.yaml",
		manifesttest.YAML(chartcommon.Values{"greeting": "hi", "replicas": 1}),
	)
	template := manifesttest.ConfigMap("{{ .Release.Namespace }}", "{{ .Release.Name }}-cm", map[string]string{
		"greeting": "HELM_GREETING", "replicas": "{{ .Values.replicas }}",
	})
	testutil.WriteFile(b, dir, "mychart/templates/configmap.yaml",
		strings.Replace(manifesttest.YAML(template), "HELM_GREETING", "{{ .Values.greeting | quote }}", 1))
	return dir
}

func benchChartResolver(b *testing.B, dir string, input fs.FS) Sources {
	b.Helper()
	st := store.New()
	gr := &manifest.GitRepository{Name: "chart-repo", Namespace: "flux-system"}
	st.AddObject(gr)
	st.SetArtifact(gr.Named(), &store.SourceArtifact{
		Kind: manifest.KindGitRepository, URL: "file://" + dir, FS: input, LocalPath: dir,
	})
	return NewSources(st, nil)
}

func BenchmarkTemplate_AppTemplateChartConstructed(b *testing.B) {
	benchmarkTemplateAppTemplateChart(b, false)
}

func BenchmarkTemplate_AppTemplateChartConstructed_Acquired(b *testing.B) {
	benchmarkTemplateAppTemplateChart(b, true)
}

func BenchmarkTemplate_AppTemplateChartMemoryConstructed(b *testing.B) {
	BenchmarkTemplate_AppTemplateChartMemory(b)
}

func BenchmarkTemplate_CommonMetadataVariantsConstructed(b *testing.B) {
	benchmarkTemplateCommonMetadataVariants(b, false)
}

func BenchmarkTemplate_CommonMetadataVariantsConstructed_Acquired(b *testing.B) {
	benchmarkTemplateCommonMetadataVariants(b, true)
}

func benchmarkTemplateSourceValuesName(b *testing.B, tc *struct {
	name string
	disk bool
},
) {
	b.Helper()

	reason := sourcecache.RenderPersistenceDisabledReason()
	if tc.disk && reason != "" {
		b.Fatalf(
			"persisted benchmark requires a clean VCS-stamped build: %s",
			reason,
		)
	}
	dir := stageBenchChartDir(b)
	testutil.WriteFile(
		b,
		dir,
		"config/prod.yaml",
		manifesttest.YAML(chartcommon.Values{"greeting": "pinned", "replicas": 3}),
	)
	root := ""
	if tc.disk {
		root = b.TempDir()
	}
	owner := cachetest.New(b, root, sourcecache.New)
	cli := NewClient(owner, nil)
	input := acquireChartFS(b, owner, os.DirFS(dir))
	cliSources := benchChartResolver(b, dir, input)
	hr := newHR()
	hr.ChartValuesFiles = []string{"config/prod.yaml"}
	first, receipt3, err := cli.Template(
		b.Context(),
		hr,
		nil,
		RenderOptions{Options: Options{}, Sources: cliSources},
	)
	benchmarkTemplateSourceValuesNameLoop(b, struct {
		err      *error
		cli      **Client
		hr       **manifest.HelmRelease
		receipt3 **manifest.RenderReceipt
	}{err: &err, cli: &cli, hr: &hr, receipt3: &receipt3})

	if err != nil {
		b.Fatal(err)
	}
	if len(first) == 0 || !hasRenderField(first[0].Document, "greeting", "pinned") ||
		!hasRenderField(first[0].Document, "replicas", "3") {
		b.Fatal(first)
	}
	second, receipt4, err := cli.Template(
		b.Context(),
		hr,
		nil,
		RenderOptions{Options: Options{}, Sources: cliSources},
	)
	var recordErr error
	if err == nil {
		recordErr = cli.cache.RecordRender(
			b.Context(),
			sourcecache.RenderAcceptance{
				Owner:   hr.Named(),
				Receipt: receipt4,
				Records: emptyRenderInventory,
				Sources: []manifest.SourceEvidence{},
			},
		)
	}
	if recordErr != nil {
		b.Fatal(recordErr)
	}

	if err != nil {
		b.Fatalf("warm render differs: %v", err)
	}
	assert.Diff(b, second, first)
	loaded, err := cli.describeChart(b.Context(), hr, cliSources.chartInput(hr))
	if err != nil || loaded.valuesPin == "" {
		b.Fatalf("source values are not pinned: %v", err)
	}
	if tc.disk {
		benchmarkSourceValuesPersistence(
			b,
			&benchmarkSourceValuesInputs{
				owner:      &owner,
				loaded:     &loaded,
				first:      &first,
				cli:        &cli,
				hr:         &hr,
				cliSources: &cliSources,
			},
		)
	}
	b.ReportAllocs()
	for b.Loop() {
		_, receipt6, err := cli.Template(
			b.Context(),
			hr,
			nil,
			RenderOptions{Options: Options{}, Sources: cliSources},
		)
		if err == nil {
			if recordErr := cli.cache.RecordRender(
				b.Context(),
				sourcecache.RenderAcceptance{
					Owner:   hr.Named(),
					Receipt: receipt6,
					Records: emptyRenderInventory,
					Sources: []manifest.SourceEvidence{},
				},
			); recordErr != nil {
				b.Fatal(recordErr)
			}
		}
		if err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkTemplateCRDsValidationCase(b *testing.B, count *int, policy *string) {
	b.Helper()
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

	dir := stageBenchChartDir(b)
	for i := range *count {
		testutil.WriteFile(b, dir, fmt.Sprintf("mychart/crds/%d.yaml", i), crd)
	}
	cli := NewClient(cachetest.New(b, "", sourcecache.New), nil)
	cliSources := benchChartResolver(b, dir, os.DirFS(dir))
	hr := newHR()
	hr.Install = &helmv2.Install{CRDs: helmv2.CRDsPolicy((*policy))}
	b.ReportAllocs()
	for b.Loop() {
		_, receipt7, err := cli.Template(
			b.Context(),
			hr,
			nil,
			RenderOptions{SkipCRDs: true, Sources: cliSources},
		)
		if err == nil {
			if recordErr := cli.cache.RecordRender(
				b.Context(),
				sourcecache.RenderAcceptance{
					Owner:   hr.Named(),
					Receipt: receipt7,
					Records: emptyRenderInventory,
					Sources: []manifest.SourceEvidence{},
				},
			); recordErr != nil {
				b.Fatal(recordErr)
			}
		}
		if err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkTemplateSourceValuesNameLoop(b *testing.B, loopInputs struct {
	err      *error
	cli      **Client
	hr       **manifest.HelmRelease
	receipt3 **manifest.RenderReceipt
},
) {
	b.Helper()

	if (*loopInputs.err) == nil {
		if recordErr := (*loopInputs.cli).cache.RecordRender(
			b.Context(),
			sourcecache.RenderAcceptance{
				Owner:   (*loopInputs.hr).Named(),
				Receipt: (*loopInputs.receipt3),
				Records: emptyRenderInventory,
			},
		); recordErr != nil {
			b.Fatal(recordErr)
		}
	}
}

type benchmarkSourceValuesInputs struct {
	owner      **sourcecache.Cache
	loaded     *chartDescription
	first      *[]manifest.DocOccurrence
	cli        **Client
	hr         **manifest.HelmRelease
	cliSources *Sources
}

func benchmarkSourceValuesPersistence(b *testing.B, inputs *benchmarkSourceValuesInputs) {
	b.Helper()

	if inputs.loaded.record == nil {
		b.Fatal("warm render did not use persisted output")
	}
	witness := manifest.DeepCopyMap((*inputs.first)[0].Document)
	witness["cacheWitness"] = "selected source values persisted hit"
	output := encodedRender(b, []map[string]any{witness})
	_, _, _, err := (*inputs.owner).Blob(
		b.Context(),
		sourcecache.BlobKey{
			Content: inputs.loaded.record.frame.Key,
			Render:  sourcecache.RenderAccepted,
		},
		&sourcecache.Policy{},
		func(_ context.Context, w sourcecache.ProducerInput) (sourcecache.ProducerResult, error) {
			err := writeTestRecord(b.Context(),
				w,
				sourcecache.BlobKey{Content: inputs.loaded.record.frame.Key, Render: sourcecache.RenderAccepted},
				&renderRecord{Output: output, Analysis: inputs.loaded.record.Analysis},
			)
			return sourcecache.ProducerResult{}, err
		},
	)
	if err != nil {
		b.Fatal(err)
	}
	out, receipt5, err := (*inputs.cli).Template(
		b.Context(),
		(*inputs.hr),
		nil,
		RenderOptions{Options: Options{}, Sources: (*inputs.cliSources)},
	)
	if err == nil {
		if recordErr := (*inputs.cli).cache.RecordRender(
			b.Context(),
			sourcecache.RenderAcceptance{
				Owner:   (*inputs.hr).Named(),
				Receipt: receipt5,
				Records: emptyRenderInventory,
				Sources: []manifest.SourceEvidence{},
			},
		); recordErr != nil {
			b.Fatal(recordErr)
		}
	}

	if err != nil || len(out) != 1 || out[0].Document["cacheWitness"] != witness["cacheWitness"] {
		b.Fatalf("persisted output witness missing: %v", err)
	}
	b.Log("verified selected source values persisted hit")
}
