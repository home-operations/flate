package helm

import (
	"bytes"
	"compress/gzip"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	chart "helm.sh/helm/v4/pkg/chart/v2"
	"helm.sh/helm/v4/pkg/chart/v2/loader"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestLoadFSChart_AutomaticArchiveSemantics(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		files map[string]string
	}{
		{"split roots", map[string]string{
			"a/Chart.yaml":            manifesttest.ChartMetadata("demo", "1.0.0"),
			"a/templates/first.yaml":  manifesttest.YAML(manifesttest.ConfigMap("", "from-first-root", nil)),
			"b/templates/second.yaml": manifesttest.YAML(manifesttest.ConfigMap("", "from-other-root", nil)),
		}},
		{"multiple metadata roots", map[string]string{"a/Chart.yaml": manifesttest.ChartMetadata("first", "1.0.0"), "b/Chart.yaml": manifesttest.ChartMetadata("last", "2.0.0"), "b/templates/cm.yaml": manifesttest.YAML(manifesttest.ConfigMap("", "from-other-root", nil))}},
		{"single root", map[string]string{"demo/Chart.yaml": manifesttest.ChartMetadata("demo", "1.0.0")}},
		{"collisions", map[string]string{
			"a/Chart.yaml":  manifesttest.ChartMetadata("first", "1.0.0"),
			"b/Chart.yaml":  manifesttest.ChartMetadata("last", "2.0.0"),
			"a/values.yaml": manifesttest.YAML(map[string]string{"answer": "first"}), "b/values.yaml": manifesttest.YAML(map[string]string{"answer": "last"}),
			"a/templates/cm.yaml": manifesttest.YAML(manifesttest.ConfigMap("", "first", nil)),
			"b/templates/cm.yaml": manifesttest.YAML(manifesttest.ConfigMap("", "last", nil)),
		}},
		{"inert ignore", map[string]string{
			"demo/Chart.yaml":              manifesttest.ChartMetadata("demo", "1.0.0"),
			"demo/.helmignore":             "templates/excluded.yaml\n",
			"demo/templates/excluded.yaml": manifesttest.YAML(manifesttest.ConfigMap("", "excluded", nil)),
			"demo/templates/.hidden":       manifesttest.YAML(manifesttest.ConfigMap("", "hidden", nil)),
		}},
		{"invalid ignore", map[string]string{
			"demo/Chart.yaml": manifesttest.ChartMetadata("demo", "1.0.0"), "demo/.helmignore": "**\n",
		}},
		{"backslashes", map[string]string{`demo\Chart.yaml`: manifesttest.ChartMetadata("demo", "1.0.0"), `demo\templates\cm.yaml`: manifesttest.YAML(manifesttest.ConfigMap("", "windows", nil))}},
		{"absolute", map[string]string{`demo\/outside`: "outside"}},
		{"drive", map[string]string{"demo/C:/file": "outside"}},
		{"parent prefix", map[string]string{"demo/..notes": "outside"}},
		{"base", map[string]string{"README": "outside"}},
		{"initial metadata component", map[string]string{"Chart.yaml/other": "outside"}},
		{"root metadata", map[string]string{"Chart.yaml": manifesttest.ChartMetadata("root", "1.0.0"), "templates/cm.yaml": manifesttest.YAML(manifesttest.ConfigMap("", "root", nil))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testLoadFSChartAutomaticArchiveSemanticsCase(t, &tc)
		},
		)
	}
}

func testLoadFSChartAutomaticArchiveSemanticsCase(
	t *testing.T,
	testCaseInput *struct {
		name  string
		files map[string]string
	},
) {
	t.Helper()

	want, wantErr := loader.LoadArchive(
		bytes.NewReader(testutil.TarGz(t, testCaseInput.files, 0o644, gzip.DefaultCompression)),
	)
	input := fstest.MapFS{}
	for name, content := range testCaseInput.files {
		input[name] = &fstest.MapFile{Data: []byte(content), ModTime: time.Unix(0, 0)}
	}
	st := store.New()
	hr := newHR()
	hr.Chart = manifest.HelmChart{
		Source: manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindOCIRepository,
			Namespace: hr.Namespace,
			Name:      "input",
		},
	}
	st.SetArtifact(hr.ChartSource(), &store.SourceArtifact{Kind: manifest.KindOCIRepository, FS: input})
	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)
	sources := NewSources(st, nil)
	got, gotErr := loadDecodedChart(t.Context(), cli, hr, sources)
	if wantErr != nil {
		if gotErr == nil {
			t.Fatalf("Helm rejected archive with %v; flate loaded %s", wantErr, got.chart.Name())
		}
		assert.FatalIf(
			t,
			!strings.Contains(gotErr.Error(), wantErr.Error()),
			"Helm error %v; flate error %v",
			wantErr,
			gotErr,
		)
		return
	}
	t.Logf("Helm accepted chart %q with %d templates", want.Name(), len(want.Templates))
	assert.FatalIf(t, gotErr != nil, "Helm accepted archive; flate failed: %v", gotErr)
	{
		diff := cmp.Diff(
			want,
			got.chart,
			cmp.AllowUnexported(chart.Chart{}),
			cmpopts.IgnoreFields(chart.Chart{}, "parent"),
		)
		assert.ErrorIf(t, diff != "", "chart (-want +got):\n%s", diff)
	}
	if testCaseInput.name == "split roots" || testCaseInput.name == "multiple metadata roots" {
		docs, _, err := testutil.RenderMaps(cli.Template(t.Context(), hr, nil, RenderOptions{Sources: sources}))
		assert.NoError(t, err)
		assert.Equal(t, len(docs), len(want.Templates))
	}
}
