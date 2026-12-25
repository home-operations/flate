package helm

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	chart "helm.sh/helm/v4/pkg/chart/v2"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	"sigs.k8s.io/yaml"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestLoadChart_ValidationAcrossSources(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{manifest.KindOCIRepository, manifest.KindHelmChart, manifest.KindGitRepository} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			st, hr, dir := ociRenderFixture(t)
			hr = hr.Clone()
			hr.Chart.Source.Kind = kind
			if kind != manifest.KindOCIRepository {
				hr.ChartRef = nil
			}
			writeChartFiles(t, dir, "podinfo", "invalid")
			st.SetArtifact(
				manifest.NamedResource{Group: manifest.SourceDomain, Kind: kind, Namespace: "apps", Name: "podinfo"},
				&store.SourceArtifact{Kind: kind, FS: chartFixtureFS(hr, os.DirFS(dir)), LocalPath: dir},
			)
			cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)
			cliSources := NewSources(st, nil)
			_, err := loadDecodedChart(t.Context(), cli, hr, cliSources)
			_, typed := errors.AsType[chart.ValidationError](err)

			assert.FatalIf(
				t,
				!typed || !errors.Is(err, manifest.ErrInput) || !errors.Is(err, manifest.ErrFlux),
				"validation chain = %v",
				err,
			)
		})
	}
}

func TestLoadChart_sContentWithMemoryOwner(t *testing.T) {
	t.Parallel()
	st, hr, first := ociRenderFixture(t)
	hr = hr.Clone()
	hr.ChartRef = nil
	hr.Chart.Source.Kind = manifest.KindGitRepository
	second := t.TempDir()
	writeChartFiles(t, second, "podinfo", "6.15.0")
	testutil.WriteFile(t, second, "prod.yaml", manifesttest.YAML(map[string]string{"marker": "second"}))
	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)
	cliSources := NewSources(st, nil)
	var previous string
	for i, dir := range []string{first, second} {
		st.SetArtifact(
			manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindGitRepository,
				Namespace: "apps",
				Name:      "podinfo",
			},
			&store.SourceArtifact{
				Kind:      manifest.KindGitRepository,
				FS:        chartFixtureFS(hr, os.DirFS(dir)),
				LocalPath: dir,
			},
		)
		loaded, err := loadDecodedChart(t.Context(), cli, hr, cliSources)

		assert.NoError(t, err)

		assert.FatalIf(t, chartValuesCacheKey(&loaded, hr.ChartValuesFiles, false, "") == "" ||
			chartValuesCacheKey(&loaded, hr.ChartValuesFiles,
				false,
				"",
			) == previous, "%s", "different chart content shared a fingerprint")

		merged, err := cli.mergeChartValuesFiles(t.Context(), &loaded, hr.ChartValuesFiles, false)

		assert.NoError(t, err)

		assert.Equal(t, merged["marker"], any([]string{"original", "second"}[i]))
		previous = chartValuesCacheKey(&loaded, hr.ChartValuesFiles, false, "")
	}
}

func TestLoadChart_SharedChartRetainsValuesFingerprint(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{manifest.KindGitRepository, manifest.KindOCIRepository} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			testLoadChartSharedChartRetainsValuesFingerprintCase(
				t,
				&kind,
			)
		},
		)
	}
}

func loadDecodedChart(
	ctx context.Context,
	c *Client,
	hr *manifest.HelmRelease,
	sources Sources,
) (chartDescription, error) {
	d, err := c.describeChart(ctx, hr, sources.chartInput(hr))
	if err != nil {
		return chartDescription{}, err
	}
	if err := c.decodeChart(ctx, &d, &RenderOptions{}); err != nil {
		return chartDescription{}, err
	}
	return d, nil
}

func chartFixtureDescription(t *testing.T, ch *chart.Chart) chartDescription {
	t.Helper()
	root := t.TempDir()
	assert.NoError(t, chartutil.SaveDir(ch, root))
	data, err := yaml.Marshal(ch.Values)
	assert.NoError(t, err)
	testutil.WriteFile(t, root, filepath.Join(ch.Name(), "values.yaml"), string(data))
	captured, _, err := captureChart(t.Context(), os.DirFS(root), ch.Name(), false)
	assert.NoError(t, err)
	fingerprint := captured.fingerprint()
	return chartDescription{
		chart:       ch,
		captured:    captured,
		fingerprint: fingerprint,
		key:         fingerprint,
		location:    ch.Name(),
		analysis: &chartAnalysis{
			Version:        ch.Metadata.Version,
			Templates:      chartTemplateText(ch),
			Allowed:        knownTopLevelKeys(ch),
			RequiresLoader: requiresChartLoader(ch),
		},
	}
}

func TestSourceResolver_SharedClientDeclarations(t *testing.T) {
	t.Parallel()
	t.Run(
		"work_invocations",
		func(t *testing.T) {
			t.Parallel()
			owner := cachetest.New(t, "", sourcecache.New)
			client := NewClient(owner, nil)
			var work [2]manifest.WorkRecorder
			var docs [2][]manifest.DocOccurrence
			var errs [2]error
			var sources [2]Sources
			var releases [2]*manifest.HelmRelease
			for side := range work {
				st, hr, dir := ociRenderFixture(t)
				hr = hr.Clone()
				hr.Name = []string{"first", "second"}[side]
				src := &manifest.OCIRepository{Name: hr.Name, Namespace: "apps", URL: "oci://example.test/podinfo"}
				hr.Chart.Source, hr.ChartRef.Name = src.Named(), src.Name
				st.AddObject(src)
				st.AddObject(hr)
				st.SetArtifact(
					hr.Chart.Source,
					&store.SourceArtifact{
						Kind: manifest.KindOCIRepository,
						FS: chartFixtureFS(
							hr,
							os.DirFS(
								dir,
							),
						),
						LocalPath: dir,
						Digest:    "sha256:ff3d3e14728f75476ed4d43c14f80d52d81d36bc16906843463d464c6146f0d8",
						Revision:  "6.15.0@sha256:ff3d3e14728f75476ed4d43c14f80d52d81d36bc16906843463d464c6146f0d8",
					},
				)
				sources[side], releases[side] = NewSources(st, nil), hr
				work[side].Key = manifest.WorkKey{
					Tree: manifest.TreeID{
						Cluster: manifest.ClusterID(
							hr.Name,
						),
						Side: manifest.TreeHead,
					},
					Owner:  hr.Named(),
					Source: hr.Chart.Source,
				}
			}
			var wg sync.WaitGroup
			for side := range work {
				wg.Go(
					func() {
						docs[side], _, errs[side] = client.Template(
							t.Context(),
							releases[side],
							map[string]any{
								"marker": releases[side].Name,
							},
							RenderOptions{
								Sources: sources[side],
								Work:    work[side].Scope().RenderWork(),
							},
						)
					},
				)
			}
			wg.Wait()
			for side := range work {
				assert.NoError(t, errs[side])
				assert.Equal(t, hasRenderField(testutil.DocumentMaps(docs[side]), "marker", releases[side].Name), true)
				var engines manifest.WorkCounts
				for _, record := range work[side].Scope().Snapshot(0).Normalize() {
					assert.Equal(t, record.Key.Tree, work[side].Key.Tree)
					assert.Equal(t, record.Key.Owner, releases[side].Named())
					assert.Equal(t, record.Key.Source, releases[side].Chart.Source)
					if record.Key.Phase == manifest.WorkHelm {
						engines.Add(&record.Counts)
					}
				}
				assert.Equal(t, engines, manifest.WorkCounts{Attempts: 1, Completed: 1})
			}
		},
	)
	st := store.New()
	parent := &manifest.Kustomization{Name: "materializer", Namespace: "apps"}
	raw := &manifest.HelmRepository{Name: "covered", Namespace: "apps", URL: "https://raw.example"}
	for _, object := range []manifest.BaseManifest{parent, raw} {
		st.AddObject(object)
	}
	st.SetDiscoveryIndex(&manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
		raw.Named(): {Productions: []manifest.Production{{Owner: parent.Named(), Source: manifest.BootstrapSourceID}}},
	}})
	resolver := NewSources(st, nil)
	assert.FatalIf(t, resolver.Declaration(raw.Named()) != nil, "%v", "provisional source reached shared resolver")
	accepted := *raw
	accepted.URL = "https://accepted.example"
	_, _, next := st.GetEmission(parent.Named())
	t.Cleanup(next.Finish)
	next.Children = []store.Child{{Obj: &accepted}}
	st.RecordEmitted(parent.Named(), &next, nil)
	st.UpdateStatus(
		parent.Named(),
		store.StatusInfo{Status: store.StatusPending, Reason: "", Message: "other children pending"},
	)
	assert.FatalIf(
		t,
		resolver.Declaration(raw.Named()) != &accepted,
		"%v",
		"shared resolver lost effective accepted source",
	)
}

func testLoadChartSharedChartRetainsValuesFingerprintCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	st, hr, dir := ociRenderFixture(t)
	hr = hr.Clone()
	hr.Chart.Source.Kind = (*testCaseInput)
	if (*testCaseInput) == manifest.KindGitRepository {
		hr.ChartRef = nil
	}
	st.SetArtifact(
		manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      (*testCaseInput),
			Namespace: "apps",
			Name:      "podinfo",
		},
		&store.SourceArtifact{
			Kind:      manifest.KindOCIRepository,
			FS:        chartFixtureFS(hr, os.DirFS(dir)),
			LocalPath: dir,
		},
	)
	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)
	cliSources := NewSources(st, nil)
	withoutFiles := hr.Clone()
	withoutFiles.ChartValuesFiles = nil
	loaded, err := loadDecodedChart(t.Context(), cli, withoutFiles, cliSources)

	assert.NoError(t, err)

	assert.Equal(t, loaded.fingerprint == "", false)
	var results [2]chartDescription
	var failures [2]error
	var wg sync.WaitGroup
	for i := range results {
		wg.Go(func() {
			results[i], failures[i] = loadDecodedChart(t.Context(), cli, hr, cliSources)
		})
	}
	wg.Wait()
	for i := range results {
		result := results[i]

		assert.NoError(t, failures[i])

		assert.Equal(
			t,
			chartValuesCacheKey(&result, hr.ChartValuesFiles, false, ""),
			chartValuesCacheKey(&loaded, hr.ChartValuesFiles, false, ""),
		)
	}
	loaded = results[0]
	merged, err := cli.mergeChartValuesFiles(t.Context(), &loaded, hr.ChartValuesFiles, false)

	assert.NoError(t, err)

	assert.Equal(t, merged["marker"], any("original"))
}
