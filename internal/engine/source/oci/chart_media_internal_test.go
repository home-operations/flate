package oci

import (
	"bytes"
	"errors"
	"io/fs"
	"testing"

	chartv2 "helm.sh/helm/v4/pkg/chart/v2"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/testutil/fetchtest"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"helm.sh/helm/v4/pkg/registry"

	"github.com/home-operations/flate/internal/engine/source"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/helmchart"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/pkg/manifest"
)

func helmChartArtifact(t *testing.T) fakeOCIArtifact {
	t.Helper()
	meta := chartv2.Metadata{APIVersion: chartv2.APIVersionV2, Name: "app", Version: "1.0.0"}
	art := newFakeOCIArtifact(t, map[string]string{"Chart.yaml": manifesttest.YAML(meta)})
	art.config = manifesttest.JSON(meta).Raw
	return art
}

func TestFetcher_ChartMediaSelector(t *testing.T) {
	t.Parallel()
	for _, media := range []string{registry.ChartLayerMediaType, registry.LegacyChartLayerMediaType} {
		t.Run(media, func(t *testing.T) {
			t.Parallel()
			art := helmChartArtifact(t)
			data := mustManifestJSON(t,
				manifestBlob{data: art.config, mediaType: registry.ConfigMediaType},
				manifestBlob{data: art.layer, mediaType: media},
			)
			srv := startFakeRegistry(t, data, art.config, art.layer)
			repo := &manifest.OCIRepository{
				URL:       "oci://" + mustURL(t, srv.URL).Host + "/charts/app",
				Insecure:  true,
				Reference: &sourcev1.OCIRepositoryRef{Tag: "1.0.0"},
			}
			f := &Fetcher{Network: newTestNetwork(t), Cache: cachetest.New(t, t.TempDir(), sourcecache.New)}
			got, err := fetchtest.Fetch(
				t.Context(),
				f.Fetch,
				repo,
				(testInputs{}).readSet(repo),
				&sourcecache.Policy{},
				nil,
			)
			assert.FatalIf(t, err != nil || got == nil, "default request: artifact=%v error=%v", got, err)
			{
				_, readFileErr := fs.ReadFile(got.FS, "Chart.yaml")
				assert.NoError(t, readFileErr)
			}

			explicit := *repo
			explicit.LayerSelector = &sourcev1.OCILayerSelector{MediaType: registry.ChartLayerMediaType}
			got, err = fetchtest.Fetch(
				t.Context(),
				f.Fetch,
				&explicit,
				(testInputs{}).readSet(&explicit),
				&sourcecache.Policy{},
				nil,
			)
			if media == registry.ChartLayerMediaType {
				assert.FatalIf(t, err != nil || got == nil, "explicit chart selector: artifact=%v error=%v", got, err)
			} else {
				assert.FatalIf(
					t,
					got != nil || !errors.Is(err, manifest.ErrFlux),
					"explicit chart selector must reject a different media type: artifact=%v error=%v",
					got,
					err,
				)
			}
		})
	}
}

func TestFetcher_ChartMediaAfterProvenance(t *testing.T) {
	t.Parallel()
	for _, media := range []string{registry.ChartLayerMediaType, registry.LegacyChartLayerMediaType} {
		t.Run(media, func(t *testing.T) {
			t.Parallel()
			testFetcherChartMediaAfterProvenanceCase(t, &media)
		},
		)
	}
}

func TestFetcher_ChartMediaCacheIsolation(t *testing.T) {
	t.Parallel()
	generic := newFakeOCIArtifact(t, map[string]string{"file.yaml": "generic"})
	chart := newFakeOCIArtifact(t, map[string]string{"file.yaml": "chart"})
	data := mustManifestJSON(
		t,
		manifestBlob{data: generic.config, mediaType: "application/vnd.cncf.flux.config.v1+json"},
		manifestBlob{data: generic.layer, mediaType: "application/vnd.cncf.flux.content.v1.tar+gzip"},
		manifestBlob{data: chart.layer, mediaType: registry.ChartLayerMediaType},
	)
	srv := startFakeRegistry(t, data, generic.config, generic.layer, chart.layer)
	repo := &manifest.OCIRepository{
		URL:       "oci://" + mustURL(t, srv.URL).Host + "/artifact",
		Insecure:  true,
		Reference: &sourcev1.OCIRepositoryRef{Tag: "latest"},
	}
	f := &Fetcher{Network: newTestNetwork(t), Cache: cachetest.New(t, t.TempDir(), sourcecache.New)}
	gotGeneric, err := fetchtest.Fetch(
		t.Context(),
		f.Fetch,
		repo,
		(testInputs{}).readSet(repo),
		&sourcecache.Policy{},
		nil,
	)
	assert.NoError(t, err)

	gotChart, err := fetchtest.Fetch(
		t.Context(),
		f.FetchChart,
		repo,
		(testInputs{}).readSet(repo),
		&sourcecache.Policy{},
		nil,
	)
	assert.NoError(t, err)

	assert.Equal(t, mustReadFile(t, gotGeneric.FS, "file.yaml"), "generic")
	assert.Equal(t, mustReadFile(t, gotChart.FS, "file.yaml"), "chart")
}

func testFetcherChartMediaAfterProvenanceCase(
	t *testing.T, media *string,
) {
	t.Helper()

	art := helmChartArtifact(t)
	prov := []byte("plain provenance")
	data := mustManifestJSON(t,
		manifestBlob{data: art.config, mediaType: registry.ConfigMediaType},
		manifestBlob{data: prov, mediaType: registry.ProvLayerMediaType},
		manifestBlob{data: art.layer, mediaType: *media},
	)
	srv := startFakeRegistry(t, data, art.config, art.layer, prov)
	url := "oci://" + mustURL(t, srv.URL).Host
	repo := &manifest.OCIRepository{
		Name:      "app",
		Namespace: "ns",
		URL:       url + "/charts/app",
		Insecure:  true,
		Reference: &sourcev1.OCIRepositoryRef{Tag: "1.0.0"},
	}
	cache := cachetest.New(t, t.TempDir(), sourcecache.New)
	network := newTestNetwork(t)
	f := &Fetcher{Network: network, Cache: cache}
	got, err := fetchtest.Fetch(t.Context(), f.Fetch, repo, (testInputs{}).readSet(repo), &sourcecache.Policy{}, nil)
	assert.ErrorIf(
		t,
		got != nil || !errors.Is(err, manifest.ErrFlux),
		"default OCI extract must fail on first provenance layer: artifact=%v error=%v",
		got,
		err,
	)
	copyRepo := *repo
	copyRepo.LayerSelector = &sourcev1.OCILayerSelector{Operation: sourcev1.OCILayerCopy}
	got, err = fetchtest.Fetch(
		t.Context(),
		f.Fetch,
		&copyRepo,
		(testInputs{}).readSet(&copyRepo),
		&sourcecache.Policy{},
		nil,
	)
	assert.NoError(t, err)

	data, err = fs.ReadFile(got.FS, source.OCICopiedLayerFilename)
	assert.ErrorIf(
		t,
		err != nil || !bytes.Equal(data, prov),
		"default OCI copy=%q error=%v; want exact provenance bytes",
		data,
		err,
	)
	r := &manifest.HelmRepository{
		Name:      "charts",
		Namespace: "ns",
		URL:       url + "/charts",
		Type:      sourcev1.HelmRepositoryTypeOCI,
		Insecure:  true,
	}
	hc := &manifest.HelmChartSource{
		Name: "app", Namespace: r.Namespace,
		Chart:   "app",
		Version: "1.0.0",
		SourceRef: sourcev1.LocalHelmChartSourceReference{
			Kind: manifest.KindHelmRepository,
			Name: r.Name,
		},
	}
	reads := (testInputs{repos: func(string, string) *manifest.HelmRepository { return r }}).readSet(hc)
	charts := helmchart.New(f, helmchart.Config{Cache: cache, Network: network})
	chart, err := fetchtest.Fetch(t.Context(), charts.Fetch, hc, reads, &sourcecache.Policy{}, nil)
	assert.FatalIf(
		t,
		err != nil || chart == nil,
		"chart acquisition after same-spec OCI failure: artifact=%v error=%v",
		chart,
		err,
	)
	{
		got := mustReadFile(t, chart.FS, "Chart.yaml")
		assert.FatalIf(t, got != manifesttest.ChartMetadata(hc.Chart, hc.Version), "chart content=%q", got)
	}
	if chart.Kind != manifest.KindHelmChart {
		t.Fatalf("chart kind=%s", chart.Kind)
	}
}
