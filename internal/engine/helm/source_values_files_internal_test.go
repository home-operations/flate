package helm

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"oras.land/oras-go/v2/errdef"

	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/gitrepo"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func sourceValuesCacheFixture(t *testing.T) (string, *store.Store, *manifest.HelmRelease) {
	t.Helper()
	root := t.TempDir()
	testutil.WriteFile(t, root, "charts/demo/Chart.yaml", manifesttest.ChartMetadata("demo", "1.0.0"))
	testutil.WriteFile(t, root, "charts/demo/values.yaml", manifesttest.YAML(map[string]string{"marker": "default"}))
	testutil.WriteFile(
		t,
		root,
		"charts/demo/templates/cm.yaml",
		manifesttest.YAML(manifesttest.ConfigMap("", "demo", map[string]string{"marker": "{{ .Values.marker }}"})),
	)
	testutil.WriteFile(t, root, "config/prod.yaml", manifesttest.YAML(map[string]string{"marker": "first"}))
	location, err := gitrepo.Locate(t.Context(), root, root)
	assert.NoError(t, err)
	admittedDirectory, err := gittree.OpenDirectory(t.Context(), location)
	assert.NoError(t, err)
	admitted := admittedDirectory.Artifact()
	assert.NoError(t, admittedDirectory.Close())
	hr := &manifest.HelmRelease{
		Name:      "demo",
		Namespace: "apps",
		Chart: manifest.HelmChart{
			Name: "charts/demo",
			Source: manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindGitRepository,
				Namespace: "apps",
				Name:      "repo",
			},
		},
		ChartValuesFiles:         []string{"config/prod.yaml"},
		IgnoreMissingValuesFiles: true,
	}
	st := store.New()
	st.SetArtifact(hr.ChartSource(), &store.SourceArtifact{FS: admitted.FS})
	return root, st, hr
}

func TestTemplateCache_SourceRootValuesFiles(t *testing.T) {
	t.Parallel()
	root, st, hr := sourceValuesCacheFixture(t)
	cacheRoot := t.TempDir()
	owner := cachetest.New(t, cacheRoot, cache.New)
	cli := NewClient(owner, nil)
	cliSources := NewSources(st, nil)
	first, receipt34, err := testutil.RenderMaps(
		cli.Template(t.Context(), hr, nil, RenderOptions{Options: Options{}, Sources: cliSources}),
	)
	if err == nil {
		{
			recordErr := cli.cache.RecordRender(
				t.Context(),
				cache.RenderAcceptance{
					Owner:   hr.Named(),
					Receipt: receipt34,
					Records: emptyRenderInventory,
					Sources: []manifest.SourceEvidence{},
				},
			)
			assert.NoError(t, recordErr)
		}
	}

	assert.NoError(t, err)
	assert.FatalIf(t, !hasRenderField(first, "marker", "first"), "%v", first)
	t.Run(
		"persistent reuse",
		func(t *testing.T) { t.Parallel(); testTemplateCacheSourceRootValuesFilesPersistentReuse(t) },
	)
	t.Run("packaged cache cannot mask missing source values", func(t *testing.T) {
		t.Parallel()
		testTemplateCacheSourceRootValuesFilesPackagedCacheCannotMaskMissingSourceValues(t)
	},
	)
	cli.assertSourceValuesChanges(t, hr, root, cliSources)
}

func (c *Client) assertSourceValuesChanges(t *testing.T, hr *manifest.HelmRelease, root string, cliSources Sources) {
	t.Helper()
	initial, err := loadDecodedChart(t.Context(), c, hr, cliSources)
	assert.NoError(t, err)
	for _, marker := range []string{"changed", "", "added"} {
		if marker == "" {
			assert.NoError(t, os.Remove(filepath.Join(root, "config", "prod.yaml")))
		} else {
			testutil.WriteFile(t, root, "config/prod.yaml", manifesttest.YAML(map[string]string{"marker": marker}))
		}
		out, receipt39, err := testutil.RenderMaps(
			c.Template(t.Context(), hr, nil, RenderOptions{Options: Options{}, Sources: cliSources}),
		)
		if err == nil {
			{
				recordErr := c.cache.RecordRender(
					t.Context(),
					cache.RenderAcceptance{
						Owner:   hr.Named(),
						Receipt: receipt39,
						Records: emptyRenderInventory,
						Sources: []manifest.SourceEvidence{},
					},
				)
				assert.NoError(t, recordErr)
			}
		}

		assert.NoError(t, err)
		want := marker
		if want == "" {
			want = "default"
		}
		assert.FatalIf(t, !hasRenderField(out, "marker", want), "%v", out)
		repeated, receipt40, err := testutil.RenderMaps(
			c.Template(t.Context(), hr, nil, RenderOptions{Options: Options{}, Sources: cliSources}),
		)
		if err == nil {
			{
				recordErr := c.cache.RecordRender(
					t.Context(),
					cache.RenderAcceptance{
						Owner:   hr.Named(),
						Receipt: receipt40,
						Records: emptyRenderInventory,
						Sources: []manifest.SourceEvidence{},
					},
				)
				assert.NoError(t, recordErr)
			}
		}

		assert.NoError(t, err)
		assert.Diff(t, repeated, out)
		loaded, err := loadDecodedChart(t.Context(), c, hr, cliSources)
		assert.NoError(t, err)
		assert.Equal(t, loaded.chart == initial.chart, true)
	}
}

func testTemplateCacheSourceRootValuesFilesPersistentReuse(t *testing.T) {
	t.Helper()

	persistent := cache.RenderPersistenceDisabledReason() == ""
	sourceValuesCacheFixtureRoot, st, hr := sourceValuesCacheFixture(t)
	cacheRoot := t.TempDir()
	owner := cachetest.New(t, cacheRoot, cache.New)
	newClientCli := NewClient(owner, nil)
	newSourcesCliSources := NewSources(st, nil)
	first, receipt35, err := testutil.RenderMaps(
		newClientCli.Template(t.Context(), hr, nil, RenderOptions{Options: Options{}, Sources: newSourcesCliSources}),
	)
	if err == nil {
		{
			recordErr := newClientCli.cache.RecordRender(
				t.Context(),
				cache.RenderAcceptance{
					Owner:   hr.Named(),
					Receipt: receipt35,
					Records: emptyRenderInventory,
					Sources: []manifest.SourceEvidence{},
				},
			)
			assert.NoError(t, recordErr)
		}
	}

	assert.NoError(t, err)
	initial, err := loadDecodedChart(t.Context(), newClientCli, hr, newSourcesCliSources)
	assert.NoError(t, err)
	initial.values, initial.valuesErr = newClientCli.observeValuesFiles(
		t.Context(),
		&initial,
		hr.ChartValuesFiles,
		true,
	)
	assert.NoError(t, initial.valuesErr)
	key := computeTemplateKey(&initial, map[string]any{}, Options{}, hr)
	assert.FatalIf(t, key == "", "%s", "fixture has no completed-output key")
	r, _, _, err := owner.Blob(
		t.Context(),
		cache.BlobKey{Content: key, Render: cache.RenderAccepted},
		&cache.Policy{MaxAge: cache.Forever},
		nil,
	)
	if persistent {
		assert.NoError(t, err)
		data, readErr := fs.ReadFile(r, "content")
		assert.NoError(t, readErr)

		var record renderRecord
		assert.NoError(t, decodeTestRecord(t.Context(), data, &record))
		decoded, decodeErr := testutil.DecodeRender(record.Output)
		assert.NoError(t, decodeErr)
		assert.Diff(t, decoded, first)
	} else {
		assert.Equal(t, errors.Is(err, errdef.ErrNotFound), true)
		assert.Equal(t, r == nil, true)
	}

	cached := append(slices.Clone(first), map[string]any{"witness": "persistent hit witness"})
	_, _, _, err = owner.Blob(
		t.Context(),
		cache.BlobKey{Content: key, Render: cache.RenderAccepted},
		&cache.Policy{},
		func(_ context.Context, w cache.ProducerInput) (cache.ProducerResult, error) {
			writeTestRecordErr := writeTestRecord(t.Context(),
				w,
				cache.BlobKey{Content: key, Render: cache.RenderAccepted},
				&renderRecord{Output: encodedRender(t, cached), Analysis: initial.analyze()},
			)
			return cache.ProducerResult{}, writeTestRecordErr
		},
	)
	assert.NoError(t, err)

	fresh := NewClient(cachetest.New(t, cacheRoot, cache.New), nil)
	freshSources := NewSources(st, nil)
	hit, receipt36, err := testutil.RenderMaps(
		fresh.Template(t.Context(), hr, nil, RenderOptions{Options: Options{}, Sources: freshSources}),
	)
	if err == nil {
		{
			recordErr := fresh.cache.RecordRender(
				t.Context(),
				cache.RenderAcceptance{
					Owner:   hr.Named(),
					Receipt: receipt36,
					Records: emptyRenderInventory,
					Sources: []manifest.SourceEvidence{},
				},
			)
			assert.NoError(t, recordErr)
		}
	}

	assert.NoError(t, err)
	want := first
	if persistent {
		want = cached
	}
	assert.Diff(t, hit, want)
	fresh.assertSourceValuesChanges(t, hr, sourceValuesCacheFixtureRoot, freshSources)
}

func testTemplateCacheSourceRootValuesFilesPackagedCacheCannotMaskMissingSourceValues(t *testing.T) {
	t.Helper()

	persistent := cache.RenderPersistenceDisabledReason() == ""
	sourceValuesCacheFixtureRoot2, st, hr := sourceValuesCacheFixture(t)
	artifact := st.GetArtifact(hr.ChartSource(), store.ArtifactContent).(*store.SourceArtifact)
	testutil.WriteFile(
		t,
		sourceValuesCacheFixtureRoot2,
		"charts/demo/prod.yaml",
		manifesttest.YAML(map[string]string{"marker": "packaged"}),
	)
	hr.Chart.Source.Kind = manifest.KindExternalArtifact
	hr.ChartValuesFiles = []string{"prod.yaml"}
	hr.IgnoreMissingValuesFiles = false
	packaged := *artifact
	packaged.FS = chartFixtureFS(hr, os.DirFS(filepath.Join(sourceValuesCacheFixtureRoot2, "charts", "demo")))
	st.SetArtifact(hr.ChartSource(), &packaged)
	cacheRoot := t.TempDir()
	owner := cachetest.New(t, cacheRoot, cache.New)
	newClientCli2 := NewClient(owner, nil)
	newSourcesCliSources2 := NewSources(st, nil)
	first, receipt37, err := testutil.RenderMaps(
		newClientCli2.Template(t.Context(), hr, nil, RenderOptions{Options: Options{}, Sources: newSourcesCliSources2}),
	)
	if err == nil {
		{
			recordErr := newClientCli2.cache.RecordRender(
				t.Context(),
				cache.RenderAcceptance{
					Owner:   hr.Named(),
					Receipt: receipt37,
					Records: emptyRenderInventory,
					Sources: []manifest.SourceEvidence{},
				},
			)
			assert.NoError(t, recordErr)
		}
	}

	assert.NoError(t, err)
	assert.FatalIf(t, !hasRenderField(first, "marker", "packaged"), "%v", first)
	initial, err := newClientCli2.describeChart(t.Context(), hr, newSourcesCliSources2.chartInput(hr))
	assert.NoError(t, err)
	key := computeTemplateKey(&initial, map[string]any{}, Options{}, hr)
	assert.FatalIf(t, key == "", "%s", "fixture has no completed-output key")
	r, _, _, err := owner.Blob(
		t.Context(),
		cache.BlobKey{Content: key, Render: cache.RenderAccepted},
		&cache.Policy{MaxAge: cache.Forever},
		nil,
	)
	if persistent {
		assert.NoError(t, err)
		data, readErr := fs.ReadFile(r, "content")
		assert.NoError(t, readErr)

		var record renderRecord
		assert.NoError(t, decodeTestRecord(t.Context(), data, &record))
		decoded, decodeErr := testutil.DecodeRender(record.Output)
		assert.NoError(t, decodeErr)
		assert.Diff(t, decoded, first)
		assert.FatalIf(t, record.Analysis == nil, "%s", "persisted record has no chart analysis")
	} else {
		assert.Equal(t, errors.Is(err, errdef.ErrNotFound), true)
		assert.Equal(t, r == nil, true)
	}

	sourceHR := hr.Clone()
	sourceHR.Chart.Source.Kind = manifest.KindGitRepository
	st.SetArtifact(sourceHR.ChartSource(), artifact)
	fresh := NewClient(cachetest.New(t, cacheRoot, cache.New), nil)
	freshSources := NewSources(st, nil)
	out, receipt38, err := testutil.RenderMaps(
		fresh.Template(t.Context(), sourceHR, nil, RenderOptions{Options: Options{}, Sources: freshSources}),
	)
	if err == nil {
		{
			recordErr := fresh.cache.RecordRender(
				t.Context(),
				cache.RenderAcceptance{
					Owner:   sourceHR.Named(),
					Receipt: receipt38,
					Records: emptyRenderInventory,
					Sources: []manifest.SourceEvidence{},
				},
			)
			assert.NoError(t, recordErr)
		}
	}

	assert.Diff(t, out, []map[string]any(nil))
	assert.FatalIf(
		t,
		!errors.Is(err, fs.ErrNotExist) || !errors.Is(err, manifest.ErrInput) ||
			!errors.Is(err, manifest.ErrFlux),
		"missing source values error = %v, want fs.ErrNotExist, ErrInput and ErrFlux",
		err,
	)
	assert.FatalIf(t, !strings.Contains(err.Error(), `read values file "prod.yaml"`), "%v", err)
	missing, err := fresh.describeChart(t.Context(), sourceHR, freshSources.chartInput(sourceHR))
	assert.NoError(t, err)
	missing.values, missing.valuesErr = fresh.observeValuesFiles(
		t.Context(), &missing, sourceHR.ChartValuesFiles,
		false,
	)
	assert.FatalIf(t, !errors.Is(missing.valuesErr, fs.ErrNotExist), "%v", missing.valuesErr)
	assert.Equal(t, computeTemplateKey(&missing, map[string]any{}, Options{}, sourceHR), key)
}
