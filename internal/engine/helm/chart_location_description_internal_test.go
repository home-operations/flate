package helm

import (
	"errors"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	chart "helm.sh/helm/v4/pkg/chart/v2"

	"github.com/home-operations/flate/internal/engine/helm/chartinput"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestDescription_CurrentChartLocation(t *testing.T) {
	t.Parallel()
	input := fstest.MapFS{
		"first/Chart.yaml":  {Data: []byte(manifesttest.ChartMetadata("demo", "invalid"))},
		"second/Chart.yaml": {Data: []byte(manifesttest.ChartMetadata("demo", "invalid"))},
	}
	root := t.TempDir()
	for _, tc := range []struct {
		name     string
		artifact store.SourceArtifact
		wantRoot string
	}{
		{name: "ordinary", artifact: store.SourceArtifact{FS: input}},
		{name: "checkout", artifact: store.SourceArtifact{
			FS: input, Provider: store.ProviderAlias,
			LocalPath: filepath.Join(root, "mount"), LocalRoot: filepath.Join(root, "checkout"),
		}, wantRoot: filepath.Join(root, "checkout")},
		{name: "generated", artifact: store.SourceArtifact{
			FS: input, Provider: store.ProviderGenerator, LocalPath: "/.flate-sources/digest/default/repo",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			hr := minimalHR()
			hr.Chart = manifest.HelmChart{
				Name: "first",
				Source: manifest.NamedResource{
					Group:     manifest.SourceDomain,
					Kind:      manifest.KindGitRepository,
					Name:      "repo",
					Namespace: "default",
				},
			}
			st.SetArtifact(hr.ChartSource(), &tc.artifact)
			cli := NewClient(cachetest.New(t, "", cache.New), nil)
			cliSources := NewSources(st, nil)
			for _, location := range []string{"first", "second"} {
				request := hr.Clone()
				request.Chart.Name = location
				_, receipt, err := testutil.RenderMaps(
					cli.Template(t.Context(), request, nil, RenderOptions{Sources: cliSources}),
				)
				if err == nil {
					assert.NoError(t, cli.cache.RecordRender(t.Context(), cache.RenderAcceptance{
						Owner: request.Named(), Receipt: receipt,
						Records: emptyRenderInventory, Sources: []manifest.SourceEvidence{},
					}))
				}
				assert.FatalIf(t, !errors.Is(err, manifest.ErrInput) || !errors.Is(err, manifest.ErrFlux) ||
					!strings.Contains(err.Error(), "load chart "+filepath.Join(tc.wantRoot, location)+": validation:"),
					"location %q: got %v", location, err)
			}
		})
	}
}

func TestDescription_DependencyErrorLocation(t *testing.T) {
	t.Parallel()
	t.Run("alias checkout", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		artifact := store.SourceArtifact{
			FS: fstest.MapFS{
				"parent/Chart.yaml": {
					Data: []byte(
						manifesttest.YAML(
							chart.Metadata{
								APIVersion: chart.APIVersionV2,
								Name:       "parent",
								Version:    "1.0.0",
								Dependencies: []*chart.Dependency{
									{Name: "child", Version: "1.0.0", Repository: "file://../missing"},
								},
							},
						),
					),
				},
			},
			Provider:  store.ProviderAlias,
			LocalPath: filepath.Join(root, "mount"),
			LocalRoot: filepath.Join(root, "checkout"),
		}
		hr := minimalHR()
		hr.Chart = manifest.HelmChart{
			Name:   "parent",
			Source: manifest.NamedResource{Kind: manifest.KindGitRepository},
		}
		_, err := NewClient(nil, nil).describeChart(t.Context(), hr, &artifact)
		assert.FatalIf(t, err == nil, "expected a dependency read error")
		assert.Equal(t, errors.Is(err, manifest.ErrInput), true)
		assert.Equal(t, errors.Is(err, manifest.ErrFlux), true)
		assert.Equal(t, errors.Is(err, fs.ErrNotExist), true)
		assert.Equal(t, err.Error(), "load chart "+filepath.Join(artifact.LocalRoot, "parent")+
			": dependency child (file://../missing): stat missing: file does not exist")
	})

	t.Run("pinned cache hit", func(t *testing.T) {
		t.Parallel()
		client := NewClient(nil, nil)
		selector := chartSelector{Pin: "pinned-source", Path: "requested"}
		client.rememberDescription(&chartDescription{
			key:        manifest.Fingerprint(selector),
			location:   "resolved",
			needsBuild: true,
			captured: capturedChart{dependencies: &chartinput.Description{
				Dependencies: []chartinput.Dependency{{
					Name: "child",
					Declaration: chart.Dependency{
						Name:       "child",
						Repository: "file://../missing",
					},
				}},
			}},
		}, nil)
		_, err := client.describeInput(t.Context(), fstest.MapFS{}, selector, &store.SourceArtifact{})
		assert.FatalIf(t, err == nil, "expected a dependency read error")
		assert.Equal(t, errors.Is(err, manifest.ErrInput), true)
		assert.Equal(t, errors.Is(err, manifest.ErrFlux), true)
		assert.Equal(t, errors.Is(err, fs.ErrNotExist), true)
		assert.Equal(t, err.Error(),
			"load chart resolved: dependency child (file://../missing): stat missing: file does not exist")
	})
}
