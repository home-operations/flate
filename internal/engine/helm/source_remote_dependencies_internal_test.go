package helm

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"

	chartv2 "helm.sh/helm/v4/pkg/chart/v2"

	"github.com/home-operations/flate/internal/engine/source"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/helmchart"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestPreparation_AcceptChartDependencyInOrder(t *testing.T) {
	t.Parallel()
	input := fstest.MapFS{
		"parent/Chart.yaml": {
			Data: []byte(
				manifesttest.YAML(
					chartv2.Metadata{
						APIVersion: chartv2.APIVersionV2,
						Name:       "parent",
						Version:    "1.0.0",
						Dependencies: []*chartv2.Dependency{
							{Name: "child", Alias: "zeta", Version: "1.0.0", Repository: "https://example.invalid"},
							{Name: "child", Alias: "alpha", Version: "1.0.0", Repository: "https://example.invalid"},
						},
					},
				),
			),
		},
	}
	client := NewClient(nil, nil)
	described, err := client.describeInput(t.Context(), input, chartSelector{Path: "parent"}, &store.SourceArtifact{})
	assert.NoError(t, err)
	preparation := Preparation{loaded: described}
	artifact := &store.SourceArtifact{FS: fstest.MapFS{
		"child/Chart.yaml": {Data: []byte(manifesttest.ChartMetadata("child", "1.0.0"))},
	}}
	hr := newHR()
	for i, name := range []string{"alpha", "zeta"} {
		before := preparation.loaded.captured.dependencyInputs()
		key := preparation.loaded.key
		dependencyErr := preparation.loaded.requireDependencies(t.Context(), client, hr, &RenderOptions{})
		assert.FatalIf(t, dependencyErr == nil, "dependency %s is already resolved", name)
		assert.Equal(
			t,
			dependencyErr.Error(),
			fmt.Sprintf("unresolved chart dependency %s (https://example.invalid)", name),
		)
		assert.NoError(t, preparation.AcceptChartDependency(t.Context(), artifact))
		after := preparation.loaded.captured.dependencyInputs()
		assert.Equal(t, before[i].Capture.Empty(), true)
		assert.Equal(t, after[i].Name, name)
		assert.Equal(t, after[i].Capture.Empty(), false)
		assert.Equal(t, preparation.loaded.key == key, false)
	}
	assert.Equal(t, described.captured.dependencyInputs()[0].Capture.Empty(), true)
	assert.NoError(t, preparation.loaded.requireDependencies(t.Context(), client, hr, &RenderOptions{}))
	loaded, err := preparation.loaded.captured.load()
	assert.NoError(t, err)
	assert.Equal(t, loaded.Dependencies()[0].Name(), "alpha")
	assert.Equal(t, loaded.Dependencies()[1].Name(), "zeta")
}

func TestPreparation_AcceptChartDependencyCaptureError(t *testing.T) {
	t.Parallel()
	files := fstest.MapFS{
		"child/Chart.yaml": {Data: []byte(manifesttest.ChartMetadata("child", "1.0.0"))},
	}
	input := chartOpenFS{FS: files, open: func(name string) (fs.File, error) {
		if name == "child/Chart.yaml" {
			return nil, fs.ErrPermission
		}
		return files.Open(name)
	}}
	root := t.TempDir()
	artifact := &store.SourceArtifact{
		FS: input, Provider: store.ProviderInput,
		LocalPath: filepath.Join(root, "mount"), LocalRoot: filepath.Join(root, "checkout"),
	}
	assert.Equal(t, artifact.OriginPath(artifact.LocalPath), artifact.LocalRoot)
	var preparation Preparation
	err := preparation.AcceptChartDependency(t.Context(), artifact)
	assert.FatalIf(t, !errors.Is(err, manifest.ErrInput) || !errors.Is(err, fs.ErrPermission),
		"capture lost its input category or cause: %v", err)
	assert.FatalIf(t, !strings.HasPrefix(err.Error(), "load chart "+artifact.LocalPath+": "),
		"capture lost its artifact path: %v", err)

	artifact.FS = chartOpenFS{FS: files, open: func(name string) (fs.File, error) {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
	}}
	err = preparation.AcceptChartDependency(t.Context(), artifact)
	assert.FatalIf(t, !errors.Is(err, manifest.ErrInput) || !errors.Is(err, manifest.ErrFlux) ||
		!errors.Is(err, fs.ErrNotExist), "missing chart lost its category or cause: %v", err)
	assert.Equal(t, err.Error(), "chart not found at .: open .: file does not exist")
}

func TestPrepareChart_RemoteDependency(t *testing.T) {
	t.Parallel()
	archive := chartArchive(t, fstest.MapFS{
		"Chart.yaml":        {Data: []byte(manifesttest.ChartMetadata("child", "1.0.0"))},
		"templates/cm.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "child-marker", nil)),
	})
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		username, password, ok := r.BasicAuth()
		if !ok || username != "user" || password != "password" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case testutil.HelmIndexPath():
			entry := testutil.IndexedChart("child", "1.0.0", "child.tgz", "")
			entry.APIVersion = chartv2.APIVersionV2
			_, _ = io.WriteString(w, testutil.HelmIndex(entry))
		case "/child.tgz":
			_, _ = w.Write(archive)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"mychart/Chart.yaml",
		manifesttest.YAML(
			chartv2.Metadata{
				APIVersion:   chartv2.APIVersionV2,
				Name:         "parent",
				Version:      "1.0.0",
				Dependencies: []*chartv2.Dependency{{Name: "child", Version: "1.0.0", Repository: server.URL}},
			},
		),
	)
	owner := cachetest.New(t, "", cache.New)
	network := new(source.Network)
	t.Cleanup(network.Close)
	client := NewClient(owner, helmchart.New(nil, helmchart.Config{Cache: owner, Network: network, Concurrency: 2}))
	hr := newHR()
	repository := &manifest.HelmRepository{
		Name:      "declared",
		Namespace: hr.ChartSource().Namespace,
		URL:       server.URL,
		SecretRef: &manifest.LocalObjectReference{Name: "auth"},
	}
	st := store.New()
	st.AddObject(repository)
	st.AddObject(
		&manifest.Secret{
			Name:       "auth",
			Namespace:  repository.Namespace,
			StringData: map[string]any{"username": "user", "password": "password"},
		},
	)
	st.SetArtifact(hr.ChartSource(), &store.SourceArtifact{FS: os.DirFS(root)})
	var reads store.ReadSet
	reads.Init(st, hr.Named(), nil)
	defer reads.Close()
	var preparation Preparation
	input := RenderOptions{Sources: NewSources(&reads, nil), Preparation: &preparation}
	fetch, err := client.PrepareChart(t.Context(), hr, &input)
	assert.NoError(t, err)
	assert.Equal(t, fetch != nil, true)
	_, complete := client.PreviousRender(t.Context(), hr, nil, input)
	assert.Equal(t, complete, false)
	assert.Equal(t, requests.Load(), int64(0))
	pending, err := fetch(t.Context())
	assert.NoError(t, err)
	artifact, err := pending.Fetch(t.Context(), nil)
	assert.NoError(t, err)
	marker := &manifest.ConfigMap{Name: "acquisition"}
	st.AddObject(marker)
	var stale store.ReadSet
	stale.Init(st, repository.Named(), nil)
	defer stale.Close()
	stale.GetObject(marker.Named())
	st.AddObject(&manifest.ConfigMap{Name: marker.Name, Data: map[string]any{"changed": true}})
	assert.Equal(t, stale.Valid(), false)
	assert.Equal(
		t,
		errors.Is(preparation.AcceptChartDependency(t.Context(), artifact.WithReads(&stale)), manifest.ErrInput),
		true,
	)
	assert.NoError(t, preparation.AcceptChartDependency(t.Context(), artifact))
	if pending.Close != nil {
		pending.Close()
	}
	artifact.FS = nil
	next, err := client.PrepareChart(t.Context(), hr, &input)
	assert.NoError(t, err)
	assert.Equal(t, next == nil, true)
	docs, _, err := testutil.RenderMaps(client.Template(t.Context(), hr, nil, input))
	assert.NoError(t, err)
	assert.Equal(t, len(docs), 1)
	assert.Equal(t, hasRenderField(docs, "name", "child-marker"), true)
	assert.Equal(t, requests.Load(), int64(2))
}
