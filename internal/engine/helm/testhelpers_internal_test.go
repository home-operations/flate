package helm

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"io/fs"
	"strings"
	"testing"
	"testing/fstest"

	corev1 "k8s.io/api/core/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func ociRenderFixture(tb testing.TB) (*store.Store, *manifest.HelmRelease, string) {
	tb.Helper()
	dir := tb.TempDir()
	writeChartFiles(tb, dir, "podinfo", "6.15.0")
	testutil.WriteFile(tb, dir, "values.yaml", manifesttest.YAML(map[string]string{"marker": "default"}))
	testutil.WriteFile(tb, dir, "prod.yaml", manifesttest.YAML(map[string]string{"marker": "original"}))
	testutil.WriteFile(tb, dir, "charts/child/Chart.yaml", manifesttest.ChartMetadata("child", "1.2.3+child"))
	testutil.WriteFile(
		tb,
		dir,
		"templates/cm.yaml",
		manifesttest.YAML(
			&corev1.ConfigMap{
				Name: "{{ .Release.Name }}",
				Labels: map[string]string{
					"helm.sh/chart": "{{ printf \"%s-%s\" .Chart.Name .Chart.Version | replace \"+\" \"_\" }}",
				},
				Data: map[string]string{"version": "{{ .Chart.Version }}", "marker": "{{ .Values.marker }}"},
			},
		),
	)
	st := store.New()
	src := &manifest.OCIRepository{Name: "podinfo", Namespace: "apps", URL: "oci://example.test/podinfo"}
	st.AddObject(src)
	hr := &manifest.HelmRelease{
		Name:      "podinfo",
		Namespace: "apps",
		ChartRef:  &helmv2.CrossNamespaceSourceReference{Kind: manifest.KindOCIRepository, Name: src.Name},
		Chart: manifest.HelmChart{
			Source: manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindOCIRepository,
				Namespace: src.Namespace,
				Name:      src.Name,
			},
		},
		ChartValuesFiles: []string{"prod.yaml"},
	}
	st.AddObject(hr)
	return st, hr, dir
}

func acquireChartFS(tb testing.TB, owner *cache.Cache, input fs.FS) fs.FS {
	tb.Helper()
	files := make(map[string]string)
	err := fs.WalkDir(input, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := fs.ReadFile(input, name)
		if err != nil {
			return err
		}
		files[name] = string(data)
		return nil
	})
	if err != nil {
		tb.Fatal(err)
	}
	var buf bytes.Buffer
	testutil.WriteTar(tb, &buf, files, 0o600)
	data := buf.Bytes()
	acquired, _, _, err := owner.Acquire(
		tb.Context(),
		cache.ArchiveKey{Content: tb.Name()},
		&cache.Policy{MaxAge: cache.Forever},
		func(_ context.Context, w cache.ProducerInput) (cache.ProducerResult, error) {
			_, writeErr := w.Write(data)
			return cache.ProducerResult{}, writeErr
		},
	)
	if err != nil {
		tb.Fatal(err)
	}
	return acquired
}

func chartArchive(tb testing.TB, input fs.FS) []byte {
	tb.Helper()
	files := make(map[string]string)
	err := fs.WalkDir(input, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := fs.ReadFile(input, name)
		if err != nil {
			return err
		}
		files["chart/"+name] = string(data)
		return nil
	})
	if err != nil {
		tb.Fatal(err)
	}
	return testutil.TarGz(tb, files, 0o600, gzip.NoCompression)
}

func hasRenderField(value any, key, want string) bool {
	switch value := value.(type) {
	case []map[string]any:
		for _, doc := range value {
			if hasRenderField(doc, key, want) {
				return true
			}
		}
	case map[string]any:
		if value[key] == want {
			return true
		}
		for _, item := range value {
			if hasRenderField(item, key, want) {
				return true
			}
		}
	case []any:
		for _, item := range value {
			if hasRenderField(item, key, want) {
				return true
			}
		}
	}
	return false
}

func encodedRender(tb testing.TB, docs []map[string]any) []byte {
	tb.Helper()
	data, err := testutil.EncodeRender(docs)
	if err != nil {
		tb.Fatal(err)
	}
	return data
}

type chartArchiveFS struct{ fs.FS }

func (f chartArchiveFS) Open(name string) (fs.File, error) {
	if name == "." {
		return (fstest.MapFS{"chart": {Mode: fs.ModeDir}}).Open(".")
	}
	if name == "chart" {
		return f.FS.Open(".")
	}
	if relative, ok := strings.CutPrefix(name, "chart/"); ok {
		return f.FS.Open(relative)
	}
	return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
}

func chartFixtureFS(hr *manifest.HelmRelease, input fs.FS) fs.FS {
	_, automatic, _ := hr.Chart.ChartLocation()
	if automatic {
		return chartArchiveFS{input}
	}
	return input
}

func emptyRenderInventory(func(manifest.NamedResource, manifest.DiscoveryRecord) bool) {}

func writeTestRecord(ctx context.Context, w io.Writer, key cache.BlobKey, record *renderRecord) error {
	identity := key.Content.(string)
	shared := cache.RenderFrame{Key: identity, Output: record.Output}
	frame, err := shared.Encode(frameDomain, renderHeader{Analysis: record.Analysis})
	if err != nil {
		return err
	}
	publication, err := frame.PreparePublication(ctx, cache.FramePublicationInput{})
	if err != nil {
		return err
	}
	_, err = publication.WriteTo(w)
	return err
}

func readTestRecord(ctx context.Context, r fs.FS, record *renderRecord) error {
	var frame renderFrame
	var err error
	frame.RenderFrame, err = cache.OpenRenderFrame(ctx, frameDomain, r, &frame.Header)
	if err != nil {
		return err
	}
	record.Output, record.Analysis, record.frame = frame.Output, frame.Header.Analysis, frame
	return nil
}

func decodeTestRecord(ctx context.Context, data []byte, record *renderRecord) error {
	return readTestRecord(ctx, fstest.MapFS{"content": &fstest.MapFile{Data: data}}, record)
}
