package kustomize

import (
	"cmp"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"

	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes builtin plugin types only through this package.

	"sigs.k8s.io/kustomize/api/types"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestCaptureInputs_DirectHTTPResource(t *testing.T) {
	t.Parallel()
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		_, _ = io.WriteString(w, cmYAML("remote"))
	}))
	t.Cleanup(server.Close)
	req := RenderRequest{
		Source: &store.SourceArtifact{Content: "source", FS: fstest.MapFS{
			"app/kustomization.yaml": {
				Data: []byte(existingKustomization("../shared/local.yaml", server.URL+"/cm.yaml")),
			},
			"shared/local.yaml": {Data: []byte(cmYAML("local"))},
		}},
		SubPath: "app",
	}
	req.LocalInputs = CaptureInputs(t.Context(), req.Source, req.Spec, req.SubPath)
	assert.Equal(t, hits.Load(), int32(0))
	assert.Equal(t, req.LocalInputs.Complete, false)
	assert.Diff(t, req.LocalInputs.Files, []string{"app/kustomization.yaml", "shared/local.yaml"})

	out, _, err := testutil.RenderMaps(Render(t.Context(), newTestTreeCache(t, ""), req, sourcecache.RetryConfig{}))
	assert.NoError(t, err)
	assert.Equal(t, hasRenderField(out, "name", "local"), true)
	assert.Equal(t, hasRenderField(out, "name", "remote"), true)
	assert.Equal(t, hits.Load(), int32(1))
}

func TestCaptureInputs_RemoteFilesAndLocalPlugins(t *testing.T) {
	t.Parallel()
	req := RenderRequest{
		Source: &store.SourceArtifact{Content: "source", FS: fstest.MapFS{
			"app/kustomization.yaml": {
				Data: []byte(
					manifesttest.YAML(
						types.Kustomization{
							Resources:  []string{"../shared/local.yaml", "https://example.invalid/org/repo.git//base"},
							Generators: []string{"../plugins"},
							Patches: []types.Patch{
								{
									Path:   "https://example.invalid/patch.yaml",
									Target: &types.Selector{Kind: "ConfigMap"},
								},
							},
						},
					),
				),
			},
			"plugins/kustomization.yaml": {Data: []byte(manifesttest.Resources("generator.yaml"))},
			"plugins/generator.yaml": manifesttest.ManifestFile(
				manifesttest.Builtin(
					"generated",
					&builtins.ConfigMapGeneratorPlugin{FileSources: []string{"../shared/value.txt"}},
				),
			),
			"shared/local.yaml":       {Data: []byte(cmYAML("local"))},
			"shared/value.txt":        {Data: []byte("read")},
			"shared/unread-value.txt": {Data: []byte("unread")},
		}},
		SubPath: "app",
	}
	inputs := CaptureInputs(t.Context(), req.Source, req.Spec, req.SubPath)
	assert.Equal(t, inputs.Complete, false)
	assert.Diff(t, inputs.Roots, []string{"app"})
	assert.Diff(t, inputs.Files, []string{
		"app/kustomization.yaml", "plugins/generator.yaml", "plugins/kustomization.yaml",
		"shared/local.yaml", "shared/value.txt",
	})
}

type countedControls struct {
	fstest.MapFS

	reads atomic.Int32
}

func (f *countedControls) ReadFile(name string) ([]byte, error) {
	if strings.HasSuffix(name, "/kustomization.yaml") {
		f.reads.Add(1)
	}
	return f.MapFS.ReadFile(name)
}

func TestPrepareFilesAndPreflight_CaptureMatch(t *testing.T) {
	t.Parallel()
	spec := &manifest.Kustomization{Name: "reader", Namespace: "apps", Path: "app"}
	for _, tc := range []struct {
		name    string
		label   string
		subPath string
		spec    *manifest.Kustomization
		content string
		refresh bool
		view    string
		reuse   bool
	}{
		{name: "matching", subPath: "app", spec: spec.Clone(), content: "source", reuse: true},
		{name: "new reads", subPath: "app", spec: spec, content: "source", refresh: true, reuse: true},
		{name: "new content", subPath: "app", spec: spec, content: "source", refresh: true, view: "new-source"},
		{name: "changed mount", label: "/other", subPath: "app", spec: spec, content: "source"},
		{name: "changed subpath", subPath: "other", spec: spec, content: "source"},
		{name: "changed declaration", subPath: "app", content: "source"},
		{name: "mutable source", subPath: "app", spec: spec},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			control := []byte(existingKustomization())
			files := &countedControls{MapFS: fstest.MapFS{
				"app/kustomization.yaml":   {Data: control},
				"other/kustomization.yaml": {Data: control},
			}}
			req := RenderRequest{
				Source: &store.SourceArtifact{Content: tc.content, FS: files}, Spec: spec, SubPath: "app",
			}
			req.LocalInputs = CaptureInputs(t.Context(), req.Source, req.Spec, req.SubPath)
			assert.Equal(t, req.LocalInputs.Complete, true)
			req.Label, req.SubPath, req.Spec = tc.label, tc.subPath, tc.spec
			if tc.refresh {
				req.Source = req.Source.WithReads(&store.ReadSet{})
				if tc.view != "" {
					req.Source.Content = tc.view
				}
			}
			root, err := renderRoot(&req)
			assert.NoError(t, err)
			files.reads.Store(0)
			mem := newTreeFS(files, root, nil)
			got, err := prepareFilesAndPreflight(t.Context(), &req, mem, nil)
			assert.NoError(t, err)
			assert.Equal(t, files.reads.Load() == 0, tc.reuse)
			assert.Equal(t, got.dir, mem.mount(tc.subPath))
		})
	}
}

type preparationFailureFS struct {
	fstest.MapFS

	unreadable string
}

func (f *preparationFailureFS) ReadFile(name string) ([]byte, error) {
	if name == f.unreadable {
		return nil, fs.ErrPermission
	}
	return f.MapFS.ReadFile(name)
}

func TestRender_ReusesLocalPreparationFailure(t *testing.T) {
	t.Parallel()
	for _, content := range []string{"", "immutable"} {
		name := cmp.Or(content, "mutable")
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			files := fstest.MapFS{
				"app/earlier.yaml":  {Data: []byte(cmYAML("earlier"))},
				"app/resource.yaml": {Data: []byte("invalid: [")},
			}
			input := &preparationFailureFS{MapFS: files}
			source := &store.SourceArtifact{
				LocalPath: "/attached", Content: content, FS: input,
				ComposedFrom: &store.SourceArtifact{LocalPath: "/checkout", FS: input},
			}
			mountedPath := filepath.Join(source.LocalPath, "app", "resource.yaml")
			diagnostic := "from " + filepath.Join(defaultRenderLabel, "app", "resource.yaml") + ":"
			req := RenderRequest{
				Preparation: &Preparation{}, Source: source, SubPath: "app",
				Spec: &manifest.Kustomization{Name: "reader", Namespace: "apps", Path: "app"},
			}
			cache := newTestTreeCache(t, "")
			_, _, err := Render(t.Context(), cache, req, sourcecache.RetryConfig{})
			first, ok := errors.AsType[*generatedInputError](err)
			assert.FatalIf(t, !ok, "expected a generated input error: %v", err)
			assert.Equal(t, first.scanPath, mountedPath)
			assert.ErrorIf(t, !strings.Contains(err.Error(), diagnostic), "unexpected scan error: %v", err)

			_, _, err = Render(t.Context(), cache, req, sourcecache.RetryConfig{})
			reused, ok := errors.AsType[*generatedInputError](err)
			assert.FatalIf(t, !ok, "expected a reused generated input error: %v", err)
			assert.Equal(t, reused.scanPath, mountedPath)
			assert.ErrorIf(t, !strings.Contains(err.Error(), diagnostic), "unexpected retry error: %v", err)
			assert.Equal(t, reused == first, content != "")
			assert.Equal(t, reused.error, first.error)

			req.Source = source.WithReads(nil)
			req.Source.ComposedFrom = nil
			_, _, err = Render(t.Context(), cache, req, sourcecache.RetryConfig{})
			reprojected, ok := errors.AsType[*generatedInputError](err)
			assert.FatalIf(t, !ok, "expected a reprojected generated input error: %v", err)
			assert.Equal(t, reprojected.scanPath, mountedPath)
			assert.Equal(t, reprojected.error, first.error)
			assert.ErrorIf(
				t, !strings.Contains(err.Error(), "from "+mountedPath+":"), "unexpected retry error: %v", err,
			)

			fresh := req
			fresh.Preparation = nil
			_, _, freshErr := Render(t.Context(), cache, fresh, sourcecache.RetryConfig{})
			assert.FatalIf(t, freshErr == nil, "expected a fresh generated input error")
			assert.Equal(t, err.Error(), freshErr.Error())

			if content == "" {
				files["app/earlier.yaml"] = &fstest.MapFile{Data: []byte("also-invalid: [")}
				_, _, err = Render(t.Context(), cache, req, sourcecache.RetryConfig{})
				earlier, ok := errors.AsType[*generatedInputError](err)
				assert.Equal(t, ok, true)
				assert.Equal(t, filepath.Base(earlier.scanPath), "earlier.yaml")
				delete(files, "app/earlier.yaml")
				input.unreadable = "app/resource.yaml"
				_, _, err = Render(t.Context(), cache, req, sourcecache.RetryConfig{})
				assert.Equal(t, errors.Is(err, fs.ErrPermission), true)

				input.unreadable = ""
				files["app/resource.yaml"] = &fstest.MapFile{Data: []byte(cmYAML("fixed"))}
			} else {
				replacement := *source
				replacement.Content = "new"
				replacement.FS = fstest.MapFS{
					"app/resource.yaml": {Data: []byte(cmYAML("fixed"))},
				}
				req.Source = &replacement
			}
			out, _, err := testutil.RenderMaps(Render(t.Context(), cache, req, sourcecache.RetryConfig{}))
			assert.NoError(t, err)
			assert.Equal(t, hasRenderField(out, "name", "fixed"), true)
		})
	}
}

func TestRender_ReusesLocalInputsAcrossRemoteRewrites(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/value" {
			_, _ = io.WriteString(w, "remote-value")
			return
		}
		_, _ = io.WriteString(w, cmYAML("remote"))
	}))
	t.Cleanup(server.Close)
	req := RenderRequest{
		Source: &store.SourceArtifact{Content: "source", FS: fstest.MapFS{
			"kustomization.yaml": {
				Data: []byte(
					manifesttest.YAML(
						types.Kustomization{
							APIVersion: types.KustomizationVersion,
							Kind:       types.KustomizationKind,
							Resources:  []string{server.URL + "/resource.yaml"},
							Generators: []string{
								manifesttest.YAML(
									manifesttest.Builtin(
										"generated",
										&builtins.ConfigMapGeneratorPlugin{
											FileSources: []string{"value=" + server.URL + "/value"},
										},
									),
								),
							},
						},
					),
				),
			},
		}},
		SubPath: ".",
	}
	ctx := t.Context()
	plain, _, err := testutil.RenderMaps(Render(ctx, newTestTreeCache(t, ""), req, sourcecache.RetryConfig{}))
	assert.NoError(t, err)
	assert.Equal(t, hasRenderField(plain, "name", "remote"), true)
	assert.Equal(t, hasRenderField(plain, "value", "remote-value"), true)

	req.LocalInputs = CaptureInputs(ctx, req.Source, req.Spec, req.SubPath)
	assert.Equal(t, req.LocalInputs.Complete, false)
	control := req.LocalInputs.Controls[req.LocalInputs.GeneratedPath]
	for range 2 {
		out, _, renderErr := testutil.RenderMaps(Render(ctx, newTestTreeCache(t, ""), req, sourcecache.RetryConfig{}))
		assert.NoError(t, renderErr)
		assert.Diff(t, out, plain)
		body, controlErr := control.Doc.String()
		assert.NoError(t, controlErr)
		assert.Equal(t, strings.Contains(body, server.URL+"/resource.yaml"), true)
		assert.Equal(t, strings.Contains(body, server.URL+"/value"), true)
		for _, ref := range control.Refs {
			assert.Equal(t, ref.Node == nil, true)
			for _, plugin := range ref.Resources {
				pluginBody, pluginErr := plugin.AsYAML()
				assert.NoError(t, pluginErr)
				assert.Equal(t, strings.Contains(string(pluginBody), server.URL+"/value"), true)
			}
		}
	}
}
