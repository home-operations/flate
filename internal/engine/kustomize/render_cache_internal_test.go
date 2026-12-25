package kustomize

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"

	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes builtin plugin types only through this package.

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/source/gittree"

	fluxapis "github.com/fluxcd/pkg/apis/kustomize"
	"oras.land/oras-go/v2/errdef"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func testEncodeFrame(tb testing.TB, frame *renderFrame) ([]byte, error) {
	tb.Helper()
	shared := frame.RenderFrame
	shared.Stored = nil
	stored, err := shared.Encode(frameDomain, frame.Header)
	if err != nil {
		return nil, err
	}
	if stored == nil {
		return nil, errors.New("render metadata exceeds optional persistence limit")
	}
	publication, err := stored.PreparePublication(tb.Context(), sourcecache.FramePublicationInput{})
	if err != nil {
		return nil, err
	}
	var wire bytes.Buffer
	_, err = publication.WriteTo(&wire)
	return wire.Bytes(), err
}

func testDecodeFrame(tb testing.TB, wire []byte) (renderFrame, error) {
	tb.Helper()
	var frame renderFrame
	var err error
	frame.RenderFrame, err = sourcecache.OpenRenderFrame(tb.Context(), frameDomain,
		fstest.MapFS{"content": &fstest.MapFile{Data: wire}}, &frame.Header)
	return frame, err
}

func testAcceptedFrame(
	tb testing.TB,
	f *renderFrame,
	acceptance *sourcecache.FramePublicationInput,
) ([]byte, error) {
	tb.Helper()
	stored, err := f.Encode(frameDomain, f.Header)
	if err != nil {
		return nil, err
	}
	publication, err := stored.PreparePublication(tb.Context(), *acceptance)
	if err != nil {
		return nil, err
	}
	var wire bytes.Buffer
	_, err = publication.WriteTo(&wire)
	return wire.Bytes(), err
}

func readTestRenderFrame(tb testing.TB, cache *TreeCache, key string) (readSetSnapshot, []map[string]any, bool) {
	tb.Helper()
	var r fs.FS
	var err error
	for _, phase := range []sourcecache.RenderMode{sourcecache.RenderAccepted, sourcecache.RenderPending} {
		r, _, _, err = cache.owner.Blob(
			tb.Context(),
			sourcecache.BlobKey{Content: key, Render: phase},
			&sourcecache.Policy{MaxAge: sourcecache.Forever},
			nil,
		)
		if !errors.Is(err, errdef.ErrNotFound) {
			break
		}
	}
	if errors.Is(err, errdef.ErrNotFound) {
		return readSetSnapshot{}, nil, false
	}
	if err != nil {
		tb.Fatal(err)
	}
	raw, err := fs.ReadFile(r, "content")
	if err != nil {
		tb.Fatal(err)
	}
	snapFrame, err := testDecodeFrame(tb, raw)
	snap := snapFrame.Header.Reads
	out := snapFrame.Output
	if err != nil {
		tb.Fatal(err)
	}
	docs, err := testutil.DecodeRender(out)
	if err != nil {
		tb.Fatal(err)
	}
	return snap, docs, true
}

func publishTestFrame(tb testing.TB, owner *sourcecache.Cache, key sourcecache.BlobKey, raw []byte) {
	tb.Helper()
	if frame, err := testDecodeFrame(tb, raw); err == nil {
		if render, ok := key.Content.(string); ok {
			frame.Key = render
		}
		frame.Stored = nil
		raw, err = testEncodeFrame(tb, &frame)
		if err != nil {
			tb.Fatal(err)
		}
	}
	_, _, _, err := owner.Blob(
		tb.Context(),
		key,
		&sourcecache.Policy{MaxAge: 0},
		func(_ context.Context, w sourcecache.ProducerInput) (sourcecache.ProducerResult, error) {
			_, err := w.Write(raw)
			return sourcecache.ProducerResult{}, err
		},
	)
	if err != nil {
		tb.Fatal(err)
	}
}

func testRenderFrame(tb testing.TB, snap *readSetSnapshot, output []byte) []byte {
	tb.Helper()
	frame, err := testEncodeFrame(
		tb,
		&renderFrame{Output: output, Header: renderHeader{Reads: *snap}},
	)
	if err != nil {
		tb.Fatal(err)
	}
	return frame
}

func TestRender_CacheHitMissInvalidate(t *testing.T) {
	t.Parallel()
	spec := &manifest.Kustomization{Name: "demo", Namespace: "flux-system", Path: "./"}
	t.Run("empty stream", func(t *testing.T) {
		t.Parallel()
		renderCacheHitMissInvalidateEmptyStream(t)
	})
	template := manifesttest.Document(manifesttest.ConfigMap("", "demo", map[string]string{"k": "v1"}))
	template["extra"] = map[string]any{"sequence": []any{map[string]any{"value": "original"}}}
	root := testutil.WriteTree(t, map[string]string{
		"selected/kustomization.yaml": manifesttest.Resources("../child"),
		"child/kustomization.yaml": manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.KustomizationVersion,
				Kind:       types.KustomizationKind,
				Resources:  []string{"../cm.yaml"},
				Generators: []string{"../plugins"},
				Patches:    []types.Patch{{Path: "../patch.yaml"}},
			},
		),
		"plugins/kustomization.yaml": manifesttest.Resources("g.yaml"),
		"plugins/g.yaml": manifesttest.YAML(
			manifesttest.Builtin(
				"generated",
				&builtins.ConfigMapGeneratorPlugin{FileSources: []string{"../value.txt"}},
			),
		),
		"value.txt": "v1",
		"patch.yaml": manifesttest.YAML(
			manifesttest.ConfigMap("", "demo", map[string]string{"patched": "v1"}),
		),
		"cm.yaml": manifesttest.YAML(template),
	})
	cacheDir := t.TempDir()
	cache := newTestTreeCache(t, cacheDir)
	ctx := t.Context()

	out1, receipt2, err := testutil.RenderMaps(
		Render(
			ctx,
			cache,
			RenderRequest{
				Source: localSource(t, root),
				Label:  root,

				SubPath: "selected",
				Spec:    spec,
			},
			sourcecache.RetryConfig{},
		),
	)
	if err == nil {
		{
			recordErr := recordPendingRender(ctx, cache.owner, receipt2)
			assert.NoError(t, recordErr)
		}
	}

	assert.FatalIf(t, err != nil, "first render: %v", err)
	assert.FatalIf(t, !hasRenderField(out1, "k", "v1"), "first render missing data; got %s", out1)

	want := make([]map[string]any, len(out1))
	for i, doc := range out1 {
		want[i] = manifest.DeepCopyMap(doc)
	}
	renderCacheHitMissInvalidateLoop(struct{ out1 *[]map[string]any }{out1: &out1})
	out1[0]["metadata"].(map[string]any)["name"] = "mutated"
	var receipt3 *manifest.RenderReceipt
	out1, receipt3, err = testutil.RenderMaps(
		Render(
			ctx,
			cache,
			RenderRequest{Source: localSource(t, root), Label: root, SubPath: "selected", Spec: spec},
			sourcecache.RetryConfig{},
		),
	)
	if err == nil {
		{
			recordErr := recordPendingRender(ctx, cache.owner, receipt3)
			assert.NoError(t, recordErr)
		}
	}

	assert.NoError(t, err)
	assert.Diff(t, out1, want)

	key := renderKey(&RenderRequest{Source: &store.SourceArtifact{}, Spec: spec, SubPath: "selected"}, root, "")
	snap, _, ok := readTestRenderFrame(t, cache, key)
	eligible := sourcecache.RenderPersistenceDisabledReason() == ""
	assert.FatalIf(t, !ok, "%s", "owner did not retain completed render")
	if eligible {
		publishTestFrame(
			t,
			cache.owner,
			sourcecache.BlobKey{Content: key, Render: sourcecache.RenderPending},
			testRenderFrame(t, new(snap), testRenderPayload(t, "SENTINEL")),
		)
	}
	retained := cache.owner
	cache = newTestTreeCacheWithTasks(t, retained, task.NewBounded(2))
	out2, receipt4, err := testutil.RenderMaps(
		Render(
			ctx,
			cache,
			RenderRequest{
				Source: localSource(t, root),
				Label:  root,

				SubPath: "selected",
				Spec:    spec,
			},
			sourcecache.RetryConfig{},
		),
	)
	if err == nil {
		{
			recordErr := recordPendingRender(ctx, cache.owner, receipt4)
			assert.NoError(t, recordErr)
		}
	}

	assert.FatalIf(t, err != nil, "second render: %v", err)
	assert.ErrorIf(
		t,
		eligible && !hasRenderField(out2, "witness", "SENTINEL"),
		"expected a cache hit returning stored bytes; got %s",
		out2,
	)
	assert.ErrorIf(t, !eligible && !reflect.DeepEqual(out2, out1), "ineligible owner changed output: %s", out2)

	// Editing a recorded input must invalidate: the cache misses, krusty re-runs,
	// and the fresh output reflects the change (never the stale sentinel).
	{
		writeFileErr := os.WriteFile(filepath.Join(root, "cm.yaml"),
			[]byte(manifesttest.YAML(manifesttest.ConfigMap("", "demo", map[string]string{"k": "v2"}))), 0o600)
		assert.NoError(t, writeFileErr)
	}
	out3, receipt5, err := testutil.RenderMaps(
		Render(
			ctx,
			cache,
			RenderRequest{
				Source: localSource(t, root),
				Label:  root,

				SubPath: "selected",
				Spec:    spec,
			},
			sourcecache.RetryConfig{},
		),
	)
	if err == nil {
		{
			recordErr := recordPendingRender(ctx, cache.owner, receipt5)
			assert.NoError(t, recordErr)
		}
	}

	assert.FatalIf(t, err != nil, "post-edit render: %v", err)
	assert.FatalIf(
		t,
		hasRenderField(out3, "witness", "SENTINEL"),
		"%s",
		"edit did not invalidate the cache (stale hit — unsound)",
	)
	assert.ErrorIf(t, !hasRenderField(out3, "k", "v2"), "re-render should reflect the edit; got %s", out3)
	testutil.WriteManifests(
		t,
		root,
		"patch.yaml",
		manifesttest.ConfigMap("", "demo", map[string]string{"patched": "v2"}),
	)
	out4, receipt6, err := testutil.RenderMaps(
		Render(
			ctx,
			cache,
			RenderRequest{Source: localSource(t, root), Label: root, SubPath: "selected", Spec: spec},
			sourcecache.RetryConfig{},
		),
	)
	if err == nil {
		{
			recordErr := recordPendingRender(ctx, cache.owner, receipt6)
			assert.NoError(t, recordErr)
		}
	}

	assert.FatalIf(
		t,
		err != nil || !hasRenderField(out4, "patched", "v2"),
		"consumed patch edit replayed stale output: %s, %v",
		out4,
		err,
	)
	testutil.WriteFile(
		t,
		root,
		"child/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				NamePrefix: "child-",
				Resources:  []string{"../cm.yaml"},
				Patches:    []types.Patch{{Path: "../patch.yaml"}},
			},
		),
	)
	var receipt7 *manifest.RenderReceipt
	out4, receipt7, err = testutil.RenderMaps(
		Render(
			ctx,
			cache,
			RenderRequest{Source: localSource(t, root), Label: root, SubPath: "selected", Spec: spec},
			sourcecache.RetryConfig{},
		),
	)
	if err == nil {
		{
			recordErr := recordPendingRender(ctx, cache.owner, receipt7)
			assert.NoError(t, recordErr)
		}
	}

	assert.FatalIf(
		t,
		err != nil || !hasRenderField(out4, "name", "child-demo"),
		"outside-subpath control edit replayed stale output: %s, %v",
		out4,
		err,
	)
	testutil.WriteFile(
		t,
		root,
		"child/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Resources: []string{"../cm.yaml"}, Generators: []string{"../plugins"}}),
	)
	testutil.WriteFile(t, root, "value.txt", "v2")
	var receipt8 *manifest.RenderReceipt
	out4, receipt8, err = testutil.RenderMaps(
		Render(
			ctx,
			cache,
			RenderRequest{Source: localSource(t, root), Label: root, SubPath: "selected", Spec: spec},
			sourcecache.RetryConfig{},
		),
	)
	if err == nil {
		{
			recordErr := recordPendingRender(ctx, cache.owner, receipt8)
			assert.NoError(t, recordErr)
		}
	}

	assert.FatalIf(
		t,
		err != nil || !hasRenderField(out4, "value.txt", "v2"),
		"local plugin directory lost its source read set: %s, %v",
		out4,
		err,
	)
	retained = cache.owner
	cache = newTestTreeCacheWithTasks(t, retained, task.NewBounded(2))
	_, persisted, hit := readTestRenderFrame(t, cache, key)
	assert.FatalIf(
		t,
		!hit || !reflect.DeepEqual(persisted, out4),
		"replacement after renderer recreation = %s, %v; eligible = %v",
		persisted,
		hit,
		eligible,
	)
	closeTestTreeCache(t, cache)
	cache = newTestTreeCache(t, cacheDir)
	_, _, hit = readTestRenderFrame(t, cache, key)
	assert.Equal(t, hit, false)
	testRenderCacheTypedEdits(ctx, t, &renderCacheTypedEditsInputs{root: &root, cache: &cache, output: &out4})
}

// TestRender_SourceignoreContentInvalidates verifies policy content and path
// changes invalidate persisted renders after re-admission.
func TestRender_SourceignoreContentInvalidates(t *testing.T) {
	t.Parallel()
	spec := &manifest.Kustomization{Name: "demo", Namespace: "flux-system", Path: "./"}
	root := testutil.WriteTree(t, map[string]string{
		"a.yaml":        manifesttest.YAML(manifesttest.ConfigMap("", "a", nil)),
		"b.yaml":        manifesttest.YAML(manifesttest.ConfigMap("", "b", nil)),
		".sourceignore": "# excludes nothing yet\n",
	})
	cacheDir := t.TempDir()
	cache := newTestTreeCache(t, cacheDir)
	ctx := t.Context()
	req := RenderRequest{Source: admittedTestSource(t, localSource(t, root), ""), Label: root, SubPath: ".", Spec: spec}
	key := renderKey(&req, root, gittree.PolicyKey(req.Source.FS))

	out1, receipt11, err := testutil.RenderMaps(Render(ctx, cache, req, sourcecache.RetryConfig{}))
	if err == nil {
		{
			recordErr := recordPendingRender(ctx, cache.owner, receipt11)
			assert.NoError(t, recordErr)
		}
	}

	assert.FatalIf(t, err != nil, "first render: %v", err)
	assert.FatalIf(
		t,
		!hasRenderField(out1, "name", "a") || !hasRenderField(out1, "name", "b"),
		"first render should include both a and b; got %s",
		out1,
	)

	{
		writeFileErr2 := os.WriteFile(filepath.Join(root, ".sourceignore"), []byte("b.yaml\n"), 0o600)
		assert.NoError(t, writeFileErr2)
	}

	cache = newTestTreeCache(t, cacheDir)
	req.Source = admittedTestSource(t, localSource(t, root), "")
	changedKey := renderKey(&req, root, gittree.PolicyKey(req.Source.FS))
	assert.FatalIf(t, changedKey == key, "%s", "re-admitted ignore bytes reused the render key")
	out2, receipt12, err := testutil.RenderMaps(Render(ctx, cache, req, sourcecache.RetryConfig{}))
	if err == nil {
		{
			recordErr := recordPendingRender(ctx, cache.owner, receipt12)
			assert.NoError(t, recordErr)
		}
	}

	assert.FatalIf(t, err != nil, "second render: %v", err)
	assert.ErrorIf(
		t,
		hasRenderField(out2, "name", "b"),
		"%s",
		"STALE HIT: a .sourceignore edit excluding b.yaml did not invalidate the cache",
	)
	assert.ErrorIf(t, !hasRenderField(out2, "name", "a"), "re-render should still include a; got %s", out2)
	{
		removeErr := os.Remove(filepath.Join(root, ".sourceignore"))
		assert.NoError(t, removeErr)
	}
	testutil.WriteFile(t, root, "app/.sourceignore", "b.yaml\n")
	cache = newTestTreeCache(t, cacheDir)
	req.Source = admittedTestSource(t, localSource(t, root), "")
	assert.FatalIf(
		t,
		renderKey(&req, root, gittree.PolicyKey(req.Source.FS)) == changedKey,
		"%s",
		"moved ignore file reused the render key",
	)
	out3, receipt13, err := testutil.RenderMaps(Render(ctx, cache, req, sourcecache.RetryConfig{}))
	if err == nil {
		{
			recordErr := recordPendingRender(ctx, cache.owner, receipt13)
			assert.NoError(t, recordErr)
		}
	}

	assert.FatalIf(
		t,
		err != nil || !hasRenderField(out3, "name", "a") || !hasRenderField(out3, "name", "b"),
		"nested policy reused root policy membership: %s, %v",
		out3,
		err,
	)
}

//nolint:paralleltest,tparallel // Executions share one retained preparation and mutable filesystem.
func TestRender_MutableWrapperIgnoreEvidence(t *testing.T) {
	t.Parallel()
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""
	t.Logf("render persistence enabled=%t reason=%q", persistent, sourcecache.RenderPersistenceDisabledReason())
	root := testutil.WriteTree(t, map[string]string{
		"a.yaml":        manifesttest.YAML(manifesttest.ConfigMap("", "a", nil)),
		"b.yaml":        manifesttest.YAML(manifesttest.ConfigMap("", "b", nil)),
		".sourceignore": "b.yaml\n",
	})
	cache := newTestTreeCache(t, t.TempDir())
	source := &store.SourceArtifact{FS: os.DirFS(root), LocalPath: root}
	var preparation Preparation
	t.Cleanup(func() { preparation = Preparation{} })
	req := RenderRequest{
		Preparation: &preparation, Label: root, SubPath: ".",
		Spec: &manifest.Kustomization{Name: "demo", Namespace: "flux-system", Path: "./"},
	}
	var previousLower fs.FS
	var previousSource *store.SourceArtifact
	var previousOutput []byte
	var firstKey string
	previousPolicy := "b.yaml\n"
	for _, tc := range []struct {
		name, policy, resource string
	}{
		{"initial", "b.yaml\n", "a"},
		{"unchanged_wrapper", "b.yaml\n", "a"},
		{"changed_policy", "a.yaml\n", "b"},
		{"repeated_policy", "a.yaml\n", "b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.policy != previousPolicy {
				testutil.WriteFile(t, root, ".sourceignore", tc.policy)
			}
			req.Source = admittedTestSource(t, source, "").WithReads(&store.ReadSet{})
			assert.Equal(t, req.Source.Content, "")
			assert.ErrorIf(t, req.Source == previousSource, "%s", "execution reused its source wrapper")
			input := req.Source.FS.(*gittree.FS)
			assert.Diff(t, input.PolicyEvidence(), []struct {
				Path string
				Data []byte
			}{{".sourceignore", []byte(tc.policy)}})
			want, err := testutil.EncodeRender([]map[string]any{
				manifesttest.Document(manifesttest.ConfigMap("", tc.resource, nil)),
			})
			assert.NoError(t, err)
			if previousLower != nil {
				previous, _, found := cache.PreviousRender(t.Context(), req)
				assert.Equal(t, found, persistent && tc.policy == previousPolicy)
				if found {
					output, encodeErr := manifest.EncodeRender(previous)
					assert.NoError(t, encodeErr)
					assert.Equal(t, string(output), string(want))
				}
			}
			docs, receipt, err := Render(t.Context(), cache, req, sourcecache.RetryConfig{})
			assert.NoError(t, err)
			output, err := manifest.EncodeRender(docs)
			assert.NoError(t, err)
			assert.Equal(t, string(output), string(want))
			if previousLower != nil && tc.policy == previousPolicy {
				assert.Equal(t, string(output), string(previousOutput))
			}
			assert.Equal(t, preparation.lower, req.Source.FS)
			assert.ErrorIf(t, preparation.lower == previousLower, "%s", "retained the previous admission filesystem")
			assert.Equal(t, preparation.source, req.Source)
			assert.Equal(t, preparation.key, renderKey(&req, root, gittree.PolicyKey(req.Source.FS)))
			if firstKey == "" {
				firstKey = preparation.key
			}
			assert.Equal(t, preparation.key == firstKey, tc.policy == "b.yaml\n")
			assert.Equal(t, RenderInputs(receipt)[tc.resource+".yaml"], true)
			content := PrepareShape(&req, docs).Content()
			emission := acceptedEmission(t, req.Spec.Named(), receipt, content)
			assert.NoError(t, cache.owner.RecordRender(
				t.Context(), acceptanceForEmission(req.Spec.Named(), emission, content),
			))
			history, complete := cache.previousHistory(t.Context(), &req, req.Spec.Named(), content)
			assert.Equal(t, complete, persistent)
			assert.Equal(t, history == nil, !persistent)
			previousLower, previousSource, previousPolicy = preparation.lower, req.Source, tc.policy
			previousOutput = output
		})
	}
}

// TestRender_MemoryOwnerUnchanged pins output parity across backing choices.
func TestRender_MemoryOwnerUnchanged(t *testing.T) {
	t.Parallel()
	spec := &manifest.Kustomization{Name: "demo", Namespace: "flux-system", Path: "./"}
	files := map[string]string{
		"kustomization.yaml": manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.KustomizationVersion,
				Kind:       types.KustomizationKind,
				Resources:  []string{"cm.yaml"},
			},
		),
		"cm.yaml": manifesttest.YAML(manifesttest.ConfigMap("", "demo", map[string]string{"k": "v1"})),
	}
	var want []map[string]any
	for _, disk := range []bool{false, true} {
		root, storage := testutil.WriteTree(t, files), ""
		if disk {
			storage = t.TempDir()
		}
		first := newTestTreeCache(t, storage)
		second := NewTreeCache(first.owner, nil, task.NewBounded(2))
		var builds atomic.Int64
		lower := &pausedRenderFS{FS: os.DirFS(root), builds: &builds}
		req := RenderRequest{Source: &store.SourceArtifact{FS: lower}, Label: root, SubPath: ".", Spec: spec}
		var outputs [2][]map[string]any
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i, cache := range []*TreeCache{first, second} {
			wg.Go(func() {
				<-start
				var err error
				outputs[i], _, err = testutil.RenderMaps(Render(t.Context(), cache, req, sourcecache.RetryConfig{}))
				assert.NoError(t, err)
			})
		}
		close(start)
		wg.Wait()
		assert.Equal(t, builds.Load(), int64(1))
		assert.Diff(t, outputs[0], outputs[1])
		if !disk {
			want = outputs[1]
		}
		assert.Diff(t, outputs[0], want)
		outputs[0][0]["data"].(map[string]any)["k"] = "mutated"
		again, _, err := testutil.RenderMaps(Render(t.Context(), second, req, sourcecache.RetryConfig{}))
		assert.NoError(t, err)
		assert.Diff(t, again, outputs[1])
		assert.Equal(t, builds.Load(), int64(1))
	}
}

func TestEncodeDecodeFrame_RoundTrip(t *testing.T) {
	t.Parallel()
	snap := readSetSnapshot{
		Files: []localEntry{{Path: "kustomization.yaml", Hash: "h1"}, {Path: "a.yaml", Hash: "h2"}},
		Dirs:  []localEntry{{Path: ".", Hash: "dirhash"}},
		Nodes: []localEntry{{Path: "comp", Kind: kindAbsent}},
	}
	for _, output := range []string{manifesttest.YAML(manifesttest.ConfigMap("", "demo", nil)), ""} {
		t.Run(fmt.Sprintf("output-bytes-%d", len(output)), func(t *testing.T) {
			t.Parallel()
			frame, err := testEncodeFrame(
				t,
				&renderFrame{
					Output: []byte(output),
					Header: renderHeader{Reads: snap},
				},
			)
			assert.FatalIf(t, err != nil, "new frame: %v", err)
			gotSnapFrame, err := testDecodeFrame(t, frame)
			gotSnap := gotSnapFrame.Header.Reads
			gotOut := gotSnapFrame.Output
			assert.FatalIf(t, err != nil, "open frame: %v", err)
			assert.ErrorIf(t, string(gotOut) != output, "output mismatch: want %q, got %q", output, gotOut)
			assert.ErrorIf(
				t,
				!reflect.DeepEqual(gotSnap, snap),
				"snapshot mismatch: want %+v, got %+v",
				snap,
				gotSnap,
			)
		})
	}
}

func TestDecodeFrame_RejectsMalformed(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		frame []byte
	}{
		{"short header", []byte{0, 0}},
		{"truncated snapshot", []byte{0, 0, 0, 10, 'x'}},
		{"invalid snapshot JSON", []byte{0, 0, 0, 1, 'x'}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			{
				_, err := testDecodeFrame(t, tc.frame)
				assert.FatalIf(t, err == nil, "%s", "malformed frame decoded successfully")
			}
		})
	}
}

func testRenderCacheHitMissInvalidateEmptyStream(t *testing.T) {
	t.Helper()
	spec := &manifest.Kustomization{Name: "demo", Namespace: "flux-system", Path: "./"}

	root := testutil.WriteTree(t, map[string]string{"kustomization.yaml": manifesttest.Resources()})
	storage := t.TempDir()
	req := RenderRequest{Source: localSource(t, root), Label: root, SubPath: ".", Spec: spec}
	for range 2 {
		c := newTestTreeCache(t, storage)
		docs, receipt1, err := testutil.RenderMaps(Render(t.Context(), c, req, sourcecache.RetryConfig{}))
		if err == nil {
			{
				recordErr := recordPendingRender(t.Context(), c.owner, receipt1)
				assert.NoError(t, recordErr)
			}
		}

		assert.NoError(t, err)
		assert.Equal(t, len(docs), 0)
		_, stored, hit := readTestRenderFrame(t, c, renderKey(&req, root, ""))
		assert.Equal(t, hit, true)
		assert.Equal(t, len(stored), 0)
	}
}

func renderCacheHitMissInvalidateEmptyStream(t *testing.T) {
	t.Helper()

	testRenderCacheHitMissInvalidateEmptyStream(t)
}

func renderCacheHitMissInvalidateLoop(loopInputs struct{ out1 *[]map[string]any }) {
	for _, doc := range *loopInputs.out1 {
		if manifest.DocMetadata(doc).Name == "demo" {
			doc["extra"].(map[string]any)["sequence"].([]any)[0].(map[string]any)["value"] = "mutated"
		}
	}
}

type renderCacheTypedEditsInputs struct {
	root   *string
	cache  **TreeCache
	output *[]map[string]any
}

func testRenderCacheTypedEdits(ctx context.Context, t *testing.T, inputs *renderCacheTypedEditsInputs) {
	t.Helper()
	spec := &manifest.Kustomization{Name: "demo", Namespace: "flux-system", Path: "./"}
	for _, tc := range []struct {
		name, want string
		edit       func()
	}{
		{name: "prefix", want: "name: typed-demo", edit: func() { spec.NamePrefix = "typed-" }},
		{name: "namespace", want: "namespace: typed", edit: func() { spec.TargetNamespace = "typed" }},
		{name: "patch", want: "from-spec: typed", edit: func() {
			spec.Patches = []fluxapis.Patch{{Patch: manifesttest.YAML(manifesttest.ConfigMap("", "demo", map[string]string{"from-spec": "typed"}))}}
		}},
	} {
		tc.edit()
		req := RenderRequest{Source: localSource(t, *inputs.root), Label: *inputs.root, SubPath: "selected", Spec: spec}
		out, receipt9, err := testutil.RenderMaps(Render(ctx, *inputs.cache, req, sourcecache.RetryConfig{}))
		if err == nil {
			{
				recordErr := recordPendingRender(ctx, (*inputs.cache).owner, receipt9)
				assert.NoError(t, recordErr)
			}
		}

		assert.FatalIf(t, err != nil ||
			!hasRenderField(out, strings.SplitN(tc.want, ": ", 2)[0], strings.SplitN(tc.want, ": ", 2)[1]) ||
			reflect.DeepEqual(out, *inputs.output), "typed edit returned stale output: %s, %v", out, err)
		repeated, receipt10, err := testutil.RenderMaps(Render(ctx, *inputs.cache, req, sourcecache.RetryConfig{}))
		if err == nil {
			{
				recordErr := recordPendingRender(ctx, (*inputs.cache).owner, receipt10)
				assert.NoError(t, recordErr)
			}
		}

		assert.FatalIf(
			t,
			err != nil || !reflect.DeepEqual(out, repeated),
			"typed render is not deterministic: %s, %v",
			repeated,
			err,
		)
		*inputs.output = out
	}
}
