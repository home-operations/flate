package loader

import (
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/pkg/manifest"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

//nolint:paralleltest // The test calls a helper that changes process-global state.
//nolint:paralleltest // This test changes process-global state.
func TestAdmit_UnchangedInputs(t *testing.T) {
	root := t.TempDir()
	testutil.WriteFile(t, root, "app/kustomization.yaml", manifesttest.Resources("peers.yaml"))
	var docs strings.Builder
	for i := range 4 {
		if i != 0 {
			docs.WriteString("---\n")
		}
		docs.WriteString(manifesttest.YAML(manifesttest.Kustomization("apps", fmt.Sprintf("peer-%d", i), "./app")))
	}
	testutil.WriteFile(t, root, "app/peers.yaml", docs.String())
	l := New(store.New())
	l.SourceRoot = root
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.Admit(t.Context(), root))
	before := l.Kustomizations()
	assert.Equal(t, len(before), 4)
	for _, child := range before {
		assert.FatalIf(
			t,
			child.Doc == nil || child.Doc["spec"].(map[string]any)["path"] != "./app",
			"admitted peer lost its document: %v",
			child.Doc,
		)
	}
	ctx := t.Context()
	allocs := testing.AllocsPerRun(10, func() { assert.NoError(t, l.Admit(ctx, root)) })
	t.Logf("unchanged admission: %.0f allocations", allocs)
	assert.FatalIf(t, allocs > 3, "unchanged admission repeated scope work: %.0f allocations", allocs)
	assert.FatalIf(
		t,
		!slices.EqualFunc(l.Kustomizations(), before, func(a, b store.Child) bool { return a.Obj == b.Obj }),
		"%v",
		"unchanged admission replaced peer identities",
	)
	assert.Equal(t, len(l.Index.Claims), 1)
}

//nolint:paralleltest // The test calls a helper that changes process-global state.
//nolint:paralleltest // This test changes process-global state.
func TestAdmitsRoot_PlainDiscoveryShortcut(t *testing.T) {
	root := t.TempDir()
	testutil.WriteManifests(
		t,
		root,
		"peers.yaml",
		manifesttest.Kustomization("apps", "one", "."),
		manifesttest.Kustomization("apps", "two", "."),
	)
	l := New(store.New())
	l.SourceRoot = root
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.Admit(t.Context(), root))
	id := testutil.KustomizationID("apps", "one")
	file := filepath.Join(root, "peers.yaml")
	allocs := testing.AllocsPerRun(10, func() {
		if !selection.Root(rootAtForTest(l, l.IndexedObject(id, l.Index.Records[id]).Obj, file)).Admitted {
			t.Fatal("plain discovery candidate was rejected")
		}
	})
	assert.FatalIf(t, allocs != 0, "plain discovery admission allocated: %.0f allocations", allocs)
}

func TestAdmit_SelfApplyingTransformedPackage(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"flux/system/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				Resources: []string{"sync.yaml", "cm.yaml"},
				Patches: []types.Patch{
					{
						Target: &types.Selector{Kind: "ConfigMap"},
						Patch:  manifesttest.JSONPatch("replace", "/data/value", "after"),
					},
				},
			},
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"flux/system/sync.yaml",
		manifesttest.KustomizationFrom("flux-system", "sync", "./flux", manifesttest.GitSource("", "flux-system")),
	)
	testutil.WriteManifests(
		t,
		root,
		"flux/system/cm.yaml",
		manifesttest.ConfigMap("", "sample", map[string]string{"value": "before"}),
	)
	testutil.WriteManifests(
		t,
		root,
		"flux/apps/ks.yaml",
		manifesttest.KustomizationFrom("flux-system", "apps", "./apps", manifesttest.GitSource("", "flux-system")),
	)
	testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources())
	st := store.New()
	admitForTest(st, root)
	l := New(st)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{})
	_, err := l.Load(t.Context(), filepath.Join(root, "flux"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.Admit(t.Context(), root))
	assert.Equal(t, l.scopes.complete, true)
	sync := testutil.KustomizationID("flux-system", "sync")
	prediction, present := l.catalogOccurrence(sync)
	assert.Equal(t, present, true)
	assert.Equal(t, prediction.requiresBuild, true)
	assert.Equal(t, st.GetDeclaration(sync) == nil, true)
	assert.Equal(t, st.GetDeclaration(testutil.KustomizationID("flux-system", "apps")) != nil, true)
	assert.NoError(t, l.Admit(t.Context(), root))
	assert.Equal(t, l.scopes.complete, true)
	assert.Equal(t, st.GetDeclaration(sync) == nil, true)

	testutil.WriteFile(t, root, "flux/system/kustomization.yaml", manifesttest.Resources("sync.yaml", "cm.yaml"))
	input, _ := st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
	replacement := *input
	replacement.Content = "untransformed"
	st.SetArtifact(manifest.BootstrapSourceID, &replacement)
	_, err = l.Load(t.Context(), filepath.Join(root, "flux"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.Admit(t.Context(), root))
	prediction, present = l.catalogOccurrence(sync)
	assert.Equal(t, present, true)
	assert.Equal(t, prediction.requiresBuild, false)
	assert.Equal(t, st.GetDeclaration(sync) != nil, true)
}

func TestAdmit_ContextualNamespaceReusesOwners(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"app/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: "apps", Resources: []string{"peers.yaml"}}),
	)
	testutil.WriteManifests(
		t,
		root,
		"app/peers.yaml",
		manifesttest.Kustomization("", "one", "./app"),
		manifesttest.Kustomization("", "two", "./app"),
	)
	st := store.New()
	admitForTest(st, root)
	l := New(st)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: true})
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.Admit(t.Context(), root))
	before := l.kustomizations()
	assert.Equal(t, len(before), 2)
	generation := l.construction
	assert.NoError(t, l.Admit(t.Context(), root))
	assert.Equal(t, l.construction, generation)
	after := l.kustomizations()
	assert.Equal(t, slices.EqualFunc(before, after, func(a, b store.Child) bool { return a.Obj == b.Obj }), true)
	for _, child := range after {
		assert.Equal(t, child.Obj.Named().Namespace, "apps")
		assert.Equal(t, st.GetDeclaration(child.Obj.Named()) == nil, true)
	}
}
