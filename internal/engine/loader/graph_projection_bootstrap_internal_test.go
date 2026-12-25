package loader

import (
	"path/filepath"
	"testing"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/pkg/manifest"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

func testAdmitGraphProjectionBootstrapDocumentOwners(t *testing.T) {
	t.Helper()

	root := t.TempDir()
	testutil.WriteFile(t, root, "app/kustomization.yaml", manifesttest.Resources())
	testutil.WriteManifests(
		t,
		root,
		"app/siblings.yaml",
		manifesttest.Kustomization("apps", "excluded", "./leaf"),
		manifesttest.Kustomization("apps", "self", "./app"),
	)
	l := New(store.New())
	l.SourceRoot = root
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.Admit(t.Context(), root))
	for _, name := range []string{"self", "excluded"} {
		id := testutil.KustomizationID("apps", name)
		assert.FatalIf(t, l.Store.GetObject(id) != nil ||
			selection.Root(
				rootAtForTest(
					l,
					l.IndexedObject(id, l.Index.Records[id]).Obj,
					filepath.Join(root, "app", "siblings.yaml"),
				),
			).Admitted, "omitted declaration became runnable: %s", id)
		{
			_, ok := l.Index.Lookup(id)
			assert.FatalIf(t, !ok, "lost inactive evidence: %s", id)
		}
	}
	assert.NoError(t, l.Admit(t.Context(), root))
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
	assert.FatalIf(t, selection.Root(rootAtForTest(l, l.IndexedObject(
		testutil.KustomizationID("apps", "self"),
		l.Index.Records[testutil.KustomizationID("apps", "self")],
	).Obj, filepath.Join(root, "app", "siblings.yaml"))).Admitted, "%s", "finalization lost denial")
}
