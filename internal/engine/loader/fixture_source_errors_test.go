package loader_test

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestLoader_FixtureHeldDecodeErrors(t *testing.T) {
	t.Parallel()
	for _, variant := range []struct{ first, second string }{{"held", "second"}, {"z-held", "a-second"}} {
		t.Run(variant.first, func(t *testing.T) {
			t.Parallel()
			second, held := variant.second, variant.first
			root := testutil.TempDir(t)
			for _, dir := range []string{held, second} {
				testutil.WriteFile(
					t,
					root,
					dir+"/extra.yaml",
					manifesttest.Truncated(manifesttest.ConfigMap("", dir, nil)),
				)
				testutil.WriteFile(t, root, dir+"/kustomization.yaml", manifesttest.Resources("extra.yaml"))
			}
			l := loader.New(store.New())
			l.SourceRoot = root
			_, err := l.Load(t.Context(), filepath.Join(root, second), manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			err = l.EntryFailure(t.Context(), root)
			assert.FatalIf(
				t,
				!errors.Is(err, manifest.ErrInput),
				"expected the second consumer decode error, got %v",
				err,
			)

			heldLoader := loader.New(store.New())
			heldLoader.SourceRoot = root
			_, err = heldLoader.Load(t.Context(), filepath.Join(root, held), manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			assert.NoError(t, heldLoader.Admit(t.Context(), root))
			assert.FatalIf(
				t,
				!errors.Is(heldLoader.EntryFailure(t.Context(), root), manifest.ErrInput),
				"expected the held consumer decode error",
			)
		})
	}
}
