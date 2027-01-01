package change

import (
	"context"

	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// DeclarationInventory borrows the completed output of an owner at a paired drain.
type DeclarationInventory struct {
	Owner  manifest.NamedResource
	Output *store.Emission
}

// DeclarationInputs carries the completed source pair and its preparation authority.
type DeclarationInputs struct {
	ReuseAuthored bool
	Stores        [2]*store.Store
	Prepared      [2]map[manifest.NamedResource]store.Child
	Inventories   [][2]DeclarationInventory
	IndexedFile   func(int, manifest.NamedResource) string
	Resolve       func(context.Context, int, *inputprojection.Substitutions) (any, error)
	Work          manifest.WorkScope
}
