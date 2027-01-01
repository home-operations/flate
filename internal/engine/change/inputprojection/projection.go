// Package inputprojection binds transient content evidence to immutable data inputs.
package inputprojection

import (
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/tree"
	"github.com/home-operations/flate/pkg/manifest"
)

// Projection must retain selector evidence even for inputs without a published declaration.
type Projection struct {
	Selector      manifest.BaseManifest
	Substitutions *Substitutions
	Inputs        []Binding
}

// Binding retains the original availability evidence without a live store.
type Binding struct {
	Reference manifest.Reference
	Facts     store.ReferenceFacts
}

// Substitutions must still belong to the same owner and index at comparison time.
type Substitutions struct {
	Owner    manifest.NamedResource
	Declared *manifest.Kustomization
	Roots    []Root
}

// Root binds borrowed file names to the material that established their membership.
type Root struct {
	Source   manifest.NamedResource
	Material store.MaterialKey
	Files    []string
}

// Overlay MUST keep render-only files outside the authored discovery inventory.
type Overlay struct {
	*tree.Tree

	Authored  *store.SourceArtifact
	Resources []string
}

// Authored retains the admitted source identity behind render-only content.
func Authored(input *store.SourceArtifact) *store.SourceArtifact {
	if input != nil {
		if overlay, ok := input.FS.(*Overlay); ok {
			return overlay.Authored
		}
	}
	return input
}
