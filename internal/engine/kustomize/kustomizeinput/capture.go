package kustomizeinput

import (
	"sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/kustomize/kyaml/yaml"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// Control retains unbound operands so render can bind them to its private overlay.
type Control struct {
	Doc    *yaml.RNode
	Recipe *types.Kustomization
	Refs   []Reference
}

// LocalInputs borrows one accepted source and the effective build declaration.
type LocalInputs struct {
	Files, Roots       []string
	Complete, Usable   bool
	Source             *store.SourceArtifact
	Spec               *manifest.Kustomization
	Root, Dir, SubPath string
	GeneratedPath      string
	Generated          []byte
	Controls           map[string]Control
}

// Matches requires the accepted source generation because the paths borrow its coordinates.
func (p *LocalInputs) Matches(spec *manifest.Kustomization, source *store.SourceArtifact) bool {
	if p == nil || p.Source == nil || source == nil || !source.Reads.Valid() {
		return false
	}
	if p.Source != source &&
		(source.Content == "" || !p.Source.Reads.Valid() || !p.Source.SameMaterial(source, store.ArtifactContent)) {
		return false
	}
	return p.Spec == spec || p.Spec != nil && spec != nil && manifest.Equal(p.Spec, spec)
}

// MatchesRenderCoordinates requires an exact match because generated paths belong to the captured render directory.
func (p *LocalInputs) MatchesRenderCoordinates(root, subPath string) bool {
	return p.Root == root && p.SubPath == subPath
}
