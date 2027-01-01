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
	return SamePreparationDeclaration(p.Spec, spec)
}

// SamePreparationDeclaration ignores ownership labels because they do not affect local operands or generated controls.
func SamePreparationDeclaration(previous, current *manifest.Kustomization) bool {
	if manifest.Equal(previous, current) {
		return true
	}
	if previous == nil || current == nil ||
		!manifest.LabelsEqual(previous, current, [2]map[string]any{}, manifest.IsOwnershipLabel) {
		return false
	}
	declaration := *current
	declaration.Labels = previous.Labels
	return manifest.Equal(previous, &declaration)
}

// MatchesRenderCoordinates requires an exact match because generated paths belong to the captured render directory.
func (p *LocalInputs) MatchesRenderCoordinates(root, subPath string) bool {
	return p.Root == root && p.SubPath == subPath
}
