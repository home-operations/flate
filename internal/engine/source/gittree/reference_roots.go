package gittree

import (
	"fmt"
	"io/fs"
	"path/filepath"

	"github.com/home-operations/flate/internal/engine/source/safepath"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/tree"
)

// ReferenceTree exposes only the checkout and the explicitly admitted directories.
type ReferenceTree struct {
	*tree.Tree

	Root, Checkout string
}

// MountReferences MUST leave the common ancestor virtual unless explicitly admitted.
func MountReferences(source *store.SourceArtifact, input fs.FS, roots []string) (*ReferenceTree, error) {
	// A Git baseline has a synthetic label. Only the admitted checkout behind the view
	// can locate its siblings, and the view must still supply all checkout reads.
	g, ok := source.FS.(*FS)
	if !ok || !source.CheckoutView() {
		return nil, nil //nolint:nilnil // Other sources have no checkout to extend.
	}
	var view *gitView
	subdir, origin, checkout := ".", ".", ""
	g.fingerprintOrigin(&view, &subdir, &origin, &checkout)
	if checkout == "" || source.Content != "" && (view == nil || view.mode != Direct) {
		return nil, nil //nolint:nilnil // No local checkout backs this view.
	}
	root := checkout
	for _, dir := range roots {
		for !safepath.Contains(root, dir) {
			parent := filepath.Dir(root)
			if parent == root {
				return nil, fmt.Errorf("cannot mount source root %q with %q", dir, checkout)
			}
			root = parent
		}
	}
	if root == checkout {
		return nil, nil //nolint:nilnil // All directories lie inside the existing source boundary.
	}
	b := tree.NewBuilder(nil)
	for _, dir := range roots {
		if safepath.Contains(checkout, dir) {
			continue
		}
		rel, _ := filepath.Rel(root, dir)
		if err := b.Mount(filepath.ToSlash(rel), newLocal(dir, false, &localPolicy{})); err != nil {
			return nil, fmt.Errorf("mount source root %q: %w", dir, err)
		}
	}
	rel, _ := filepath.Rel(root, checkout)
	rel = filepath.ToSlash(rel)
	if err := b.Mount(rel, input); err != nil {
		return nil, fmt.Errorf("mount checkout %q: %w", checkout, err)
	}
	lower, err := b.Build()
	if err != nil {
		return nil, fmt.Errorf("build reference tree: %w", err)
	}
	return &ReferenceTree{Tree: lower, Root: root, Checkout: rel}, nil
}
