package gittree

import (
	"cmp"
	"path/filepath"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// LabelPublication assigns the ownership coordinate for composed and generated artifacts.
func LabelPublication(artifact *store.SourceArtifact, id manifest.NamedResource) {
	if artifact.Provider.Generated() {
		// The virtual root "/" has no host directory. Reads use the artifact filesystem.
		artifact.LocalPath, _ = Label(LabelOptions{Root: string(filepath.Separator), Key: artifact.Digest, Source: id})
		artifact.Key = id.NamespacedName()
		return
	}
	base := artifact.ComposedFrom
	if base.LocalPath == "" || id == manifest.BootstrapSourceID {
		return
	}
	root := cmp.Or(base.LocalRoot, base.LocalPath)
	artifact.LocalPath, _ = Label(LabelOptions{
		Root: root, Mode: Source, Source: id,
		Content: struct{ Kind, URL, Root string }{base.Kind, base.URL, root},
	})
	artifact.LocalRoot = artifact.LocalPath
}

// LabelOptions supplies ownership coordinates independently of acquisition identity.
type LabelOptions struct {
	Root, Key string
	Mode      ViewMode
	Source    manifest.NamedResource
	Content   any
}

// Label returns an ownership coordinate and its key without accessing the filesystem.
//
//nolint:gocritic // The SDK accepts a value snapshot; a pointer parameter would change its call and aliasing contracts.
func Label(opts LabelOptions) (string, string) {
	key := opts.Key
	if opts.Content != nil {
		key = manifest.Fingerprint(opts.Content)
	}
	if opts.Mode == Direct {
		return filepath.Join(opts.Root, ".flate-base", key), key
	}
	const sourceDir = ".flate-sources"
	parts := [...]string{filepath.Dir(opts.Root), sourceDir, key, opts.Source.Namespace, opts.Source.Name}
	if parts[0] == string(filepath.Separator) {
		// Avoid allocating a cleanup buffer for the doubled separator after the root.
		parts[0], parts[1] = "", string(filepath.Separator)+sourceDir
	}
	return filepath.Join(parts[:]...), key
}
