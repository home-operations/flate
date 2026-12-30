package gittree

import (
	"cmp"
	"path/filepath"
	"testing"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestLabelPublication_Composition(t *testing.T) {
	t.Parallel()
	workspace := t.TempDir()
	loc := filepath.Join(workspace, "mount")
	root := filepath.Join(workspace, "checkout")
	id := manifest.NamedResource{Namespace: "apps", Name: "composition"}
	for _, tc := range []struct {
		name               string
		id                 manifest.NamedResource
		kind, url          string
		basePath, baseRoot string
		remount            bool
	}{
		{name: "base", id: id, kind: sourcev1.GitRepositoryKind, url: "repo-a", basePath: loc, baseRoot: root, remount: true},
		{name: "kind", id: id, kind: sourcev1.BucketKind, url: "repo-a", basePath: loc, baseRoot: root, remount: true},
		{name: "url", id: id, kind: sourcev1.GitRepositoryKind, url: "repo-b", basePath: loc, baseRoot: root, remount: true},
		{name: "root", id: id, kind: sourcev1.GitRepositoryKind, url: "repo-a", basePath: loc, baseRoot: loc, remount: true},
		{name: "path supplies root", id: id, kind: sourcev1.GitRepositoryKind, url: "repo-a", basePath: loc, remount: true},
		{name: "empty base path", id: id, kind: sourcev1.GitRepositoryKind, url: "repo-a", baseRoot: root},
		{name: "bootstrap", id: manifest.BootstrapSourceID, kind: sourcev1.GitRepositoryKind, url: "repo-a", basePath: loc, baseRoot: root},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			artifact := &store.SourceArtifact{
				Key: "acquisition", LocalPath: tc.basePath, LocalRoot: tc.baseRoot,
				ComposedFrom: &store.SourceArtifact{
					Kind: tc.kind, URL: tc.url, LocalPath: tc.basePath, LocalRoot: tc.baseRoot,
				},
			}
			wantPath, wantRoot := tc.basePath, tc.baseRoot
			if tc.remount {
				selected := cmp.Or(tc.baseRoot, tc.basePath)
				digest := manifest.Fingerprint(struct{ Kind, URL, Root string }{tc.kind, tc.url, selected})
				wantPath = filepath.Join(filepath.Dir(selected), ".flate-sources", digest, "apps", "composition")
				wantRoot = wantPath
			}
			LabelPublication(artifact, tc.id)
			assert.Equal(t, artifact.LocalPath, wantPath)
			assert.Equal(t, artifact.LocalRoot, wantRoot)
			assert.Equal(t, artifact.Key, "acquisition")
		})
	}
}
