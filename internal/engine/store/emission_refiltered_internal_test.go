package store

import (
	"testing"
	"testing/fstest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRecordEmitted_RefilteredCheckoutCoverage(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name          string
		publishBefore bool
		moved         bool
		path, root    string
		content       string
		extent        SourceExtent
		live          bool
	}{
		{name: "first output after refiltering", path: "/.flate-sources/repo", root: "/repo", extent: ExtentFiltered},
		{
			name:          "output before and after refiltering",
			publishBefore: true, path: "/.flate-sources/repo", root: "/repo", extent: ExtentFiltered,
		},
		{
			name: "source replaced by other content",
			path: "/.flate-sources/repo", root: "/repo", content: "pinned", extent: ExtentFiltered, live: true,
		},
		{name: "source moved to another checkout", path: "/.flate-sources/repo", root: "/other", extent: ExtentFiltered, live: true},
		{name: "source composed from the checkout", path: "/repo", root: "/repo", extent: ExtentComposed, live: true},
		{name: "owner moved to another source", moved: true, path: "/.flate-sources/repo", root: "/repo", extent: ExtentFiltered, live: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := New()
			source := manifest.BootstrapSourceID
			parent := &manifest.Kustomization{Name: "parent", Namespace: "apps", Path: "parent"}
			owner := &manifest.Kustomization{Name: "supplier", Namespace: "apps", Path: "supplier"}
			if tc.moved {
				owner.SourceRef = kustomizev1.CrossNamespaceSourceReference{
					Kind: manifest.KindGitRepository, Name: "other",
				}
				s.SetArtifact(owner.SourceID(), &SourceArtifact{
					Provider: ProviderInput, LocalPath: "/repo", FS: fstest.MapFS{},
				})
			}
			raw := emissionChild("input", "seed")
			target := raw.Obj.Named()
			s.AddObject(parent)
			s.SetArtifact(source, &SourceArtifact{Provider: ProviderInput, LocalPath: "/repo", FS: fstest.MapFS{}})
			s.SetDiscoveryIndex(&manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
				target: {Productions: []manifest.Production{{Owner: owner.Named(), Source: source}}},
			}})
			s.AddObject(raw.Obj)
			publish := func(id manifest.NamedResource, children ...Child) {
				reads := new(ReadSet)
				reads.Init(s, id, nil)
				t.Cleanup(reads.Close)
				_, _, output := reads.GetEmission(id)
				defer output.Finish()
				output.Children, output.Complete = children, true
				reads.Bind(&output)
				s.RecordEmitted(id, &output, nil)
			}
			publish(parent.Named(), Child{Obj: owner})
			assert.Equal(t, s.GetObject(target) != nil, true)
			if tc.publishBefore {
				publish(owner.Named())
				assert.Equal(t, s.GetObject(target), nil)
			}

			s.SetArtifact(source, &SourceArtifact{
				Provider: ProviderAlias, Extent: tc.extent, Content: tc.content,
				LocalPath: tc.path, LocalRoot: tc.root, FS: fstest.MapFS{},
			})
			publish(owner.Named())
			publish(parent.Named(), Child{Obj: owner}, emissionChild("extra", "value"))
			assert.Equal(t, s.GetObject(target) != nil, tc.live)
		})
	}
}
