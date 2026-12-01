package fluxgen

import (
	"path"
	"slices"
	"testing"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestSpec_MayRender(t *testing.T) {
	t.Parallel()

	spec := Generate(1, Pair)
	subject, peer := spec.Owners[0], spec.Owners[1]
	changedWorkload := peer.Workload
	changedWorkload.Image = "example.test/reach:changed"
	cases := []struct {
		name    string
		feature Feature
		edit    Edit
		want    []manifest.NamedResource
	}{
		{
			name: "shared input", feature: Component, edit: Edit{Kind: EditInput, Value: "changed"},
			want: []manifest.NamedResource{subject.identity(), peer.identity()},
		},
		{
			name:    "removed input",
			feature: Component,
			edit:    Edit{Kind: EditInput, Value: "changed", MissingInput: true},
			want:    []manifest.NamedResource{subject.identity(), peer.identity()},
		},
		{
			name: "nested declaration", feature: Nested,
			edit: Edit{Kind: EditValues, Owner: 1, Workload: changedWorkload},
			want: []manifest.NamedResource{subject.identity(), peer.identity()},
		},
		{
			name: "emitted release", feature: HelmLocal, edit: Edit{Kind: EditValues, Value: "changed"},
			want: []manifest.NamedResource{
				subject.identity(),
				{
					Group:     manifest.HelmReleaseDomain,
					Kind:      manifest.KindHelmRelease,
					Namespace: subject.Namespace,
					Name:      "generated",
				},
			},
		},
		{
			name: "artifact consumers", feature: ArtifactFanout,
			edit: Edit{Kind: EditValues, Owner: 1, Workload: changedWorkload},
			want: []manifest.NamedResource{
				subject.identity(),
				peer.identity(),
				{
					Group:     manifest.SourceExtensionsDomain,
					Kind:      manifest.KindArtifactGenerator,
					Namespace: subject.Namespace,
					Name:      "generator",
				},
			},
		},
		{name: "no-op", feature: Component, edit: Edit{Kind: NoOp}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			caseSpec := spec
			caseSpec.Placements = []Placement{
				{Feature: tc.feature, Subject: 0, Peer: 1},
				{Feature: NamespaceXform, Subject: 2, Peer: 3},
			}
			caseSpec.Edit = tc.edit
			slices.SortFunc(tc.want, manifest.NamedResource.Compare)
			for _, side := range []Side{Base, Head, DirtyTree} {
				assert.Diff(t, caseSpec.MayRender(side), tc.want)
			}
		})
	}
}

func TestSpec_Conflicts(t *testing.T) {
	t.Parallel()

	conflict := Placement{Feature: Conflict, Subject: 0, Peer: 1}
	cases := []struct {
		name          string
		placements    []Placement
		peerNamespace string
		want          int
	}{
		{name: "unequal objects", placements: []Placement{conflict}, peerNamespace: "apps", want: 1},
		{name: "different namespaces", placements: []Placement{conflict}, peerNamespace: "other"},
		{
			name: "transformed namespace", peerNamespace: "transformed", want: 1,
			placements: []Placement{conflict, {Feature: NamespaceXform, Subject: 0, Peer: 2}},
		},
		{
			name: "equal objects", peerNamespace: "apps",
			placements: []Placement{{Feature: Component, Subject: 0, Peer: 1}},
		},
		{
			name: "four contributions to one identity", peerNamespace: "apps", want: 1,
			placements: []Placement{conflict, {Feature: Conflict, Subject: 2, Peer: 3}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			spec := Generate(1, Pair)
			spec.Placements = tc.placements
			spec.Edit = Edit{Kind: NoOp}
			for i := range spec.Owners {
				spec.Owners[i].Namespace = "apps"
			}
			spec.Owners[1].Namespace = tc.peerNamespace
			assert.Equal(t, spec.Conflicts(), tc.want)
		})
	}
}

func TestSpec_FilesConsumerOnlyPatch(t *testing.T) {
	t.Parallel()
	spec := Generate(1, Pair)
	spec.Placements = []Placement{
		{Feature: ArtifactFanout, Subject: 0, Peer: 1},
		{Feature: NamespaceXform, Subject: 2, Peer: 3},
	}
	patched := spec.Owners[0].Workload
	patched.Image = "example.test/patched:1"
	spec.Edit = Edit{Kind: EditInput, Owner: 0, Workload: patched, PatchConsumer: true}

	declaration := path.Join(spec.Entry, spec.Owners[0].Name+".yaml")
	assert.Diff(t, changedFiles(spec.Files(Base), spec.Files(Head)), []string{declaration})
}
