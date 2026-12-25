package fluxgen

import (
	"path"
	"slices"
	"testing"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestSpec_MayRender(t *testing.T) {
	t.Parallel()

	spec := Generate(1, Pair)
	subject, peer := spec.Owners[0], spec.Owners[1]
	changedWorkload := peer.Workload
	changedWorkload.Image += "-edit"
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
				testutil.HelmReleaseID(subject.Namespace, subject.Name),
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
					Name:      subject.Name,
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

func TestSpec_MayRenderRootChildren(t *testing.T) {
	t.Parallel()
	for _, rootEntry := range []bool{false, true} {
		spec := ArtifactValuesConstrained(991, ArtifactValuesChoice{
			Mode: Committed, Split: true, RootEntry: rootEntry,
		})
		peer := spec.Owners[spec.Placements[1].Peer].identity()
		for _, side := range []Side{Base, Head} {
			assert.Equal(t, slices.Contains(spec.MayRender(side), peer), rootEntry)
		}
	}
}

func TestSpec_ArtifactValuesReach(t *testing.T) {
	t.Parallel()
	spec := ArtifactValues(0)
	edge := spec.Placements[0]
	reader := &spec.Owners[edge.Subject]
	want := []manifest.NamedResource{
		spec.Owners[edge.Peer].identity(), reader.identity(), testutil.HelmReleaseID(reader.Namespace, reader.Name),
	}
	slices.SortFunc(want, manifest.NamedResource.Compare)
	for _, side := range []Side{Base, Head} {
		assert.Diff(t, spec.MayRender(side), want)
	}
}

func TestSpec_Conflicts(t *testing.T) {
	t.Parallel()

	spec := Generate(1, Pair)
	ns := spec.Owners[0].Namespace
	target := ns + "-target"
	conflict := Placement{Feature: Conflict, Subject: 0, Peer: 1}
	second := Placement{Feature: Conflict, Subject: 2, Peer: 3}
	relocate := Placement{Feature: NamespaceXform, Subject: 0, Peer: 2}
	cases := []struct {
		name          string
		placements    []Placement
		peerNamespace string
		sharedName    bool
		want          int
	}{
		{name: "unequal objects", placements: []Placement{conflict}, peerNamespace: ns, want: 1},
		{name: "different namespaces", placements: []Placement{conflict}, peerNamespace: spec.Owners[1].Name},
		{name: "transformed namespace", peerNamespace: target, placements: []Placement{conflict, relocate}, want: 1},
		{name: "equal objects", peerNamespace: ns, placements: []Placement{{Feature: Component, Subject: 0, Peer: 1}}},
		{name: "independent conflicts", placements: []Placement{conflict, second}, peerNamespace: ns, want: 2},
		{
			name: "four contributions to one identity", peerNamespace: target, sharedName: true, want: 1,
			// A nested declaration lets owners in different namespaces share the output name.
			placements: []Placement{conflict, second, relocate, {Feature: Nested, Subject: 3, Peer: 2}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			current := spec
			current.Owners = slices.Clone(spec.Owners)
			current.Placements = tc.placements
			current.Edit = Edit{Kind: NoOp}
			for i := range current.Owners[1:] {
				current.Owners[i+1].Namespace = tc.peerNamespace
			}
			if tc.sharedName {
				current.Owners[2].Name = current.Owners[0].Name
			}
			assert.Equal(t, current.Conflicts(), tc.want)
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
