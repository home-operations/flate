package loader

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"maps"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"testing/fstest"

	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/google/go-cmp/cmp"
	"oras.land/oras-go/v2/errdef"

	"github.com/home-operations/flate/internal/core/referencerole"
	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestInputCache_CurrentConstructionMatchesCold(t *testing.T) {
	t.Parallel()
	const discoveryFile = "unclaimed.yaml"
	for _, name := range []string{"unchanged", "builder", "precedence", "removed", "added", "list", "declaration forward", "declaration reverse", "discovery only"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			files := fstest.MapFS{
				"kustomization.yml": {
					Data: []byte(
						manifesttest.YAML(types.Kustomization{Namespace: "old", Resources: []string{"object.yaml"}}),
					),
				},
				"object.yaml": manifesttest.ManifestFile(
					manifesttest.ConfigMap("", "object", map[string]string{"value": "before"}),
				),
			}
			declaration := func(path string) []byte {
				return []byte(
					manifesttest.YAML(
						manifesttest.KustomizationFrom(
							"flux-system",
							"child",
							"./"+path,
							manifesttest.GitSource("", "flux-system"),
						),
					),
				)
			}
			switch name {
			case "declaration forward":
				files["object.yaml"].Data = declaration("before")
			case "declaration reverse":
				files["object.yaml"].Data = declaration("after")
			case "discovery only":
				delete(files, "kustomization.yml")
				files[discoveryFile] = &fstest.MapFile{Data: declaration("unclaimed")}
			}
			owner, err := cache.New(t.Context(), t.TempDir())
			assert.NoError(t, err)
			defer func() { assert.NoError(t, owner.Close()) }()
			persistent := cache.RenderPersistenceDisabledReason() == ""
			assert.Equal(t, owner.CanPersistRenders(), persistent)
			first := cachedFixtureLoader(t, root, files, owner)
			assert.NoError(t, first.PersistInputs(t.Context()))
			first.Close()
			switch name {
			case "declaration forward":
				files["object.yaml"].Data = declaration("after")
			case "declaration reverse":
				files["object.yaml"].Data = declaration("before")
			case "builder":
				files["kustomization.yml"] = &fstest.MapFile{
					Data: []byte(
						manifesttest.YAML(types.Kustomization{Namespace: "new", Resources: []string{"object.yaml"}}),
					),
				}
			case "precedence":
				files["kustomization.yaml"] = &fstest.MapFile{
					Data: []byte(
						manifesttest.YAML(types.Kustomization{Namespace: "first", Resources: []string{"object.yaml"}}),
					),
				}
			case "removed":
				delete(files, "object.yaml")
				files["kustomization.yml"] = &fstest.MapFile{Data: []byte(manifesttest.Resources())}
			case "added":
				files["added.yaml"] = manifesttest.ManifestFile(manifesttest.ConfigMap("", "added", nil))
			case "list":
				files["object.yaml"] = &fstest.MapFile{
					Data: []byte(
						manifesttest.YAML(
							manifesttest.List(
								manifesttest.ConfigMap("", "first", nil),
								manifesttest.ConfigMap("", "second", nil),
							),
						),
					),
				}
			}
			repaired := cachedFixtureLoader(t, root, files, owner)
			defer repaired.Close()
			cold := cachedFixtureLoader(t, root, files, nil)
			defer cold.Close()
			assert.Diff(t, repaired.Index, cold.Index)
			assert.NoError(t, repaired.PersistInputs(t.Context()))
			restored := cachedFixtureLoader(t, root, files, owner)
			defer restored.Close()
			assert.Diff(t, restored.Index, cold.Index)
			for id := range cold.Index.Records {
				want, ok := cold.Occurrence(id)
				if !ok {
					continue
				}
				got, ok := restored.Occurrence(id)
				assert.Equal(t, ok, true)
				assert.Equal(t, got.RequiresBuild, want.RequiresBuild)
				wantOccurrence, wantKnown := cold.catalogOccurrence(id)
				gotOccurrence, gotKnown := restored.catalogOccurrence(id)
				assert.Equal(t, wantKnown, true)
				assert.Equal(t, gotKnown, true)
				assert.Equal(t, gotOccurrence.facts.collection, wantOccurrence.facts.collection)
				wantChild, wantErr := cold.OccurrenceObject(t.Context(), &want, nil)
				gotChild, gotErr := restored.OccurrenceObject(t.Context(), &got, nil)
				assert.NoError(t, wantErr)
				assert.NoError(t, gotErr)
				assert.Diff(t, gotChild.Doc, wantChild.Doc)
			}
			if name != "discovery only" {
				return
			}
			id := manifest.NamedResource{
				Group: manifest.FluxKustomizeDomain, Kind: manifest.KindKustomization,
				Namespace: "flux-system", Name: "child",
			}
			_, indexed := cold.Index.Records[id]
			assert.Equal(t, indexed, true)
			assert.Equal(t, cold.Store.GetObject(id), nil)
			assert.Equal(t, repaired.Store.GetObject(id), nil)
			assert.Equal(t, restored.Store.GetObject(id), nil)
			if persistent {
				_, fromFrame := restored.inputCaches[root].files[inputCoordinate{name: discoveryFile}]
				assert.Equal(t, fromFrame, true)
			}
			want, found := cold.catalogOccurrence(id)
			assert.FatalIf(t, !found, "cold discovery omitted %v", id)
			got, found := restored.catalogOccurrence(id)
			assert.FatalIf(t, !found, "restored discovery omitted %v", id)
			wantView, gotView := occurrenceView(&want), occurrenceView(&got)
			wantRefs := slices.Collect(wantView.References(manifest.ReferenceRelations))
			gotRefs := slices.Collect(gotView.References(manifest.ReferenceRelations))
			assert.FatalIf(t, len(wantRefs) != 1, "cold discovery has %d references, want 1", len(wantRefs))
			assert.FatalIf(t, len(gotRefs) != 1, "restored discovery has %d references, want 1", len(gotRefs))
			wantRef, gotRef := wantRefs[0], gotRefs[0]
			assert.Equal(t, gotRef.NamedResource, wantRef.NamedResource)
			assert.Equal(t, wantRef.BindsSource(), true)
			assert.Equal(t, wantRef.ReadsSourceTree(), true)
			assert.Equal(t, gotRef.BindsSource(), wantRef.BindsSource())
			assert.Equal(t, gotRef.ReadsSourceTree(), wantRef.ReadsSourceTree())
		})
	}
}

func TestInputCache_IncompleteAcceptanceMatchesCold(t *testing.T) {
	t.Parallel()
	persistent := cache.RenderPersistenceDisabledReason() == ""
	root := t.TempDir()
	ownerOwner := manifesttest.Kustomization("apps", "owner", "./children")
	ownerOwner.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"NAME": "resolved", "NS": "work"}}
	files := fstest.MapFS{
		"object.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "object", nil)),
		"owner.yaml":  manifesttest.ManifestFile(ownerOwner),
		"children/child.yaml": manifesttest.ManifestFile(
			manifesttest.Kustomization("${NS}", "${NAME}", "./payload"),
		),
		"payload/kustomization.yaml": {Data: []byte(manifesttest.Resources())},
	}
	owner, err := cache.New(t.Context(), t.TempDir())
	assert.NoError(t, err)
	defer func() { assert.NoError(t, owner.Close()) }()
	first := cachedFixtureLoader(t, root, files, owner)
	assert.NoError(t, first.PersistInputs(t.Context()))
	input := first.documents.artifacts[root]
	lookup := cache.InputFrameLookup(input.OriginPath(root), input.URL)
	generation, _, _, readErr := owner.Blob(t.Context(), lookup, &cache.Policy{MaxAge: cache.Forever}, nil)
	if persistent {
		assert.NoError(t, readErr)
		frame, frameErr := readInputFrame(t.Context(), generation)
		assert.NoError(t, frameErr)
		content, prepareErr := frame.prepare(t.Context())
		assert.NoError(t, prepareErr)
		publication, prepareErr := content.PreparePublication(t.Context(), cache.FramePublicationInput{})
		assert.NoError(t, prepareErr)
		assert.NoError(t, cache.RecordInventory(t.Context(), owner, cache.AcceptedInventory[*cache.FramePublication]{
			Key: lookup.Content.(string), Acceptance: publication.Identity(), Content: publication,
		}))
	} else {
		assert.Equal(t, errors.Is(readErr, errdef.ErrNotFound), true)
		assert.Equal(t, generation == nil, true)
	}
	first.Close()
	restored := cachedFixtureLoader(t, root, files, owner)
	defer restored.Close()
	cold := cachedFixtureLoader(t, root, files, nil)
	defer cold.Close()
	assert.Diff(t, restored.Index, cold.Index)
	assert.NoError(t, restored.FinalizeIndex(t.Context(), root, true))
	assert.NoError(t, cold.FinalizeIndex(t.Context(), root, true))
	assert.Diff(t, restored.Index, cold.Index)
	id := manifest.NamedResource{
		Group:     manifest.FluxKustomizeDomain,
		Kind:      manifest.KindKustomization,
		Namespace: "work",
		Name:      "resolved",
	}
	got, found := restored.Occurrence(id)
	assert.Equal(t, found, true)
	want, found := cold.Occurrence(id)
	assert.Equal(t, found, true)
	if diff := cmp.Diff(want, got, cmp.Exporter(func(reflect.Type) bool { return true })); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
	assert.Equal(t, got.Authored.Name, "${NAME}")
	assert.Equal(t, got.Authored.Namespace, "${NS}")
	assert.Equal(t, got.Declaration.File, "children/child.yaml")
	assert.NoError(t, restored.PersistInputs(t.Context()))
}

func TestInputCache_ArtifactGeneratorProduction(t *testing.T) {
	t.Parallel()
	const generatorFile = "shared/generator.yaml"
	root := t.TempDir()
	consumer := manifesttest.KustomizationFrom(
		"apps",
		"consumer",
		"./leaf",
		kustomizev1.CrossNamespaceSourceReference{
			Kind:      sourcev1.ExternalArtifactKind,
			Namespace: "delivery",
			Name:      "bundle-api",
		},
	)
	consumer.Spec.TargetNamespace = "delivery-api"
	files := fstest.MapFS{
		"kustomization.yaml": {Data: []byte(manifesttest.Resources("entry.yaml"))},
		"entry.yaml":         manifesttest.ManifestFile(manifesttest.Kustomization("apps", "entry", "./apps")),
		"apps/kustomization.yaml": {
			Data: []byte(
				manifesttest.YAML(
					types.Kustomization{
						Namespace:  "apps",
						Resources:  []string{"consumer.yaml"},
						Components: []string{"../shared"},
					},
				),
			),
		},
		"apps/consumer.yaml": manifesttest.ManifestFile(consumer),
		"shared/kustomization.yaml": {
			Data: []byte(
				manifesttest.YAML(
					types.Kustomization{
						APIVersion: types.ComponentVersion,
						Kind:       types.ComponentKind,
						Resources:  []string{"generator.yaml"},
					},
				),
			),
		},
		generatorFile: manifesttest.ManifestFile(
			&watcherv1.ArtifactGenerator{
				Name:      "generator",
				Namespace: "authored",
				Spec: watcherv1.ArtifactGeneratorSpec{
					Sources: []watcherv1.SourceReference{
						{
							Alias:     "repo",
							Kind:      sourcev1.GitRepositoryKind,
							Namespace: "flux-system",
							Name:      "flux-system",
						},
					},
					PathPattern: "@repo/apps/{app}",
					OutputArtifacts: []watcherv1.OutputArtifact{
						{Name: "local", Copy: []watcherv1.CopyOperation{{From: "@repo/copied/", To: "@artifact/"}}},
						{
							Name:      "bundle-{app}",
							Namespace: "delivery",
							Copy:      []watcherv1.CopyOperation{{From: "@repo/copied/", To: "@artifact/"}},
						},
						{
							Name:      "branch-{app}",
							Namespace: "delivery-{app}",
							Copy:      []watcherv1.CopyOperation{{From: "@repo/copied/", To: "@artifact/"}},
						},
					},
					ManagedNamespaces: &watcherv1.ManagedNamespaces{
						AllowedNames: []string{"true"},
						Metadata: &watcherv1.ManagedNamespacesMetadata{
							FromSource: &watcherv1.NamespaceMetadataFromSource{Path: "@repo/metadata/{app}.yaml"},
						},
					},
				},
			},
		),
	}
	const metadataFile = "metadata/api.yaml"
	withMetadata := maps.Clone(files)
	withMetadata[metadataFile] = &fstest.MapFile{
		Data: []byte(manifesttest.YAML(watcherv1.NamespaceMetadataMetadata{Labels: map[string]string{"team": "api"}})),
	}
	const unrelatedFile = "unrelated/file.yaml"
	withUnrelated := maps.Clone(files)
	withUnrelated[unrelatedFile] = &fstest.MapFile{
		Data: []byte(
			manifesttest.YAML(watcherv1.NamespaceMetadataMetadata{Labels: map[string]string{"team": "other"}}),
		),
	}
	c, err := cache.New(t.Context(), t.TempDir())
	assert.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, c.Close()) })
	generator := manifest.NamedResource{
		Group:     manifest.SourceExtensionsDomain,
		Kind:      manifest.KindArtifactGenerator,
		Namespace: "apps",
		Name:      "generator",
	}
	cold := cachedFixtureLoader(t, root, files, c)
	defer cold.Close()
	_, err = cold.Load(t.Context(), filepath.Join(root, "apps"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, cold.FinalizeIndex(t.Context(), root, false))
	assert.NoError(t, cold.PersistInputs(t.Context()))
	warm := cachedFixtureLoader(t, root, files, c)
	defer warm.Close()
	if c.CanPersistRenders() {
		_, restored := warm.inputCaches[root].files[inputCoordinate{name: generatorFile}]
		assert.Equal(t, restored, true)
		t.Log("generator restored from the persistent input frame")
	} else {
		restoreGeneratorInputFrame(t, cold, warm, generatorFile)
		t.Log("generator restored from an in-process input frame")
	}
	_, err = warm.Load(t.Context(), filepath.Join(root, "apps"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, warm.FinalizeIndex(t.Context(), root, false))

	authored := generator
	authored.Namespace = "authored"
	want := []manifest.Production{
		{
			Owner: manifest.NamedResource{
				Group: manifest.FluxKustomizeDomain, Kind: manifest.KindKustomization,
				Namespace: "apps", Name: "entry",
			},
			Declaration: generator, Authored: authored, Source: manifest.BootstrapSourceID, File: generatorFile,
		},
	}
	for _, l := range []*Loader{cold, warm} {
		assert.Equal(t, l.Store.GetDeclaration(generator), nil)
		refs := slices.Collect(l.References(generator))
		assert.FatalIf(t, len(refs) != 1, "generator references = %v", refs)
		assert.Diff(t, refs[0].Files, []string{"apps", "copied", "metadata"})
		for _, id := range []manifest.NamedResource{
			{Kind: "Namespace", Name: "delivery"},
			{Kind: "Namespace", Name: "delivery-api"},
			{Group: manifest.SourceDomain, Kind: manifest.KindExternalArtifact, Namespace: "delivery", Name: "bundle-api"},
			{Group: manifest.SourceDomain, Kind: manifest.KindExternalArtifact, Namespace: "apps", Name: "local"},
		} {
			assert.Equal(t, l.Store.GetObject(id), nil)
			assert.Equal(t, l.Store.GetArtifact(id, store.ArtifactContent), nil)
			if diff := cmp.Diff(want, l.Store.Productions(id, l.Index)); diff != "" {
				t.Errorf("%s productions (-want +got):\n%s", id, diff)
			}
		}
		for _, tc := range []struct {
			trees [2]fstest.MapFS
			path  string
			reach bool
		}{
			{[2]fstest.MapFS{files, withMetadata}, metadataFile, true},
			{[2]fstest.MapFS{withMetadata, files}, metadataFile, true},
			{[2]fstest.MapFS{files, withUnrelated}, unrelatedFile, false},
		} {
			delta, err := change.Detect(
				t.Context(),
				&store.SourceArtifact{FS: tc.trees[0]},
				&store.SourceArtifact{FS: tc.trees[1]},
				change.DetectConfig{},
			)
			assert.NoError(t, err)
			assert.Diff(t, delta.Paths(), []string{tc.path})
			l.Options.Changes = delta
			proposal, err := prepareSelection(t.Context(), t, l, selection.PrepareRequest{Invocation: true})
			assert.NoError(t, err)
			reached := slices.Contains(proposal.Needed, generator)
			assert.ErrorIf(t, reached != tc.reach,
				"%s reach = %v, wanted %v; needed = %v", tc.path, reached, tc.reach, proposal.Needed)
			proposal.Retire()
		}
	}
}

func restoreGeneratorInputFrame(t *testing.T, cold, warm *Loader, file string) {
	t.Helper()
	input := warm.documents.artifacts[warm.SourceRoot]
	doc := cold.documents.cache[filepath.Join(cold.SourceRoot, file)]
	saved, known, err := cacheInput(file, "generator-digest", &doc)
	assert.NoError(t, err)
	assert.FatalIf(t, !known || len(saved.Objects) != 1, "missing generator occurrence in input frame")
	encoded := encodeInputFrame(t, &inputFrame{Files: []cachedInput{saved}})
	frame, err := readInputFrame(t.Context(), fstest.MapFS{"content": {Data: encoded}})
	assert.NoError(t, err)
	state := &inputCache{
		input:   input,
		digests: map[string]string{file: saved.Digest},
		types:   map[string]fs.FileMode{file: 0o644},
		files:   map[inputCoordinate]inputEvidence{},
	}
	assert.NoError(t, warm.restoreFrameFiles(state, frame))
	_, restored := state.files[inputCoordinate{name: file}]
	assert.Equal(t, restored, true)
}

func TestInputFrame_ReferenceRoles(t *testing.T) {
	t.Parallel()
	repo := (&manifest.HelmRepository{Name: "repo", Namespace: "apps"}).Named()
	refs := []manifest.Reference{{Use: "valuesFrom"}, {Use: "chart", NamedResource: repo}, {Use: "source"}}
	referencerole.Restore(&refs[1], referencerole.BindSource)
	referencerole.Restore(&refs[2], referencerole.BindSource|referencerole.ReadSourceTree)
	roleFree := []manifest.Reference{
		{Use: "valuesFrom"},
		{Use: "artifact", ArtifactOnly: true},
	}
	gate := manifest.Reference{NamedResource: manifest.BootstrapSourceID, Gate: manifest.GateInputs}
	referencerole.Restore(&gate, referencerole.BindSource|referencerole.ReadSourceTree)
	doc := document{objects: []parsedObject{
		{fact: &authoredOccurrence{facts: &occurrenceFacts{refs: refs, implicitGate: gate, hasImplicitGate: true}}},
		{fact: &authoredOccurrence{facts: &occurrenceFacts{refs: roleFree}}},
	}}
	saved, known, err := cacheInput("object.yaml", "digest", &doc)
	assert.NoError(t, err)
	assert.FatalIf(t, !known, "input was not cached")
	encoded := encodeInputFrame(t, &inputFrame{Files: []cachedInput{saved}})
	assert.Equal(t, bytes.Count(encoded, []byte(`"SourceRoles":`)), 1)
	assert.Equal(t, bytes.Count(encoded, []byte(`"ImplicitGateRole":`)), 1)
	owner, err := cache.New(t.Context(), "")
	assert.NoError(t, err)
	defer func() { assert.NoError(t, owner.Close()) }()
	generation, _, _, err := owner.Blob(t.Context(), cache.BlobKey{Content: "frame"}, &cache.Policy{},
		func(_ context.Context, out cache.ProducerInput) (cache.ProducerResult, error) {
			_, writeErr := out.Write(encoded)
			return cache.ProducerResult{}, writeErr
		})
	assert.NoError(t, err)
	restored, err := readInputFrame(t.Context(), generation)
	assert.NoError(t, err)
	restoredGate := restored.Files[0].Objects[0].Facts.ImplicitGate
	assert.FatalIf(t, restoredGate == nil, "missing restored implicit gate")
	assert.Equal(t, restoredGate.NamedResource, gate.NamedResource)
	assert.Equal(t, restoredGate.Gate, gate.Gate)
	assert.Equal(t, referencerole.Capture(restoredGate), referencerole.Capture(&gate))
	assert.Equal(t, restored.Files[0].Objects[1].Facts.ImplicitGate, nil)
	for occurrence, want := range [][]manifest.Reference{refs, roleFree} {
		facts := &restored.Files[0].Objects[occurrence].Facts
		assert.Equal(t, facts.SourceRoles == nil, true)
		got := facts.Refs
		assert.FatalIf(t, len(got) != len(want), "got %d references, want %d", len(got), len(want))
		for i := range want {
			assert.Equal(t, got[i].Use, want[i].Use)
			assert.Equal(t, got[i].NamedResource, want[i].NamedResource)
			assert.Equal(t, got[i].BindsSource(), want[i].BindsSource())
			assert.Equal(t, got[i].ReadsSourceTree(), want[i].ReadsSourceTree())
		}
	}
}
