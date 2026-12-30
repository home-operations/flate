package discovery

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"sigs.k8s.io/kustomize/api/types"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/loader"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func assertEnclosingOrderingReplacement(
	t *testing.T, session *Session, work manifest.WorkScope, reader manifest.NamedResource,
) {
	t.Helper()
	target := testutil.KustomizationID("apps", "support")
	root, solver := session.cfg.RepoRoot, session.loader.Options.Session
	id := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "apps", manifest.NamedResource{}).Named()
	frame := session.prepared[id]
	assert.FatalIf(t, frame == nil, "missing preparation for %s", id)
	owner := frame.owner
	if session.cfg.Selection.Changed {
		assert.FatalIf(
			t,
			session.cfg.Store.GetDeclaration(target) == nil,
			"missing existing declaration for %s",
			target,
		)
		replacement := *frame.source
		replacement.Content = manifest.Fingerprint("qualified replacement")
		session.cfg.Store.SetArtifact(manifest.BootstrapSourceID, &replacement)
		assertEnclosingReplacement(t, session, owner, true)
	}

	assertEnclosingOrderingPublication(t, session, work)
	if session.cfg.Selection.Changed {
		assert.Equal(t, solver.Snapshot().ReadinessDemand(target), true)
		var reads store.ReadSet
		reads.Init(session.cfg.Store, reader, nil)
		defer reads.Retire()
		reads.AssessOrdering()
		_, committed, err := solver.Admit(t.Context(), selection.AdmissionOptions{
			Request: selection.PrepareRequest{Reads: &reads}, Stage: selection.Execution,
		})
		assert.NoError(t, err)
		assert.Equal(t, committed, true)
		assert.Equal(t, solver.Snapshot().ReadinessDemand(target), false)
	} else {
		testutil.WriteFile(
			t,
			root,
			"apps/kustomization.yaml",
			manifesttest.YAML(
				types.Kustomization{
					Resources: []string{"support.yaml", "sibling.yaml"},
					Patches: []types.Patch{
						{
							Target: &types.Selector{Kind: kustomizev1.KustomizationKind, Name: "literal"},
							Patch:  manifesttest.JSONPatch("replace", "/metadata/name", "support"),
						},
					},
				},
			),
		)
	}

	var active store.ReadSet
	active.Init(session.cfg.Store, manifest.NamedResource{}, nil)
	defer active.Retire()
	solver.CaptureLookupOrdering(&active, func(id manifest.NamedResource) bool { return id == target })
	assert.Equal(t, active.HasOrdering(), !session.cfg.Selection.Changed)

	replacement := *session.prepared[id].source
	replacement.Content = manifest.Fingerprint("unqualified replacement")
	session.cfg.Store.SetArtifact(manifest.BootstrapSourceID, &replacement)
	assertEnclosingReplacement(t, session, owner, false)
}

func assertEnclosingReplacement(t *testing.T, session *Session, owner *manifest.Kustomization, retained bool) {
	t.Helper()
	id := owner.Named()
	target := testutil.KustomizationID("apps", "support")
	previous := session.prepared[id]
	_, err := session.preparePendingProducer(t.Context(), owner, nil)
	assert.NoError(t, err)
	frame := session.prepared[id]
	assert.FatalIf(t, frame == previous || frame == nil, "lookup did not replace preparation for %s", id)
	assert.FatalIf(
		t,
		!slices.Contains(publishedIDs(frame.children), target),
		"replacement inventory omitted %s",
		target,
	)
	scope := session.loader.EntryScope(id)
	assert.FatalIf(
		t,
		scope.IncludesDeclaration(target) != retained,
		"replacement declaration for %s retained = %t, want %t (scope: %+v)",
		target,
		scope.IncludesDeclaration(target),
		retained,
		scope,
	)
	assert.Equal(t, scope.Allows(target), false)
	var reads store.ReadSet
	reads.Init(session.cfg.Store, id, nil)
	defer reads.Retire()
	defer reads.ReleaseCapture()
	built, current := session.loader.BuiltChildren(filepath.Join(frame.source.LocalPath, owner.Path), id, &reads)
	if retained {
		assert.FatalIf(
			t,
			!current,
			"replacement inventory is unavailable (publication %d, support %t)",
			frame.publication,
			frame.support.Valid(),
		)
		assert.Diff(t, publishedIDs(built), []manifest.NamedResource{target})
	} else {
		assert.Equal(t, slices.Contains(publishedIDs(built), target), false)
	}
}

func testEnclosingReplacementOrderingTarget(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	for path, data := range map[string]string{
		"apps/kustomization.yaml":       manifesttest.YAML(types.Kustomization{Resources: []string{"entry", "a.yaml", "b.yaml"}, NamePrefix: "support-"}),
		"apps/entry/kustomization.yaml": manifesttest.Resources(),
		"apps/a.yaml":                   manifesttest.YAML(manifesttest.Kustomization("apps", "a", "./prerequisite")),
		"apps/b.yaml":                   manifesttest.YAML(manifesttest.Kustomization("apps", "b", "./prerequisite")),
	} {
		testutil.WriteFile(t, root, path, data)
	}
	a, b := testutil.KustomizationID("apps", "support-a"), testutil.KustomizationID("apps", "support-b")
	reader := &manifest.Kustomization{
		Name: "reader", Namespace: "apps", Path: "workload",
		DependsOn: []kustomizev1.DependencyReference{{Name: a.Name}},
	}
	session := startEnclosingOrderingSession(t, root, "apps/entry", selection.Request{
		Roots: []manifest.NamedResource{reader.Named()}, Changed: true,
	})
	st := session.cfg.Store
	admitEnclosingOrderingReader(t, session, "other-inventory", reader)
	assert.Equal(t, publishEnclosingOrdering(t, session, a), true)
	owner := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "apps", manifest.NamedResource{})
	id := owner.Named()
	assert.Diff(t, session.loader.EntryScope(id).Prerequisites, map[manifest.NamedResource]bool{a: true})
	assert.Equal(t, st.HasDeclaration(a), true)
	assert.Equal(t, st.HasDeclaration(b), false)

	nextReader := reader.Clone()
	nextReader.DependsOn = []kustomizev1.DependencyReference{{Name: b.Name}}
	admitEnclosingOrderingReader(t, session, "other-inventory", nextReader)
	assert.Equal(t, session.loader.Options.Session.Snapshot().ReadinessDemand(a), false)
	assert.Equal(t, session.loader.Options.Session.Snapshot().ReadinessDemand(b), true)

	previous := session.prepared[id]
	replacement := *previous.source
	replacement.Content = manifest.Fingerprint("replacement with new prerequisite")
	st.SetArtifact(manifest.BootstrapSourceID, &replacement)
	_, err := session.preparePendingProducer(t.Context(), owner, nil)
	assert.NoError(t, err)
	frame := session.prepared[id]
	assert.FatalIf(t, frame == nil || frame == previous, "lookup did not replace preparation for %s", id)
	inventory := publishedIDs(frame.children)
	slices.SortFunc(inventory, manifest.NamedResource.Compare)
	assert.Diff(t, inventory, []manifest.NamedResource{a, b})
	scope := session.loader.EntryScope(id)
	assert.FatalIf(t, !scope.Current(), "missing current replacement scope for %s", id)
	assert.Diff(t, scope.Prerequisites, map[manifest.NamedResource]bool{b: true})
	assertEnclosingOrderingAdmission(t, session, id, []manifest.NamedResource{b})
	assert.Equal(t, st.HasDeclaration(a), false)
	assert.Equal(t, st.HasDeclaration(b), true)
}

func testEnclosingReplacementEntryCoverage(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	replacementRoot := t.TempDir()
	const entry = "entry"
	testutil.WriteManifests(t, root, entry+"/plain.yaml", manifesttest.ConfigMap("", "plain", nil))
	testutil.WriteFile(t, replacementRoot, entry+"/kustomization.yaml", manifesttest.Resources("application.yaml"))
	testutil.WriteManifests(
		t,
		replacementRoot,
		entry+"/application.yaml",
		manifesttest.Kustomization("apps", "application", "./covered"),
	)
	st := store.New()
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: os.DirFS(root)}
	replacement := &store.SourceArtifact{
		Provider: store.ProviderAlias, LocalPath: replacementRoot, LocalRoot: root, FS: os.DirFS(replacementRoot),
	}
	session, err := Begin(t.Context(), testConfig(t, Config{
		Store: st, Input: input, RepoRoot: root, Path: filepath.Join(root, entry),
	}))
	assert.NoError(t, err)
	t.Cleanup(session.Close)
	st.SetArtifact(manifest.BootstrapSourceID, replacement)

	builder, err := session.hasEntryBuilder(input)
	assert.NoError(t, err)
	assert.Equal(t, builder, false)

	search := enclosingLookup{
		input: replacement, entry: entry, origin: replacement.ApplicationOrigin(entry), owners: map[string]bool{},
	}
	recipe, err := session.qualifyEnclosingRecipe(t.Context(), &loader.ApplicationPackage{
		Path: "covered", RequiresBuild: true,
	}, &search)
	assert.NoError(t, err)
	assert.Diff(t, search.appInputs, []string{filepath.Join(root, "covered")})
	assert.Equal(t, recipe.owners == nil, true)
}

func testEnclosingTransitiveOrdering(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		changed bool
	}{
		{name: "full"}, {name: "changed", changed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const entry = "apps/entry"
			root := t.TempDir()
			for path, data := range map[string]string{
				"apps/kustomization.yaml":     manifesttest.YAML(types.Kustomization{Resources: []string{"entry", "support.yaml"}, Patches: []types.Patch{{Target: &types.Selector{Kind: kustomizev1.KustomizationKind, Name: "literal"}, Patch: manifesttest.JSONPatch("replace", "/metadata/name", "support")}}}),
				entry + "/kustomization.yaml": manifesttest.Resources("consumer.yaml"),
				entry + "/consumer.yaml":      manifesttest.YAML(&kustomizev1.Kustomization{Name: "consumer", Namespace: "apps", Spec: kustomizev1.KustomizationSpec{Path: "./workload", DependsOn: []kustomizev1.DependencyReference{{Name: "reader"}}}}),
				"apps/support.yaml":           manifesttest.YAML(manifesttest.Kustomization("apps", "literal", "./prerequisite")),
			} {
				testutil.WriteFile(t, root, path, data)
			}
			st := store.New()
			consumer := testutil.KustomizationID("apps", "consumer")
			request := selection.Request{Changed: tc.changed, Roots: []manifest.NamedResource{consumer}}
			input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: os.DirFS(root)}
			session, err := beginTest(t.Context(), testConfig(t, Config{
				Store: st, Input: input,
				RepoRoot: root, Path: filepath.Join(root, entry), Selection: request,
			}))
			assert.NoError(t, err)
			t.Cleanup(session.Close)

			target := testutil.KustomizationID("apps", "support")
			assert.Equal(t, st.GetDeclaration(target), nil)
			reader := &manifest.Kustomization{
				Name: "reader", Namespace: consumer.Namespace, Path: "prerequisite",
				DependsOn: []kustomizev1.DependencyReference{{Name: target.Name}},
			}
			owner := manifest.NewEntryKustomization(
				manifest.BootstrapSourceID, "other-inventory", manifest.NamedResource{},
			)
			var demand store.ReadSet
			demand.Init(st, manifest.NamedResource{}, nil)
			defer demand.Retire()
			demand.RequireOrdering(&store.OrderingEdge{Target: reader.Named()})
			solver := session.loader.Options.Session
			_, committed, err := solver.Admit(t.Context(), selection.AdmissionOptions{
				Request: selection.PrepareRequest{
					Owner: owner.Named(), Generation: []store.Child{{Obj: reader}}, Reads: &demand,
				},
				Stage: selection.Construction,
			})
			assert.NoError(t, err)
			assert.Equal(t, committed, true)
			changed, err := session.refreshEnclosingLookups(t.Context(), root)
			assert.NoError(t, err)
			assert.Equal(t, changed, true)
			assert.FatalIf(t, st.GetDeclaration(target) == nil, "prerequisite %s was not admitted", target)
			scope := session.loader.EntryScope(manifest.NewEntryKustomization(
				manifest.BootstrapSourceID, "apps", manifest.NamedResource{},
			).Named())
			assert.Equal(t, scope.IncludesDeclaration(target), true)
			assert.Equal(t, scope.Allows(target), false)
		})
	}
}
