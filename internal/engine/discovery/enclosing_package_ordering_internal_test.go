package discovery

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"sigs.k8s.io/kustomize/api/types"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/depwait"
	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func testEnclosingStaggeredOrderingReaders(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	for path, data := range map[string]string{
		"apps/kustomization.yaml":         manifesttest.Resources("support"),
		"apps/entry/kustomization.yaml":   manifesttest.Resources(),
		"apps/support/kustomization.yaml": manifesttest.YAML(types.Kustomization{Resources: []string{"a.yaml", "b.yaml"}, NamePrefix: "support-"}),
		"apps/support/a.yaml":             manifesttest.YAML(manifesttest.Kustomization("apps", "a", "./prerequisite")),
		"apps/support/b.yaml":             manifesttest.YAML(manifesttest.Kustomization("apps", "b", "./prerequisite")),
	} {
		testutil.WriteFile(t, root, path, data)
	}
	a, b := testutil.KustomizationID("apps", "support-a"), testutil.KustomizationID("apps", "support-b")
	first := &manifest.Kustomization{
		Name: "first-reader", Namespace: "apps", Path: "workload",
		DependsOn: []kustomizev1.DependencyReference{{Name: a.Name}},
	}
	second := &manifest.Kustomization{
		Name: "second-reader", Namespace: "apps", Path: "workload",
		DependsOn: []kustomizev1.DependencyReference{{Name: b.Name}},
	}
	owner := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "apps", manifest.NamedResource{})
	restricted := startEnclosingOrderingSession(t, root, "apps/entry", selection.Request{
		Roots: []manifest.NamedResource{first.Named()},
	})
	st := restricted.cfg.Store
	assert.Equal(t, st.HasDeclaration(a), false)
	assert.Equal(t, st.HasDeclaration(b), false)
	admitEnclosingOrderingReader(t, restricted, "apps/entry", first)
	assert.Equal(t, publishEnclosingOrdering(t, restricted, a), true)

	before := restricted.loader.EntryScope(owner.Named())
	assert.FatalIf(t, before == nil || !before.Current(), "missing first ordering scope")
	assert.Diff(t, before.Prerequisites, map[manifest.NamedResource]bool{a: true})
	assert.Equal(t, before.Allows(a), false)
	assert.Equal(t, st.HasDeclaration(a), true)
	frame := restricted.prepared[owner.Named()]

	admitEnclosingOrderingReader(t, restricted, "other-inventory", second)
	assert.Equal(t, publishEnclosingOrdering(t, restricted, b), true)
	after := restricted.loader.EntryScope(owner.Named())
	assert.FatalIf(t, after == nil || !after.Current(), "missing second ordering scope")
	assert.Equal(t, restricted.prepared[owner.Named()], frame)
	assert.Equal(t, after.Preparation, before.Preparation)
	assert.Equal(t, after.Source, before.Source)
	assert.Diff(t, after.Prerequisites, map[manifest.NamedResource]bool{a: true, b: true})
	assert.Diff(t, before.Prerequisites, map[manifest.NamedResource]bool{a: true})
	for _, target := range []manifest.NamedResource{a, b} {
		assert.Equal(t, after.Allows(target), false)
		assert.ErrorIf(t, !st.HasDeclaration(target), "declaration for %s was lost", target)
	}

	full := startEnclosingOrderingSession(t, root, "apps", selection.Request{})
	published, err := full.prepareLookupPackage(t.Context(), owner, full.cfg.Input, nil)
	assert.NoError(t, err)
	assert.Equal(t, published, true)
	admitEnclosingOrderingReader(t, full, "apps/entry", first)
	admitEnclosingOrderingReader(t, full, "other-inventory", second)
	targets := []manifest.NamedResource{a, b}
	for _, session := range []*Session{full, restricted} {
		assertEnclosingOrderingAdmission(t, session, owner.Named(), targets)
		for _, target := range targets {
			session.cfg.Store.UpdateStatus(target, store.StatusInfo{Status: store.StatusReady})
		}
		for _, reader := range []*manifest.Kustomization{first, second} {
			err := assessEnclosingReader(t, session, reader)
			assert.ErrorIf(t, err != nil, "%s: %v", reader.Named(), err)
		}
	}
	assertEnclosingMissingOrdering(t, restricted, after, owner.Named())
}

func startEnclosingOrderingSession(
	t *testing.T, root, entry string, request selection.Request,
) *Session {
	t.Helper()
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: os.DirFS(root)}
	st := store.New()
	session, err := Begin(t.Context(), testConfig(t, Config{
		Store: st, Input: input, RepoRoot: root, Path: filepath.Join(root, entry), Selection: request,
	}))
	assert.NoError(t, err)
	t.Cleanup(session.Close)
	st.SetArtifact(manifest.BootstrapSourceID, input)
	return session
}

func publishEnclosingOrdering(t *testing.T, session *Session, target manifest.NamedResource) bool {
	t.Helper()
	var reads store.ReadSet
	reads.Init(session.cfg.Store, manifest.NamedResource{}, nil)
	defer reads.Retire()
	session.loader.Options.Session.CaptureLookupOrdering(&reads, nil)
	assert.Diff(t, slices.Collect(reads.Ordering()), []store.OrderingEdge{{Target: target}})
	published, err := session.prepareEnclosingRecipe(t.Context(), &loader.ApplicationPackage{
		Path: "apps", RequiresBuild: true,
	}, &enclosingRecipe{ordering: &reads}, false)
	assert.NoError(t, err)
	return published
}

func admitEnclosingOrderingReader(t *testing.T, session *Session, path string, reader *manifest.Kustomization) {
	t.Helper()
	owner := manifest.NewEntryKustomization(manifest.BootstrapSourceID, path, manifest.NamedResource{})
	var demand store.ReadSet
	demand.Init(session.cfg.Store, manifest.NamedResource{}, nil)
	defer demand.Retire()
	demand.RequireOrdering(&store.OrderingEdge{Target: reader.Named()})
	_, committed, err := session.loader.Options.Session.Admit(t.Context(), selection.AdmissionOptions{
		Request: selection.PrepareRequest{
			Owner: owner.Named(), Generation: []store.Child{{Obj: reader}}, Reads: &demand,
		},
		Stage: selection.Construction,
	})
	assert.NoError(t, err)
	assert.Equal(t, committed, true)
}

func assertEnclosingOrderingAdmission(
	t *testing.T, session *Session, owner manifest.NamedResource, targets []manifest.NamedResource,
) {
	t.Helper()
	st := session.cfg.Store
	var reads store.ReadSet
	reads.Init(st, owner, nil)
	defer reads.Retire()
	defer reads.ReleaseCapture()
	children, current := session.loader.BuiltChildren(filepath.Join(session.cfg.RepoRoot, "apps"), owner, &reads)
	assert.Equal(t, current, true)
	ids := publishedIDs(children)
	slices.SortFunc(ids, manifest.NamedResource.Compare)
	assert.Diff(t, ids, targets)
}

func assertEnclosingMissingOrdering(
	t *testing.T, session *Session, scope *selection.EntryScope, owner manifest.NamedResource,
) {
	t.Helper()
	target := testutil.KustomizationID("apps", "absent")
	reader := &manifest.Kustomization{
		Name: "missing-reader", Namespace: "apps", Path: "workload",
		DependsOn: []kustomizev1.DependencyReference{{Name: target.Name}},
	}
	admitEnclosingOrderingReader(t, session, "other-inventory", reader)
	assert.Equal(t, publishEnclosingOrdering(t, session, target), false)
	assert.Equal(t, session.loader.EntryScope(owner), scope)
	err := assessEnclosingReader(t, session, reader)
	failure, ok := errors.AsType[*manifest.DependencyFailedError](err)
	assert.FatalIf(t, !ok, "expected a missing dependency failure for %s, got %v", target, err)
	assert.Diff(t, failure.Failed, []manifest.NamedResource{target})
	assert.Equal(t, failure.Reasons[target].Message, "dependency not found")
}

func assessEnclosingReader(t *testing.T, session *Session, reader manifest.BaseManifest) error {
	t.Helper()
	var reads store.ReadSet
	reads.Init(session.cfg.Store, reader.Named(), nil)
	defer reads.Retire()
	for _, dep := range store.OrderingGates(reader, &reads) {
		reads.Require(dep)
	}
	waiter := depwait.Waiter{
		Store: &reads, Decision: session.loader.Options.Session.Snapshot(), Parent: reader.Named(),
	}
	return waiter.AssessOrdering(t.Context(), &reads, reader, manifest.DrainForce)
}
