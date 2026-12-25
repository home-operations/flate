package discovery

import (
	"bytes"
	"context"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"

	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	"sigs.k8s.io/kustomize/api/types"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/internal/engine/kustomize"
	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

//nolint:paralleltest // Captures process-global Kustomize build diagnostics.
func TestEntryFrontier_PreparedConstructionDeclarations(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	for _, tc := range []struct {
		name                string
		eager, dependencies bool
	}{
		{name: "prepared path"},
		{name: "eager full path", eager: true},
		{name: "prepared dependencies", dependencies: true},
		{name: "eager full dependencies", eager: true, dependencies: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs.Reset()
			fixture := newPreparedConstructionFixture(t, tc.dependencies)
			if tc.eager {
				result, err := Run(t.Context(), fixture.cfg)
				assert.NoError(t, err)
				assertPreparedConstructionBinding(t, &result.Binding, fixture.cfg.Store, tc.dependencies)
				fixture.assertSubstitutions(t)
				var reads store.ReadSet
				reads.Init(fixture.cfg.Store, fixture.parent.Named(), nil)
				defer reads.Retire()
				_, current := fixture.cfg.Loader.BuiltChildren(fixture.packageRoot(), fixture.parent.Named(), &reads)
				assert.Equal(t, current, false)
			} else {
				fixture.stages(t)
			}
			assertConstructionHasNoOutput(t, fixture.cfg.Store, fixture.parent)
			assert.Equal(t, strings.Count(logs.String(), `"msg":"kustomize: build"`), 2)
			assert.Equal(t, fixture.fetches.Load(), int32(0))
		})
	}
}

func TestEntryFrontier_ParentDependencyNamespace(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, dependency, namespace, wantName, wantNamespace, disabled string
		postBuild                                                      *kustomizev1.PostBuild
	}{
		{name: "enabled", dependency: "${DEP}", namespace: "${TEAM}", wantName: "ready", wantNamespace: "shared", postBuild: &kustomizev1.PostBuild{Substitute: map[string]string{"DEP": "ready", "TEAM": "shared"}}},
		{name: "disabled annotation", dependency: "${DEP}", namespace: "${TEAM}", wantName: "${DEP}", wantNamespace: "${TEAM}", disabled: "annotations", postBuild: &kustomizev1.PostBuild{Substitute: map[string]string{"DEP": "ready", "TEAM": "shared"}}},
		{name: "disabled label", dependency: "${DEP}", namespace: "${TEAM}", wantName: "${DEP}", wantNamespace: "${TEAM}", disabled: "labels", postBuild: &kustomizev1.PostBuild{Substitute: map[string]string{"DEP": "ready", "TEAM": "shared"}}},
		{name: "inactive", dependency: "${DEP:-ready}", namespace: "${TEAM:-shared}", wantName: "${DEP:-ready}", wantNamespace: "${TEAM:-shared}"},
		{name: "always", dependency: "${DEP:-ready}", namespace: "${TEAM:-shared}", wantName: "ready", wantNamespace: "shared", postBuild: &kustomizev1.PostBuild{SubstituteStrategy: kustomizev1.SubstituteStrategyAlways}},
		{name: "escaped", dependency: "$${DEP:-ready}", namespace: "$${TEAM:-shared}", wantName: "${DEP:-ready}", wantNamespace: "${TEAM:-shared}", postBuild: &kustomizev1.PostBuild{Substitute: map[string]string{"DEP": "ready", "TEAM": "shared"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newPreparedConstructionFixture(t, false)
			parent := f.parent.Clone()
			parent.PostBuild = tc.postBuild
			f.parent = parent
			f.cfg.Store.AddObject(parent)
			applier := preparedApplier()
			applier.Spec.DependsOn = []kustomizev1.DependencyReference{
				{Name: tc.dependency, Namespace: tc.namespace, ReadyExpr: "true"},
			}
			switch tc.disabled {
			case "annotations":
				applier.Annotations = map[string]string{manifest.SubstituteAnnotationKey: "disabled"}
			case "labels":
				applier.Labels = map[string]string{manifest.SubstituteAnnotationKey: "disabled"}
			}
			body := manifesttest.YAML(applier)
			f.cfg.Input.FS.(fstest.MapFS)["parent/applier.yaml"] = &fstest.MapFile{Data: []byte(body)}
			d := newDiscoverer(&f.cfg)
			d.loader.SourceRoot = f.cfg.Input.LocalPath
			assert.NoError(t, d.loadManifestsTest(t.Context(), f.cfg.Input.LocalPath, false))
			assertConstructionHasNoOutput(t, f.cfg.Store, parent)
			_, preparationErr := d.prepareProducer(t.Context(), parent, f.cfg.Input, nil)
			assert.NoError(t, preparationErr)
			prepared := d.prepared[parent.Named()]
			assert.FatalIf(t, len(prepared.children) != 1, "prepared children=%+v", prepared.children)
			child := prepared.children[0].Obj.(*manifest.Kustomization)
			assert.Equal(t, child.DependsOn[0].Name, tc.wantName)
			assert.Equal(t, child.DependsOn[0].Namespace, tc.wantNamespace)
			assert.Equal(t, child.DependsOn[0].ReadyExpr, "true")
			for ref := range manifest.References(child, manifest.ReferenceRelations) {
				if ref.Use == "dependsOn" {
					assert.Equal(t, ref.NamedResource, testutil.KustomizationID(tc.wantNamespace, tc.wantName))
				}
			}
			record, indexed := d.loader.Index.Lookup(child.Named())
			assert.Equal(t, indexed, true)
			assert.Equal(t, record.Declaration, prepared.children[0].Obj)
			assert.Equal(t, record.BuilderOwner, parent.Named())
			assertConstructionHasNoOutput(t, f.cfg.Store, parent)
			assert.Equal(t, string(f.cfg.Input.FS.(fstest.MapFS)["parent/applier.yaml"].Data), body)
			before := manifest.Fingerprint(prepared.children[0].Doc)
			assert.NoError(t, d.acceptPrepared(t.Context()))
			assert.Equal(t, manifest.Fingerprint(prepared.children[0].Doc), before)
			assertConstructionHasNoOutput(t, f.cfg.Store, parent)
		})
	}
}

type preparedConstructionFixture struct {
	cfg          Config
	parent       *manifest.Kustomization
	fetches      atomic.Int32
	dependencies bool
}

func preparedApplier() *kustomizev1.Kustomization {
	return manifesttest.KustomizationFrom(
		"apps",
		"applier",
		"./unpatched",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
}

func newPreparedConstructionFixture(t *testing.T, inputs bool) *preparedConstructionFixture {
	t.Helper()
	root := t.TempDir()
	resources := []string{"applier.yaml"}
	ownerInput := preparedApplier()
	operations := []fluxpatch.JSON6902{{Op: "replace", Path: "/spec/path", Value: manifesttest.JSON("./entry")}}
	if inputs {
		resources = append(resources, "config.yaml", "follow.yaml")
		ownerInput.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "unpatched", Namespace: "${TEAM}"}}
		operations = append(
			operations,
			fluxpatch.JSON6902{Op: "replace", Path: "/spec/dependsOn/0/name", Value: manifesttest.JSON("prod-config")},
		)
	}
	parentSpec := types.Kustomization{
		Resources: resources,
		Patches:   []types.Patch{{Target: &types.Selector{}, Patch: manifesttest.YAML(operations)}},
	}
	parentSpec.Patches[0].Target.Kind = kustomizev1.KustomizationKind
	parentSpec.Patches[0].Target.Name = ownerInput.Name
	source := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
		"parent/kustomization.yaml": {Data: []byte(manifesttest.YAML(parentSpec))},
		"parent/applier.yaml":       manifesttest.ManifestFile(ownerInput),

		"entry/kustomization.yaml": {Data: []byte(manifesttest.Resources())},
	}}
	if inputs {
		files := source.FS.(fstest.MapFS)
		files["parent/config.yaml"] = manifesttest.ManifestFile(
			manifesttest.Kustomization("shared", "prod-config", "./config"),
		)
		files["parent/follow.yaml"] = manifesttest.ManifestFile(
			manifesttest.Kustomization("apps", "follow", "./followed"),
		)
		files["followed/supplier.yaml"] = manifesttest.ManifestFile(
			&kustomizev1.Kustomization{
				Name:      "supplier",
				Namespace: "apps",
				Spec: kustomizev1.KustomizationSpec{
					PostBuild: &kustomizev1.PostBuild{Substitute: map[string]string{"PREFIX": "prod-"}},
				},
			},
		)
	}
	owner := manifesttest.KustomizationFrom(
		"apps",
		"parent",
		"./parent",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	owner.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"TEAM": "shared"}}
	documents, err := manifest.DecodeDocs(
		strings.NewReader(
			manifesttest.YAML(owner),
		),
		manifest.RequiredDocuments,
	)
	assert.NoError(t, err)
	parsed, err := manifest.ParseDoc(documents[0].Document, manifest.ParseDocOptions{})
	assert.NoError(t, err)
	parent := parsed.Object.(*manifest.Kustomization)
	st := store.New()
	st.SetArtifact(manifest.BootstrapSourceID, source)
	st.SetArtifact(parent.SourceID(), source)
	st.AddObject(parent, parsed.Document)
	fixture := &preparedConstructionFixture{
		parent:       parent,
		dependencies: inputs,
		cfg: testConfig(t, Config{
			Store:  st,
			Input:  source,
			Path:   filepath.Join(root, "entry"),
			Loader: loader.New(st),
		}),
	}
	t.Cleanup(fixture.cfg.Loader.Retire)
	fixture.cfg.Trees.SetGitBaseFetcher(
		func(_ context.Context, _ kustomize.GitBaseRequest, _ cache.RetryConfig) (*store.SourceArtifact, error) {
			fixture.fetches.Add(1)
			return nil, manifest.NewError(manifest.ErrInput, nil, "unexpected construction source acquisition")
		},
	)
	return fixture
}

func (f *preparedConstructionFixture) packageRoot() string {
	return filepath.Join(f.cfg.Input.LocalPath, "parent")
}

func (f *preparedConstructionFixture) stages(t *testing.T) {
	t.Helper()
	d := newDiscoverer(&f.cfg)
	d.loader.SourceRoot = f.cfg.Input.LocalPath
	assert.NoError(t, d.loadManifestsTest(t.Context(), f.cfg.Input.LocalPath, false))
	f.assertSubstitutions(t)
	assert.Equal(t, f.cfg.Store.GetObject(testutil.KustomizationID("apps", "applier")), nil)
	assertConstructionHasNoOutput(t, f.cfg.Store, f.parent)
	_, preparationErr := d.prepareProducer(t.Context(), f.parent, f.cfg.Input, nil)
	assert.NoError(t, preparationErr)
	prepared := d.prepared[f.parent.Named()]
	wantChildren := 1
	if f.dependencies {
		wantChildren = 3
	}
	assert.Equal(t, len(prepared.children), wantChildren)
	assert.Equal(t, prepared.receipt != nil, true)
	_, preparationErr = d.prepareProducer(t.Context(), f.parent, f.cfg.Input, nil)
	assert.NoError(t, preparationErr)
	assert.Equal(t, d.prepared[f.parent.Named()].receipt, prepared.receipt)
	var reads store.ReadSet
	reads.Init(f.cfg.Store, manifest.BootstrapSourceID, nil)
	defer reads.Retire()
	children, current := d.loader.BuiltChildren(f.packageRoot(), f.parent.Named(), &reads)
	assert.Equal(t, current, true)
	assert.Equal(t, len(children), wantChildren)
	for i := range children {
		assert.Equal(t, children[i].Entry == nil, true)
		assert.Equal(t, children[i].SourceSupport, f.parent.SourceID())
	}
	applier := slices.IndexFunc(
		children,
		func(child store.Child) bool { return child.Obj.Named() == testutil.KustomizationID("apps", "applier") },
	)
	assert.FatalIf(t, applier < 0, "prepared applier missing")
	applierID := children[applier].Obj.Named()
	assert.Equal(t, children[applier].Policy(applierID).Root, true)
	assert.Equal(t, reads.GetObject(applierID), nil)
	application, ok := manifest.ApplicationFor(children[applier].Obj)
	assert.Equal(t, ok, true)
	assert.Equal(t, application.Path, "./entry")
	record, indexed := d.loader.Index.Lookup(children[applier].Obj.Named())
	assert.Equal(t, indexed, true)
	assert.Equal(t, record.Declaration, children[applier].Obj)
	assert.Equal(t, record.BuilderOwner, f.parent.Named())
	assert.Diff(t, children[applier].Productions, record.Productions)
	if f.dependencies {
		obj := children[applier].Obj.(*manifest.Kustomization)
		assert.Equal(t, obj.DependsOn[0].Name, "prod-config")
		assert.Equal(t, obj.DependsOn[0].Namespace, "shared")
		for ref := range manifest.References(obj, manifest.ReferenceRelations) {
			if ref.Use == "dependsOn" {
				assert.Equal(t, ref.NamedResource, testutil.KustomizationID("shared", "prod-config"))
			}
		}
	}
	assertConstructionHasNoOutput(t, f.cfg.Store, f.parent)
	assert.NoError(t, d.loader.Admit(t.Context(), f.cfg.Input.LocalPath))
	assertConstructionHasNoOutput(t, f.cfg.Store, f.parent)
	assert.NoError(t, d.acceptPrepared(t.Context()))
	assertConstructionHasNoOutput(t, f.cfg.Store, f.parent)
	if f.dependencies {
		incoming := children[applier]
		incoming.Entry = &application
		assert.Equal(t, d.loader.Options.Session == nil, true)
		narrowed, err := selection.New(
			f.cfg.Store,
			d.loader,
			selection.Request{
				Roots: []manifest.NamedResource{
					{Group: manifest.FluxKustomizeDomain, Kind: manifest.KindKustomization, Namespace: "apps"},
				},
			},
		)
		assert.NoError(t, err)
		d.loader.Options.Session = narrowed
		proposal, err := prepareSelection(t.Context(), t, d.loader,
			selection.PrepareRequest{Invocation: true, Generation: []store.Child{incoming}, Reads: &reads},
		)
		d.loader.Options.Session = nil
		assert.NoError(t, err)
		defer proposal.Retire()
		assert.Equal(t, slices.Contains(proposal.Needed, testutil.KustomizationID("shared", "prod-config")), true)
		assert.Equal(t, slices.Contains(proposal.Needed, testutil.KustomizationID("apps", "unpatched")), false)
	}
	assert.NoError(t, d.loadManifestsTest(t.Context(), f.cfg.Input.LocalPath, true))
	assert.FatalIf(
		t,
		d.binding.Producer == (manifest.NamedResource{}),
		"shared entry walk did not bind the prepared applier",
	)
	assertPreparedConstructionBinding(t, &d.binding, f.cfg.Store, f.dependencies)
}

func (f *preparedConstructionFixture) assertSubstitutions(t *testing.T) {
	t.Helper()
	if !f.dependencies {
		return
	}
	assert.Equal(
		t,
		f.cfg.Loader.CatalogObject(testutil.KustomizationID("apps", "supplier")).(*manifest.Kustomization).PostBuild.Substitute["PREFIX"],
		"prod-",
	)
	supplier, present := f.cfg.Loader.Index.Lookup(testutil.KustomizationID("apps", "supplier"))
	assert.FatalIf(
		t,
		!present || supplier.File != "followed/supplier.yaml",
		"independent followed supplier missing: %+v",
		supplier,
	)
}

func assertPreparedConstructionBinding(t *testing.T, binding *Binding, st *store.Store, inputs bool) {
	t.Helper()
	assert.Equal(t, binding.Producer, testutil.KustomizationID("apps", "applier"))
	assert.Equal(t, binding.Path, "entry")
	assert.Equal(t, binding.Entry == nil, true)
	obj, policy := st.Lookup(binding.Producer)
	applier, ok := obj.(*manifest.Kustomization)
	assert.FatalIf(t, !ok, "bound applier was not admitted")
	assert.Equal(t, policy.Root, true)
	assert.Equal(t, policy.Reconcile, true)
	assert.Equal(t, policy.Supplied(), false)
	assert.Equal(t, applier.Path, "./entry")
	assert.Equal(t, binding.Entry == nil, true)
	assert.Equal(t, binding.Source, applier.SourceID())
	if inputs {
		assert.FatalIf(t, len(applier.DependsOn) != 1, "effective dependency missing: %+v", applier.DependsOn)
		assert.Equal(t, applier.DependsOn[0].Name, "prod-config")
		assert.Equal(t, applier.DependsOn[0].Namespace, "shared")
	} else {
		assert.Equal(t, len(applier.DependsOn), 0)
	}
}

func assertConstructionHasNoOutput(t *testing.T, st *store.Store, parent *manifest.Kustomization) {
	t.Helper()
	assert.Equal(t, st.GetArtifact(parent.Named(), store.ArtifactContent), nil)
	applier := testutil.KustomizationID("apps", "applier")
	assert.Equal(t, st.GetArtifact(applier, store.ArtifactContent), nil)
	assert.Equal(t, st.EmissionOwner(applier), manifest.NamedResource{})
	applierStatus, _ := st.GetStatus(applier)
	assert.Equal(t, applierStatus.Status == store.StatusReady, false)
	_, _, emission := st.GetEmission(parent.Named())
	assert.FatalIf(
		t,
		emission.Complete || emission.Render != nil || emission.Footprint() != nil,
		"construction fabricated runtime output: %+v",
		emission,
	)
	emission.Finish()
	status, _ := st.GetStatus(parent.Named())
	assert.Equal(t, status.Status == store.StatusReady, false)
	assert.Equal(t, emission.Render == nil, true)
}
