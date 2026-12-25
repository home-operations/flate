package discovery_test

import (
	"path/filepath"
	"testing"

	fluxmeta "github.com/fluxcd/pkg/apis/meta"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/discovery"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRun_DependencyDocumentsImmutable(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.GitInit(t, root)
	testutil.WriteManifests(t, root, "flux/parent.yaml", manifesttest.Kustomization("apps", "parent", "./children"))
	owner := manifesttest.Kustomization("apps", "consumer", "./app")
	owner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "${PREFIX:-dev-}config"}}
	testutil.WriteManifests(t, root, "flux/consumer.yaml", owner)
	supplierOwner := manifesttest.Kustomization("apps", "supplier", "")
	supplierOwner.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"PREFIX": "prod-"}}
	testutil.WriteManifests(t, root, "children/supplier.yaml", supplierOwner)
	testutil.WriteManifests(
		t,
		root,
		"children/target.yaml",
		manifesttest.Kustomization("apps", "prod-config", "./config"),
	)
	st := store.New()
	res, err := discovery.Run(
		t.Context(),
		testConfig(t, discovery.Config{Path: filepath.Join(root, "flux"), Store: st}),
	)
	assert.FatalIf(t, err != nil, "%v", err)
	consumer := testutil.KustomizationID("apps", "consumer")
	assert.Equal(t, st.GetObject(consumer).(*manifest.Kustomization).DependsOn[0].Name, "${PREFIX:-dev-}config")
	if record, exists := res.Index.Lookup(
		consumer,
	); !exists || record.Parent != (manifest.NamedResource{}) ||
		st.GetObject(consumer) == nil {
		t.Fatalf("discovery-only consumer ownership = %+v, published=%v", record, st.GetObject(consumer))
	}
	{
		_, exists := res.Index.Lookup(testutil.KustomizationID("apps", "prod-config"))
		assert.FatalIf(t, !exists, "%v", "discovered dependency target missing")
	}
	supplier, ok := st.Get[*manifest.Kustomization](testutil.KustomizationID("apps", "supplier"))
	assert.FatalIf(t, !ok, "%v", "independent inline supplier missing")
	changed := supplier.Clone()
	changed.PostBuild.Substitute["PREFIX"] = "later-"
	st.AddObject(changed)
	assert.Equal(t, st.GetObject(consumer).(*manifest.Kustomization).DependsOn[0].Name, "${PREFIX:-dev-}config")
}

func TestRun_DependsOnPreservesAdmission(t *testing.T) {
	t.Parallel()
	t.Run(
		"inactive supplier and source",
		func(t *testing.T) { t.Parallel(); testRunDependsOnPreservesAdmissionInactiveSupplierAndSource2(t) },
	)

	root := t.TempDir()
	testutil.WriteFile(t, root, "app/kustomization.yaml", manifesttest.Resources("child.yaml", "supplier.yaml"))
	owner := manifesttest.Kustomization("apps", "child", "./leaf")
	owner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "${PREFIX:-dev-}config", Namespace: "${TEAM}"}}
	testutil.WriteManifests(t, root, "app/child.yaml", owner)
	supplier := manifesttest.Kustomization("apps", "supplier", "")
	supplier.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"PREFIX": "prod-", "TEAM": "shared"}}
	testutil.WriteManifests(t, root, "app/supplier.yaml", supplier)
	activeOwner := manifesttest.Kustomization("apps", "active", "./other")
	activeOwner.Spec.DependsOn = []kustomizev1.DependencyReference{
		{Name: "${PREFIX:-dev-}config", Namespace: "${TEAM}"},
	}
	testutil.WriteManifests(t, root, "other/active.yaml", activeOwner)
	st := store.New()
	parsed, err := manifest.ParseDoc(
		manifesttest.Document(
			&kustomizev1.Kustomization{
				Name:      "active",
				Namespace: "apps",
				UID:       "admitted",
				Spec: kustomizev1.KustomizationSpec{
					DependsOn: []fluxmeta.DependencyReference{{Name: "${PREFIX:-dev-}config", Namespace: "${TEAM}"}},
					Path:      "./other",
					PostBuild: &kustomizev1.PostBuild{Substitute: map[string]string{"TEAM": "shared"}},
				},
			},
		),
		manifest.ParseDocOptions{},
	)
	activeObject, activeDoc := parsed.Object, parsed.Document
	assert.FatalIf(t, err != nil, "%v", err)
	before := manifest.Fingerprint(activeDoc)
	st.AddListener(store.EventObjectAdded, func(id manifest.NamedResource, payload any) {
		if id == activeObject.Named() {
			got := payload.(*manifest.Kustomization)
			assert.Equal(t, got.DependsOn[0].Name, "${PREFIX:-dev-}config")
			assert.Equal(t, got.DependsOn[0].Namespace, "${TEAM}")
		}
	}, false)
	st.AddObject(activeObject, activeDoc)
	st.AddObject(&manifest.Kustomization{Name: "owner", Namespace: "apps", Path: "./app"})
	result, err := discovery.Run(
		t.Context(),
		testConfig(t, discovery.Config{Path: filepath.Join(root, "app"), RepoRoot: root, Store: st}),
	)
	assert.FatalIf(t, err != nil, "%v", err)
	_, doc, emission := st.GetEmission(activeObject.Named())
	emission.Finish()
	assert.Equal(t, doc["metadata"].(map[string]any)["uid"], any("admitted"))
	assert.Equal(t, manifest.Fingerprint(doc), before)

	assert.FatalIf(
		t,
		st.GetObject(activeObject.Named()).(*manifest.Kustomization).DependsOn[0].Name != "${PREFIX:-dev-}config",
		"%v",
		"dependency substitutions were not resolved",
	)
	active, ok := st.Get[*manifest.Kustomization](testutil.KustomizationID("apps", "active"))
	assert.FatalIf(
		t,
		!ok || active.DependsOn[0].Name != "${PREFIX:-dev-}config",
		"admitted owner dependency changed: %+v",
		active,
	)
	assert.Equal(t, active.DependsOn[0].Namespace, "${TEAM}")
	assert.Equal(t, activeObject.(*manifest.Kustomization).DependsOn[0].Namespace, "${TEAM}")
	child := testutil.KustomizationID("apps", "child")
	{
		_, indexed := result.Index.Lookup(child)
		assert.FatalIf(
			t,
			!indexed || st.GetObject(child) != nil,
			"%v",
			"dependency substitution republished render-owned child",
		)
	}
}

func testRunDependsOnPreservesAdmissionInactiveSupplierAndSource(t *testing.T) {
	t.Helper()

	root := t.TempDir()
	owner := manifesttest.Kustomization("apps", "active", "./active")
	owner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "${PREFIX:-dev-}config"}}
	testutil.WriteManifests(t, root, "active.yaml", owner)
	testutil.WriteFile(t, root, "inactive/kustomization.yaml", manifesttest.Resources())
	disabled := manifesttest.KustomizationFrom(
		"apps",
		"disabled",
		"./inactive-target",
		manifesttest.GitSource("", "inactive-only"),
	)
	disabled.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"PREFIX": "inactive-"}}
	testutil.WriteManifests(t, root, "inactive/disabled.yaml", disabled)
	testutil.WriteFile(t, root, "inactive-target/kustomization.yaml", manifesttest.Resources("source.yaml"))
	testutil.WriteFile(
		t,
		root,
		"inactive-target/source.yaml",
		manifesttest.YAML(
			manifesttest.GitRepository("apps", "inactive-source", "https://fixture.invalid/inactive.git"),
		),
	)
	st := store.New()
	result, err := discovery.Run(t.Context(), testConfig(t, discovery.Config{Path: root, Store: st}))
	assert.FatalIf(t, err != nil, "%v", err)
	active := testutil.KustomizationID("apps", "active")
	if record, indexed := result.Index.Lookup(
		active,
	); !indexed || record.Parent != (manifest.NamedResource{}) ||
		st.GetObject(active) == nil {
		t.Fatalf("discovery-only active ownership = %+v, published=%v", record, st.GetObject(active))
	}
	assert.FatalIf(
		t,
		st.GetObject(active).(*manifest.Kustomization).DependsOn[0].Name != "${PREFIX:-dev-}config",
		"%v",
		"inactive declaration supplied active substitution",
	)
	for _, name := range []string{"inactive-only", "inactive-source"} {
		id := manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindGitRepository,
			Namespace: "apps",
			Name:      name,
		}
		assert.FatalIf(
			t,
			(st.GetObject(id) != nil) != (name == "inactive-source") ||
				st.GetArtifact(id, store.ArtifactContent) != nil,
			"source admission lost its independent package boundary: %s",
			id,
		)
	}
}

func testRunDependsOnPreservesAdmissionInactiveSupplierAndSource2(t *testing.T) {
	t.Helper()
	testRunDependsOnPreservesAdmissionInactiveSupplierAndSource(t)
}
