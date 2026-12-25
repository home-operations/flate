package loader

import (
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"testing/fstest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmit_GraphProjection(t *testing.T) {
	t.Parallel()
	t.Run(
		"first evaluated template child",
		func(t *testing.T) { t.Parallel(); testAdmitGraphProjectionFirstEvaluatedTemplateChild(t) },
	)
	t.Run(
		"membership_namespace_authority",
		func(t *testing.T) { t.Parallel(); testAdmitGraphProjectionMembershipNamespaceAuthority(t) },
	)
	for _, tc := range []struct {
		name, externalName, localName, target string
		listed, local                         bool
	}{
		{"external first exact", "a-external", "z-local", "kube/clusters/main/flux", true, true},
		{"local first exact", "z-external", "a-local", "kube/clusters/main/flux", true, true},
		{"external first ancestor", "a-external", "z-local", "kube/clusters", true, true},
		{"local first ancestor", "z-external", "a-local", "kube/clusters", true, true},
		{"external only exact", "external", "local", "kube/clusters/main/flux", false, false},
		{"external only ancestor", "external", "local", "kube/clusters", false, false},
		{"unlisted self exact", "external", "local", "kube/clusters/main/flux", false, true},
		{"unlisted self ancestor", "external", "local", "kube/clusters", false, true},
	} {
		t.Run("cross source/"+tc.name, func(t *testing.T) {
			t.Parallel()
			testAdmitGraphProjectionCase(t, &tc)
		},
		)
	}
	for _, tc := range []struct {
		name        string
		source      kustomizev1.CrossNamespaceSourceReference
		namespaces  []string
		eligibility selection.RootEligibility
	}{
		{"local", kustomizev1.CrossNamespaceSourceReference{}, []string{"authored", "projected"}, selection.RootEligible},
		{"external", manifesttest.GitSource("", "external"), []string{"authored"}, selection.RootIndependent},
	} {
		t.Run("spec_components/"+tc.name, func(t *testing.T) {
			t.Parallel()
			testAdmitGraphProjectionCase2(t, &tc)
		},
		)
	}
	t.Run(
		"projection_compatibility",
		func(t *testing.T) { t.Parallel(); testAdmitGraphProjectionProjectionCompatibility(t) },
	)
	t.Run(
		"path witness construction lifetime",
		func(t *testing.T) { t.Parallel(); testAdmitGraphProjectionPathWitnessConstructionLifetime(t) },
	)

	t.Run("effective names include Namespace transformation", func(t *testing.T) {
		t.Parallel()
		testAdmitGraphProjectionEffectiveNamesIncludeNamespaceTransformation(t)
	},
	)

	t.Run(
		"bootstrap_document_owners",
		func(t *testing.T) { t.Parallel(); testAdmitGraphProjectionBootstrapDocumentOwners(t) },
	)
	t.Run(
		"inactive_unresolved_source",
		func(t *testing.T) { t.Parallel(); testAdmitGraphProjectionInactiveUnresolvedSource(t) },
	)
	t.Run(
		"plain_entry_under_inactive_claim",
		func(t *testing.T) { t.Parallel(); testAdmitGraphProjectionPlainEntryUnderInactiveClaim(t) },
	)
	t.Run(
		"inactive_alias_resource_outside_claim",
		func(t *testing.T) { t.Parallel(); testAdmitGraphProjectionInactiveAliasResourceOutsideClaim(t) },
	)

	for _, included := range []bool{false, true} {
		t.Run(fmt.Sprintf("inactive_cycle/cross_package=%t", included), func(t *testing.T) {
			t.Parallel()
			testAdmitGraphProjectionCase3(t, &included)
		},
		)
	}

	for _, tc := range []struct {
		name   string
		hrDir  string
		pinned bool
		files  map[string]string
		scans  []string
		want   []string
		wantKS []string
		alias  bool
	}{
		{name: "inactive_namespace", files: map[string]string{
			"flux/kustomization.yaml": manifesttest.Resources("enabled.yaml"),
			"flux/enabled.yaml":       manifesttest.YAML(&kustomizev1.Kustomization{Name: "enabled", Namespace: "flux-system", Spec: kustomizev1.KustomizationSpec{Path: "./apps", TargetNamespace: "media"}}),
			"flux/disabled.yaml":      manifesttest.YAML(&kustomizev1.Kustomization{Name: "disabled", Namespace: "flux-system", Spec: kustomizev1.KustomizationSpec{Path: "./apps", TargetNamespace: "inactive"}}),
			"apps/kustomization.yaml": manifesttest.Resources("hr.yaml"),
		}, scans: []string{"."}, want: []string{"media"}},
		{name: "named_ready", files: map[string]string{
			"flux/kustomization.yaml": manifesttest.Resources("ks.yaml", "../apps"),
			"flux/ks.yaml":            manifesttest.YAML(&kustomizev1.Kustomization{Name: "owner", Namespace: "flux-system", Spec: kustomizev1.KustomizationSpec{Path: "./apps", TargetNamespace: "media", SourceRef: manifesttest.GitSource("", "cluster")}}),
			"apps/kustomization.yaml": manifesttest.Resources("hr.yaml"),
		}, scans: []string{"flux", "apps"}, want: []string{"media"}},
		{name: "claim_only", files: map[string]string{
			"flux/ks.yaml": manifesttest.YAML(manifesttest.Kustomization("flux-system", "owner", "./apps")),
		}, scans: []string{"flux", "apps"}, want: []string{""}},
		{name: "self_claim", files: map[string]string{
			"apps/kustomization.yaml": manifesttest.Resources("ks.yaml", "hr.yaml"),
			"apps/ks.yaml":            manifesttest.YAML(&kustomizev1.Kustomization{Name: "owner", Namespace: "", Spec: kustomizev1.KustomizationSpec{Path: "./apps", TargetNamespace: "media"}}),
		}, scans: []string{"apps"}, want: []string{"media"}},
		{name: "pinned_namespace", pinned: true, files: map[string]string{
			"flux/ks.yaml":            manifesttest.YAML(&kustomizev1.Kustomization{Name: "pinned", Namespace: "flux-system", Spec: kustomizev1.KustomizationSpec{Path: "./apps", TargetNamespace: "apps", SourceRef: manifesttest.GitSource("", "cluster")}}),
			"apps/kustomization.yaml": manifesttest.YAML(types.Kustomization{Namespace: "dirty", Resources: []string{"hr.yaml"}}),
		}, scans: []string{"flux", "apps"}, want: []string{"apps"}},
		{name: "alias_namespace", alias: true, files: map[string]string{
			"flux/ks.yaml":            manifesttest.YAML(&kustomizev1.Kustomization{Name: "owner", Namespace: "flux-system", Spec: kustomizev1.KustomizationSpec{Path: "./apps", TargetNamespace: "apps", SourceRef: manifesttest.GitSource("", "cluster")}}),
			"apps/kustomization.yaml": manifesttest.YAML(types.Kustomization{Namespace: "dirty", Resources: []string{"hr.yaml"}}),
		}, scans: []string{"flux", "apps"}, want: []string{"apps"}},
		{name: "standalone", files: map[string]string{
			"apps/kustomization.yaml": manifesttest.YAML(types.Kustomization{Namespace: "media", Resources: []string{"hr.yaml"}}),
		}, scans: []string{"apps"}, want: []string{"media"}},
		{name: "outer_overlay", files: map[string]string{
			"apps/kustomization.yaml": manifesttest.YAML(types.Kustomization{Namespace: "outer", Resources: []string{"../base"}}),
			"base/kustomization.yaml": manifesttest.YAML(types.Kustomization{Namespace: "inner", Resources: []string{"hr.yaml"}}),
		}, scans: []string{"apps"}, want: []string{"outer"}},
		{name: "three_layer_overlay", hrDir: "leaf", files: map[string]string{
			"apps/kustomization.yaml": manifesttest.YAML(types.Kustomization{Namespace: "outer", Resources: []string{"../base"}}),
			"base/kustomization.yaml": manifesttest.YAML(types.Kustomization{Namespace: "middle", Resources: []string{"../leaf"}}),
			"leaf/kustomization.yaml": manifesttest.YAML(types.Kustomization{Namespace: "inner", Resources: []string{"hr.yaml"}}),
		}, scans: []string{"apps"}, want: []string{"outer"}},
		{name: "flux_target", files: map[string]string{
			"flux/ks.yaml":            manifesttest.YAML(&kustomizev1.Kustomization{Name: "apps", Namespace: "flux-system", Spec: kustomizev1.KustomizationSpec{Path: "./apps", TargetNamespace: "media"}}),
			"apps/kustomization.yaml": manifesttest.YAML(types.Kustomization{Namespace: "inner", Resources: []string{"hr.yaml"}}),
		}, scans: []string{"flux", "apps"}, want: []string{"media"}},
		{name: "nested_claim_fallback", hrDir: "apps/nested", files: map[string]string{
			"flux/outer.yaml":                manifesttest.YAML(manifesttest.Kustomization("flux-system", "outer", "./apps")),
			"flux/inner.yaml":                manifesttest.YAML(&kustomizev1.Kustomization{Name: "inner", Namespace: "flux-system", Spec: kustomizev1.KustomizationSpec{Path: "./apps/nested", TargetNamespace: "shifted"}}),
			"apps/kustomization.yaml":        manifesttest.Resources("nested"),
			"apps/nested/kustomization.yaml": manifesttest.Resources("hr.yaml"),
		}, scans: []string{"flux", "apps"}, want: []string{"shifted"}},
		{name: "shared_base", files: map[string]string{
			"flux/red.yaml":           manifesttest.YAML(manifesttest.Kustomization("flux-system", "red", "./red")),
			"flux/blue.yaml":          manifesttest.YAML(manifesttest.Kustomization("flux-system", "blue", "./blue")),
			"red/kustomization.yaml":  manifesttest.YAML(types.Kustomization{Namespace: "red", Resources: []string{"../base"}}),
			"blue/kustomization.yaml": manifesttest.YAML(types.Kustomization{Namespace: "blue", Resources: []string{"../base"}}),
			"base/kustomization.yaml": manifesttest.YAML(types.Kustomization{Namespace: "inner", Resources: []string{"hr.yaml"}}),
		}, scans: []string{"flux", "red", "blue"}, want: []string{"red", "blue"}},
		{name: "shared_fallbacks", files: map[string]string{
			"flux/red.yaml":           manifesttest.YAML(&kustomizev1.Kustomization{Name: "red", Namespace: "red", Spec: kustomizev1.KustomizationSpec{Path: "./base", TargetNamespace: "red"}}),
			"flux/blue.yaml":          manifesttest.YAML(manifesttest.Kustomization("blue", "blue", "./base")),
			"base/kustomization.yaml": manifesttest.Resources("hr.yaml"),
		}, scans: []string{"flux", "base"}, want: []string{"", "red"}},
		{name: "shared_transformer_contexts", files: map[string]string{
			"apps/kustomization.yaml":              manifesttest.YAML(types.Kustomization{Resources: []string{"hr.yaml", "ks.yaml"}, Transformers: []string{"./transformers"}}),
			"apps/transformers/kustomization.yaml": manifesttest.YAML(types.Kustomization{Namespace: "myns", Resources: []string{"../../transformers"}}),
			"transformers/kustomization.yaml":      manifesttest.Resources("transformer.yaml"),
			"transformers/transformer.yaml":        manifesttest.YAML(manifesttest.Builtin("apply-ns", namespaceTransformer())),
			"apps/ks.yaml":                         manifesttest.YAML(manifesttest.KustomizationFrom("flux-system", "myapp", "./output", manifesttest.GitSource("", "cluster"))),
			"other/kustomization.yaml":             manifesttest.YAML(types.Kustomization{Namespace: "other", Resources: []string{"../apps/ks.yaml"}}),
		}, scans: []string{"apps", "other"}, want: []string{"myns"}, wantKS: []string{"myns", "other"}},
		{name: "mixed_transformer_contexts", files: map[string]string{
			"apps/kustomization.yaml":              manifesttest.YAML(types.Kustomization{Resources: []string{"hr.yaml", "ks.yaml"}, Transformers: []string{"./transformers"}}),
			"apps/transformers/kustomization.yaml": manifesttest.YAML(types.Kustomization{Namespace: "myns", Resources: []string{"../../transformers"}}),
			"transformers/kustomization.yaml":      manifesttest.Resources("transformer.yaml"),
			"transformers/transformer.yaml":        manifesttest.YAML(manifesttest.Builtin("apply-ns", namespaceTransformer())),
			"apps/ks.yaml":                         manifesttest.YAML(manifesttest.KustomizationFrom("flux-system", "myapp", "./output", manifesttest.GitSource("", "cluster"))),
			"other/kustomization.yaml":             manifesttest.Resources("../apps/ks.yaml"),
		}, scans: []string{"apps", "other"}, want: []string{"myns"}, wantKS: []string{"flux-system", "myns"}},
		{name: "self_claim_transformer_fallback", files: map[string]string{
			"apps/kustomization.yaml":              manifesttest.YAML(types.Kustomization{Resources: []string{"hr.yaml", "ks.yaml"}, Transformers: []string{"./transformers"}}),
			"apps/transformers/kustomization.yaml": manifesttest.YAML(types.Kustomization{Namespace: "myns", Resources: []string{"../../transformers"}}),
			"transformers/kustomization.yaml":      manifesttest.Resources("transformer.yaml"),
			"transformers/transformer.yaml":        manifesttest.YAML(manifesttest.Builtin("apply-ns", namespaceTransformer())),
			"apps/ks.yaml":                         manifesttest.YAML(manifesttest.KustomizationFrom("flux-system", "myapp", "./apps", manifesttest.GitSource("", "cluster"))),
		}, scans: []string{"apps"}, want: []string{"myns"}, wantKS: []string{"myns"}},
		{name: "cross_tree", files: map[string]string{
			"apps/kustomization.yaml": manifesttest.YAML(types.Kustomization{Namespace: "games", Resources: []string{"ks.yaml"}}),
			"apps/ks.yaml":            manifesttest.YAML(&kustomizev1.Kustomization{Name: "games", Namespace: "", Spec: kustomizev1.KustomizationSpec{Path: "./base", DependsOn: []kustomizev1.DependencyReference{{Name: "prerequisite"}}}}),
			"base/kustomization.yaml": manifesttest.Resources("hr.yaml"),
		}, scans: []string{"apps", "base"}, want: []string{""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testAdmitGraphProjectionCase4(t, &tc)
		},
		)
	}

	t.Run("subtree_availability", func(t *testing.T) { t.Parallel(); testAdmitGraphProjectionSubtreeAvailability(t) })

	t.Run("stale_declaration", func(t *testing.T) { t.Parallel(); testAdmitGraphProjectionStaleDeclaration(t) })
	t.Run("fetched_source_coordinates", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		mount := filepath.Join(root, ".inputs", "remote")
		testutil.WriteFile(t, root, "flux/kustomization.yaml", manifesttest.Resources("owner.yaml", "../apps/b"))
		load := manifesttest.KustomizationFrom(
			"apps",
			"load",
			"./apps/b",
			kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "bundle"},
		)
		load.Spec.TargetNamespace = "remote"
		testutil.WriteManifests(t, root, "flux/owner.yaml", load)
		testutil.WriteFile(
			t,
			root,
			"apps/b/kustomization.yaml",
			manifesttest.YAML(types.Kustomization{Namespace: "local", Resources: []string{"child.yaml"}}),
		)
		testutil.WriteManifests(t, root, "apps/b/child.yaml", manifesttest.Kustomization("apps", "child", "./local"))
		st := store.New()
		admitForTest(st, root)
		source := &manifest.OCIRepository{Name: "bundle", Namespace: "apps"}
		st.AddObject(source)
		st.SetArtifact(source.Named(), &store.SourceArtifact{LocalPath: mount, FS: fstest.MapFS{
			"apps/b/kustomization.yaml": {
				Data: []byte(
					manifesttest.YAML(types.Kustomization{Namespace: "fetched", Resources: []string{"child.yaml"}}),
				),
			},
			"apps/b/child.yaml": manifesttest.ManifestFile(
				manifesttest.KustomizationFrom("apps", "child", "./remote", kustomizev1.CrossNamespaceSourceReference{
					Kind:      sourcev1.OCIRepositoryKind,
					Name:      "bundle",
					Namespace: "apps",
				}),
			),
		}})
		l := New(st)
		l.SourceRoot = root
		for _, path := range []string{filepath.Join(root, "flux"), filepath.Join(mount, "apps", "b")} {
			_, err := l.Load(t.Context(), path, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			assert.NoError(t, l.Admit(t.Context(), root))
		}
		assert.NoError(t, l.Admit(t.Context(), root))
		local := st.GetObject(testutil.KustomizationID("local", "child"))
		remoteID := testutil.KustomizationID("remote", "child")
		remote := l.CatalogObject(remoteID)
		assert.Equal(t, st.GetObject(remoteID), manifest.BaseManifest(nil))
		assert.ErrorIf(t, local == nil, "independently reached local package disappeared")
		if local != nil {
			assert.Equal(t, local.(*manifest.Kustomization).Path, "./local")
		}
		assert.ErrorIf(t, remote == nil, "fetched namespace identity disappeared")
		if remote != nil {
			assert.Equal(t, remote.(*manifest.Kustomization).Path, "./remote")
		}
		localFile := filepath.Join(root, "apps", "b", "child.yaml")
		for visit := range l.scopes.fileVisits(localFile) {
			assert.ErrorIf(t, visit.source == source.Named(), "fetched source overlaid local membership: %+v", visit)
		}
		remoteFile := filepath.Join(mount, "apps", "b", "child.yaml")
		remoteVisit := false
		for visit := range l.scopes.fileVisits(remoteFile) {
			remoteVisit = remoteVisit || visit.source == source.Named()
			assert.Equal(t, visit.localFile, "")
		}
		assert.Equal(t, remoteVisit, true)
		assert.Equal(t, l.documents.cache[filepath.Join(root, "apps", "b")].buildExcluded, false)
	})
}

func testAdmitGraphProjectionFirstEvaluatedTemplateChild(t *testing.T) {
	t.Helper()

	root := t.TempDir()
	childOwner := manifesttest.KustomizationFrom(
		"apps",
		"child",
		"<< inputs.path >>",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	childOwner.Spec.PostBuild = manifesttest.SubstituteFrom("ConfigMap", "<< inputs.settings >>")
	testutil.WriteManifests(
		t,
		root,
		"flux/set.yaml",
		&fluxopv1.ResourceSet{
			Name:      "factory",
			Namespace: "apps",
			Spec: fluxopv1.ResourceSetSpec{
				Inputs: []fluxopv1.ResourceSetInput{
					{"path": manifesttest.JSON("first"), "settings": manifesttest.JSON("accepted")},
					{"path": manifesttest.JSON("second"), "settings": manifesttest.JSON("rejected")},
				},
				ResourcesTemplate: manifesttest.Manifests(childOwner),
			},
		},
	)
	for _, path := range []string{"first", "second"} {
		testutil.WriteFile(t, root, path+"/kustomization.yaml", manifesttest.Resources())
	}
	l := New(store.New())
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: true})
	admitForTest(l.Store, root)
	_, err := l.Load(t.Context(), filepath.Join(root, "flux"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	child := testutil.KustomizationID("apps", "child")
	owner := manifest.NamedResource{
		Group:     manifest.FluxOperatorDomain,
		Kind:      manifest.KindResourceSet,
		Namespace: "apps",
		Name:      "factory",
	}
	for range 2 {
		assert.NoError(t, l.Admit(t.Context(), root))
		assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
		assert.Equal(t, l.candidates[child].Obj.(*manifest.Kustomization).Path, "first")
		for reader := range l.Index.ReadersOfFile("second/cm.yaml") {
			assert.FatalIf(
				t,
				reader.Reader == owner || reader.Reader == child,
				"rejected child left reader edge: %+v",
				reader,
			)
		}
		facts := l.locations[owner].facts
		for i := range facts.templateInputs {
			input := facts.templateInputs[i]
			assert.FatalIf(
				t,
				input.Reference.Name == "rejected" || slices.Contains(input.Reference.Files, "second"),
				"rejected input survived projection: %+v",
				input,
			)
		}
		assert.Equal(t, len(facts.templateObjects), 1)
		assert.Equal(t, len(facts.targets), 1)
	}
}

func testAdmitGraphProjectionMembershipNamespaceAuthority(t *testing.T) {
	t.Helper()

	for _, tc := range []struct {
		name, externalName, localName string
	}{
		{"external_first", "a-external", "z-local"},
		{"local_first", "z-external", "a-local"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			testutil.WriteFile(
				t,
				root,
				"flux/kustomization.yaml",
				manifesttest.Resources("local.yaml", "external.yaml", "source.yaml"),
			)
			owner := manifesttest.Kustomization("flux-system", tc.localName, "./apps")
			owner.Spec.TargetNamespace = "media"
			testutil.WriteManifests(t, root, "flux/local.yaml", owner)
			testutil.WriteManifests(
				t,
				root,
				"flux/external.yaml",
				manifesttest.KustomizationFrom(
					"flux-system",
					tc.externalName,
					"./apps",
					manifesttest.GitSource("", "external"),
				),
			)
			testutil.WriteFile(
				t,
				root,
				"flux/source.yaml",
				manifesttest.YAML(
					manifesttest.GitRepository("flux-system", "external", "https://fixture.invalid/external"),
				),
			)
			testutil.WriteFile(
				t,
				root,
				"apps/kustomization.yaml",
				manifesttest.YAML(types.Kustomization{Namespace: "inner", Resources: []string{"child.yaml"}}),
			)
			child := manifesttest.Kustomization("flux-system", "child", "./payload")
			child.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "prerequisite"}}
			testutil.WriteManifests(t, root, "apps/child.yaml", child)
			testutil.WriteFile(t, root, "payload/kustomization.yaml", manifesttest.Resources())
			l := New(store.New())
			l.SourceRoot = root
			_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			assert.NoError(t, l.Admit(t.Context(), root))
			ext := manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindGitRepository,
				Namespace: "flux-system",
				Name:      "external",
			}
			sourceViewResult := SourceView(l.Store, ext, root)
			external := sourceViewResult.External

			assert.FatalIf(t, !external, "%s", "foreign source was not classified external")

			check := func() manifest.BaseManifest {
				t.Helper()
				id := checkMembershipNamespace(t, l)
				obj := l.Store.GetObject(id)
				var refs []manifest.NamedResource
				for ref := range manifest.References(obj, manifest.ReferenceAll) {
					refs = append(refs, ref.NamedResource)
				}
				slices.SortFunc(refs, manifest.NamedResource.Compare)
				wantRefs := []manifest.NamedResource{
					testutil.KustomizationID("media", "prerequisite"),
					manifest.BootstrapSourceID,
				}
				slices.SortFunc(wantRefs, manifest.NamedResource.Compare)
				assert.Diff(t, refs, wantRefs)
				return obj
			}
			first := check()
			candidate := l.candidates[testutil.KustomizationID("media", "child")].Obj
			assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
			assert.Equal(t, check(), first)
			assert.NoError(t, l.Admit(t.Context(), root))
			assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
			assert.Equal(t, check(), first)
			assert.Equal(t, l.candidates[testutil.KustomizationID("media", "child")].Obj, candidate)
		})
	}
}

func testAdmitGraphProjectionCase(t *testing.T, testCaseInput *struct {
	name         string
	externalName string
	localName    string
	target       string
	listed       bool
	local        bool
},
) {
	t.Helper()

	root := t.TempDir()
	const entry = "kube/clusters/main/flux"
	resources := []string{"external.yaml", "../../../deploy/app"}
	if testCaseInput.listed {
		resources = append(resources, "local.yaml")
	}
	testutil.WriteFile(t, root, entry+"/kustomization.yaml", manifesttest.Resources(resources...))
	if testCaseInput.local {
		testutil.WriteManifests(
			t,
			root,
			entry+"/local.yaml",
			manifesttest.Kustomization("flux-system", testCaseInput.localName, "./kube/clusters/main/flux"),
		)
	}
	testutil.WriteFile(
		t,
		root,
		entry+"/external.yaml",
		manifesttest.Manifests(
			manifesttest.GitRepository("flux-system", "external", "https://fixture.invalid/external"),
			manifesttest.KustomizationFrom(
				"flux-system",
				testCaseInput.externalName,
				"./"+testCaseInput.target,
				manifesttest.GitSource("", "external"),
			),
		),
	)
	testutil.WriteFile(t, root, "kube/deploy/app/kustomization.yaml", manifesttest.Resources("ks.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"kube/deploy/app/ks.yaml",
		manifesttest.Kustomization("flux-system", "app", "./payload"),
	)
	testutil.WriteManifests(
		t,
		root,
		"kube/deploy/app/disabled.yaml",
		manifesttest.Kustomization("flux-system", "disabled", "./excluded"),
	)
	testutil.WriteFile(t, root, "payload/kustomization.yaml", manifesttest.Resources())
	testutil.WriteFile(t, root, "excluded/kustomization.yaml", manifesttest.Resources())
	l := New(store.New())
	l.SourceRoot = root
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.Admit(t.Context(), root))
	ext := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "flux-system",
		Name:      "external",
	}
	sourceViewResult2 := SourceView(l.Store, ext, root)
	external := sourceViewResult2.External
	assert.Equal(t, external, true)
	assert.Equal(t, slices.Contains(l.scopes.roots, entry), true)
	assert.Equal(t, l.documents.cache[filepath.Join(root, entry)].buildExcluded, false)
	names := make([]string, 0, len(l.Kustomizations()))
	children := l.Kustomizations()
	for i := range children {
		child := &children[i]
		names = append(names, child.Obj.Named().Name)
	}
	assert.Equal(t, slices.Contains(names, "app"), testCaseInput.listed || !testCaseInput.local)
	assert.Equal(t, slices.Contains(names, testCaseInput.localName), testCaseInput.listed)
	for _, name := range []string{"app", "disabled"} {
		id := testutil.KustomizationID("flux-system", name)
		record, indexed := l.Index.Lookup(id)
		assert.Equal(t, indexed, true)
		file := "ks.yaml"
		if name == "disabled" {
			file = "disabled.yaml"
		}
		assert.Equal(t, record.File, "kube/deploy/app/"+file)
		assert.Equal(
			t,
			selection.Root(rootAtForTest(l, l.IndexedObject(id, l.Index.Records[id]).Obj, record.Path)).Admitted,
			name == "app" && (testCaseInput.listed || !testCaseInput.local),
		)
		assert.Equal(t, l.Store.GetObject(id) != nil, name == "app" && (testCaseInput.listed || !testCaseInput.local))
	}
}

func testAdmitGraphProjectionCase2(t *testing.T, testCaseInput *struct {
	name        string
	source      kustomizev1.CrossNamespaceSourceReference
	namespaces  []string
	eligibility selection.RootEligibility
},
) {
	t.Helper()

	root := t.TempDir()
	testutil.WriteFile(t, root, "flux/kustomization.yaml", manifesttest.Resources("owner.yaml", "source.yaml"))
	ownerSpec := manifesttest.KustomizationFrom("flux-system", "owner", "./apps", testCaseInput.source)
	ownerSpec.Spec.Components = []string{"component"}
	testutil.WriteFile(t, root, "flux/owner.yaml", manifesttest.YAML(ownerSpec))

	testutil.WriteFile(
		t,
		root,
		"flux/source.yaml",
		manifesttest.YAML(
			manifesttest.GitRepository("flux-system", "external", "https://fixture.invalid/external"),
		),
	)
	testutil.WriteFile(
		t,
		root,
		"apps/kustomization.yaml",
		manifesttest.Resources()+manifesttest.YAML(types.Kustomization{Namespace: "projected"}),
	)
	testutil.WriteFile(
		t,
		root,
		"apps/component/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.ComponentVersion,
				Kind:       types.ComponentKind,
				Resources:  []string{"child.yaml"},
			},
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"apps/component/child.yaml",
		manifesttest.ConfigMap("authored", "child", map[string]string{"value": "component"}),
	)
	l := New(store.New())
	l.SourceRoot = root
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	_, err = l.Load(t.Context(), filepath.Join(root, "apps", "component"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.Admit(t.Context(), root))
	id := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "authored", Name: "child"}
	r, indexed := l.Index.Lookup(id)
	assert.FatalIf(t, !indexed, "component record missing: %s", id)
	assert.Diff(t, l.recordNamespaces(new(r), ""), testCaseInput.namespaces)
	assert.Equal(t, l.documents.cache[r.Path].eligible, testCaseInput.eligibility)
	if testCaseInput.name == "external" {
		for v := range l.scopes.fileVisits(r.Path) {
			assert.FatalIf(
				t,
				v.source.Name == "external",
				"%s",
				"external owner projected membership onto its component",
			)
		}
	}
}

func testAdmitGraphProjectionPathWitnessConstructionLifetime(t *testing.T) {
	t.Helper()

	root := t.TempDir()
	for _, side := range []string{"left", "right"} {
		testutil.WriteManifests(t, root, side+".yaml", manifesttest.Kustomization("apps", "same", "./"+side))
	}
	l := New(store.New())
	l.SourceRoot = root
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	witnesses := l.PathObjects()
	assert.Equal(t, len(witnesses), 2)
	assert.NoError(t, l.Admit(t.Context(), root))
	assert.Equal(t, len(l.PathObjects()), 1)
	paths := make([]string, 0, len(witnesses))
	for i := range witnesses {
		child := witnesses[i]
		_, path, _ := child.SourcePath()
		paths = append(paths, path)
	}
	assert.Diff(t, paths, []string{"./left", "./right"})
}

func checkMembershipNamespace(t *testing.T, l *Loader) manifest.NamedResource {
	t.Helper()
	var indexed, admitted []manifest.NamedResource
	for id := range l.Index.Records {
		if id.Name == "child" {
			indexed = append(indexed, id)
		}
	}
	children := l.Kustomizations()
	for i := range children {
		child := &children[i]
		if id := child.Obj.Named(); id.Name == "child" {
			admitted = append(admitted, id)
		}
	}
	slices.SortFunc(indexed, manifest.NamedResource.Compare)
	slices.SortFunc(admitted, manifest.NamedResource.Compare)
	id := testutil.KustomizationID("media", "child")
	want := []manifest.NamedResource{id}
	assert.Diff(t, indexed, want)
	assert.Diff(t, admitted, want)
	r, ok := l.Index.Lookup(id)
	assert.Equal(t, ok, true)
	assert.Equal(t, r.Authored, testutil.KustomizationID("flux-system", "child"))
	assert.Diff(t, r.Refs, []manifest.NamedResource(nil))
	return id
}
