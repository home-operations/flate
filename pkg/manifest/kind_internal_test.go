package manifest

import (
	"slices"
	"testing"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestKindInfo_Rosters(t *testing.T) {
	t.Parallel()
	cases := []struct {
		obj     BaseManifest
		want    KindInfo
		version string
	}{
		{
			&Kustomization{},
			KindInfo{
				Group:       FluxKustomizeDomain,
				Kind:        KindKustomization,
				TypedLabels: true,
				Tracked:     true,
				Runnable:    true,
				Status:      true,
				Discovery:   true,
				Test:        true,
				Parent:      true,
				Structural:  true,
				Render:      true,
			},
			kustomizeAPIVersion,
		},
		{
			&HelmRelease{},
			KindInfo{
				Group:           HelmReleaseDomain,
				Kind:            KindHelmRelease,
				TypedLabels:     true,
				Tracked:         true,
				Runnable:        true,
				Status:          true,
				Test:            true,
				Parent:          true,
				SourceOnly:      true,
				TransientOutput: true,
				Render:          true,
			},
			helmAPIVersion,
		},
		{
			&GitRepository{},
			KindInfo{
				Group:          SourceDomain,
				Kind:           KindGitRepository,
				TypedLabels:    true,
				Tracked:        true,
				Runnable:       true,
				Status:         true,
				Discovery:      true,
				Test:           true,
				SourceArtifact: true,
			},
			sourceAPIVersion,
		},
		{
			&OCIRepository{},
			KindInfo{
				Group:          SourceDomain,
				Kind:           KindOCIRepository,
				TypedLabels:    true,
				Tracked:        true,
				Runnable:       true,
				Status:         true,
				Discovery:      true,
				Test:           true,
				SourceArtifact: true,
			},
			sourceAPIVersion,
		},
		{
			&HelmRepository{},
			KindInfo{
				Group:     SourceDomain,
				Kind:      KindHelmRepository,
				Tracked:   true,
				Runnable:  true,
				Status:    true,
				Discovery: true,
				Test:      true,
			},
			sourceAPIVersion,
		},
		{
			&HelmChartSource{},
			KindInfo{
				Group:       SourceDomain,
				Kind:        KindHelmChart,
				TypedLabels: true,
				Tracked:     true,
				Runnable:    true,
				Status:      true,
				Discovery:   true,
			},
			sourceAPIVersion,
		},
		{
			&ExternalArtifact{},
			KindInfo{
				Group:          SourceDomain,
				Kind:           KindExternalArtifact,
				TypedLabels:    true,
				Tracked:        true,
				Runnable:       true,
				Status:         true,
				Discovery:      true,
				SourceArtifact: true,
			},
			sourceAPIVersion,
		},
		{
			&Bucket{},
			KindInfo{
				Group:          SourceDomain,
				Kind:           KindBucket,
				TypedLabels:    true,
				Tracked:        true,
				Runnable:       true,
				Status:         true,
				Discovery:      true,
				Test:           true,
				SourceArtifact: true,
			},
			sourceAPIVersion,
		},
		{
			&ResourceSet{},
			KindInfo{
				Group:       FluxOperatorDomain,
				Kind:        KindResourceSet,
				TypedLabels: true,
				Tracked:     true,
				Runnable:    true,
				Discovery:   true,
				Parent:      true,
			},
			"",
		},
		{
			&ResourceSetInputProvider{},
			KindInfo{
				Group:       FluxOperatorDomain,
				Kind:        KindResourceSetInputProvider,
				Tracked:     true,
				Discovery:   true,
				TypedLabels: true,
			},
			"",
		},
		{&ConfigMap{}, KindInfo{Kind: KindConfigMap, Tracked: true, Data: true}, ""},
		{&Secret{}, KindInfo{Kind: KindSecret, Tracked: true, Data: true}, ""},
	}
	registry := slices.Collect(Kinds())
	assert.Equal(t, len(registry), len(cases)+1)
	for i, tc := range cases {
		t.Run(tc.want.Kind, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, registry[i], tc.want)
			assert.Equal(t, KindOf(tc.obj), tc.want)
			assert.Equal(t, tc.obj.Named().KindInfo(), tc.want)
			assert.Equal(t, tc.want.APIVersion(), tc.version)
			assert.Equal(t, tc.want.IsSource(), tc.want.Group == SourceDomain)
			assert.Equal(t, GroupForKind(tc.want.Kind), tc.want.Group)
			assert.Equal(t, referenceGroup(tc.want.Kind, "foreign.example/v1"), "foreign.example")
			assert.Equal(t, tc.obj.EmissionPolicy().OwnerKeys != ([2]string{}), tc.want.Parent)
			if !tc.want.Parent {
				assert.Diff(t, tc.obj.EmissionPolicy(), EmissionPolicy{})
			}
			for _, group := range []string{tc.want.Group, "foreign.example"} {
				version := "v1"
				if group != "" {
					version = group + "/v1"
				}
				raw := &RawObject{APIVersion: version, Kind: tc.want.Kind}
				assert.Equal(t, KindOf(raw), KindInfo{Group: group, Kind: tc.want.Kind, apiVersion: version})
				if group != tc.want.Group {
					assert.Equal(t, raw.Named().KindInfo(), KindInfo{Group: group, Kind: tc.want.Kind})
				}
			}
		})
	}
	assert.Equal(t, KindOf(nil), KindInfo{})
	assert.Equal(t, GroupForKind("Unknown"), "")
	assert.Equal(t, (NamedResource{Group: SourceDomain, Kind: "Unknown"}).KindInfo().IsSource(), true)
	assert.Equal(t, KindOf(&RawObject{APIVersion: SourceDomain + "/v1", Kind: "Unknown"}).IsSource(), true)
	assert.Equal(t, KindOf(nil).IsSource(), false)
	assert.Equal(t, (NamedResource{Kind: "Unknown"}).KindInfo(), KindInfo{Kind: "Unknown"})
}

func TestEntryKustomizationID_SourceAndPath(t *testing.T) {
	t.Parallel()
	external := (&GitRepository{Namespace: "apps", Name: "configs"}).Named()
	for _, tc := range []struct {
		source     NamedResource
		path, name string
	}{
		{BootstrapSourceID, "./", "."},
		{BootstrapSourceID, "./apps//red/", "apps/red"},
		{external, "./apps/red", SourceDomain + "/GitRepository/apps/configs/apps/red"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			want := NamedResource{
				Group:     FluxKustomizeDomain,
				Kind:      KindKustomization,
				Namespace: internalKustomizationNamespace,
				Name:      tc.name,
			}
			assert.Equal(t, EntryKustomizationID(tc.source, tc.path), want)
			entry := NewEntryKustomization(tc.source, tc.path, external)
			assert.Equal(t, entry.Named(), want)
			assert.Equal(t, entry.Path, tc.path)
		})
	}
}

func TestNamedResource_ReportHidden(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		id   NamedResource
		want bool
	}{
		{"bootstrap", BootstrapSourceID, true},
		{"internal entry", EntryKustomizationID(BootstrapSourceID, "."), true},
		{"authored entry label", NamedResource{Group: FluxKustomizeDomain, Kind: KindKustomization, Name: "entry"}, false},
		{"chart", NamedResource{Group: SourceDomain, Kind: KindHelmChart, Namespace: "apps", Name: "chart"}, false},
		{"foreign chart", NamedResource{Group: "foreign.example", Kind: KindHelmChart, Namespace: "apps", Name: "chart"}, false},
		{"core chart", NamedResource{Kind: KindHelmChart, Name: "chart"}, false},
		{"ordinary git", NamedResource{Group: SourceDomain, Kind: KindGitRepository, Namespace: BootstrapSourceID.Namespace, Name: "ordinary"}, false},
		{"other namespace", NamedResource{Group: BootstrapSourceID.Group, Kind: BootstrapSourceID.Kind, Namespace: "other", Name: BootstrapSourceID.Name}, false},
		{"other group", NamedResource{Group: "foreign.example", Kind: BootstrapSourceID.Kind, Namespace: BootstrapSourceID.Namespace, Name: BootstrapSourceID.Name}, false},
		{"other kind", NamedResource{Group: BootstrapSourceID.Group, Kind: KindOCIRepository, Namespace: BootstrapSourceID.Namespace, Name: BootstrapSourceID.Name}, false},
		{"empty", NamedResource{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.id.ReportHidden(), tc.want)
		})
	}
}

func TestKindInfo_ArtifactGenerator(t *testing.T) {
	t.Parallel()
	doc := manifesttest.Document(
		&watcherv1.ArtifactGenerator{Name: "generator", Namespace: "apps", Spec: watcherv1.ArtifactGeneratorSpec{}},
	)
	parsed, err := ParseDoc(doc, ParseDocOptions{})
	obj := parsed.Object
	assert.NoError(t, err)
	raw, ok := obj.(*RawObject)
	assert.FatalIf(t, !ok, "generator type = %T", obj)
	want := KindInfo{
		Group:     watcherv1.GroupVersion.Group,
		Kind:      watcherv1.ArtifactGeneratorKind,
		Tracked:   true,
		Runnable:  true,
		Status:    true,
		Discovery: true,
	}
	assert.Equal(t, obj.Named().KindInfo(), want)
	want.apiVersion = watcherv1.GroupVersion.String()
	assert.Equal(t, KindOf(obj), want)
	catalog := CatalogObject(raw, raw.Named()).(*RawObject)
	assert.Equal(t, catalog.isArtifactGenerator(), true)
	assert.Equal(t, catalog.generator.kind, raw.Kind)
	assert.Equal(t, catalog.generator.apiVersion, raw.APIVersion)
	assert.Equal(t, KindOf(catalog), want)
	foreign := *catalog
	foreign.APIVersion = "foreign.example/v1"
	assert.Equal(t, foreign.isArtifactGenerator(), false)
	assert.Equal(t, KindOf(&foreign).isArtifactGenerator(), false)
}

func TestKindInfo_RawIdentity(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, kind, apiVersion, group string
		tracked                       bool
	}{
		{"raw_kustomization", KindKustomization, FluxKustomizeDomain + "/v1", FluxKustomizeDomain, false},
		{"raw_helmrelease", KindHelmRelease, HelmReleaseDomain + "/v2", HelmReleaseDomain, false},
		{"raw_resourceset", KindResourceSet, FluxOperatorDomain + "/v1", FluxOperatorDomain, false},
		{"generator", "ArtifactGenerator", watcherv1.GroupVersion.String(), watcherv1.GroupVersion.Group, true},
		{"foreign_group", "ArtifactGenerator", "foreign.example/v1", "foreign.example", false},
		{"group_suffix", "ArtifactGenerator", "source.extensions.fluxcd.io.example/v1", "source.extensions.fluxcd.io.example", false},
		{"other_kind", "Deployment", "source.extensions.fluxcd.io/v1", watcherv1.GroupVersion.Group, false},
		{"kind_case", "artifactGenerator", "source.extensions.fluxcd.io/v1", watcherv1.GroupVersion.Group, false},
		{"no_slash", "ArtifactGenerator", watcherv1.GroupVersion.Group, "", false},
		{"core", "ArtifactGenerator", "v1", "", false},
		{"empty_group", "ArtifactGenerator", "/v1", "", false},
		{"empty_version", "ArtifactGenerator", "source.extensions.fluxcd.io/", watcherv1.GroupVersion.Group, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			raw := &RawObject{
				Kind:       tc.kind,
				APIVersion: tc.apiVersion,
				Name:       "generator",
				Namespace:  "apps",
				Spec: map[string]any{
					"pathPattern": "@repo/{app}", "artifacts": []any{map[string]any{"name": "app-{app}"}},
				},
			}
			want := KindInfo{
				Group:      tc.group,
				Kind:       tc.kind,
				Tracked:    tc.tracked,
				Discovery:  tc.tracked,
				Runnable:   tc.tracked,
				Status:     tc.tracked,
				apiVersion: tc.apiVersion,
			}
			assert.Equal(t, KindOf(raw), want)
			assert.Equal(t, raw.Named().Group, tc.group)
			assert.Equal(t, raw.Named().IsArtifactGenerator(), tc.tracked)
			assert.Diff(t, raw.EmissionPolicy(), EmissionPolicy{})
			assert.Equal(t, ProducerNeedsCandidates(raw), tc.tracked)
			targets := ProducerTargets(
				raw,
				NamedResource{Group: SourceDomain, Kind: KindExternalArtifact, Namespace: "apps", Name: "app-api"},
			)
			assert.Equal(t, len(targets) == 1, tc.tracked)
			assert.Equal(t, raw.initArtifactGeneratorSpec().generator != nil, tc.tracked)
			assert.Equal(t, raw.isArtifactGenerator(), tc.tracked)
			if tc.tracked {
				changed := *raw
				changed.APIVersion = "foreign.example/v1"
				assert.Equal(t, changed.isArtifactGenerator(), false)
				changed.APIVersion = raw.APIVersion
				changed.Kind = KindGitRepository
				assert.Equal(t, changed.isArtifactGenerator(), false)
			}
		})
	}
}
