package manifest

import (
	"errors"
	"testing"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestGeneratedObjects_FluxInstance(t *testing.T) {
	t.Parallel()
	t.Run("projected sync", func(t *testing.T) {
		t.Parallel()
		authored := &RawObject{
			APIVersion: FluxOperatorDomain + "/v1", Kind: kindFluxInstance, Name: "installer",
			Spec: map[string]any{
				"sync": map[string]any{
					"kind": KindGitRepository, "url": "https://fixture.invalid/repo",
					"ref": "main", "path": "./clusters", "pullSecret": "credentials",
					"extra": map[string]any{"key": "value"},
				},
				"kustomize": map[string]any{"patches": []any{map[string]any{"patch": "first"}}},
				"extra":     []any{"value"},
			},
		}
		before := DeepCopyMap(authored.Spec)
		declaration := *authored
		declaration.Namespace = "apps"
		for _, tc := range []struct {
			caseName, name, path string
			borrowed             bool
		}{
			{caseName: "namespace default", name: "apps", path: "./clusters", borrowed: true},
			{caseName: "name only", name: "custom", path: "./clusters"},
			{caseName: "path only", name: "apps", path: "./workloads"},
		} {
			t.Run(tc.caseName, func(t *testing.T) {
				t.Parallel()
				projected := declaration.ProjectSync(tc.name, tc.path)
				assert.Equal(t, projected == &declaration, tc.borrowed)
				want := DeepCopyMap(before)
				if !tc.borrowed {
					wantSync, _ := want["sync"].(map[string]any)
					wantSync["name"], wantSync["path"] = tc.name, tc.path
				}
				assert.Diff(t, projected.Spec, want)
				recipe, err := projected.GeneratedObjects()
				assert.NoError(t, err)
				assert.FatalIf(t, len(recipe.Objects) != 2, "expected two sync children, got %d", len(recipe.Objects))
				source := NamedResource{
					Group: SourceDomain, Kind: KindGitRepository, Namespace: "apps", Name: tc.name,
				}
				assert.Equal(t, recipe.Objects[0].Named(), source)
				assert.Equal(t, recipe.Objects[1].Named(), NamedResource{
					Group: FluxKustomizeDomain, Kind: KindKustomization, Namespace: "apps", Name: tc.name,
				})
				gotSource, gotPath, present := recipe.Objects[1].SourcePath()
				assert.Equal(t, present, true)
				assert.Equal(t, gotSource, source)
				assert.Equal(t, gotPath, tc.path)
				assert.FatalIf(t, len(recipe.Patches) != 1, "expected one patch, got %d", len(recipe.Patches))
				assert.Equal(t, recipe.Patches[0].Patch, "first")
				assert.Diff(t, authored.Spec, before)
				assert.Equal(t, authored.Namespace, "")
			})
		}
	})
	for _, tc := range []struct {
		name, kind string
		sync       any
		wantErr    error
	}{
		{name: "absent sync", kind: kindFluxInstance},
		{name: "nil sync map", kind: kindFluxInstance, sync: map[string]any(nil)},
		{name: "malformed sync", kind: kindFluxInstance, sync: "invalid", wantErr: ErrInput},
		{name: "malformed name", kind: kindFluxInstance, sync: map[string]any{"name": 42}, wantErr: ErrInput},
		{name: "malformed path", kind: kindFluxInstance, sync: map[string]any{"path": 42}, wantErr: ErrInput},
		{
			name: "other kind", kind: fluxopv1.ResourceSetKind,
			sync: map[string]any{
				"kind": KindGitRepository, "url": "https://fixture.invalid/repo", "ref": "main",
				"name": "authored", "path": "./workloads",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			object := &RawObject{
				APIVersion: FluxOperatorDomain + "/v1", Kind: tc.kind, Namespace: "apps",
				Spec: map[string]any{"sync": tc.sync},
			}
			before := DeepCopyMap(object.Spec)
			projected := object.ProjectSync("apps", "./clusters")
			assert.Equal(t, projected == object, true)
			assert.Diff(t, projected.Spec, before)
			recipe, err := projected.GeneratedObjects()
			assert.Equal(t, errors.Is(err, tc.wantErr), true)
			assert.Equal(t, len(recipe.Objects), 0)
		})
	}
	for _, tt := range []struct{ version, apiVersion, kind string }{
		{"2", "v1", KindOCIRepository},
		{"2.x", "v1", KindOCIRepository},
		{"2.5.x", "v1beta2", KindOCIRepository},
		{"v2.5.1", "v1beta2", KindOCIRepository},
		{"2.6.x", "v1", KindOCIRepository},
		{">=2.0.0 <3.0.0", "v1", KindOCIRepository},
		{">=2.7.0 <2.7.1", "v1", KindOCIRepository},
		{">2 <4", "v1", KindOCIRepository},
		{">= 2.10.1 < 2.11.0", "v1", KindOCIRepository},
		{">=2.11", "v1", KindOCIRepository},
		{">=2.5.0 <2.6.0", "v1beta2", KindOCIRepository},
		{"2.5.x || 2.8.4", "v1", KindOCIRepository},
		{">=2.6.0 || broken", "", KindOCIRepository},
		{">=2.11.0 <2.12.0 !=2.11.0", "v1", KindOCIRepository},
		{">=2.11.0 <=2.11.0 !=2.11.0", "v1beta2", KindOCIRepository},
		{">=2.6.0 <2.8.0 !=2.6.x", "v1", KindOCIRepository},
		{">=2.6.0-rc.1 <2.6.0-rc.2", "v1beta2", KindOCIRepository},
		{">2.6.0-18446744073709551616 <2.6.0", "v1beta2", KindOCIRepository},
		{"2.5.0 - 2.6.0", "v1", KindOCIRepository},
		{">18446744073709551615.18446744073709551615.18446744073709551615", "v1beta2", KindOCIRepository},
		{"v2.6.0", "v1", KindOCIRepository},
		{"2.8.4@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "v1", KindOCIRepository},
		{"2.5.x", "v1beta2", KindBucket},
		{"2.6.x", "v1", KindBucket},
	} {
		t.Run(tt.kind+"/"+tt.version, func(t *testing.T) {
			t.Parallel()
			url := "oci://example.invalid/repo"
			sourceSpec := map[string]any{"url": url, "ref": map[string]any{"tag": "latest"}}
			if tt.kind == KindBucket {
				url = "objects.example.invalid"
				sourceSpec = map[string]any{"endpoint": url, "bucketName": "latest"}
			}
			sourceSpec["interval"], sourceSpec["provider"] = "45s", "aws"
			sourceSpec["secretRef"] = map[string]any{"name": "credentials"}
			obj := &RawObject{
				APIVersion: FluxOperatorDomain + "/v1", Kind: fluxopv1.FluxInstanceKind, Namespace: "control",
				Spec: map[string]any{
					"sync": map[string]any{
						"kind":       tt.kind,
						"name":       "custom",
						"url":        url,
						"path":       "./workload",
						"ref":        "latest",
						"interval":   "45s",
						"provider":   "aws",
						"pullSecret": "credentials",
					},
					"distribution": map[string]any{"version": tt.version},
					"cluster":      map[string]any{"multitenant": true},
					"kustomize": map[string]any{"patches": []any{
						map[string]any{"patch": "first"}, map[string]any{"patch": "last"},
					}},
				},
			}
			for _, input := range []BaseManifest{obj, CatalogObject(obj, obj.Named())} {
				generation, err := GeneratedObjects(input)
				if tt.apiVersion == "" {
					assert.Equal(t, errors.Is(err, ErrInput), true)
					assert.Equal(t, len(generation.Objects), 0)
					assert.Equal(t, len(generation.Documents), 0)
					continue
				}
				assert.NoError(t, err)
				assert.Equal(t, len(generation.Objects), 2)
				assert.Equal(t, len(generation.Documents), 2)
				assert.Equal(t, DocAPIVersion(generation.Documents[0].Document), SourceDomain+"/"+tt.apiVersion)
				assert.Equal(t, DocKind(generation.Documents[0].Document), tt.kind)
				assert.Diff(t, generation.Documents[0].Document["spec"], sourceSpec)
				assert.Diff(t, generation.Documents[1].Document["spec"], map[string]any{
					"path": "./workload", "prune": true, "interval": "10m0s",
					"sourceRef":          map[string]any{"kind": tt.kind, "name": "custom"},
					"serviceAccountName": "kustomize-controller",
				})
				assert.Equal(t, len(generation.Patches), 2)
				assert.Equal(t, generation.Patches[0].Patch, "first")
				assert.Equal(t, generation.Patches[1].Patch, "last")
			}
		})
	}
}

func TestGeneratedTargets_PatchedSyncRequiresPreparation(t *testing.T) {
	t.Parallel()
	obj := &RawObject{
		APIVersion: FluxOperatorDomain + "/v1", Kind: fluxopv1.FluxInstanceKind, Name: "flux", Namespace: "control",
		Spec: map[string]any{
			"sync": map[string]any{
				"kind": KindGitRepository, "url": "https://example.invalid/repo",
				"path": ".", "ref": "refs/heads/main",
			},
		},
	}
	targets, err := GeneratedTargets(obj)
	assert.NoError(t, err)
	assert.Equal(t, len(targets), 2)
	assert.Equal(t, ProducerNeedsCandidates(obj), false)
	obj.Spec["kustomize"] = map[string]any{"patches": []any{map[string]any{
		"patch": manifesttest.JSONPatch("replace", "/metadata/name", "replacement"),
	}}}
	assert.Equal(t, ProducerNeedsCandidates(obj), true)
	replacement := NamedResource{
		Group: FluxKustomizeDomain, Kind: KindKustomization, Namespace: "control", Name: "replacement",
	}
	unrelated := NamedResource{Kind: KindConfigMap, Namespace: "control", Name: "unrelated"}
	want := []ProducerTarget{{NamedResource: replacement}}
	assert.Diff(t, ProducerTargets(obj, replacement, unrelated), want)
	assert.Equal(t, len(ProducerTargets(obj)), 0)

	withoutSync := *obj
	withoutSync.Spec = map[string]any{"kustomize": obj.Spec["kustomize"], "other": "omitted"}
	targets, err = GeneratedTargets(&withoutSync)
	assert.NoError(t, err)
	assert.Equal(t, len(targets), 0)
	catalog := CatalogObject(&withoutSync, withoutSync.Named())
	assert.Diff(t, catalog.(*RawObject).Spec, map[string]any{"kustomize": obj.Spec["kustomize"]})
	assert.Equal(t, ProducerNeedsCandidates(catalog), true)
	assert.Diff(t, ProducerTargets(catalog, replacement, unrelated), want)
}
