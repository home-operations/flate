package patch_test

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1beta2 "github.com/fluxcd/source-controller/api/v1beta2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	appsv1 "k8s.io/api/apps/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	fluxapis "github.com/fluxcd/pkg/apis/kustomize"

	"github.com/home-operations/flate/internal/engine/kustomize/patch"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func syncSource(name, role, version string) *unstructured.Unstructured {
	obj := manifesttest.Document(&sourcev1beta2.OCIRepository{
		Name: name, Namespace: "control", Labels: map[string]string{"role": role},
		Spec: sourcev1beta2.OCIRepositorySpec{URL: "oci://example.invalid/" + version},
	})
	// Partial sync declarations omit the interval until controller defaults are applied.
	unstructured.RemoveNestedField(obj, "spec", "interval")
	return &unstructured.Unstructured{Object: obj}
}

func syncDocuments(extra ...runtime.Object) string {
	sync := manifesttest.KustomizationFrom(
		"control",
		"sync",
		"./first",
		kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "sync"},
	)
	sync.Spec.Prune = true
	return manifesttest.Manifests(append([]runtime.Object{syncSource("sync", "source", "first"), sync}, extra...)...)
}

func TestApplyPatches_SyncDocuments(t *testing.T) {
	t.Parallel()
	rename := func(selector, name string) fluxapis.Patch {
		return fluxapis.Patch{
			Target: &fluxapis.Selector{Kind: manifest.KindOCIRepository, LabelSelector: selector},
			Patch:  manifesttest.JSONPatch("replace", "/metadata/name", name),
		}
	}
	first := rename("role=source", "middle")
	second := rename("role=source", "final")
	implicit := fluxapis.Patch{Patch: manifesttest.MergePatch(&sourcev1beta2.OCIRepository{
		Name: "middle", Namespace: "control", Spec: sourcev1beta2.OCIRepositorySpec{URL: "oci://example.invalid/last"},
	})}
	missing := fluxapis.Patch{Patch: manifesttest.YAML(&appsv1.Deployment{Name: "source-controller"})}
	replace := func(namespace string) fluxapis.Patch {
		updated := manifesttest.KustomizationFrom(
			namespace,
			"sync",
			"./last",
			kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "final"},
		)
		var doc map[string]any
		assert.NoError(t, json.Unmarshal([]byte(manifesttest.MergePatch(updated)), &doc))
		assert.NoError(t, unstructured.SetNestedField(doc, "replace", "spec", "$patch"))
		return fluxapis.Patch{Patch: manifesttest.YAML(doc)}
	}
	root := replace("control")
	remove := func(version, kind string) *unstructured.Unstructured {
		doc := manifesttest.Document(
			&metav1.PartialObjectMetadata{APIVersion: version, Kind: kind, Name: "sync", Namespace: "control"},
		)
		doc["$patch"] = "delete"
		return &unstructured.Unstructured{Object: doc}
	}
	for _, tt := range []struct {
		name   string
		input  string
		list   []fluxapis.Patch
		err    string
		verify func(*testing.T, []manifest.DocOccurrence)
	}{
		{
			name: "historical identity and ordered mixed patches", input: syncDocuments(),
			list: []fluxapis.Patch{first, missing, second, implicit, root},
			verify: func(t *testing.T, docs []manifest.DocOccurrence) {
				t.Helper()
				assert.Equal(t, len(docs), 2)
				assert.Equal(t, manifest.DocIdentity(docs[0].Document).Name, "final")
				assert.Diff(t, docs[0].Document["spec"], map[string]any{"url": "oci://example.invalid/last"})
				assert.Diff(t, docs[1].Document["spec"], map[string]any{
					"path": "./last", "sourceRef": map[string]any{"kind": sourcev1.OCIRepositoryKind, "name": "final"},
				})
			},
		},
		{
			name:  "ambiguous historical identity",
			input: syncDocuments(syncSource("alternate", "other", "other")),
			list:  []fluxapis.Patch{first, second, rename("role=other", "middle"), implicit},
			err:   "multiple matches",
		},
		{
			name: "namespace mismatch", input: syncDocuments(),
			list: []fluxapis.Patch{replace("other")},
			verify: func(t *testing.T, docs []manifest.DocOccurrence) {
				t.Helper()
				assert.Equal(t, docs[1].Document["spec"].(map[string]any)["path"], any("./first"))
			},
		},
		{
			name: "delete source and root", input: syncDocuments(),
			list: []fluxapis.Patch{{Patch: manifesttest.Manifests(
				remove(sourcev1beta2.GroupVersion.String(), sourcev1beta2.OCIRepositoryKind),
				remove(kustomizev1.GroupVersion.String(), kustomizev1.KustomizationKind),
			)}},
			verify: func(t *testing.T, docs []manifest.DocOccurrence) {
				t.Helper()
				assert.Equal(t, len(docs), 0)
			},
		},
		{
			name: "malformed input", input: syncDocuments(),
			list: []fluxapis.Patch{{Patch: "["}}, err: "unable to parse",
		},
		{
			name: "missing JSON target", input: syncDocuments(),
			list: []fluxapis.Patch{{Patch: manifesttest.JSONPatch("remove", "/spec", nil)}}, err: "must specify a target",
		},
		{
			name: "invalid selector", input: syncDocuments(),
			list: []fluxapis.Patch{{Patch: root.Patch, Target: &fluxapis.Selector{Name: "["}}},
			err:  "error parsing regexp",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			raw, err := patch.ApplyPatches(&patch.PatchRequest{
				Documents: []byte(tt.input), Patches: tt.list, Partial: true,
			})
			if tt.err != "" {
				assert.FatalIf(
					t,
					err == nil || !strings.Contains(err.Error(), tt.err),
					"error = %v, want %q",
					err,
					tt.err,
				)
				return
			}
			assert.NoError(t, err)
			docs, err := manifest.DecodeDocs(bytes.NewReader(raw), manifest.RequiredDocuments)
			assert.NoError(t, err)
			tt.verify(t, docs)
		})
	}
}

func TestApplyPatches_CompleteDocuments(t *testing.T) {
	t.Parallel()
	raw, err := patch.ApplyPatches(&patch.PatchRequest{
		Documents: []byte(
			manifesttest.YAML(manifesttest.ConfigMap("", "example", map[string]string{"value": "before"})),
		),
		Patches: []fluxapis.Patch{
			{Patch: manifesttest.YAML(manifesttest.ConfigMap("", "example", map[string]string{"value": "middle"}))},
			{
				Target: &fluxapis.Selector{Kind: "ConfigMap", Name: "example"},
				Patch:  manifesttest.JSONPatch("replace", "/data/value", "after"),
			},
		},
	})
	assert.NoError(t, err)
	assert.Equal(
		t,
		string(raw),
		manifesttest.YAML(manifesttest.ConfigMap("", "example", map[string]string{"value": "after"})),
	)

	_, err = patch.ApplyPatches(&patch.PatchRequest{Documents: []byte(syncDocuments()), Patches: []fluxapis.Patch{{
		Patch: manifesttest.YAML(&appsv1.Deployment{Name: "missing"}),
	}}})
	assert.FatalIf(t, err == nil || !strings.Contains(err.Error(), "no matches"), "unexpected error: %v", err)
}
