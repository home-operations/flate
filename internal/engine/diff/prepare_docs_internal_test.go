package diff

import (
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestDocuments_PreservesProducerAndEmissionOrder(t *testing.T) {
	t.Parallel()
	a := &manifest.Kustomization{Name: "a", Namespace: "ns"}
	a.Path = "././apps/a"
	b := &manifest.Kustomization{Name: "b", Namespace: "ns"}
	hr := &manifest.HelmRelease{Name: "hr", Namespace: "ns"}
	single := &manifest.Kustomization{Name: "single", Namespace: "ns", Path: "./apps/a"}
	manifests := []manifest.DocumentBatch{
		testutil.DocumentBatch(a, []map[string]any{
			manifesttest.Document(manifesttest.ConfigMap("", "a1", nil)),
			manifesttest.Document(manifesttest.ConfigMap("", "a2", nil)),
		}),
		testutil.DocumentBatch(b, []map[string]any{manifesttest.Document(manifesttest.ConfigMap("", "b1", nil))}),
		testutil.DocumentBatch(hr, []map[string]any{manifesttest.Document(&corev1.Service{})}),
		testutil.DocumentBatch(single, []map[string]any{manifesttest.Document(&corev1.ConfigMap{})}),
		testutil.DocumentBatch(
			nil,
			[]map[string]any{manifesttest.Document(&corev1.Namespace{Name: "root"})},
		),
	}
	docs := documents(Snapshot{Manifests: manifests})
	assert.FatalIf(t, len(docs) != 6, "want 6 docs, got %d", len(docs))
	if docs[0].Parent.NamedResource != a.Named() || docs[0].Parent.Path != "./apps/a" {
		t.Errorf("doc[0] parent = %+v; want a / ./apps/a", docs[0].Parent)
	}
	if metadata := manifest.DocMetadata(docs[1].Manifest); metadata.Name != "a2" {
		t.Errorf("within-parent order not preserved; doc[1] = %v", docs[1].Manifest)
	}
	if docs[2].Parent.NamedResource != b.Named() || docs[2].Parent.Path != "" {
		t.Errorf("doc[2] parent = %+v; want b / empty path", docs[2].Parent)
	}
	if docs[3].Parent.NamedResource != hr.Named() || docs[3].Parent.Path != "" {
		t.Errorf("doc[3] parent = %+v; want HelmRelease.helm.toolkit.fluxcd.io / empty path", docs[3].Parent)
	}
	if docs[4].Parent.NamedResource != single.Named() || docs[4].Parent.Path != "apps/a" {
		t.Errorf("doc[4] parent = %+v; want single / apps/a", docs[4].Parent)
	}
	if docs[5].Parent != (Parent{}) || manifest.DocIdentity(docs[5].Manifest).Name != "root" {
		t.Fatalf("ownerless identity or attribution lost: %+v", docs[5])
	}
	{
		got := documents(Snapshot{Manifests: manifests})
		assert.ErrorIf(t, !reflect.DeepEqual(docs, got), "%v", "documents must preserve the completed selection order")
	}
}

func TestDocuments_ProducerAfterSuppressedBatch(t *testing.T) {
	t.Parallel()
	failed := &manifest.Kustomization{Name: "failed", Namespace: "apps"}
	parent := &manifest.Kustomization{Name: "reporting", Namespace: "apps", Path: "./apps"}
	emitter := &manifest.ResourceSet{Name: "driver", Namespace: "apps"}
	producer := manifest.DiagnosticFor(emitter.Named(), emitter)
	first := map[string]any{"data": map[string]any{"value": "${FIRST}"}}
	second := map[string]any{"data": map[string]any{"value": "${SECOND}"}}
	metadata := map[int]map[int]selection.DocumentMetadata{
		1: {0: {Original: first}, 1: {Producer: &producer, Original: second}},
	}
	orig := Snapshot{
		Manifests: []manifest.DocumentBatch{
			{Parent: failed, Documents: []map[string]any{manifesttest.Document(&corev1.ConfigMap{})}},
			{Parent: parent, Documents: []map[string]any{
				manifesttest.Document(manifesttest.ConfigMap("", "first", nil)),
				manifesttest.Document(manifesttest.ConfigMap("", "second", nil)),
			}},
		},
		DocumentMetadata: metadata,
	}
	current := Snapshot{Unavailable: map[manifest.NamedResource]store.StatusInfo{
		failed.Named(): {Status: store.StatusFailed, Message: "current render failed"},
	}}
	retained := suppress(orig, current)
	assert.Equal(t, len(retained.Suppressed), 1)
	docs := documents(retained.Orig)
	assert.FatalIf(t, len(docs) != 2, "got %d documents, want 2", len(docs))
	assert.Diff(t, docs[0].Producer, manifest.DiagnosticFor(parent.Named(), parent))
	assert.Diff(t, docs[0].Original, first)
	assert.Diff(t, docs[1].Producer, producer)
	assert.Diff(t, docs[1].Original, second)
	assert.Diff(t, docs[1].Parent, Parent{NamedResource: parent.Named(), Path: "apps"})
	assert.Diff(t, orig.DocumentMetadata, metadata)
}
