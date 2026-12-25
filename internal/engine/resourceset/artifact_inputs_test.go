package resourceset_test

import (
	"testing"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	corev1 "k8s.io/api/core/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/resourceset"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestArtifactInputs_MembershipChanges(t *testing.T) {
	t.Parallel()
	s := store.New()
	p := &manifest.ResourceSetInputProvider{
		Name: "provider", Namespace: "apps", Type: fluxopv1.InputProviderExternalArtifact,
		Selectors: []fluxopv1.ExternalArtifactSelector{
			{Name: "api", Namespace: "*"},
			{Name: "api"},
			{
				MatchLabels:       map[string]string{"app": "yes"},
				NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"environment": "prod"}},
			},
		},
		Filter:        &fluxopv1.ResourceSetInputFilter{Limit: 2},
		DefaultValues: fluxopv1.ResourceSetInput{"value": manifesttest.JSON("default"), "empty": nil},
	}
	ns, err := manifest.ParseDoc(
		manifesttest.Document(&corev1.Namespace{Labels: map[string]string{"environment": "prod"}, Name: "edge"}),
		manifest.ParseDocOptions{},
	)
	assert.NoError(t, err)
	s.AddObject(ns.Object, ns.Document)
	s.AddObject(&manifest.ExternalArtifact{Name: "skipped", Namespace: "dev", Labels: map[string]string{"app": "yes"}})
	var reads store.ReadSet
	reader := (&manifest.ResourceSet{Name: "reader", Namespace: "apps"}).Named()
	reads.Init(s, reader, nil)
	empty, err := resourceset.ArtifactInputs(p, &reads)
	assert.NoError(t, err)
	assert.Equal(t, len(empty), 0)
	reads.Accept(store.AssessmentReconciled)
	a := &manifest.ExternalArtifact{
		Name:      "api",
		Namespace: "apps",
		Labels:    map[string]string{"id": "wrong", "value": "label"},
		ExportedInputs: map[string]*apiextensionsv1.JSON{
			"value":  manifesttest.JSON("export"),
			"nested": manifesttest.JSON(map[string]bool{"data": true}),
		},
	}
	s.AddObject(a, map[string]any{"status": map[string]any{"artifact": map[string]any{"revision": "published"}}})
	assert.Equal(t, reads.Valid(), false)
	reads.Retire()
	s.AddObject(&manifest.ExternalArtifact{Name: "api", Namespace: "zzz"})
	s.AddObject(&manifest.ExternalArtifact{Name: "app", Namespace: "edge", Labels: map[string]string{"app": "yes"}})
	reads.Init(s, reader, nil)
	defer reads.Retire()
	inputs, err := resourceset.ArtifactInputs(p, &reads)
	assert.NoError(t, err)
	assert.Diff(t, inputs, []map[string]any{
		{
			"empty":     nil,
			"name":      "api",
			"namespace": "apps",
			"id":        "237437726",
			"value":     "label",
			"nested":    map[string]any{"data": true},
			"revision":  "published",
		},
		{"empty": nil, "name": "app", "namespace": "edge", "id": "226362118", "app": "yes", "value": "default"},
	})
	reads.Accept(store.AssessmentReconciled)
	s.SetArtifact(a.Named(), &store.SourceArtifact{Revision: "generated"})
	assert.Equal(t, reads.Valid(), false)
}
