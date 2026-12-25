package manifest

import (
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	fluxmeta "github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestParseResourceSetInputProvider_PreservesEmptyNamespace(t *testing.T) {
	t.Parallel()
	doc := manifesttest.Document(
		&fluxopv1.ResourceSetInputProvider{
			Name: "apps",
			Spec: fluxopv1.ResourceSetInputProviderSpec{Type: fluxopv1.InputProviderStatic},
		},
	)
	rsip, err := parseResourceSetInputProvider(doc)
	assert.FatalIf(t, err != nil, "parseResourceSetInputProvider: %v", err)
	if rsip.Namespace != "" {
		t.Errorf("namespace=%q want empty before loader inheritance/defaulting", rsip.Namespace)
	}
}

func TestParseExternalArtifact(t *testing.T) {
	t.Parallel()
	doc := manifesttest.Document(
		&sourcev1.ExternalArtifact{
			Name:      "pulled-tarball",
			Namespace: "apps",
			Spec: sourcev1.ExternalArtifactSpec{
				SourceRef: &fluxmeta.NamespacedObjectKindReference{
					APIVersion: "image.toolkit.fluxcd.io/v1beta2",
					Kind:       "ImageUpdateAutomation",
					Name:       "app-image",
					Namespace:  "apps",
				},
			},
		},
	)
	ea, err := parseExternalArtifact(doc)
	assert.FatalIf(t, err != nil, "parseExternalArtifact: %v", err)
	assert.ErrorIf(t, ea.Name != "pulled-tarball" || ea.Namespace != "apps", "identity: %+v", ea)
	if ea.SourceRef == nil || ea.SourceRef.Kind != "ImageUpdateAutomation" {
		t.Errorf("sourceRef: %+v", ea.SourceRef)
	}
}
