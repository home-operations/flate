package loader

import (
	"testing"
	"testing/fstest"
	"time"

	corev1 "k8s.io/api/core/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_OwnUnreadableInput(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
			"owner.yaml": manifesttest.ManifestFile(
				&kustomizev1.Kustomization{
					Name:      "app",
					Namespace: "apps",
					Spec: kustomizev1.KustomizationSpec{
						Interval: metav1.Duration{Duration: time.Minute},
						Path:     "./app",
						PostBuild: &kustomizev1.PostBuild{
							SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "Secret", Name: "vars"}},
						},
					},
				},
			),
			"app/kustomization.yaml": {Data: []byte(manifesttest.Resources("secret.yaml"))},
			"app/secret.yaml": {
				Data: []byte(
					manifesttest.YAML(
						manifesttest.WithSOPS(
							&corev1.Secret{
								Name:      "vars",
								Namespace: "apps",
								StringData: map[string]string{
									"KEY": "ENC[AES256_GCM,data:YWJj,iv:ZGVm,tag:Z2hp,type:str]",
								},
							},
							map[string]any{"mac": "encrypted"},
						),
					),
				),
			},
		}},
	)
	l := New(st)
	l.SourceRoot = root

	configureSelection(t, l, selection.Request{
		Roots: []manifest.NamedResource{
			{Group: manifest.FluxKustomizeDomain, Kind: manifest.KindKustomization, Namespace: "apps", Name: "app"},
		},
	})
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	proposal, err := prepareSelection(
		t.Context(),
		t,
		l,
		selection.PrepareRequest{Changes: l.Options.Changes, Invocation: true},
	)
	assert.NoError(t, err)
	found := false
	for _, child := range proposal.Objects {
		if secret, ok := child.Obj.(*manifest.Secret); ok {
			found = true
			assert.Equal(t, secret.HasKeys(), true)
		}
	}
	assert.Equal(t, found, false)
	assert.Equal(t, len(st.Objects()), 0)
}
