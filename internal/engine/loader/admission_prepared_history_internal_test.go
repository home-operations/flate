package loader

import (
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"testing/fstest"
	"time"

	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_ParentPatchRemoval(t *testing.T) {
	t.Parallel()
	var stores [2]*store.Store
	var loaders [2]*Loader
	for side := range stores {
		root := t.TempDir()
		consumer := manifesttest.KustomizationFrom(
			"flux-system",
			"consumer",
			"./app",
			manifesttest.GitSource("flux-system", "flux-system"),
		)
		consumer.Spec.Interval.Duration = 10 * time.Minute
		consumer.Spec.Patches = []fluxpatch.Patch{
			{
				Target: &fluxpatch.Selector{Kind: helmv2.HelmReleaseKind, Name: "a"},
				Patch: manifesttest.JSONPatch(
					"add",
					"/metadata/annotations",
					map[string]string{"kustomize.toolkit.fluxcd.io/substitute": "disabled"},
				),
			},
		}
		consumer.Spec.PostBuild = manifesttest.SubstituteFrom("ConfigMap", "vars")
		release := testutil.HelmRelease("a", "apps", "./chart", manifest.BootstrapSourceID)
		release.Spec.Interval.Duration = 10 * time.Minute
		release.Spec.ReleaseName = "a"
		release.Spec.Values = manifesttest.JSON(map[string]string{"value": "${FLAG}"})
		files := fstest.MapFS{
			"flux/consumer.yaml": manifesttest.ManifestFile(consumer),
			"flux/vars.yaml": manifesttest.ManifestFile(
				manifesttest.ConfigMap("flux-system", "vars", map[string]string{"FLAG": "old"}),
			),
			"app/kustomization.yaml": {Data: []byte(manifesttest.Resources("hr.yaml"))},
			"chart/Chart.yaml":       {Data: []byte(manifesttest.ChartMetadata("demo", "1.0.0"))},
			"chart/values.yaml":      {Data: []byte(manifesttest.YAML(map[string]string{"value": "original"}))},
			"chart/payload.txt":      {Data: []byte("original")},
			"chart/templates/cm.yaml": {
				Data: []byte(
					manifesttest.YAML(
						manifesttest.ConfigMap(
							"apps",
							"{{ .Release.Name }}",
							map[string]string{
								"value":   "{{ .Values.value }}",
								"version": "{{ .Chart.Version }}",
								"file":    "{{ .Files.Get \"payload.txt\" }}",
							},
						),
					),
				),
			},
			"app/hr.yaml": manifesttest.ManifestFile(release),
		}
		if side == 1 {
			files["flux/vars.yaml"] = manifesttest.ManifestFile(
				manifesttest.ConfigMap("flux-system", "vars", map[string]string{"FLAG": "new"}),
			)
			files["flux/consumer.yaml"] = manifesttest.ManifestFile(&kustomizev1.Kustomization{
				Name:      "consumer",
				Namespace: "flux-system",
				Spec: kustomizev1.KustomizationSpec{
					Interval:  metav1.Duration{Duration: 10 * time.Minute},
					Path:      "./app",
					SourceRef: manifesttest.GitSource("flux-system", "flux-system"),
					PostBuild: &kustomizev1.PostBuild{
						SubstituteFrom: []kustomizev1.SubstituteReference{
							{Kind: "ConfigMap", Name: "vars"},
						},
					},
				},
			})
		}
		st := store.New()
		st.SetArtifact(
			manifest.BootstrapSourceID,
			&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, LocalRoot: root, FS: files},
		)
		l := New(st)
		l.SourceRoot = root
		configureSelection(t, l, selection.Request{Changed: true})

		_, err := l.Load(t.Context(), filepath.Join(root, "flux"), manifest.NamedResource{}, nil)
		assert.NoError(t, err)
		_, err = l.Load(t.Context(), filepath.Join(root, "app"), manifest.NamedResource{}, nil)
		assert.NoError(t, err)
		assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
		stores[side], loaders[side] = st, l
	}
	changes, err := change.Qualify(
		t.Context(),
		nil,
		change.SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	for side, l := range loaders {
		l.Options.Changes = changes
		proposal, err := prepareSelection(
			t.Context(),
			t,
			l,
			selection.PrepareRequest{Changes: l.Options.Changes, Invocation: true},
		)
		assert.NoError(t, err)
		id := (&manifest.Kustomization{Name: "consumer", Namespace: "flux-system"}).Named()
		assert.ErrorIf(
			t,
			!slices.ContainsFunc(proposal.Objects, func(child store.Child) bool { return child.Obj.Named() == id }),
			"side %d failed to hydrate changed parent",
			side,
		)
	}
}

func TestAdmission_HistoryOwnerDeclarationAndInputs(t *testing.T) {
	t.Parallel()
	for _, seeded := range []bool{false, true} {
		t.Run(strconv.FormatBool(seeded), func(t *testing.T) {
			t.Parallel()
			testAdmissionHistoryOwnerDeclarationAndInputsCase(
				t,
				&seeded,
			)
		},
		)
	}
}

func testAdmissionHistoryOwnerDeclarationAndInputsCase(
	t *testing.T,
	testCaseInput *bool,
) {
	t.Helper()

	root := t.TempDir()
	emitter := testutil.HelmRelease(
		"emitter",
		"apps",
		"./charts/demo",
		manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "charts"},
	)
	emitter.Spec.Values = manifesttest.JSON(map[string]string{"marker": "keep"})
	emitter.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: "ConfigMap", Name: "supplied"}}
	input := fstest.MapFS{
		"release.yaml": manifesttest.ManifestFile(emitter),
		"values.yaml": manifesttest.ManifestFile(
			manifesttest.ConfigMap("apps", "supplied", map[string]string{"values.yaml": "{}"}),
		),
	}
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input},
	)
	l := New(st)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: true})
	l.Options.Changes = detectChanges(t, []string{"removed/child.yaml"}, []string{"removed/child.yaml"})

	owner := testutil.HelmReleaseID("apps", "emitter")
	var historyOwners map[manifest.NamedResource][]manifest.SourceEvidence
	if *testCaseInput {
		historyOwners = map[manifest.NamedResource][]manifest.SourceEvidence{
			owner: {
				{
					Source: st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact).HistoryIdentity(),
					Path:   "input.yaml",
				},
			},
		}
	}
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	for range 2 {
		proposal, err := prepareSelection(
			t.Context(),
			t,
			l,
			selection.PrepareRequest{HistoryOwners: historyOwners, Changes: l.Options.Changes, Invocation: true},
		)
		assert.NoError(t, err)
		assert.Equal(t, slices.Contains(proposal.Needed, owner), (*testCaseInput))
		assert.Equal(t, slices.Contains(proposal.Selected, owner), false)
		assert.Equal(t, slices.Contains(proposal.Dirty, owner), false)
		inputID := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "supplied"}
		assert.Equal(t, slices.Contains(proposal.Needed, inputID), (*testCaseInput))
		found := false
		for i := range proposal.Objects {
			child := &proposal.Objects[i]
			if child.Obj.Named() == owner {
				declaration := child.Obj.(*manifest.HelmRelease)
				assert.Equal(t, declaration.Values["marker"], any("keep"))
				assert.Equal(t, len(declaration.ValuesFrom), 1)
				found = true
			}
		}
		assert.Equal(t, found, (*testCaseInput))
	}
}
