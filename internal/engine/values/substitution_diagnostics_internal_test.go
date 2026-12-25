package values

import (
	"errors"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestExpandPostBuildSubstituteReference_CapturedFailure(t *testing.T) {
	t.Parallel()
	owner := manifest.NamedResource{
		Group:     fluxopv1.GroupVersion.Group,
		Kind:      fluxopv1.FluxInstanceKind,
		Namespace: "flux-system",
		Name:      "sync",
	}
	entry := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "clusters/test", owner).WithNamespace("sources").(*manifest.Kustomization)
	entry.PostBuild = &kustomizev1.PostBuild{SubstituteFrom: []kustomizev1.SubstituteReference{
		{Kind: "Unsupported", Name: "ignored"},
		{Kind: manifest.KindConfigMap, Name: "missing"},
		{Kind: manifest.KindConfigMap, Name: "optional", Optional: true},
		{Kind: manifest.KindSecret, Name: "unreadable"},
	}, Substitute: map[string]string{"INLINE": "retained"}}
	before := entry.Clone()
	inputs := resolveInputsForTest(entry, NewStoreProvider(store.New(), manifest.NamedResource{}), testPermissions(nil))
	err := ExpandPostBuildSubstituteReference(entry, inputs)
	assert.Equal(t, err, inputs[0].Err())
	assert.Equal(t, errors.Is(err, manifest.ErrObjectNotFound), true)
	assert.Equal(t, errors.Is(err, manifest.ErrFlux), true)
	assert.Equal(t, manifest.Equal(entry, before), true)
	assert.Equal(
		t,
		inputs[0].ID(),
		manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "sources", Name: "missing"},
	)
}

func TestResolve_DiagnosticsAcceptedOnce(t *testing.T) {
	t.Parallel()
	const cipher = "ENC[AES256_GCM,data:x,iv:y,tag:z,type:str]"
	input := &manifest.Secret{
		Name:       "input",
		Namespace:  "apps",
		Data:       nil,
		StringData: map[string]any{"ZULU": cipher, "ALPHA": cipher},
	}
	provider := &sliceProvider{Secrets: []*manifest.Secret{input}}
	imports := []kustomizev1.SubstituteReference{
		{Kind: manifest.KindSecret, Name: input.Name},
		{Kind: manifest.KindSecret, Name: input.Name, Optional: true},
	}
	refs := []manifest.ValuesReference{
		{Kind: manifest.KindSecret, Name: input.Name, ValuesKey: "ZULU", TargetPath: "first"},
		{Kind: manifest.KindSecret, Name: input.Name, ValuesKey: "ZULU", TargetPath: "second", Optional: true},
		{Kind: manifest.KindSecret, Name: input.Name, ValuesKey: "ALPHA"},
	}
	first := &manifest.HelmRelease{Name: "first", Namespace: "apps", ValuesFrom: refs}
	second := &manifest.HelmRelease{Name: "second", Namespace: "apps", ValuesFrom: refs[:1]}
	consumers := []manifest.BaseManifest{
		second,
		&manifest.Kustomization{Name: "with-missing", Namespace: "apps", PostBuild: &kustomizev1.PostBuild{
			SubstituteFrom: append([]kustomizev1.SubstituteReference{
				{Kind: manifest.KindSecret, Name: "missing"},
			}, imports...),
		}},
		first,
		&manifest.Kustomization{Name: "other", Namespace: "apps", PostBuild: &kustomizev1.PostBuild{
			SubstituteFrom: imports,
		}},
	}
	st := store.New()
	for _, consumer := range consumers {
		st.AddObject(consumer)
		results := resolveInputsForTest(consumer, provider, testPermissions{manifest.KindSecret})
		for range 2 {
			previous := st.Warnings()
			var reads store.ReadSet
			reads.Init(st, consumer.Named(), nil)
			t.Cleanup(reads.Retire)
			for i := range results {
				results[i].ReportWarnings(&reads)
				results[i].ReportWarnings(&reads)
			}
			assert.Diff(t, st.Warnings(), previous)
			reads.Accept(store.AssessmentReconciled)
		}
	}
	const prefix = "valuesFrom Secret/apps/input omitted from offline render: "
	const suffix = " is SOPS-encrypted and unreadable; supply a readable document"
	assert.Diff(t, st.Warnings(), []manifest.Warning{
		{
			Resource: first.Named(),
			Subject:  manifest.DiagnosticFor(first.Named(), first),
			Category: manifest.WarnOmittedValues,
			Message:  prefix + `key "ALPHA"` + suffix,
			Count:    1,
		},
		{
			Resource: first.Named(),
			Subject:  manifest.DiagnosticFor(first.Named(), first),
			Category: manifest.WarnOmittedValues,
			Message:  prefix + `key "ZULU"` + suffix,
			Count:    1,
		},
		{
			Resource: second.Named(),
			Subject:  manifest.DiagnosticFor(second.Named(), second),
			Category: manifest.WarnOmittedValues,
			Message:  prefix + `key "ZULU"` + suffix,
			Count:    1,
		},
		{
			Category: manifest.WarnUnresolvedSubstitution,
			Message: "substituteFrom Secret \"missing\" could not be read offline; its variables are unavailable, " +
				"so their ${VAR} references may remain unsubstituted or resolve to defaults or empty values",
			Count: 1,
		},
		{
			Category: manifest.WarnUnresolvedSubstitution,
			Message:  "substituteFrom Secret/apps/input has unreadable variables: ALPHA, ZULU; supply a readable document",
			Count:    2,
		},
	})
}
