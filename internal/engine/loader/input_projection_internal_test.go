package loader

import (
	"maps"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestFinalizeIndex_EffectiveInputContent(t *testing.T) {
	t.Parallel()
	for _, tc := range effectiveInputCases() {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var previous any
			for side := range 2 {
				root := t.TempDir()
				files := new(tc).files(side)
				st := store.New()
				st.SetArtifact(
					manifest.BootstrapSourceID,
					&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files},
				)
				l := New(st)
				l.SourceRoot = root
				configureSelection(t, l, selection.Request{Changed: true})
				l.Options.Changes = detectChanges(t, []string{"flux/settings.yaml"}, []string{"flux/settings.yaml"})

				_, err := l.Load(t.Context(), filepath.Join(root, "flux"), manifest.NamedResource{}, nil)
				assert.NoError(t, err)
				assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
				id := manifest.NamedResource{
					Group:     manifest.FluxKustomizeDomain,
					Kind:      manifest.KindKustomization,
					Namespace: "apps",
					Name:      "reader",
				}
				got, known := l.InputContent[id]
				assert.Equal(t, known, tc.known)
				if side == 1 && tc.known {
					assert.Equal(t, manifest.ValueEqual(previous, got.Content), tc.same)
				}
				if known {
					previous = got.Content
				}
			}
		})
	}
}

type effectiveInputCase struct {
	name, expression, operand, patch string
	packageBody                      *types.Kustomization
	postbuild                        kustomizev1.PostBuild
	known, same, unreadable          bool
}

func effectiveInputCases() []effectiveInputCase {
	patch := manifesttest.JSONPatch("replace", "/data/value", "${CHANGED}")
	escaped := strings.Replace(patch, "$", `\u0024`, 1)
	return []effectiveInputCase{
		{name: "unused", expression: "${OTHER}", known: true, same: true},
		{
			name:       "unsupported reference",
			expression: "${OTHER}",
			known:      true,
			same:       true,
			postbuild: kustomizev1.PostBuild{
				SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "Deployment", Name: "ignored"}},
			},
		},
		{name: "used", expression: "${CHANGED}", known: true},
		{name: "unreadable keys", expression: "${NAME:=fallback}", unreadable: true},
		{
			name: "Flux patch", expression: "${OTHER}", known: true,
			patch: patch,
		},
		{
			name: "escaped Flux patch", expression: "${OTHER}", known: true,
			patch: escaped,
		},
		{
			name: "malformed inline patch", expression: "${OTHER}",
			packageBody: &types.Kustomization{Patches: []types.Patch{{Patch: "[invalid"}}},
		},
		{
			name: "malformed patch file", expression: "${OTHER}",
			packageBody: &types.Kustomization{Patches: []types.Patch{{Path: "x.txt"}}}, operand: "[invalid",
		},
		{
			name:       "escaped inline JSON patch",
			expression: "${OTHER}",
			known:      true,
			packageBody: &types.Kustomization{
				Patches: []types.Patch{{Target: &types.Selector{Kind: "ConfigMap", Name: "payload"}, Patch: escaped}},
			},
		},
		{
			name:       "escaped JSON patch file",
			expression: "${OTHER}",
			known:      true,
			packageBody: &types.Kustomization{
				Patches: []types.Patch{{Target: &types.Selector{Kind: "ConfigMap", Name: "payload"}, Path: "x.txt"}},
			},
			operand: escaped,
		},
		{name: "unproved Flux transform", expression: "${OTHER}"},
		{
			name:       "inline precedence",
			expression: "${CHANGED}",
			postbuild:  kustomizev1.PostBuild{Substitute: map[string]string{"CHANGED": "fixed"}},
			known:      true,
			same:       true,
		},
		{name: "activation", expression: "${MISSING:=fallback}", known: true},
		{
			name:       "Always activation",
			expression: "${MISSING:=fallback}",
			postbuild: kustomizev1.PostBuild{
				SubstituteStrategy: kustomizev1.SubstituteStrategyAlways,
			},
			known: true,
			same:  true,
		},
		{name: "invalid syntax", expression: "${ARR[@]}"},
		{name: "invalid names", expression: "${OTHER}"},
		{name: "missing provider", expression: "${OTHER}"},
		{name: "unproved transform", expression: "${OTHER}"},
		{
			name:       "ConfigMap files",
			expression: "${OTHER}",
			operand:    "${CHANGED}",
			packageBody: &types.Kustomization{
				ConfigMapGenerator: []types.ConfigMapArgs{{Name: "generated", FileSources: []string{"x.txt"}}},
			},
		},
		{
			name:       "ConfigMap envs",
			expression: "${OTHER}",
			operand:    "VALUE=${CHANGED}\n",
			packageBody: &types.Kustomization{
				ConfigMapGenerator: []types.ConfigMapArgs{{Name: "generated", EnvSources: []string{"x.txt"}}},
			},
		},
		{
			name:       "Secret files",
			expression: "${OTHER}",
			operand:    "${CHANGED}",
			packageBody: &types.Kustomization{
				SecretGenerator: []types.SecretArgs{{Name: "generated", FileSources: []string{"x.txt"}}},
			},
		},
		{
			name:       "Secret envs",
			expression: "${OTHER}",
			operand:    "VALUE=${CHANGED}\n",
			packageBody: &types.Kustomization{
				SecretGenerator: []types.SecretArgs{{Name: "generated", EnvSources: []string{"x.txt"}}},
			},
		},
		{
			name:       "generator literal",
			expression: "${OTHER}",
			known:      true,
			packageBody: &types.Kustomization{
				ConfigMapGenerator: []types.ConfigMapArgs{
					{Name: "generated", LiteralSources: []string{"value=${CHANGED}"}},
				},
			},
		},
		{
			name: "replacements", expression: "prefix{CHANGED}",
			packageBody: &types.Kustomization{Replacements: []types.ReplacementField{{
				Source: &types.SourceSelector{Kind: manifest.KindConfigMap, Name: "payload", FieldPath: "data.prefix"},
				Targets: []*types.TargetSelector{{
					Select:     &types.Selector{Kind: manifest.KindConfigMap, Name: "payload"},
					FieldPaths: []string{"metadata.annotations.value"}, Options: &types.FieldOptions{Delimiter: "{"},
				}},
			}}},
		},
		{
			name: "vars", expression: "$(DOLLAR){CHANGED}",
			//nolint:staticcheck // Kustomize still accepts this input in existing repositories.
			packageBody: &types.Kustomization{Vars: []types.Var{
				{
					Name: "DOLLAR",
					ObjRef: types.Target{
						APIVersion: corev1.SchemeGroupVersion.String(),
						Kind:       manifest.KindConfigMap,
						Name:       "payload",
					},
					FieldRef: types.FieldSelector{FieldPath: "data.prefix"},
				},
			}},
		},
	}
}

func (c *effectiveInputCase) files(side int) fstest.MapFS {
	tc := *c
	value := []string{"old", "new"}[side]
	data := map[string]string{"CHANGED": value, "OTHER": "same"}
	if (tc.name == "activation" || tc.name == "Always activation") && side == 0 {
		data = nil
	}
	if tc.name == "invalid names" {
		data = map[string]string{"bad-name": "invalid", "OTHER": "same"}
	}
	settings := manifesttest.ConfigMap("apps", "settings", data)
	file := manifesttest.ManifestFile(settings)
	name := "payload"
	if tc.unreadable {
		doc := manifesttest.Document(settings)
		doc["data"] = "ENC[AES256_GCM,data:" + value + ",iv:x,tag:y,type:str]"
		file = manifesttest.ManifestFile(&unstructured.Unstructured{Object: doc})
		name = tc.expression
	}
	var builder types.Kustomization
	if tc.packageBody != nil {
		builder = *tc.packageBody
	}
	builder.Resources = []string{"payload.yaml"}
	if tc.name == "unproved transform" {
		builder.NamePrefix = "projected-"
	}
	postbuild := tc.postbuild
	postbuild.SubstituteFrom = append(
		[]kustomizev1.SubstituteReference{{Kind: manifest.KindConfigMap, Name: "settings"}},
		postbuild.SubstituteFrom...)
	reader := &kustomizev1.Kustomization{
		Name:      "reader",
		Namespace: "apps",
		Spec:      kustomizev1.KustomizationSpec{Path: "./app", PostBuild: &postbuild},
	}
	if tc.patch != "" {
		reader.Spec.Patches = []fluxpatch.Patch{
			{Target: &fluxpatch.Selector{Kind: manifest.KindConfigMap, Name: "payload"}, Patch: tc.patch},
		}
	}
	if tc.name == "unproved Flux transform" {
		reader.Spec.NamePrefix = "projected-"
	}
	files := fstest.MapFS{
		"flux/reader.yaml":       manifesttest.ManifestFile(reader),
		"flux/settings.yaml":     file,
		"app/kustomization.yaml": {Data: []byte(manifesttest.YAML(builder))},
		"app/payload.yaml": manifesttest.ManifestFile(
			&corev1.ConfigMap{
				Name:        name,
				Namespace:   "apps",
				Annotations: map[string]string{"value": tc.expression},
				Data:        map[string]string{"value": tc.expression, "prefix": "$"},
			},
		),
		"app/x.txt": {Data: []byte(tc.operand)},
	}
	if tc.name == "missing provider" {
		delete(files, "flux/settings.yaml")
	}
	return files
}

func TestFinalizeIndex_InputProjectionLifetime(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	reader := manifest.NamedResource{
		Group: manifest.FluxKustomizeDomain, Kind: manifest.KindKustomization, Namespace: "apps", Name: "reader",
	}
	provider := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "settings"}
	owner := manifesttest.Kustomization("apps", "reader", "./app")
	owner.Spec.PostBuild = manifesttest.SubstituteFrom("ConfigMap", "settings")
	files := fstest.MapFS{
		"flux/reader.yaml": manifesttest.ManifestFile(owner),
		"flux/settings.yaml": manifesttest.ManifestFile(
			manifesttest.ConfigMap("apps", "settings", map[string]string{"VALUE": "old"}),
		),
		"app/kustomization.yaml": {Data: []byte(manifesttest.Resources("cm.yaml"))},
		"app/cm.yaml": manifesttest.ManifestFile(
			manifesttest.ConfigMap("", "output", map[string]string{"value": "${VALUE}"}),
		),
	}
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files},
	)
	l := New(st)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: true})
	_, err := l.Load(t.Context(), filepath.Join(root, "flux"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	borrowed := l.InputContent
	first, known := borrowed[reader]
	assert.Equal(t, known, true)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	assert.Equal(t, l.InputContent[reader].Inputs[provider], first.Inputs[provider])
	files = maps.Clone(files)
	files["flux/settings.yaml"] = manifesttest.ManifestFile(
		manifesttest.ConfigMap("apps", "settings", map[string]string{"VALUE": "new"}),
	)
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files},
	)
	_, err = l.Load(t.Context(), filepath.Join(root, "flux"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	second, known := l.InputContent[reader]
	assert.Equal(t, known, true)
	assert.Equal(t, manifest.ValueEqual(first.Content, second.Content), false)
	valueResult, err := first.Inputs[provider].Value("VALUE")
	value, present := valueResult.Value, valueResult.Found
	assert.NoError(t, err)
	assert.Equal(t, present, true)
	assert.Equal(t, value, "old")
	assert.Equal(t, borrowed[reader].Inputs[provider], first.Inputs[provider])
	files = maps.Clone(files)
	files["flux/reader.yaml"] = manifesttest.ManifestFile(manifesttest.Kustomization("apps", "reader", "./app"))
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files},
	)
	_, err = l.Load(t.Context(), filepath.Join(root, "flux"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	_, known = l.InputContent[reader]
	assert.Equal(t, known, false)
	assert.Equal(t, len(borrowed), 1)
	l.Retire()
	assert.Equal(t, len(l.InputContent), 0)
	assert.Equal(t, len(borrowed), 1)
}
