package orchestrator

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRender_RootSecretOverridesDeclaredOutput(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"kustomization.yaml",
		manifesttest.Resources("secret.yaml", "producer.yaml", "consumer.yaml"),
	)
	testutil.WriteManifests(
		t,
		root,
		"secret.yaml",
		&corev1.Secret{Name: "settings", Namespace: "apps", StringData: map[string]string{"VALUE": "repository"}},
	)
	producer2 := manifesttest.ExternalSecret("apps", "settings", "settings")
	assert.NoError(
		t,
		unstructured.SetNestedSlice(
			producer2.Object,
			[]any{map[string]any{"secretKey": "VALUE", "remoteRef": map[string]any{"key": "fixture"}}},
			"spec",
			"data",
		),
	)
	testutil.WriteFile(
		t,
		root,
		"producer.yaml",
		manifesttest.YAML(producer2),
	)
	testutil.WriteFile(
		t,
		root,
		"consumer.yaml",
		manifesttest.YAML(substitutionReader("consumer", "leaf", "Secret", "settings")),
	)
	testutil.WriteFile(t, root, "leaf/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"leaf/cm.yaml",
		manifesttest.ConfigMap("apps", "rendered", map[string]string{"value": "${VALUE}"}),
	)
	input := &manifest.Secret{Name: "settings", Namespace: "apps", StringData: map[string]any{"VALUE": "private-value"}}
	o := newSubstitutionOrchestrator(
		t,
		treeConfig{
			Path:     root,
			RepoRoot: root,
			Supply: []store.Declaration{
				{Doc: testutil.ObjectDocument(input), Obj: input, Role: store.SuppliedDeclaration},
			},
		},
	)
	assert.NoError(t, o.bootstrap(t.Context()))
	secret := input.Named()
	assert.FatalIf(
		t,
		o.store.GetObject(secret) != input && o.store.GetObject(secret).(manifest.Data).HasKeys() == false ||
			o.store.EmissionOwner(
				secret,
			) != (manifest.NamedResource{}),
		"%s",
		"root-owned Secret published before its producer",
	)

	record := o.index.Records[secret]
	before, ok := record.Declaration.(*manifest.Secret)
	assert.FatalIf(
		t,
		!ok || before.StringData["VALUE"] != "repository" || record.BuilderOwner != o.entryBinding.Producer,
		"root-owned Secret lost immutable entry evidence: %+v",
		record,
	)

	result, err := o.collectResult(t.Context(), o.run(t.Context()))
	t.Cleanup(result.Close)
	assert.NoError(t, err)
	assert.Equal(t, substitutionValue(t, result, testutil.KustomizationID("apps", "consumer")), "repository")
	after, ok := o.store.GetObject(secret).(*manifest.Secret)
	assert.FatalIf(t, !ok || after.StringData["VALUE"] != "repository",
		"runtime repository precedence lost: %+v", after)

	assert.Equal(t, o.store.EmissionOwner(secret), o.entryBinding.Producer)
	_, _, inventory := o.store.GetEmission(o.entryBinding.Producer)
	inventory.Children, inventory.Complete = nil, true
	o.store.RecordEmitted(o.entryBinding.Producer, &inventory, nil)
	inventory.Finish()
	o.store.DeleteObject(secret)
	facts := o.store.ReferenceFacts(secret, nil, manifest.NamedResource{})
	assert.FatalIf(t, facts.Data == nil, "%s", "repository data removed the invocation supplied snapshot")

	result1, err := facts.Data.Value("VALUE")
	supplied := result1.Value
	assert.NoError(t, err)
	assert.Equal(t, supplied, "private-value")
	assert.Equal(t, input.StringData["VALUE"], "private-value")
}

func TestRender_SuppliedObjectsPreserveRequiredChartFailure(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		references    []kustomizev1.SubstituteReference
		sources       []store.Declaration
		missingSecret string
	}{
		{
			name:       "unrelated supplied Secret",
			references: []kustomizev1.SubstituteReference{{Kind: manifest.KindSecret, Name: "absent"}},
			sources: []store.Declaration{
				{
					Doc: testutil.ObjectDocument(&manifest.Secret{
						Name:       "missing",
						Namespace:  "flux-system",
						StringData: map[string]any{"OTHER": "unrelated"},
					}), Role: store.SuppliedDeclaration, Obj: &manifest.Secret{
						Name:       "missing",
						Namespace:  "flux-system",
						StringData: map[string]any{"OTHER": "unrelated"},
					},
					InputPath: "ci.yaml",
				},
			},
			missingSecret: "absent",
		},
		{
			name:       "same name in another namespace",
			references: []kustomizev1.SubstituteReference{{Kind: manifest.KindSecret, Name: "missing"}},
			sources: []store.Declaration{
				{
					Doc: testutil.ObjectDocument(&manifest.Secret{
						Name:       "missing",
						Namespace:  "elsewhere",
						StringData: map[string]any{"OTHER": "unrelated"},
					}), Role: store.SuppliedDeclaration, Obj: &manifest.Secret{
						Name:       "missing",
						Namespace:  "elsewhere",
						StringData: map[string]any{"OTHER": "unrelated"},
					},
					InputPath: "ci.yaml",
				},
			},
			missingSecret: "missing",
		},
		{
			name: "supplied and missing references",
			references: []kustomizev1.SubstituteReference{
				{Kind: manifest.KindSecret, Name: "given"},
				{Kind: manifest.KindSecret, Name: "missing"},
			},
			sources: []store.Declaration{
				{
					Doc: testutil.ObjectDocument(&manifest.Secret{
						Name:       "given",
						Namespace:  "flux-system",
						StringData: map[string]any{"OTHER": "unrelated"},
					}), Role: store.SuppliedDeclaration, Obj: &manifest.Secret{
						Name:       "given",
						Namespace:  "flux-system",
						StringData: map[string]any{"OTHER": "unrelated"},
					},
					InputPath: "ci.yaml",
				},
			},
			missingSecret: "missing",
		},
		{
			name:       "only supplied reference",
			references: []kustomizev1.SubstituteReference{{Kind: manifest.KindSecret, Name: "missing"}},
			sources: []store.Declaration{
				{
					Doc: testutil.ObjectDocument(&manifest.Secret{
						Name:       "missing",
						Namespace:  "flux-system",
						StringData: map[string]any{"OTHER": "unrelated"},
					}), Role: store.SuppliedDeclaration, Obj: &manifest.Secret{
						Name:       "missing",
						Namespace:  "flux-system",
						StringData: map[string]any{"OTHER": "unrelated"},
					},
					InputPath: "ci.yaml",
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			source := manifesttest.GitRepository("flux-system", "flux-system", "https://example.test/cluster.git")
			ownerInput := manifesttest.KustomizationFrom(
				source.Namespace,
				"apps",
				"./apps",
				manifesttest.GitSource(source.Namespace, source.Name),
			)
			ownerInput.Spec.PostBuild = &kustomizev1.PostBuild{
				Substitute:     map[string]string{"KEEP": "ok"},
				SubstituteFrom: tt.references,
			}
			testutil.WriteManifests(t, dir, "flux/apps.yaml", source, ownerInput)

			testutil.WriteFile(
				t,
				dir,
				"apps/kustomization.yaml",
				manifesttest.YAML(
					types.Kustomization{
						APIVersion: types.KustomizationVersion,
						Kind:       types.KustomizationKind,
						Resources:  []string{"./hr.yaml"},
					},
				),
			)
			release := testutil.HelmRelease("demo", "apps", "charts/req", manifest.BootstrapSourceID)
			release.Spec.Interval.Duration = 10 * time.Minute
			release.Spec.Values = manifesttest.JSON(map[string]string{"greeting": "${MISSING}"})
			testutil.WriteManifests(t, dir, "apps/hr.yaml", release)
			testutil.WriteFile(t, dir, "kustomization.yaml", manifesttest.Resources("flux/apps.yaml"))
			testutil.WriteFile(t, dir, "charts/req/Chart.yaml", manifesttest.ChartMetadata("req", "0.1.0"))
			testutil.WriteFile(
				t,
				dir,
				"charts/req/templates/cm.yaml",
				manifesttest.YAML(
					manifesttest.ConfigMap(
						"",
						"{{ .Release.Name }}-cm",
						map[string]string{"g": "{{ required \"greeting is required\" .Values.greeting }}"},
					),
				),
			)

			renderedSingleton1, err := renderTreesForTest(t.Context(), t,
				[]Tree{{
					Path: dir, RepoRoot: dir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
					SelfURLs: []string{"https://example.test/cluster.git"},
				}},
				Config{
					CacheDir: t.TempDir(), Concurrency: 2,
					Supply: tt.sources,
				},
			)
			assert.FatalIf(t, len(renderedSingleton1) != 1, "missing render: %v", err)
			res := renderedSingleton1[0].Result
			{
				_, ok := errors.AsType[*selection.FailuresError](err)
				assert.ErrorIf(t, !ok, "expected reconcile failure, got %v", err)
			}
			assert.FatalIf(t, res == nil, "%v", "missing render result")
			demo := testutil.HelmReleaseID("apps", "demo")
			if tt.missingSecret == "" {
				{
					info, failed := res.Failed[demo]
					assert.ErrorIf(t, !failed ||
						!strings.Contains(
							info.Message,
							"greeting is required",
						), "required chart value failure lost: %+v", info)
				}
			} else {
				consumer := testutil.KustomizationID("flux-system", "apps")
				target := manifest.NamedResource{
					Kind:      manifest.KindSecret,
					Namespace: consumer.Namespace,
					Name:      tt.missingSecret,
				}
				assert.ErrorIf(
					t,
					!slices.Contains(res.Blocked[consumer], target),
					"missing required reference admitted: %+v",
					res,
				)
			}
			{
				docs := outputByParent(res.Manifests)[demo]
				assert.ErrorIf(t, len(docs) != 0, "failed input published chart output: %v", docs)
			}
			for _, warning := range res.Warnings {
				assert.ErrorIf(
					t,
					warning.Category == manifest.WarnUnresolvedSubstitution,
					"failed input reported successful substitution: %+v",
					warning,
				)
			}
		})
	}
}
