package orchestrator

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/selection"
	enginesource "github.com/home-operations/flate/internal/engine/source"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_ChangedOnlySharedDeclarationWork(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		builder bool
	}{
		{name: "joryirving"},
		{name: "jfroy-nextflux", builder: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			child := &kustomizev1.Kustomization{
				Name:      "child",
				Namespace: "",
				Spec: kustomizev1.KustomizationSpec{
					Interval:  metav1.Duration{Duration: time.Hour},
					Path:      "./shared",
					SourceRef: manifesttest.GitSource("flux-system", "flux-system"),
				},
			}
			sharedRelease := &helmv2.HelmRelease{
				Name: "whisper",
				Spec: helmv2.HelmReleaseSpec{
					Interval: metav1.Duration{Duration: time.Hour},
					ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.HelmChartKind, Name: "demo"},
					Values: manifesttest.JSON(
						map[string]string{"revision": "before", "marker": "${MARKER:=raw}"},
					),
				},
			}
			files := map[string]string{
				"entry/ks.yaml": manifesttest.YAML(
					&kustomizev1.Kustomization{
						Namespace: "flux-system",
						Name:      "parent",
						Spec: kustomizev1.KustomizationSpec{
							Path:      "./apps",
							SourceRef: manifesttest.GitSource("", "flux-system"),
							Interval:  metav1.Duration{Duration: time.Hour},
							PostBuild: &kustomizev1.PostBuild{
								SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "ConfigMap", Name: "vars"}},
							},
							Patches: []fluxpatch.Patch{
								{
									Target: &fluxpatch.Selector{Kind: kustomizev1.KustomizationKind},
									Patch: manifesttest.MergePatch(
										&kustomizev1.Kustomization{
											Name: "unused",
											Spec: kustomizev1.KustomizationSpec{
												PostBuild: &kustomizev1.PostBuild{
													Substitute: map[string]string{"MARKER": "accepted"},
												},
											},
										},
									),
								},
							},
						},
					},
				),

				"entry/vars.yaml": manifesttest.YAML(
					manifesttest.ConfigMap("flux-system", "vars", map[string]string{"CLUSTER": "accepted"}),
				),
				"apps/kustomization.yaml": manifesttest.Resources("llm"),
				"apps/llm/kustomization.yaml": manifesttest.YAML(
					types.Kustomization{
						Namespace:    "llm",
						Components:   []string{"../../components/namespace"},
						Replacements: []types.ReplacementField{{Path: "../../components/replacements/ks.yaml"}},
						Resources:    []string{"child.yaml"},
					},
				),
				"components/namespace/kustomization.yaml": manifesttest.YAML(
					types.Kustomization{
						APIVersion: types.ComponentVersion,
						Kind:       types.ComponentKind,
						Resources:  []string{"namespace.yaml"},
					},
				),
				"components/namespace/namespace.yaml": manifesttest.YAML(&corev1.Namespace{Name: "placeholder"}),
				"components/replacements/ks.yaml": manifesttest.YAML([]types.Replacement{{
					Source: &types.SourceSelector{Kind: "Namespace", FieldPath: "metadata.name"},
					Targets: []*types.TargetSelector{
						{
							Select: &types.Selector{
								Kind:  kustomizev1.KustomizationKind,
								Group: kustomizev1.GroupVersion.Group,
							},
							FieldPaths: []string{"spec.targetNamespace"},
							Options:    &types.FieldOptions{Create: true},
						},
					},
				}}),
				"shared/release.yaml":       manifesttest.YAML(sharedRelease),
				"apps/llm/child.yaml":       manifesttest.YAML(child),
				"shared/kustomization.yaml": manifesttest.Resources("release.yaml", "chart.yaml"),
				"shared/chart.yaml": manifesttest.YAML(
					&sourcev1.HelmChart{
						Name: "demo",
						Spec: sourcev1.HelmChartSpec{
							Interval: metav1.Duration{Duration: time.Hour},
							Chart:    "charts/demo",
							SourceRef: sourcev1.LocalHelmChartSourceReference{
								Kind: sourcev1.GitRepositoryKind,
								Name: "flux-system",
							},
						},
					},
				),
				"entry/source.yaml": manifesttest.YAML(
					manifesttest.GitRepository("llm", "flux-system", "https://example.test/shared"),
				),
				"charts/demo/Chart.yaml": manifesttest.ChartMetadata("demo", "1.0.0"),
				"charts/demo/templates/cm.yaml": manifesttest.YAML(
					manifesttest.ConfigMap("llm", "release", map[string]string{
						"revision": "{{ .Values.revision }}", "marker": "{{ .Values.marker }}",
					}),
				),
			}
			files["entry/applier.yaml"] = manifesttest.YAML(
				&helmv2.HelmRelease{
					Name:      "bootstrap",
					Namespace: "flux-system",
					Spec: helmv2.HelmReleaseSpec{
						Interval: metav1.Duration{Duration: time.Hour},
						Chart: &helmv2.HelmChartTemplate{
							Spec: helmv2.HelmChartTemplateSpec{
								Chart: "charts/bootstrap",
								SourceRef: &helmv2.CrossNamespaceObjectReference{
									Kind:      sourcev1.GitRepositoryKind,
									Name:      "flux-system",
									Namespace: "flux-system",
								},
							},
						},
					},
				},
			)
			files["charts/bootstrap/Chart.yaml"] = manifesttest.ChartMetadata("bootstrap", "1.0.0")
			instance := &fluxopv1.FluxInstance{
				Name:        "flux",
				Namespace:   "flux-system",
				Annotations: map[string]string{"revision": "before"},
				Spec: fluxopv1.FluxInstanceSpec{
					Sync: &fluxopv1.Sync{
						Name: "flux-system",
						Kind: sourcev1.GitRepositoryKind,
						URL:  "https://example.test/shared",
						Path: "./entry",
					},
				},
			}
			files["charts/bootstrap/templates/instance.yaml"] = manifesttest.YAML(instance)
			if tc.builder {
				delete(files, "charts/bootstrap/Chart.yaml")
				delete(files, "charts/bootstrap/templates/instance.yaml")
				files["entry/applier.yaml"] = manifesttest.YAML(
					&kustomizev1.Kustomization{
						Name:      "sync",
						Namespace: "flux-system",
						Spec: kustomizev1.KustomizationSpec{
							Interval:  metav1.Duration{Duration: time.Hour},
							Path:      "./entry",
							SourceRef: manifesttest.GitSource("", "flux-system"),
						},
					},
				)
				files["entry/kustomization.yaml"] = manifesttest.Resources(
					"ks.yaml",
					"source.yaml",
					"vars.yaml",
					"applier.yaml",
				)
			}
			if !tc.builder {
				files["entry/bootstrap/release.yaml"] = files["entry/applier.yaml"]
				files["entry/bootstrap/kustomization.yaml"] = manifesttest.Resources("release.yaml")
				files["entry/applier.yaml"] = manifesttest.YAML(
					&kustomizev1.Kustomization{
						Name:      "bootstrap",
						Namespace: "flux-system",
						Spec: kustomizev1.KustomizationSpec{
							Interval:  metav1.Duration{Duration: time.Hour},
							Path:      "./entry/bootstrap",
							SourceRef: manifesttest.GitSource("", "flux-system"),
						},
					},
				)
				delete(files, "apps/kustomization.yaml")
			}
			roots := [2]string{testutil.WriteTree(t, files), ""}
			sharedRelease.Spec.Values = manifesttest.JSON(
				map[string]string{"revision": "after", "marker": "${MARKER:=raw}"},
			)
			files["shared/release.yaml"] = manifesttest.YAML(sharedRelease)
			changed := []string{"shared/release.yaml", "apps/llm/child.yaml"}
			if !tc.builder {
				instance.Annotations["revision"] = "after"
				files["charts/bootstrap/templates/instance.yaml"] = manifesttest.YAML(instance)
				changed = append(changed, "charts/bootstrap/templates/instance.yaml")
			}
			child.Spec.Timeout = &metav1.Duration{Duration: 2 * time.Minute}
			files["apps/llm/child.yaml"] = manifesttest.YAML(child)
			roots[1] = testutil.WriteTree(t, files)
			inputs := [2]*store.SourceArtifact{testDirectoryInput(t, roots[0]), testDirectoryInput(t, roots[1])}
			trees := make([]Tree, 2)
			for side := range trees {
				trees[side] = Tree{
					ID: manifest.TreeID{
						Cluster: ".",
						Side:    []manifest.TreeSide{manifest.TreeBase, manifest.TreeHead}[side],
					},
					Path: filepath.Join(
						roots[side],
						"entry",
					),
					RepoRoot:        roots[side],
					SelfURLs:        []string{"https://example.test/shared"},
					Input:           inputs[side],
					BaseInput:       inputs[1-side],
					ExternalChanges: detectChanges(t, changed, changed),
				}
			}
			runs, err := renderTreesForTest(t.Context(), t,
				trees,
				Config{
					CacheDir:    t.TempDir(),
					Concurrency: 2,
					RecordWork:  true,
					Selection:   selection.Request{Changed: true},
				},
			)
			assert.NoError(t, err)
			assert.Equal(t, len(runs), 2)
			helmWork := map[manifest.NamedResource]uint64{testutil.HelmReleaseID("llm", "whisper"): 1}
			want := map[manifest.NamedResource]uint64{
				testutil.KustomizationID("flux-system", "parent"): 1,
				testutil.KustomizationID("llm", "child"):          1,
			}
			if tc.builder {
				want[testutil.KustomizationID("flux-system", "sync")] = 1
			} else {
				want[testutil.KustomizationID("flux-system", "bootstrap")] = 1
				helmWork[testutil.HelmReleaseID("flux-system", "bootstrap")] = 1
			}
			for side, run := range runs {
				oracle := trees[side]
				oracle.BaseInput, oracle.ExternalChanges = nil, nil
				full, err := renderTreesForTest(t.Context(), t, []Tree{oracle}, Config{Concurrency: 2})
				assert.NoError(t, err)
				actual, err := json.Marshal(run.Result.Manifests)
				assert.NoError(t, err)
				expected, err := json.Marshal(full[0].Result.Manifests)
				assert.NoError(t, err)
				assert.Equal(t, string(actual), string(expected))
				assert.Diff(t, witnessWork(run.Result.Work, manifest.WorkHelm), helmWork)
				assert.Diff(t, witnessWork(run.Result.Work, manifest.WorkKustomize), want)
			}
		})
	}
}

func TestRenderTrees_ChangedOnlyAnonymousPreparation(t *testing.T) {
	t.Parallel()
	release := &helmv2.HelmRelease{
		Name:      "app",
		Namespace: "apps",
		Spec: helmv2.HelmReleaseSpec{
			Interval: metav1.Duration{Duration: time.Hour},
			Chart: &helmv2.HelmChartTemplate{
				Spec: helmv2.HelmChartTemplateSpec{
					Chart: "charts/demo",
					SourceRef: &helmv2.CrossNamespaceObjectReference{
						Kind:      sourcev1.GitRepositoryKind,
						Name:      "flux-system",
						Namespace: "flux-system",
					},
				},
			},
			Values: manifesttest.JSON(map[string]string{"revision": "before"}),
		},
	}
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""
	files := map[string]string{
		"entry/app.yaml": manifesttest.YAML(
			&kustomizev1.Kustomization{
				Name:      "app",
				Namespace: "apps",
				Spec:      kustomizev1.KustomizationSpec{Interval: metav1.Duration{Duration: time.Hour}, Path: "./app"},
			},
		),
		"app/kustomization.yaml": manifesttest.Resources("release.yaml"),
		"app/release.yaml":       manifesttest.YAML(release),
		"charts/demo/Chart.yaml": manifesttest.ChartMetadata("demo", "1.0.0"),
		"charts/demo/templates/cm.yaml": manifesttest.YAML(manifesttest.ConfigMap("apps", "app", map[string]string{
			"revision": "{{ .Values.revision }}",
		})),
	}
	roots := [2]string{testutil.WriteTree(t, files), ""}
	release.Spec.Values = manifesttest.JSON(map[string]string{"revision": "after"})
	files["app/release.yaml"] = manifesttest.YAML(release)
	roots[1] = testutil.WriteTree(t, files)
	inputs := [2]*store.SourceArtifact{testDirectoryInput(t, roots[0]), testDirectoryInput(t, roots[1])}
	trees := make([]Tree, 2)
	for side := range trees {
		trees[side] = Tree{
			ID:   manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
			Path: roots[side], RepoRoot: roots[side], Input: inputs[side], BaseInput: inputs[1-side],
			ExternalChanges: detectChanges(t, []string{"app/release.yaml"}, []string{"app/release.yaml"}),
		}
	}
	cfg := Config{CacheDir: t.TempDir(), Concurrency: 2, RecordWork: true, Selection: selection.Request{Changed: true}}
	admissionInput := witnessAdmissionInput()
	var first [2]string
	for run := range 2 {
		invocation, err := RenderTrees(t.Context(), trees, cfg)
		t.Cleanup(func() { assert.NoError(t, invocation.Close()) })
		assert.NoError(t, err)
		assert.Equal(t, len(invocation.Results), 2)
		for side, rendered := range invocation.Results {
			var prepares uint64
			for i := range rendered.Result.Work {
				row := &rendered.Result.Work[i]
				if row.Key.Owner == (manifest.NamedResource{}) && row.Key.Phase == manifest.WorkPreparation &&
					row.Key.Input == admissionInput {
					prepares += row.Counts.OwnerPrepares
				}
			}
			assert.Equal(t, prepares, uint64(3))
			body, marshalErr := json.Marshal(rendered.Result.Manifests)
			assert.NoError(t, marshalErr)
			if run == 0 {
				first[side] = string(body)
				continue
			}
			assert.Equal(t, string(body), first[side])
			wantKustomize := map[manifest.NamedResource]uint64{}
			wantHelm := map[manifest.NamedResource]uint64{}
			if !persistent {
				wantKustomize[testutil.KustomizationID("apps", "app")] = 1
				wantHelm[testutil.HelmReleaseID("apps", "app")] = 1
			}
			assert.Diff(t, witnessWork(rendered.Result.Work, manifest.WorkKustomize), wantKustomize)
			assert.Diff(t, witnessWork(rendered.Result.Work, manifest.WorkHelm), wantHelm)
		}
		assert.NoError(t, invocation.Close())
	}
}

func TestRenderTrees_ChangedOnlyOrderingWork(t *testing.T) {
	t.Parallel()
	t.Run("head-only-transformed-target", func(t *testing.T) {
		t.Parallel()
		assertHeadOnlyOrderingWork(t, false)
	})

	for _, tc := range []struct {
		name      string
		suspended bool
		missing   bool
		blocked   bool
	}{
		{name: "intact"},
		{name: "missing-leaf", missing: true, blocked: true},
		{
			name: "suspended-middle-with-missing-leaf", suspended: true,
			missing: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			middleInput := manifesttest.Kustomization("apps", "middle", "./middle")
			middleInput.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "leaf"}}
			middleInput.Spec.Suspend = tc.suspended
			files := map[string]string{
				"entry/app.yaml": manifesttest.YAML(
					&kustomizev1.Kustomization{
						Name:      "app",
						Namespace: "apps",
						Spec: kustomizev1.KustomizationSpec{
							Path:      "./app",
							DependsOn: []kustomizev1.DependencyReference{{Name: "middle"}},
						},
					},
				),
				"entry/middle.yaml": manifesttest.YAML(middleInput),
				"entry/leaf.yaml":   manifesttest.YAML(manifesttest.Kustomization("apps", "leaf", "./leaf")),
			}
			for _, name := range []string{"app", "middle", "leaf"} {
				files[name+"/kustomization.yaml"] = manifesttest.Resources("cm.yaml")
				files[name+"/cm.yaml"] = manifesttest.YAML(
					manifesttest.ConfigMap("", name, map[string]string{"revision": "before"}),
				)
			}
			if tc.missing {
				delete(files, "entry/leaf.yaml")
			}

			roots := [2]string{testutil.WriteTree(t, files), ""}
			const edit = "app/cm.yaml"
			files[edit] = manifesttest.YAML(manifesttest.ConfigMap("", "app", map[string]string{"revision": "after"}))
			roots[1] = testutil.WriteTree(t, files)
			inputs := [2]*store.SourceArtifact{testDirectoryInput(t, roots[0]), testDirectoryInput(t, roots[1])}
			trees := make([]Tree, 2)
			for side := range trees {
				trees[side] = Tree{
					ID:   manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
					Path: filepath.Join(roots[side], "entry"), RepoRoot: roots[side],
					Input: inputs[side], BaseInput: inputs[1-side],
					ExternalChanges: detectChanges(t, []string{edit}, []string{edit}),
				}
			}

			runs, err := renderTreesForTest(t.Context(), t, trees, Config{
				CacheDir: t.TempDir(), Concurrency: 2, RecordWork: true,
				Selection: selection.Request{Changed: true},
			})
			assert.Equal(t, err != nil, tc.blocked)
			assert.Equal(t, len(runs), 2)
			app := testutil.KustomizationID("apps", "app")
			wantKustomize := map[manifest.NamedResource]uint64{app: 1}
			if tc.blocked {
				wantKustomize = map[manifest.NamedResource]uint64{}
			}
			for side, run := range runs {
				assert.FatalIf(t, run.Result == nil, "side %d missing result: %v", side, err)
				kustomize := witnessWork(run.Result.Work, manifest.WorkKustomize)
				helm := witnessWork(run.Result.Work, manifest.WorkHelm)
				t.Logf("side %d: Kustomize %v, Helm %v", side, kustomize, helm)
				assert.Diff(t, kustomize, wantKustomize)
				assert.Diff(t, helm, map[manifest.NamedResource]uint64{})
				if tc.blocked {
					assertMissingOrderingLeaf(t, run.Result, app)
				}
			}
		})
	}
}

func assertMissingOrderingLeaf(t *testing.T, result *Result, app manifest.NamedResource) {
	t.Helper()
	middle := testutil.KustomizationID("apps", "middle")
	assert.Diff(t, result.Failed[app].BlockedBy(), []manifest.NamedResource{middle})
	message := result.Failed[app].String()
	assert.Equal(t, strings.Contains(message, "dependency not found") && strings.Contains(message, "apps/leaf"), true)
	for _, batch := range result.Manifests {
		assert.Equal(t, batch.Parent.Named() == app, false)
	}
}

func TestRenderTrees_OrderingPrerequisiteControllerFailure(t *testing.T) {
	t.Parallel()
	files := map[string]string{
		"entry/dependency.yaml": manifesttest.YAML(
			&kustomizev1.Kustomization{
				Name:      "dependency",
				Namespace: "apps",
				Spec: kustomizev1.KustomizationSpec{
					Path:      "./dependency",
					PostBuild: &kustomizev1.PostBuild{Substitute: map[string]string{"OTHER": "present"}},
				},
			},
		),
		"entry/app.yaml": manifesttest.YAML(
			&kustomizev1.Kustomization{
				Name:      "app",
				Namespace: "apps",
				Spec: kustomizev1.KustomizationSpec{
					Path:      "./app",
					DependsOn: []kustomizev1.DependencyReference{{Name: "dependency"}},
				},
			},
		),
		"dependency/kustomization.yaml": manifesttest.Resources("cm.yaml"),
		"dependency/cm.yaml": manifesttest.YAML(
			manifesttest.ConfigMap("", "dependency", map[string]string{"value": "${ABSENT}"}),
		),
		"app/kustomization.yaml": manifesttest.Resources("cm.yaml"),
		"app/cm.yaml":            manifesttest.YAML(manifesttest.ConfigMap("", "app", nil)),
	}
	root := testutil.WriteTree(t, files)
	app := testutil.KustomizationID("apps", "app")
	dependency := testutil.KustomizationID("apps", "dependency")
	runs, err := renderTreesForTest(t.Context(), t, []Tree{{
		ID:   manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
		Path: filepath.Join(root, "entry"), RepoRoot: root, Input: testDirectoryInput(t, root),
	}}, Config{
		CacheDir:            t.TempDir(),
		Concurrency:         2,
		RecordWork:          true,
		StrictSubstitutions: true,
		Selection:           selection.Request{Roots: []manifest.NamedResource{app}},
	})
	assert.Equal(t, err != nil, true)
	assert.FatalIf(t, len(runs) != 1 || runs[0].Result == nil, "missing result: %v", err)
	result := runs[0].Result
	assert.Diff(t, witnessWork(result.Work, manifest.WorkKustomize), map[manifest.NamedResource]uint64{dependency: 1})
	assert.Diff(t, witnessWork(result.Work, manifest.WorkHelm), map[manifest.NamedResource]uint64{})
	assert.Equal(t, result.Failed[dependency].Outcome(), store.OutcomeFailed)
	assert.Diff(t, result.Failed[app].BlockedBy(), []manifest.NamedResource{dependency})
	assert.Equal(t, strings.Contains(result.Failed[app].String(), "ABSENT"), true)
	for _, batch := range result.Manifests {
		assert.Equal(t, batch.Parent.Named() == app, false)
	}
}

func TestRenderTrees_FatalReadinessWithOmittedTarget(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		suspended bool
	}{
		{name: "active"},
		{name: "suspended", suspended: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			reader := testutil.KustomizationID("apps", "indexed-reader")
			leaf := testutil.KustomizationID("apps", "leaf")
			readerInput := manifesttest.Kustomization(reader.Namespace, reader.Name, "./output")
			readerInput.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: leaf.Name}}
			readerInput.Spec.Suspend = tc.suspended
			const removed = "entry/leaf.yaml"
			files := map[string]string{
				"entry/owner.yaml":          manifesttest.YAML(manifesttest.Kustomization("apps", "owner", "./reader")),
				"reader/kustomization.yaml": manifesttest.Resources("reader.yaml"),
				"reader/reader.yaml":        manifesttest.YAML(readerInput),
				removed: manifesttest.YAML(
					&kustomizev1.Kustomization{
						Name:      leaf.Name,
						Namespace: leaf.Namespace,
						Spec:      kustomizev1.KustomizationSpec{Suspend: true},
					},
				),
			}
			base := testutil.WriteTree(t, files)
			delete(files, removed)
			head := testutil.WriteTree(t, files)
			inputs := [2]*store.SourceArtifact{testDirectoryInput(t, base), testDirectoryInput(t, head)}
			changes := detectChanges(t, []string{removed}, nil)
			trees := make([]Tree, 2)
			for side, root := range []string{base, head} {
				trees[side] = Tree{
					ID:   manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
					Path: filepath.Join(root, "entry"), RepoRoot: root,
					Input: inputs[side], BaseInput: inputs[1-side], ExternalChanges: changes,
				}
			}
			runs, err := renderTreesForTest(t.Context(), t, trees, Config{
				CacheDir: t.TempDir(), Concurrency: 2, RecordWork: true,
				Selection: selection.Request{Changed: true},
			})
			assert.FatalIf(t, len(runs) != 2 || runs[1].Result == nil, "missing head result: %v", err)
			run := runs[1]
			assert.Equal(t, err != nil, !tc.suspended)
			assert.Equal(t, run.store.HasInventory(reader), false)
			assert.Equal(t, witnessWork(run.Result.Work, manifest.WorkKustomize)[reader], uint64(0))
			assert.Equal(t, len(run.Result.Orphans), 0)
			if tc.suspended {
				assert.Equal(t, len(run.Result.Failed), 0)
				return
			}
			failure := run.Result.Failed[reader]
			assert.Diff(t, failure.BlockedBy(), []manifest.NamedResource{leaf})
			assert.Diff(
				t,
				failure.DependencyReason(manifest.DiagnosticFor(reader, nil)).Causes,
				[]manifest.DiagnosticReason{{
					Subject: manifest.DiagnosticFor(leaf, nil), Message: "dependency not found",
				}},
			)
			assertIndexedAssessmentWaitsForPrivateEntry(t, trees, reader)
		})
	}
}

func assertIndexedAssessmentWaitsForPrivateEntry(t *testing.T, trees []Tree, reader manifest.NamedResource) {
	t.Helper()
	ctx := t.Context()
	invocation, err := NewInvocation(ctx, Config{
		Concurrency: 2, Cache: cachetest.New(t, "", sourcecache.New), Selection: selection.Request{Changed: true},
	})
	assert.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, invocation.Close()) })
	inputs := enginesource.NewHTTPInputs(invocation.Config.Cache, invocation.Config.Network, invocation.budget)
	t.Cleanup(inputs.Close)
	invocation.trees, err = invocation.prepareTrees(ctx, trees, &inputs)
	assert.NoError(t, err)
	n := len(invocation.trees)
	invocation.results = make([]Rendered, n)
	invocation.stores = make([]*store.Store, n)
	invocation.byID = make(map[manifest.TreeID]int, n)
	t.Cleanup(invocation.stopRemaining)
	invocation.discoverTrees(ctx)
	invocation.Config.projections.Clear()
	assert.NoError(t, invocation.stopFailedDiscovery())
	assert.NoError(t, invocation.constructTrees(ctx))
	invocation.completeDiscovery(ctx)
	assert.NoError(t, invocation.qualifyDeclarations(ctx))
	invocation.installAdmission(ctx)

	var indexed *Orchestrator
	for _, result := range invocation.results {
		if run := result.Orchestrator; run != nil && run.selection.Snapshot().IndexedAssessment(reader) &&
			run.store.GetDeclaration(reader) == nil {
			indexed = run
			break
		}
	}
	assert.FatalIf(t, indexed == nil, "expected an indexed readiness subject before dispatch")
	pending := preparePrivateEntryForIndexedArrival(t)

	// A real indexed arrival can be replayed on either side of entry settlement.
	watcher := &Orchestrator{
		admission:   pending.admission,
		store:       indexed.store,
		selection:   indexed.selection,
		controllers: indexed.controllers,
	}
	var dispatched atomic.Bool
	sched := schedule.New(task.NewBounded(2), fixtureDispatcher{
		store: indexed.store,
		dispatch: func(_ context.Context, id schedule.NodeID, _ manifest.DrainLevel, _ schedule.Result) schedule.Result {
			if id == reader {
				dispatched.Store(true)
			}
			return schedule.Result{}
		},
	})
	defer func() { assert.NoError(t, sched.Close(ctx)) }()
	defer watcher.watchDAG(sched)()
	incoming := &manifest.Kustomization{Name: reader.Name, Namespace: reader.Namespace}
	var arrived bool
	defer indexed.store.AddListener(store.EventObjectAdded, func(id manifest.NamedResource, payload any) {
		if id == reader && payload == nil {
			arrived = true
		}
	}, false)()

	indexed.selection.Include(reader, incoming)
	assert.Equal(t, arrived, true)
	assert.NoError(t, sched.Drain(ctx))
	assert.Equal(t, dispatched.Load(), false)

	assert.NoError(t, pending.run(ctx))
	assert.Equal(t, len(pending.admission.PrivateEntryOperands()), 0)
	arrived = false
	indexed.selection.Include(reader, incoming)
	assert.Equal(t, arrived, true)
	assert.NoError(t, sched.Drain(ctx))
	assert.Equal(t, dispatched.Load(), true)
}

func preparePrivateEntryForIndexedArrival(t *testing.T) *Orchestrator {
	t.Helper()
	root := testutil.TempDir(t)
	testutil.WriteFile(t, root, "entry/package/kustomization.yaml", manifesttest.Resources("producer.yaml"))
	testutil.WriteFile(
		t,
		root,
		"entry/package/producer.yaml",
		manifesttest.YAML(
			&fluxopv1.ResourceSet{
				Name:      "private",
				Namespace: "apps",
				Spec: fluxopv1.ResourceSetSpec{
					Resources: []*apix.JSON{manifesttest.JSON(manifesttest.ConfigMap("apps", "emitted", nil))},
				},
			},
		),
	)
	ctx := t.Context()
	invocation, err := NewInvocation(ctx, Config{Concurrency: 2, Cache: cachetest.New(t, "", sourcecache.New)})
	assert.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, invocation.Close()) })
	inputs := enginesource.NewHTTPInputs(invocation.Config.Cache, invocation.Config.Network, invocation.budget)
	t.Cleanup(inputs.Close)
	invocation.trees, err = invocation.prepareTrees(ctx, []Tree{{
		ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
		RepoRoot: root, Path: filepath.Join(root, "entry"), Input: testDirectoryInput(t, root),
	}}, &inputs)
	assert.NoError(t, err)
	assert.FatalIf(t, len(invocation.trees) != 1, "expected one private entry tree")
	invocation.results = make([]Rendered, 1)
	invocation.stores = make([]*store.Store, 1)
	invocation.byID = make(map[manifest.TreeID]int, 1)
	t.Cleanup(invocation.stopRemaining)
	invocation.discoverTrees(ctx)
	assert.NoError(t, invocation.stopFailedDiscovery())
	pending := invocation.results[0].Orchestrator
	assert.Diff(t, pending.admission.PrivateEntryOperands(), []manifest.NamedResource{{
		Group: manifest.FluxOperatorDomain, Kind: manifest.KindResourceSet, Namespace: "apps", Name: "private",
	}})
	return pending
}
