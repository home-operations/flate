package orchestrator

import (
	"context"
	"encoding/base64"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	corev1 "k8s.io/api/core/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/types"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/schedule"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/helm"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/pkg/manifest"
)

func componentProducerRoot(t *testing.T, ordered, inherited bool) string {
	t.Helper()
	source := manifest.BootstrapSourceID
	ref := manifesttest.GitSource(source.Namespace, source.Name)
	parent := manifesttest.KustomizationFrom(source.Namespace, "cluster-apps", "./apps", ref)
	name, ns := "material", "team"
	if inherited {
		parent.Spec.TargetNamespace = ns
		parent.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"APP": name}}
		name, ns = "${APP}", ""
	}
	publisher := manifesttest.KustomizationFrom(ns, "writer", "./apps/shared/bucket", ref)
	publisher.Spec.TargetNamespace = "team"
	publisher.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"BUCKET": name}}
	unused := publisher.DeepCopy()
	unused.Name = "other-target"
	unused.Spec.PostBuild.Substitute["BUCKET"] = "unused"
	reader := manifesttest.KustomizationFrom("team", "reader", "./apps/shared/app", ref)
	reader.Spec.TargetNamespace = reader.Namespace
	reader.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindSecret, name)
	if ordered {
		reader.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: publisher.Name}}
	}
	sibling := manifesttest.KustomizationFrom(reader.Namespace, "unrelated", "./unrelated", ref)
	component := types.Kustomization{
		APIVersion: types.ComponentVersion,
		Kind:       types.ComponentKind,
		Resources:  []string{"external.yaml"},
	}
	secret := manifesttest.ExternalSecret("", "${BUCKET}", "${BUCKET}")
	release := testutil.HelmRelease("material", reader.Namespace, "./chart", source)
	release.Spec.Values = manifesttest.JSON(map[string]string{"key": reader.Name})
	return testutil.WriteTree(t, map[string]string{
		"entry/kustomization.yaml": manifesttest.Resources("apps.yaml"),
		"entry/apps.yaml":          manifesttest.YAML(parent),
		"apps/kustomization.yaml":  manifesttest.Resources("shared/ks.yaml", "sibling.yaml"),
		"apps/sibling.yaml":        manifesttest.YAML(sibling),
		"apps/shared/ks.yaml":      manifesttest.Manifests(publisher, unused, reader),
		"apps/shared/bucket/kustomization.yaml": manifesttest.YAML(
			types.Kustomization{Components: []string{"../../../components/shared"}},
		),
		"components/shared/kustomization.yaml": manifesttest.YAML(component),
		"components/shared/external.yaml":      manifesttest.YAML(secret),
		"apps/shared/app/kustomization.yaml":   manifesttest.Resources("helmrelease.yaml"),
		"apps/shared/app/helmrelease.yaml":     manifesttest.YAML(release),
		"unrelated/kustomization.yaml":         manifesttest.Resources("output.yaml"),
		"unrelated/output.yaml": manifesttest.YAML(
			manifesttest.ConfigMap(sibling.Namespace, sibling.Name, nil),
		),
		"chart/Chart.yaml": manifesttest.ChartMetadata(release.Name, "1.0.0"),
		"chart/templates/key.yaml": manifesttest.YAML(
			manifesttest.ConfigMap(reader.Namespace, reader.Name, map[string]string{"key": "{{ .Values.key }}"}),
		),
	})
}

func TestRender_ComponentSecretProducerSelection(t *testing.T) {
	t.Parallel()
	for _, name := range []string{
		"shared-file-ordered", "shared-file-unordered",
		"parent-context-ordered", "parent-context-unordered",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ordered := strings.HasSuffix(name, "-ordered")
			root := componentProducerRoot(t, ordered, strings.HasPrefix(name, "parent-"))
			testutil.WriteFile(t, root, "apps/kustomization.yaml",
				manifesttest.Resources("shared/ks.yaml", "sibling.yaml", "namespace-owner.yaml"))
			owner := manifesttest.KustomizationFrom(
				"team",
				"namespace-bucket",
				"./apps/shared/bucket",
				manifesttest.GitSource("flux-system", "flux-system"),
			)
			owner.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"BUCKET": "material"}}
			owner.Spec.TargetNamespace = "other"
			testutil.WriteManifests(t, root, "apps/namespace-owner.yaml", owner)
			for _, mode := range []string{"narrow", "changed"} {
				t.Run(mode, func(t *testing.T) {
					consumer := testutil.KustomizationID("team", "reader")
					producer := testutil.KustomizationID("team", "writer")
					sibling := testutil.KustomizationID("team", "unrelated")
					other := testutil.KustomizationID("team", "other-target")
					otherNamespace := testutil.KustomizationID("team", "namespace-bucket")
					target := manifest.NamedResource{
						Kind: manifest.KindSecret, Namespace: "team", Name: "material",
					}
					tree := Tree{
						Path: filepath.Join(root, "entry"), RepoRoot: root,
					}
					cfg := Config{RecordWork: true, Concurrency: 2, AllowMissingKinds: []string{manifest.KindSecret}}
					cfg.Selection = selection.Request{Roots: []manifest.NamedResource{consumer}}
					if mode == "changed" {
						cfg.Selection = selection.Request{Changed: true}
						tree.ExternalChanges = detectChanges(
							t,
							[]string{"apps/shared/app/helmrelease.yaml"},
							[]string{"apps/shared/app/helmrelease.yaml"},
						)
					}
					o, err := newTestOrchestrator(t, tree, cfg)
					assert.NoError(t, err)
					t.Cleanup(o.stop)
					assert.NoError(t, o.bootstrap(t.Context()))
					result, err := o.collectResult(t.Context(), o.run(t.Context()))
					assert.NoError(t, err)
					t.Cleanup(result.Close)
					decision := o.selection.Snapshot()
					rendersPrerequisite := ordered && mode != "changed"
					assert.Equal(t, decision.Reconcile(producer), rendersPrerequisite)
					assert.Equal(t, decision.ReadinessDemand(producer), ordered)
					assert.Equal(t, decision.Output(producer), false)
					assert.Equal(t, decision.Output(consumer), true)
					assert.Equal(t, decision.Reconcile(sibling), false)
					assert.Equal(t, decision.Output(sibling), false)
					assert.Equal(t, decision.Reconcile(other), false)
					assert.Equal(t, decision.Output(other), false)
					assert.Equal(t, decision.Reconcile(otherNamespace), false)
					assert.Equal(t, decision.Output(otherNamespace), false)
					assert.Equal(t, workCounts(result.Work, otherNamespace, manifest.WorkKustomize).Attempts, uint64(0))
					assert.Equal(t, workCounts(result.Work, other, manifest.WorkKustomize).Attempts, uint64(0))
					assert.Equal(t, workCounts(result.Work, sibling, manifest.WorkKustomize).Attempts, uint64(0))
					var requiredWork uint64
					if rendersPrerequisite {
						requiredWork = 1
					}
					assert.Equal(t, workCounts(result.Work, producer, manifest.WorkKustomize).Attempts, requiredWork)
					assert.Equal(t, workCounts(result.Work, producer, manifest.WorkKustomize).Completed, requiredWork)
					assert.Equal(t, o.store.GetArtifact(producer, store.ArtifactContent) != nil, rendersPrerequisite)
					productions := o.store.Productions(target, o.loader.Index)
					assert.FatalIf(t, !slices.ContainsFunc(productions, func(p manifest.Production) bool {
						return p.Owner == producer
					}), "Secret producer relation missing: %+v", productions)
					_, known := o.loader.Occurrence(producer)
					assert.Equal(t, known, true)
				})
			}
		})
	}
}

func TestRender_InheritedProducerIdentities(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, target string
		postBuild    *kustomizev1.PostBuild
	}{
		{
			name:      "reference name",
			postBuild: &kustomizev1.PostBuild{SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindConfigMap, Name: "${SETTINGS}"}}},
			target:    "${BUCKET}",
		},
		{
			name:      "declaration name",
			postBuild: &kustomizev1.PostBuild{Substitute: map[string]string{"BUCKET": "${APP}"}},
			target:    "material",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for _, changed := range []bool{false, true} {
				t.Run(fmt.Sprintf("changed_%t", changed), func(t *testing.T) {
					t.Parallel()
					root := componentProducerRoot(t, false, false)
					owner := manifesttest.KustomizationFrom(
						"flux-system",
						"cluster-apps",
						"./apps",
						manifesttest.GitSource("", "flux-system"),
					)
					owner.Spec.PostBuild = &kustomizev1.PostBuild{
						Substitute: map[string]string{"SETTINGS": "settings", "APP": "material"},
					}
					testutil.WriteManifests(t, root, "entry/apps.yaml", owner)
					sourceRef := manifesttest.GitSource("flux-system", "flux-system")
					producerInput := manifesttest.KustomizationFrom(
						"team",
						"writer",
						"./apps/shared/bucket",
						sourceRef,
					)
					producerInput.Spec.TargetNamespace = "team"
					producerInput.Spec.PostBuild = tc.postBuild
					consumerInput := manifesttest.KustomizationFrom(
						"team",
						"reader",
						"./apps/shared/app",
						sourceRef,
					)
					consumerInput.Spec.TargetNamespace = "team"
					consumerInput.Spec.PostBuild = &kustomizev1.PostBuild{
						SubstituteFrom: []kustomizev1.SubstituteReference{
							{Kind: manifest.KindSecret, Name: "material"},
						},
					}
					testutil.WriteManifests(
						t,
						root,
						"apps/shared/ks.yaml",
						producerInput,
						consumerInput,
					)

					testutil.WriteManifests(
						t,
						root,
						"entry/settings.yaml",
						manifesttest.ConfigMap("team", "settings", map[string]string{"BUCKET": "material"}),
					)
					testutil.WriteFile(t, root, "entry/kustomization.yaml",
						manifesttest.Resources("apps.yaml", "settings.yaml"))
					testutil.WriteManifests(
						t,
						root,
						"components/shared/external.yaml",
						manifesttest.ExternalSecret("", "${BUCKET}", tc.target),
					)
					consumer := testutil.KustomizationID("team", "reader")
					producer := testutil.KustomizationID("team", "writer")
					tree := Tree{
						Path: filepath.Join(root, "entry"), RepoRoot: root,
					}
					cfg := Config{RecordWork: true, Concurrency: 2, Selection: selection.Request{
						Roots: []manifest.NamedResource{consumer},
					}}
					if changed {
						cfg.Selection = selection.Request{Changed: true}
						tree.ExternalChanges = detectChanges(
							t,
							[]string{"apps/shared/app/helmrelease.yaml"},
							[]string{"apps/shared/app/helmrelease.yaml"},
						)
					}
					o, err := newTestOrchestrator(t, tree, cfg)
					assert.NoError(t, err)
					t.Cleanup(o.stop)
					result, err := o.render(t.Context(), t)
					assert.NoError(t, err)
					t.Cleanup(result.Close)
					assert.Equal(t, o.selection.Snapshot().Reconcile(producer), false)
					assert.Equal(t, workCounts(result.Work, producer, manifest.WorkKustomize).Attempts, uint64(0))
					assert.Equal(t, o.store.GetArtifact(producer, store.ArtifactContent), nil)
					assert.Equal(t, len(outputByParent(result.Manifests)[consumer]) != 0, true)
					target := manifest.NamedResource{
						Kind: manifest.KindSecret, Namespace: "team", Name: "material",
					}
					assert.Equal(t, slices.ContainsFunc(o.store.Productions(target, o.loader.Index),
						func(p manifest.Production) bool {
							return p.Owner == producer && p.Declaration.Name == "material"
						}), true)
				})
			}
		})
	}
}

//nolint:paralleltest,tparallel // Cases edit a shared repository.
func TestRender_ProducerSubstitutionExclusions(t *testing.T) {
	t.Parallel()
	root := componentProducerRoot(t, false, false)
	for _, tc := range []struct {
		name, field string
		changed     bool
		attempts    uint64
	}{
		{name: "enabled narrow", attempts: 1},
		{name: "enabled changed", changed: true, attempts: 1},
		{name: "annotation narrow", field: "annotations"},
		{name: "annotation changed", field: "annotations", changed: true},
		{name: "label narrow", field: "labels"},
		{name: "label changed", field: "labels", changed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			secret := manifesttest.ExternalSecret("", "${BUCKET}", "${BUCKET}")
			if tc.field != "" {
				assert.NoError(
					t,
					unstructured.SetNestedStringMap(
						secret.Object,
						map[string]string{kustomizev1.GroupVersion.Group + "/substitute": "disabled"},
						"metadata",
						tc.field,
					),
				)
			}
			assert.NoError(
				t,
				unstructured.SetNestedSlice(
					secret.Object,
					[]any{map[string]any{"secretKey": "VALUE", "remoteRef": map[string]any{"key": "bucket"}}},
					"spec",
					"data",
				),
			)
			testutil.WriteManifests(t, root, "components/shared/external.yaml", secret)
			consumer := testutil.KustomizationID("team", "reader")
			producer := testutil.KustomizationID("team", "writer")
			target := manifest.NamedResource{Kind: manifest.KindSecret, Namespace: "team", Name: "material"}
			tree := Tree{
				Path: filepath.Join(root, "entry"), RepoRoot: root,
			}
			cfg := Config{RecordWork: true, Concurrency: 2, Selection: selection.Request{
				Roots: []manifest.NamedResource{consumer},
			}}
			if tc.changed {
				cfg.Selection = selection.Request{Changed: true}
				tree.ExternalChanges = detectChanges(
					t,
					[]string{"apps/shared/app/helmrelease.yaml"},
					[]string{"apps/shared/app/helmrelease.yaml"},
				)
			}
			o, err := newTestOrchestrator(t, tree, cfg)
			assert.NoError(t, err)
			t.Cleanup(o.stop)
			assert.NoError(t, o.bootstrap(t.Context()))
			assert.Equal(t, uint64(len(o.store.Productions(target, o.loader.Index))), tc.attempts)
			declaration := manifest.NamedResource{
				Group: "external-secrets.io", Kind: "ExternalSecret",
				Namespace: "team", Name: "material",
			}
			assert.Equal(t, uint64(len(o.store.Productions(declaration, o.loader.Index))), tc.attempts)
			result, err := o.collectResult(t.Context(), o.run(t.Context()))
			if tc.field == "" {
				assert.NoError(t, err)
			} else {
				assert.FatalIf(t, err == nil, "disabled declaration supplied the required Secret")
				assert.Equal(t, result.Failed[consumer].Message,
					"dependencies failed: Secret/team/material: not found; supply a readable document")
				assert.Diff(t, result.Blocked[consumer], []manifest.NamedResource{target})
			}
			t.Cleanup(result.Close)
			decision := o.selection.Snapshot()
			assert.Equal(t, decision.Reconcile(producer), false)
			assert.Equal(t, decision.Output(producer), false)
			assert.Equal(t, decision.Output(consumer), true)
			assert.Equal(t, workCounts(result.Work, producer, manifest.WorkKustomize).Attempts, uint64(0))
			assert.Equal(t, o.store.GetArtifact(producer, store.ArtifactContent), nil)
			for _, name := range []string{"unrelated", "other-target"} {
				id := testutil.KustomizationID("team", name)
				assert.Equal(t, decision.Reconcile(id), false)
				assert.Equal(t, decision.Output(id), false)
				assert.Equal(t, workCounts(result.Work, id, manifest.WorkKustomize).Attempts, uint64(0))
			}
		})
	}
}

func TestRender_SubstitutionProducerOrdering(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{manifest.KindConfigMap, manifest.KindSecret} {
		for _, changedOnly := range []bool{false, true} {
			for _, producerFirst := range []bool{false, true} {
				t.Run(
					fmt.Sprintf("%s/changed_%t/producer_first_%t", kind, changedOnly, producerFirst),
					func(t *testing.T) {
						t.Parallel()
						testRenderSubstitutionProducerOrderingCase(
							t,
							testRenderSubstitutionProducerOrderingCaseInputs{
								kind:          &kind,
								changedOnly:   &changedOnly,
								producerFirst: &producerFirst,
							},
						)
					},
				)
			}
		}
	}
}

func TestRender_SubstitutionProducerFailureRejectsPredictions(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{manifest.KindConfigMap, manifest.KindSecret} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			testutil.WriteSubstitutionProducerCluster(t, root, kind, "missing.yaml")
			testutil.WriteFile(t, root, "data/version.env", "VERSION=4.6.2\n")
			o := newSubstitutionOrchestrator(t, treeConfig{Config: Config{}, Path: root})
			res, err := o.render(t.Context(), t)
			consumer, producer := testutil.KustomizationID(
				"flux-system",
				"consumer",
			), testutil.KustomizationID(
				"flux-system",
				"producer",
			)
			if err == nil || res.Failed[producer].Status != store.StatusFailed {
				t.Fatalf("materializer failure missing: error=%v failures=%v", err, res.Failed)
			}
			target := manifest.NamedResource{Kind: kind, Namespace: consumer.Namespace, Name: "settings"}
			if res.Failed[consumer].Status != store.StatusFailed ||
				!slices.Equal(res.Blocked[consumer], []manifest.NamedResource{target}) ||
				len(outputByParent(res.Manifests)[consumer]) != 0 {
				t.Fatalf(
					"unaccepted prediction supplied required content: failures=%v blocked=%v manifests=%v",
					res.Failed,
					res.Blocked,
					outputByParent(res.Manifests)[consumer],
				)
			}
		})
	}
}

func TestRender_ResourceSetConflictingDataConsumers(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{manifest.KindConfigMap, manifest.KindSecret} {
		for _, skip := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/skip=%t", kind, skip), func(t *testing.T) {
				t.Parallel()
				testRenderResourceSetConflictingDataConsumersCase(
					t,
					testRenderResourceSetConflictingDataConsumersCaseInputs{kind: &kind, skip: &skip},
				)
			},
			)
		}
	}
}

type testRenderSubstitutionProducerOrderingCaseInputs struct {
	kind          *string
	changedOnly   *bool
	producerFirst *bool
}

func testRenderSubstitutionProducerOrderingCase(
	t *testing.T,
	testCaseInput testRenderSubstitutionProducerOrderingCaseInputs,
) {
	t.Helper()

	root := t.TempDir()
	testutil.WriteSubstitutionProducerCluster(t, root, (*testCaseInput.kind))
	cfg := treeConfig{CacheDir: t.TempDir(), Concurrency: 2, Path: root, RepoRoot: root}
	if *testCaseInput.changedOnly {
		cfg.ExternalChanges = detectChanges(t, []string{"app/cm.yaml"}, []string{"app/cm.yaml"})
	}
	o, err := newTestOrchestrator(t, cfg.Tree, cfg.Config)
	assert.FatalIf(t, err != nil, "%v", err)
	t.Cleanup(func() {
		o.stop()
	})
	ctx := t.Context()
	{
		err := o.bootstrap(ctx)
		assert.FatalIf(t, err != nil, "%v", err)
	}
	reconcileEntryForTest(t, o)
	o.configureControllers()
	d := dagDispatcher{o}
	producer, consumer := testutil.KustomizationID(
		"flux-system",
		"producer",
	), testutil.KustomizationID(
		"flux-system",
		"consumer",
	)
	release := make(chan struct{})
	o.tasks.Go(ctx, "producer", func(ctx context.Context) {
		select {
		case <-release:
			d.Dispatch(ctx, producer, manifest.DrainNone, schedule.Result{})
		case <-ctx.Done():
		}
	})
	if *testCaseInput.producerFirst {
		close(release)
		o.tasks.BlockTillDone()
	}
	attempt := make(chan *base.Execution, 1)
	o.tasks.Go(ctx, "consumer", func(ctx context.Context) {
		result := d.Dispatch(ctx, consumer, manifest.DrainNone, schedule.Result{})
		attempt <- result.Assessment.(*base.Execution)
	})
	var execution *base.Execution
	select {
	case execution = <-attempt:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !(*testCaseInput.producerFirst) {
		close(release)
	}
	o.tasks.BlockTillDone()
	defer execution.Close()
	if slices.Contains(execution.Blocked, producer) == (*testCaseInput.producerFirst) {
		t.Fatalf("consumer blockers = %v, producer first = %t", execution.Blocked, (*testCaseInput.producerFirst))
	}
	o.tasks.Go(
		ctx,
		"consumer",
		func(ctx context.Context) { d.Dispatch(ctx, consumer, manifest.DrainNone, schedule.Result{}) },
	)
	o.tasks.BlockTillDone()
	output, _ := o.store.Get[*manifest.ConfigMap](
		manifest.NamedResource{
			Kind:      manifest.KindConfigMap,
			Namespace: "flux-system",
			Name:      "output",
		},
	)
	assert.FatalIf(
		t,
		output == nil || output.Data["version"] != "4.6.2",
		"consumer output = %+v, want rendered version 4.6.2",
		output,
	)
}

type testRenderResourceSetConflictingDataConsumersCaseInputs struct {
	kind *string
	skip *bool
}

func testRenderResourceSetConflictingDataConsumersCase(
	t *testing.T,
	testCaseInput testRenderResourceSetConflictingDataConsumersCaseInputs,
) {
	t.Helper()

	run := func(reverse bool) *Result {
		root := t.TempDir()
		testutil.WriteFile(
			t,
			root,
			"kustomization.yaml",
			manifesttest.Resources("flux/parent.yaml", "flux/consumer.yaml"),
		)
		testutil.WriteManifests(
			t,
			root,
			"flux/parent.yaml",
			manifesttest.KustomizationFrom(
				"apps",
				"parent",
				"./producers",
				manifesttest.GitSource("flux-system", "flux-system"),
			),
		)
		consumer := manifesttest.KustomizationFrom(
			"apps",
			"consumer",
			"./consumer",
			manifesttest.GitSource("flux-system", "flux-system"),
		)
		consumer.Spec.PostBuild = manifesttest.SubstituteFrom(*testCaseInput.kind, "shared")
		testutil.WriteManifests(t, root, "flux/consumer.yaml", consumer)
		testutil.WriteFile(t, root, "producers/kustomization.yaml", manifesttest.Resources("a.yaml", "z.yaml"))
		for _, producer := range []struct{ name, value string }{{"a", "alpha"}, {"z", "zulu"}} {
			var input runtime.Object = manifesttest.ConfigMap("apps", "shared", map[string]string{"VALUE": producer.value})
			if *testCaseInput.kind == manifest.KindSecret {
				input = &corev1.Secret{
					Name:      "shared",
					Namespace: "apps",
					Data:      map[string][]byte{"VALUE": []byte(producer.value)},
				}
			}
			testutil.WriteManifests(
				t,
				root,
				"producers/"+producer.name+".yaml",
				&fluxopv1.ResourceSet{Name: producer.name, Namespace: "apps", Spec: fluxopv1.ResourceSetSpec{
					Inputs:    []fluxopv1.ResourceSetInput{manifesttest.SetInput(map[string]any{"name": "one"})},
					Resources: []*apix.JSON{manifesttest.JSON(input)},
				}},
			)
		}
		testutil.WriteFile(t, root, "consumer/kustomization.yaml", manifesttest.Resources("output.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"consumer/output.yaml",
			manifesttest.ConfigMap("apps", "consumer-output", map[string]string{"value": "${VALUE}"}),
		)
		cfg := treeConfig{CacheDir: t.TempDir(), Concurrency: 2, Path: root, RepoRoot: root}
		if *testCaseInput.skip {
			cfg.HelmOptions = helm.Options{SkipKinds: []string{(*testCaseInput.kind)}}
		}
		o, err := newTestOrchestrator(t, cfg.Tree, cfg.Config)
		assert.NoError(t, err)
		t.Cleanup(func() { o.stop() })
		assert.NoError(t, o.bootstrap(t.Context()))
		reconcileEntryForTest(t, o)
		o.configureControllers()
		d := dagDispatcher{o}
		parent := testutil.KustomizationID("apps", "parent")
		o.tasks.Go(
			t.Context(),
			"parent",
			func(ctx context.Context) { d.Dispatch(ctx, parent, manifest.DrainNone, schedule.Result{}) },
		)
		o.tasks.BlockTillDone()
		owners := []manifest.NamedResource{
			{
				Group:     manifest.FluxOperatorDomain,
				Kind:      manifest.KindResourceSet,
				Namespace: "apps",
				Name:      "a",
			},
			{
				Group:     manifest.FluxOperatorDomain,
				Kind:      manifest.KindResourceSet,
				Namespace: "apps",
				Name:      "z",
			},
		}
		order := slices.Clone(owners)
		if reverse {
			slices.Reverse(order)
		}
		release, done := make(chan struct{}), make(chan struct{})
		o.tasks.Go(t.Context(), "first", func(ctx context.Context) {
			d.Dispatch(ctx, order[0], manifest.DrainNone, schedule.Result{})
			close(release)
		})
		o.tasks.Go(t.Context(), "second", func(ctx context.Context) {
			select {
			case <-release:
				d.Dispatch(ctx, order[1], manifest.DrainNone, schedule.Result{})
			case <-ctx.Done():
			}
			close(done)
		})
		<-done
		o.tasks.BlockTillDone()
		return testCaseInput.finishConflictingDataConsumers(t, d, parent, owners)
	}
	first, second := run(false), run(true)
	assert.Diff(t, outputByParent(second.Manifests), outputByParent(first.Manifests))
	assert.Diff(t, second.Warnings, first.Warnings)
}

func (i testRenderResourceSetConflictingDataConsumersCaseInputs) finishConflictingDataConsumers(
	t *testing.T,
	d dagDispatcher,
	parent manifest.NamedResource,
	owners []manifest.NamedResource,
) *Result {
	t.Helper()
	o := d.o
	var err error
	consumer := testutil.KustomizationID("apps", "consumer")
	o.tasks.Go(
		t.Context(),
		"consumer",
		func(ctx context.Context) { d.Dispatch(ctx, consumer, manifest.DrainNone, schedule.Result{}) },
	)
	o.tasks.BlockTillDone()
	{
		failures := o.store.FailedResources()
		assert.FatalIf(t, len(failures) != 0, "render failed: %v", failures)
	}
	for _, id := range append(owners, parent, consumer) {
		info, ok := o.store.GetStatus(id)
		assert.FatalIf(
			t,
			!ok || info.Status != store.StatusReady,
			"%s did not render successfully: %+v",
			id,
			info,
		)
	}
	shared := manifest.NamedResource{Kind: (*i.kind), Namespace: "apps", Name: "shared"}
	var stored string
	if (*i.kind) == manifest.KindConfigMap {
		cm, ok := o.store.Get[*manifest.ConfigMap](shared)
		assert.FatalIf(t, !ok, "%v", "missing generated ConfigMap")
		stored = cm.Data["VALUE"].(string)
	} else {
		secret, ok := o.store.Get[*manifest.Secret](shared)
		assert.FatalIf(t, !ok, "%v", "missing generated Secret")
		var found bool
		valueResult, valueResultErr := secret.Value("VALUE")
		stored, found, err = valueResult.Value, valueResult.Found, valueResultErr
		assert.NoError(t, err)
		assert.Equal(t, found, true)
	}
	output, ok := o.store.Get[*manifest.ConfigMap](
		manifest.NamedResource{
			Kind:      manifest.KindConfigMap,
			Namespace: "apps",
			Name:      "consumer-output",
		},
	)
	assert.FatalIf(t, !ok, "%v", "missing rendered consumer")
	consumed := output.Data["value"]
	assert.Equal(t, stored, "zulu")
	assert.Diff(t, consumed, "zulu")
	res := &Result{Manifests: o.collectManifests(), Warnings: o.store.Warnings()}
	count := 0
	for owner, docs := range outputByParent(res.Manifests) {
		for _, doc := range docs {
			metadata := manifest.DocMetadata(doc)
			name, ns := metadata.Name, metadata.Namespace
			if manifest.DocKind(doc) != (*i.kind) || name != "shared" || ns != "apps" {
				continue
			}
			count++
			value := doc["data"].(map[string]any)["VALUE"].(string)
			if (*i.kind) == manifest.KindSecret {
				decoded, err := base64.StdEncoding.DecodeString(value)
				assert.NoError(t, err)
				value = string(decoded)
			}
			assert.Equal(t, owner, parent)
			t.Logf("generated=%s store=%s consumer=%v", value, stored, consumed)
			assert.Equal(t, value, stored)
		}
	}
	wantCount := 1
	if *i.skip {
		wantCount = 0
	}
	assert.Equal(t, count, wantCount)
	if len(res.Warnings) != 1 {
		t.Fatalf("warnings = %+v", res.Warnings)
	}
	w := res.Warnings[0]
	assert.Equal(t, w.Resource, shared)
	assert.Equal(t, w.Category, manifest.WarnConflictingProducers)
	assert.Equal(t, w.Count, 1)
	assert.Diff(t, w.Detail, []string{owners[0].String(), owners[1].String()})
	assert.ErrorIf(t, !strings.Contains(w.Message, "using "+owners[1].String()), "wrong winner: %s", w.Message)
	return res
}
