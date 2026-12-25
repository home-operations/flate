package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	helmregistry "helm.sh/helm/v4/pkg/registry"

	corev1 "k8s.io/api/core/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/internal/engine/helm"
	"github.com/home-operations/flate/internal/engine/source"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func (f *countedProducerFS) Open(name string) (fs.File, error) {
	switch name {
	case "kubernetes/components/cluster-settings/cluster-settings.yaml":
		f.reads.Add(1)
	case "kubernetes/components/cluster-settings/retained.yaml":
		f.retained.Add(1)
	}
	return f.FS.Open(name)
}

// Escaped resource ownership MUST reach selection through the real discovery wiring.
func TestOrchestrator_ChangedOnlyKeepsResourcesEscapeOwner(t *testing.T) {
	t.Parallel()
	writeTree := func(dir, value string) {
		owner := manifesttest.KustomizationFrom(
			"flux-system",
			"apps",
			"./apps/prod",
			manifesttest.GitSource("flux-system", "flux-system"),
		)
		owner.Spec.Interval.Duration = 10 * time.Minute
		owner.Spec.Prune = true
		testutil.WriteManifests(t, dir, "clusters/prod/flux-system/apps.yaml", owner)
		testutil.WriteFile(
			t,
			dir,
			"apps/prod/kustomization.yaml",
			manifesttest.YAML(
				types.Kustomization{
					APIVersion: types.KustomizationVersion,
					Kind:       types.KustomizationKind,
					Resources:  []string{"../base/postgres"},
				},
			),
		)
		testutil.WriteFile(
			t,
			dir,
			"apps/base/postgres/kustomization.yaml",
			manifesttest.YAML(
				types.Kustomization{
					APIVersion: types.KustomizationVersion,
					Kind:       types.KustomizationKind,
					Resources:  []string{"cluster.yaml"},
				},
			),
		)
		testutil.WriteManifests(
			t,
			dir,
			"apps/base/postgres/cluster.yaml",
			manifesttest.ConfigMap("default", "postgres", map[string]string{"replicas": value}),
		)
	}
	dir, origDir := t.TempDir(), t.TempDir()
	writeTree(origDir, "1")
	writeTree(dir, "2")

	o, err := newTestOrchestrator(
		t,
		Tree{Path: dir, BaseInput: testDirectoryInput(t, origDir)},
		Config{},
	)

	assert.FatalIf(t, err != nil, "New: %v", err)

	t.Cleanup(func() {
		o.stop()
	})

	{
		err := o.bootstrap(context.Background())
		assert.FatalIf(t, err != nil, "Bootstrap: %v", err)
	}

	f := o.selection

	assert.FatalIf(t, f == nil, "%v", "expected non-nil selection session when PathOrig differs from Path")

	apps := testutil.KustomizationID("flux-system", "apps")
	assert.FatalIf(
		t,
		!f.Snapshot().Reconcile(apps),
		"KS reading the changed file via a resources: escape must be kept; keep=%v",
		selectionNamesForTest(f, o.store, o.index),
	)
}

func TestRenderTrees_IndependentInvocations(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	origDir := t.TempDir()
	testutil.WriteManifests(
		t,
		dir,
		"ks.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"apps",
			"./apps",
			manifesttest.GitSource("flux-system", "flux-system"),
		),
	)
	testutil.WriteFile(t, dir, "apps/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(t, dir, "apps/cm.yaml", manifesttest.ConfigMap("", "hello", map[string]string{"k": "v"}))
	// The baseline MUST differ to retain a restricted Session across both Bootstrap calls.
	testutil.WriteManifests(
		t,
		origDir,
		"ks.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"apps",
			"./other",
			manifesttest.GitSource("flux-system", "flux-system"),
		),
	)

	tree := Tree{
		ID:        manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
		Path:      dir,
		BaseInput: testDirectoryInput(t, origDir),
	}
	first, err := renderTreesForTest(t.Context(), t, []Tree{tree}, Config{Concurrency: 2})
	assert.NoError(t, err)
	second, err := renderTreesForTest(t.Context(), t, []Tree{tree}, Config{Concurrency: 2})
	assert.NoError(t, err)

	assert.FatalIf(t, len(first) != 1 || len(second) != 1, "invocation results: %v %v", first, second)

	for _, run := range []Rendered{first[0], second[0]} {
		assert.FatalIf(t, run.selection == nil, "%v", "changed-only selection session missing")

		assert.FatalIf(
			t,
			run.store.GetObject(testutil.KustomizationID("flux-system", "apps")) == nil,
			"%v",
			"apps Kustomization missing",
		)
	}
	assert.Equal(
		t,
		len(first[0].store.ListObjects(manifest.FluxKustomizeDomain, manifest.KindKustomization)),
		len(second[0].store.ListObjects(manifest.FluxKustomizeDomain, manifest.KindKustomization)),
	)
	assert.Equal(
		t,
		len(first[0].store.ListObjects("", manifest.KindConfigMap)),
		len(second[0].store.ListObjects("", manifest.KindConfigMap)),
	)
	assert.Diff(
		t,
		selectionNamesForTest(first[0].selection, first[0].store, first[0].index),
		selectionNamesForTest(second[0].selection, second[0].store, second[0].index),
	)
	assert.Diff(t, canonicalBatches(first[0].Result), canonicalBatches(second[0].Result))
}

func writeDigestTrackingRelease(t *testing.T, root, rel, text string) {
	t.Helper()
	testutil.WriteManifests(
		t,
		root,
		rel,
		&helmv2.HelmRelease{
			Name:      "flux-instance",
			Namespace: "flux-system",
			Spec: helmv2.HelmReleaseSpec{
				Suspend:  true,
				ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "fixture"},
				Values: manifesttest.JSON(
					map[string]any{
						"instance": map[string]any{
							"kustomize": map[string]any{
								"patches": []any{
									map[string]any{
										"target": map[string]any{"name": "helm-controller"},
										"patch":  "--feature-gates=DisableChartDigestTracking=" + text,
									},
								},
							},
						},
					},
				),
			},
		},
	)
}

func writeDigestTrackingTree(t *testing.T, root string) *store.SourceArtifact {
	t.Helper()
	apps := manifesttest.KustomizationFrom("flux-system", "apps", "./apps", manifesttest.GitSource("", "flux-system"))
	apps.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"GATE": "true"}}
	testutil.WriteManifests(t, root, "flux/ks.yaml", apps)
	testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources("hr.yaml"))
	testutil.WriteFile(t, root, "chart/Chart.yaml", manifesttest.ChartMetadata("fixture", "0.1.0"))
	testutil.WriteFile(
		t,
		root,
		"chart/templates/cm.yaml",
		manifesttest.YAML(
			&corev1.ConfigMap{
				Name: "active",
				Labels: map[string]string{
					"helm.sh/chart": "{{ printf \"%s-%s\" .Chart.Name .Chart.Version | replace \"+\" \"_\" }}",
				},
				Data: map[string]string{"marker": "{{ .Values.marker }}"},
			},
		),
	)
	files := map[string]string{}
	for _, file := range []string{"chart/Chart.yaml", "chart/templates/cm.yaml"} {
		body, err := os.ReadFile(filepath.Join(root, file))
		assert.NoError(t, err)
		files[file] = string(body)
	}
	registry := testutil.NewChartRegistry(t, []map[string]string{files}, false)
	testutil.WriteManifests(
		t,
		root,
		"flux/source.yaml",
		&sourcev1.OCIRepository{
			Name:      "fixture",
			Namespace: "flux-system",
			Spec: sourcev1.OCIRepositorySpec{
				URL:       registry.URL,
				Insecure:  true,
				Reference: &sourcev1.OCIRepositoryRef{Tag: "0.1.0"},
				LayerSelector: &sourcev1.OCILayerSelector{
					MediaType: helmregistry.ChartLayerMediaType,
					Operation: "copy",
				},
			},
		},
	)
	writeDigestTrackingActive(t, root, "stable")
	digest := "sha256:" + strings.Repeat("abcdef0123456789", 4)
	return &store.SourceArtifact{FS: os.DirFS(root), LocalPath: root, Revision: "0.1.0@" + digest, Digest: digest}
}

func writeDigestTrackingActive(t *testing.T, root, marker string) {
	t.Helper()
	testutil.WriteManifests(
		t,
		root,
		"flux/active.yaml",
		&helmv2.HelmRelease{
			Name:      "active",
			Namespace: "flux-system",
			Spec: helmv2.HelmReleaseSpec{
				ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "fixture"},
				Values:   manifesttest.JSON(map[string]string{"marker": marker}),
			},
		},
	)
}

func assertDigestTrackingOutput(t *testing.T, run Rendered, disabled bool, marker string) {
	t.Helper()
	result := run.Result

	assert.FatalIf(t, result == nil, "%v", "render result unavailable")

	docs := outputByParent(result.Manifests)[testutil.HelmReleaseID("flux-system", "active")]
	assert.Equal(t, len(docs), 1)
	want := "fixture-0.1.0"
	if !disabled {
		artifact := run.store.GetArtifact(manifest.NamedResource{Group: manifest.SourceDomain, Kind: manifest.KindOCIRepository, Namespace: "flux-system", Name: "fixture"}, store.ArtifactContent).(*store.SourceArtifact)
		want += "_" + strings.TrimPrefix(artifact.Digest, "sha256:")[:12]
	}
	assert.Equal(t, docs[0]["metadata"].(map[string]any)["labels"].(map[string]any)["helm.sh/chart"], any(want))
	assert.Equal(t, docs[0]["data"].(map[string]any)["marker"], any(marker))
}

func TestOrchestrator_BootstrapChartDigestTracking(t *testing.T) {
	t.Parallel()
	for _, covered := range []bool{false, true} {
		for _, disabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("covered_%t/disabled_%t", covered, disabled), func(t *testing.T) {
				t.Parallel()
				root := t.TempDir()
				input := writeDigestTrackingTree(t, root)
				rel := "apps/hr.yaml"
				if !covered {
					rel = "flux/hr.yaml"
					testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources())
				}
				if !covered {
					testutil.WriteFile(
						t,
						root,
						"flux/kustomization.yaml",
						manifesttest.Resources("ks.yaml", "hr.yaml", "active.yaml", "source.yaml"),
					)
				}
				writeDigestTrackingRelease(t, root, rel, "true")
				o, err := newTestOrchestrator(
					t,
					Tree{Path: filepath.Join(root, "flux"), RepoRoot: root, Input: input},
					Config{
						Concurrency: 2,
						HelmOptions: helm.Options{DisableChartDigestTracking: disabled},
					},
				)
				assert.NoError(t, err)
				t.Cleanup(func() { o.stop() })
				assert.NoError(t, o.bootstrap(t.Context()))
				assert.Equal(t, o.hrc.Options.DisableChartDigestTracking, disabled)
				id := testutil.HelmReleaseID("flux-system", "flux-instance")
				assert.Equal(t, o.store.GetObject(id) == nil, true)
				_, indexed := o.index.Lookup(id)
				assert.Equal(t, indexed, true)
				writeDigestTrackingRelease(t, root, rel, "false")
				assert.NoError(t, o.bootstrap(t.Context()))
				assert.Equal(t, o.hrc.Options.DisableChartDigestTracking, disabled)
			})
		}
	}
}

func TestRenderTrees_ChartDigestTrackingFailureRetry(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	input := writeDigestTrackingTree(t, root)
	writeDigestTrackingRelease(t, root, "apps/hr.yaml", "true")
	tree := Tree{
		ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
		Path:     filepath.Join(root, "flux"),
		RepoRoot: root,
		Input:    input,
	}
	tree.BaseInput = &store.SourceArtifact{
		LocalPath: filepath.Join(root, "absent"),
		FS:        os.DirFS(filepath.Join(root, "absent")),
	}
	cfg := Config{CacheDir: t.TempDir(), Concurrency: 2}
	_, err := renderTreesForTest(t.Context(), t, []Tree{tree}, cfg)

	assert.FatalIf(t, err == nil, "%v", "expected unavailable baseline failure")

	writeDigestTrackingRelease(t, root, "apps/hr.yaml", "false")
	tree.BaseInput = nil
	runs, err := renderTreesForTest(t.Context(), t, []Tree{tree}, cfg)
	assert.NoError(t, err)

	assert.FatalIf(t, len(runs) != 1 || runs[0].Orchestrator == nil, "retry lost render: %v", runs)

	assert.Equal(t, runs[0].hrc.Options.DisableChartDigestTracking, false)
}

func TestOrchestrator_ChartDigestTrackingRenderedBoundary(t *testing.T) {
	t.Parallel()
	for _, producer := range []string{"file", "kustomization", "resourceset"} {
		t.Run(producer, func(t *testing.T) {
			t.Parallel()
			testOrchestratorChartDigestTrackingRenderedBoundaryCase(
				t,
				&producer,
			)
		},
		)
	}
}

func TestRenderTrees_ChartDigestTrackingIndependent(t *testing.T) {
	t.Parallel()

	baseRoot, headRoot := t.TempDir(), t.TempDir()
	baseInput := writeDigestTrackingTree(t, baseRoot)
	headInput := writeDigestTrackingTree(t, headRoot)
	writeDigestTrackingRelease(t, baseRoot, "apps/hr.yaml", "false")
	writeDigestTrackingRelease(t, headRoot, "apps/hr.yaml", "true")
	writeDigestTrackingActive(t, baseRoot, "base")
	writeDigestTrackingActive(t, headRoot, "head")
	owner := cachetest.New(t, "", sourcecache.New)
	for _, disabled := range []bool{false, true} {
		var previous []byte
		for range 2 {
			renderedTrees1, err := renderTreesForTest(t.Context(), t,
				[]Tree{
					{
						Path:      filepath.Join(baseRoot, "flux"),
						RepoRoot:  baseRoot,
						ID:        manifest.TreeID{Cluster: ".", Side: manifest.TreeBase},
						BaseInput: headInput,
						Input:     baseInput,
					},
					{
						Path:      filepath.Join(headRoot, "flux"),
						RepoRoot:  headRoot,
						ID:        manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
						Input:     headInput,
						BaseInput: baseInput,
					},
				},
				Config{
					Cache: owner, Concurrency: 2,
					HelmOptions: helm.Options{DisableChartDigestTracking: disabled},
				},
			)
			base, head := renderedTrees1[0], renderedTrees1[1]
			assert.NoError(t, err)
			assertDigestTrackingOutput(t, base, disabled, "base")
			assertDigestTrackingOutput(t, head, disabled, "head")
			output, err := json.Marshal([][]manifest.DocumentBatch{base.Result.Manifests, head.Result.Manifests})
			assert.NoError(t, err)
			if previous != nil {
				assert.Equal(t, string(output), string(previous))
			}
			previous = output
		}
	}
}

func TestRenderTrees_InjectedCacheRemainsCallerOwned(t *testing.T) {
	t.Parallel()

	for _, backing := range []string{"memory", "disk"} {
		t.Run(backing, func(t *testing.T) {
			t.Parallel()

			root := ""
			if backing == "disk" {
				root = t.TempDir()
			}
			c, err := sourcecache.New(t.Context(), root)

			assert.FatalIf(t, err != nil, "%v", err)

			t.Cleanup(func() { _ = c.Close() })
			calls := 0
			key := sourcecache.BlobKey{Content: "blob-owner-test"}
			produce := func(_ context.Context, w sourcecache.ProducerInput) (sourcecache.ProducerResult, error) {
				calls++
				_, localErr := io.WriteString(w, "held")
				return sourcecache.ProducerResult{}, localErr
			}
			_, _, _, err = c.Blob(t.Context(), key, &sourcecache.Policy{MaxAge: time.Hour}, produce)

			assert.FatalIf(t, err != nil, "%v", err)

			baseDir, headDir := t.TempDir(), t.TempDir()
			for _, dir := range []string{baseDir, headDir} {
				writeSubstitutionCluster(t, dir, "values", "value")
				testutil.WriteFile(t, dir, "kustomization.yaml", manifesttest.Resources("flux.yaml", "values.yaml"))
				testutil.WriteManifests(
					t,
					dir,
					"values.yaml",
					manifesttest.ConfigMap("apps", "values", map[string]string{"VALUE": "stable"}),
				)
			}
			configuredRoot := t.TempDir()
			renderedTrees2, err := renderTreesForTest(t.Context(), t,
				[]Tree{
					{RepoRoot: baseDir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeBase}},
					{RepoRoot: headDir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}},
				},
				Config{Cache: c, CacheDir: configuredRoot, Concurrency: 2},
			)
			base, head := renderedTrees2[0], renderedTrees2[1]

			assert.FatalIf(t, err != nil, "%v", err)

			assert.FatalIf(t, base.cache != c || head.cache != c || base.hrc.Helm == nil || head.hrc.Helm == nil ||
				base.ksc.Trees == nil ||
				head.ksc.Trees == nil, "%v", "diff sides did not wire both renderers through the selected owner")

			entries, err := os.ReadDir(configuredRoot)

			assert.FatalIf(
				t,
				err != nil || len(entries) != 0,
				"diff sides created independent cache backing: entries=%v err=%v",
				entries,
				err,
			)

			reader, _, _, err := c.Blob(t.Context(), key, &sourcecache.Policy{MaxAge: time.Hour}, produce)

			assert.FatalIf(t, err != nil, "%v", err)

			data, err := fs.ReadFile(reader, "content")

			assert.FatalIf(
				t,
				err != nil || string(data) != "held" || calls != 1,
				"caller cache after both sides stop: data=%q calls=%d err=%v",
				data,
				calls,
				err,
			)

			assert.NoError(t, os.Remove(filepath.Join(baseDir, "app", "cm.yaml")))
			renderedTrees3, err := renderTreesForTest(t.Context(), t,
				[]Tree{
					{RepoRoot: baseDir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeBase}},
					{RepoRoot: headDir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}},
				},
				Config{Cache: c, Concurrency: 2},
			)
			base, head = renderedTrees3[0], renderedTrees3[1]

			{
				_, ok := errors.AsType[*selection.FailuresError](
					err,
				)
				assert.FatalIf(
					t,
					!ok || base.Result == nil || len(base.Result.Failed) == 0 || head.Result == nil || len(head.Result.Manifests) == 0 ||
						head.Err != nil,
					"resource failure canceled healthy sibling: base=%+v head=%+v err=%v",
					base,
					head,
					err,
				)
			}

			for _, side := range []Rendered{base, head} {
				{
					_, innerLocalErr := side.inputs.Acquire(
						t.Context(),
						&source.HTTPRequest{URL: "://closed", Retry: sourcecache.RetryConfig{}, HeldSlot: nil},
					)
					assert.FatalIf(t, !errors.Is(
						innerLocalErr,
						fs.ErrClosed,
					), "partial side left TreeCache open: %v", innerLocalErr)
				}
			}
			_, _, _, err = c.Blob(t.Context(), key, &sourcecache.Policy{MaxAge: time.Hour}, nil)
			assert.NoError(t, err)
		})
	}
}

func testOrchestratorChartDigestTrackingRenderedBoundaryCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	root := t.TempDir()
	input := writeDigestTrackingTree(t, root)
	switch *testCaseInput {
	case "file":
		writeDigestTrackingRelease(t, root, "apps/hr.yaml", "true")
	case "kustomization":
		writeDigestTrackingRelease(t, root, "apps/hr.yaml", "${GATE}")
	default:
		testutil.WriteManifests(
			t,
			root,
			"apps/hr.yaml",
			&fluxopv1.ResourceSet{
				Name:      "instance",
				Namespace: "flux-system",
				Spec: fluxopv1.ResourceSetSpec{
					Inputs: []fluxopv1.ResourceSetInput{{"gate": manifesttest.JSON("true")}},
					ResourcesTemplate: manifesttest.Manifests(
						&helmv2.HelmRelease{
							Name:      "flux-instance",
							Namespace: "flux-system",
							Spec: helmv2.HelmReleaseSpec{
								Suspend: true,
								ChartRef: &helmv2.CrossNamespaceSourceReference{
									Kind: sourcev1.OCIRepositoryKind,
									Name: "fixture",
								},
								Values: manifesttest.JSON(
									map[string]any{
										"instance": map[string]any{
											"kustomize": map[string]any{
												"patches": []any{
													map[string]any{
														"patch": "DisableChartDigestTracking=<< inputs.gate >>",
													},
												},
											},
										},
									},
								),
							},
						},
					),
				},
			},
		)
	}
	owner := cachetest.New(t, "", sourcecache.New)
	for _, disabled := range []bool{false, true} {
		var previous []byte
		for range 2 {
			o, err := newTestOrchestrator(
				t,
				Tree{Path: filepath.Join(root, "flux"), RepoRoot: root, Input: input},
				Config{
					Cache: owner, Concurrency: 2,
					HelmOptions: helm.Options{DisableChartDigestTracking: disabled},
				},
			)
			assert.NoError(t, err)
			t.Cleanup(func() { o.stop() })
			assert.NoError(t, o.bootstrap(t.Context()))
			assert.Equal(t, o.hrc.Options.DisableChartDigestTracking, disabled)
			res, err := o.render(t.Context(), t)
			assert.NoError(t, err)
			assertDigestTrackingOutput(t, Rendered{Orchestrator: o, Result: res}, disabled, "stable")
			hr, ok := o.store.Get[*manifest.HelmRelease](testutil.HelmReleaseID("flux-system", "flux-instance"))

			assert.FatalIf(t, !ok, "%v", "matching rendered release missing")

			instance := hr.Values["instance"].(map[string]any)
			patches := instance["kustomize"].(map[string]any)["patches"].([]any)
			assert.Equal(
				t,
				strings.Contains(
					patches[0].(map[string]any)["patch"].(string),
					"DisableChartDigestTracking=true",
				),
				true,
			)
			assert.Equal(t, o.hrc.Options.DisableChartDigestTracking, disabled)
			output, err := json.Marshal(res.Manifests)
			assert.NoError(t, err)
			if previous != nil {
				assert.Equal(t, string(output), string(previous))
			}
			previous = output
		}
	}
}
