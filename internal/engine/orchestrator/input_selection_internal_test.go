package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/testutil/networktest"

	"github.com/home-operations/flate/internal/engine/schedule"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/engine/baseline"
	"github.com/home-operations/flate/internal/engine/change"
	controllerbase "github.com/home-operations/flate/internal/engine/controllers/base"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAppendHistoryQuery_DistinctOrigins(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, head string
		want       []manifest.SourceEvidence
	}{
		{"shared", "/base", []manifest.SourceEvidence{{Source: manifest.SourceIdentity{Root: "/base"}, Path: "app.yaml"}}},
		{"distinct", "/head", []manifest.SourceEvidence{
			{Source: manifest.SourceIdentity{Root: "/base"}, Path: "app.yaml"},
			{Source: manifest.SourceIdentity{Root: "/head"}, Path: "app.yaml"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			left := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: "/base", FS: fstest.MapFS{}}
			right := &store.SourceArtifact{
				Provider: store.ProviderInput, LocalPath: tc.head,
				FS: fstest.MapFS{"app.yaml": {Data: []byte("new")}},
			}
			delta, err := change.Detect(t.Context(), left, right, change.DetectConfig{})
			assert.NoError(t, err)
			query := new(Orchestrator).appendHistoryQuery(nil, manifest.BootstrapSourceID, delta)
			assert.Diff(t, query, tc.want)
		})
	}
}

func TestRenderTrees_UnchangedNamedSelection(t *testing.T) {
	t.Parallel()
	roots := unchangedNamedSelectionRoots(t)
	runs, err := renderTreesForTest(t.Context(), t, []Tree{
		{ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeBase}, Path: roots[0]},
		{ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}, Path: roots[1]},
	}, Config{Concurrency: 2})
	assert.NoError(t, err)
	candidate := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "unrelated", manifest.NamedResource{})
	for i := range runs {
		runs[i].Result.lookupEvidence = []selection.LookupFailure{{
			Package: manifest.DiagnosticFor(candidate.Named(), candidate),
			Path:    roots[i],
			Cause:   fmt.Errorf("broken candidate"),
		}}
	}
	for _, id := range []manifest.NamedResource{
		testutil.KustomizationID("flux-system", "app-a"), testutil.HelmReleaseID("flux-system", "release"),
	} {
		t.Run(id.Kind, func(t *testing.T) {
			t.Parallel()
			projectedResults0, projectionErrors0 := Select(runs, err, []manifest.NamedResource{id}, nil)
			selected, selectedErr, remainder := projectedResults0, projectionErrors0.Selected, projectionErrors0.Remaining
			assert.NoError(t, selectedErr)
			assert.NoError(t, remainder)
			assert.Equal(t, len(selected), 2)
			for side, result := range selected {
				_, known := runs[side].index.Lookup(id)
				assert.Equal(t, known, true)
				assert.Equal(t, runs[side].store.GetObject(id) == nil, true)
				assert.Equal(t, result.LookupMatched, true)
				assert.Equal(t, result.LookupFailed, false)
				assert.Equal(t, result.Counts[id.Kind], 1)
				assert.Equal(t, result.Statuses[id].Outcome(), store.OutcomeUnchanged)
				if len(result.Objects) != 1 {
					t.Fatalf("side %d: unchanged named declaration missing: %+v", side, result)
				}
				assert.Equal(t, result.Objects[0].Named(), id)
				assert.Equal(t, manifest.KindOf(result.Objects[0]), id.KindInfo())
				switch obj := result.Objects[0].(type) {
				case *manifest.Kustomization:
					assert.Equal(t, obj.Path, "./apps/app-a")
					assert.Equal(
						t,
						obj.SourceID(),
						manifest.NamedResource{
							Group:     manifest.SourceDomain,
							Kind:      manifest.KindGitRepository,
							Namespace: "flux-system",
							Name:      "flux-system",
						},
					)
					assert.Equal(t, obj.Labels["team"], "platform")
					assert.Equal(t, obj.Prune && obj.Wait && obj.Suspend, true)
					assert.Equal(t, obj.TargetNamespace, "workloads")
				case *manifest.HelmRelease:
					assert.Equal(t, obj.Chart.Name, "demo")
					assert.Equal(t, obj.Chart.Version, "2.3.4")
					assert.Equal(t, obj.ChartVersion(), "2.3.4")
					assert.Equal(
						t,
						obj.ChartSource(),
						manifest.NamedResource{
							Group: manifest.SourceDomain, Kind: manifest.KindHelmChart,
							Namespace: "flux-system", Name: "flux-system-release",
						},
					)
					assert.Equal(t, obj.ReleaseName(), "chosen-name")
					assert.Equal(t, obj.TargetNamespace, "workloads")
					assert.Equal(t, obj.Suspend, true)
					assert.Equal(t, obj.Labels["team"], "platform")
					assert.Equal(t, obj.Values == nil, true)
				default:
					t.Fatalf("catalog returned another manifest kind: %T", obj)
				}
				assert.Equal(t, len(result.Manifests), 0)
			}
			projectedResults1, projectionErrors1 := Select(
				runs,
				err,
				[]manifest.NamedResource{id},
				map[string]string{"team": "other"},
			)
			filtered, selectedErr, remainder := projectedResults1, projectionErrors1.Selected, projectionErrors1.Remaining
			assert.NoError(t, selectedErr)
			assert.NoError(t, remainder)
			for _, result := range filtered {
				assert.Equal(t, result.Counts[id.Kind], 1)
				assert.Equal(t, len(result.Objects), 0)
				assert.Equal(t, result.LookupMatched, true)
				assert.Equal(t, result.LookupFailed, false)
			}
			full, fullErr := renderTreesForTest(t.Context(), t,
				[]Tree{{Path: roots[0], ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
				Config{Concurrency: 2, Selection: selection.Request{Roots: []manifest.NamedResource{id}}},
			)
			assert.NoError(t, fullErr)
			projectedResults2, projectionErrors2 := Select(full, fullErr, []manifest.NamedResource{id}, nil)
			objects, selectedErr, remainder := projectedResults2, projectionErrors2.Selected, projectionErrors2.Remaining
			assert.NoError(t, selectedErr)
			assert.NoError(t, remainder)
			assert.Equal(t, len(objects[0].Objects), 1)
			assert.Equal(t, full[0].store.GetObject(id) != nil, true)
			switch obj := objects[0].Objects[0].(type) {
			case *manifest.Kustomization:
				assert.Equal(t, obj.Interval.Duration, time.Hour)
			case *manifest.HelmRelease:
				assert.Equal(t, obj.Values["payload"], any("must-not-be-retained"))
			}
		})
	}
}

func TestRenderTrees_SelectedSelfSourceReproducer(t *testing.T) {
	t.Parallel()
	fixture := newSelectedSelfFixture(t, false)
	fixture.assertBootstrap(t)
	cfg, root, source := fixture.cfg, fixture.root, fixture.source
	const url = "git://fixture.invalid/cluster"
	for _, cold := range []bool{false, true} {
		for run := range 2 {
			runCfg := cfg.Config
			if cold {
				runCfg.Cache = cachetest.New(t, "", sourcecache.New)
			}
			renderedTrees1, err := renderTreesForTest(t.Context(), t, []Tree{
				{
					RepoRoot: cfg.BaseInput.LocalPath, SelfURLs: []string{url},
					ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeBase},
					ExternalChanges: cfg.ExternalChanges, Input: cfg.BaseInput, BaseInput: cfg.Input,
				},
				{
					RepoRoot: root, SelfURLs: []string{url},
					ID:    manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
					Input: cfg.Input, BaseInput: cfg.BaseInput, ExternalChanges: cfg.ExternalChanges,
				},
			}, runCfg)
			base, head := renderedTrees1[0], renderedTrees1[1]
			assert.NoError(t, err)
			delta, err := change.Detect(
				t.Context(),
				base.store.GetArtifact(source, store.ArtifactContent).(*store.SourceArtifact),
				head.store.GetArtifact(source, store.ArtifactContent).(*store.SourceArtifact),
				change.DetectConfig{},
			)
			assert.NoError(t, err)
			assert.Diff(t, delta.Paths(), []string(nil))
			for side, rendered := range []Rendered{base, head} {
				fixture.assertWork(t, rendered, side, cold)
				assert.Equal(t, len(selectionNamesForTest(rendered.selection, rendered.store, rendered.index)), 0)
				assert.Equal(t, len(rendered.Result.Manifests), 0)
				assert.Equal(t, rendered.selection.Snapshot().Reconcile(rendered.entryBinding.Producer), false)
				t.Logf("paired run=%d side=%d unchanged root and source payload excluded", run, side)
			}
		}
	}
}

func TestRenderTrees_SelectedSelfNamedBranch(t *testing.T) {
	t.Parallel()
	fixture := newSelectedSelfFixture(t, true)
	cfg := fixture.cfg
	inputs := [2]*store.SourceArtifact{cfg.BaseInput, cfg.Input}
	trees := make([]Tree, len(inputs))
	for side, input := range inputs {
		trees[side] = Tree{
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
			RepoRoot: input.LocalPath, SelfURLs: cfg.SelfURLs,
			Input: input, BaseInput: inputs[1-side], ExternalChanges: cfg.ExternalChanges,
		}
	}
	runs, err := renderTreesForTest(t.Context(), t, trees, cfg.Config)
	assert.NoError(t, err)
	assert.FatalIf(t, len(runs) != len(trees), "got %d comparison sides, want %d", len(runs), len(trees))
	for side, want := range []string{"before", "after"} {
		input, _ := runs[side].store.GetArtifact(fixture.source, store.ArtifactContent).(*store.SourceArtifact)
		if input == nil {
			t.Fatalf("side %d lost its source artifact", side)
		}
		assert.Equal(t, input.Provider, store.ProviderAlias)
		output, err := fs.ReadFile(input.FS, "apps/cm.yaml")
		assert.NoError(t, err)
		if string(
			output,
		) != manifesttest.YAML(
			manifesttest.ConfigMap("", "selected", map[string]string{"value": want}),
		) {
			t.Fatalf("side %d lost its preview: %s", side, output)
		}
		output, err = json.Marshal(runs[side].Result.Manifests)
		assert.NoError(t, err)
		if !strings.Contains(string(output), `"value":"`+want+`"`) {
			t.Fatalf("side %d lost its rendered preview: %s", side, output)
		}
	}
}

func TestRenderTrees_LocalAliasSelfProducer(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	repo := testutil.GitInit(t, root)
	const url = "git://fixture.invalid/cluster"
	testutil.WriteFile(
		t,
		root,
		"flux/kustomization.yaml",
		manifesttest.Resources("source.yaml", "root.yaml", "apps.yaml"),
	)
	testutil.WriteFile(
		t,
		root,
		"flux/source.yaml",
		manifesttest.YAML(
			manifesttest.GitRepository("flux-system", "cluster", "git://fixture.invalid/cluster"),
		),
	)
	for _, name := range []string{"root", "apps"} {
		path := "./apps"
		if name == "root" {
			path = "./flux"
		}
		testutil.WriteManifests(
			t,
			root,
			"flux/"+name+".yaml",
			manifesttest.KustomizationFrom("flux-system", name, path, manifesttest.GitSource("", "cluster")),
		)
	}
	testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"apps/cm.yaml",
		manifesttest.ConfigMap("", "selected", map[string]string{"value": "before"}),
	)
	testutil.GitCommitAll(
		t,
		repo,
		"before",
		&git.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@e", When: time.Unix(0, 0)}},
	)
	testutil.WriteManifests(
		t,
		root,
		"apps/cm.yaml",
		manifesttest.ConfigMap("", "selected", map[string]string{"value": "after"}),
	)
	cache := cachetest.New(t, "", sourcecache.New)
	selected, err := baseline.AutoResolve(
		t.Context(),
		baseline.Config{Network: networktest.New(t), Path: root, Base: "HEAD", Cache: cache},
	)
	assert.NoError(t, err)
	trees := make([]Tree, 0, 2)
	for side, input := range []*store.SourceArtifact{selected.BaseInput, selected.Source} {
		trees = append(
			trees,
			Tree{
				ID: manifest.TreeID{
					Cluster: ".",
					Side:    manifest.TreeSide(side),
				},
				Path:            filepath.Join(input.LocalPath, "flux"),
				RepoRoot:        input.LocalPath,
				Input:           input,
				SelfURLs:        []string{url},
				ExternalChanges: selected.Changes,
			},
		)
	}
	rendered, err := renderTreesForTest(t.Context(), t, trees, Config{Cache: cache, Concurrency: 2})
	assert.NoError(t, err)
	for side, result := range rendered {
		value := "before"
		if side == 1 {
			value = "after"
		}
		output, err := json.Marshal(result.Result.Manifests)
		assert.NoError(t, err)
		if !strings.Contains(string(output), "\"value\":\""+value+"\"") {
			t.Fatalf("side %d lost selected output: %s", side, output)
		}
		source := (&manifest.GitRepository{Name: "cluster", Namespace: "flux-system"}).Named()
		input, _ := result.store.GetArtifact(source, store.ArtifactContent).(*store.SourceArtifact)
		if input == nil || (input.Provider != store.ProviderAlias) || input.LocalPath == trees[side].Input.LocalPath {
			t.Fatalf("side %d did not exercise a distinct admitted alias: %+v", side, input)
		}
	}
}

type selectedSelfFixture struct {
	root       string
	source     manifest.NamedResource
	entry      manifest.NamedResource
	admissions map[manifest.NamedResource]uint64
	want       []string
	cfg        treeConfig
}

func (f *selectedSelfFixture) assertWork(t *testing.T, rendered Rendered, side int, cold bool) {
	t.Helper()
	source, entry, admissions := f.source, f.entry, f.admissions
	assert.Equal(t, rendered.entryBinding.Producer, entry)
	assert.Diff(t, witnessWork(rendered.Result.Work, manifest.WorkAdmission), admissions)
	assert.Equal(
		t,
		workCounts(rendered.Result.Work, manifest.NamedResource{}, manifest.WorkAdmission),
		manifest.WorkCounts{Attempts: 3, Completed: 3},
	)
	for _, phase := range []manifest.WorkPhase{
		manifest.WorkHelm,
		manifest.WorkPostRender,
		manifest.WorkSubstitution,
		manifest.WorkEvaluation,
		manifest.WorkIndexDecode,
		manifest.WorkChartDecode,
	} {
		assert.Diff(t, witnessWork(rendered.Result.Work, phase), map[manifest.NamedResource]uint64{})
	}
	assert.Diff(t, witnessWork(rendered.Result.Work, manifest.WorkKustomize), map[manifest.NamedResource]uint64{})
	assert.Diff(
		t,
		witnessWork(rendered.Result.Work, manifest.WorkAcquisition),
		map[manifest.NamedResource]uint64{source: 2},
	)
	assert.Equal(
		t,
		workCounts(rendered.Result.Work, source, manifest.WorkAcquisition),
		manifest.WorkCounts{Attempts: 2, Completed: 2, LocalAcquisitions: 2},
	)
	assert.Diff(
		t,
		witnessWork(rendered.Result.Work, manifest.WorkCache),
		map[manifest.NamedResource]uint64{},
	)
	assert.Diff(t, witnessWork(rendered.Result.Work, manifest.WorkValidation), map[manifest.NamedResource]uint64{})
	assert.Equal(
		t,
		workCounts(rendered.Result.Work, manifest.NamedResource{}, manifest.WorkCache),
		manifest.WorkCounts{},
	)
	assert.Equal(
		t,
		workCounts(rendered.Result.Work, manifest.NamedResource{}, manifest.WorkValidation),
		manifest.WorkCounts{},
	)
	preparation := f.assertRecords(t, rendered, side, cold)
	f.assertPreparation(t, preparation, side)
}

func newSelectedSelfFixture(t *testing.T, namedBranch bool) selectedSelfFixture {
	t.Helper()
	root := t.TempDir()
	repo := testutil.GitInit(t, root)
	const url = "git://fixture.invalid/cluster"
	source := (&manifest.GitRepository{Name: "cluster", Namespace: "flux-system"}).Named()
	entry := manifest.NamedResource{
		Group:     manifest.FluxKustomizeDomain,
		Kind:      manifest.KindKustomization,
		Namespace: "\x00",
		Name:      ".",
	}
	admissions := map[manifest.NamedResource]uint64{source: 1, manifest.BootstrapSourceID: 1, entry: 1}
	const applications = 3
	want := make([]string, 0, applications+2)
	want = append(
		want,
		source.String(),
		(manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "selected"}).String(),
	)
	resources := make([]string, 0, applications+1)
	resources = append(resources, "source.yaml")
	ref := plumbing.NewTagReferenceName("selected")
	refSpec := &sourcev1.GitRepositoryRef{Tag: ref.Short()}
	if namedBranch {
		ref = plumbing.NewBranchReferenceName("selected")
		refSpec = &sourcev1.GitRepositoryRef{Name: ref.String()}
	}
	gitSource := manifesttest.GitRepository("flux-system", "cluster", url)
	gitSource.Spec.Reference = refSpec
	testutil.WriteManifests(t, root, "source.yaml", gitSource)
	for i := range applications {
		name := fmt.Sprintf("app-%03d", i)
		id := testutil.KustomizationID("flux-system", name)
		want = append(want, id.String())
		resources = append(resources, name+".yaml")
		testutil.WriteManifests(
			t,
			root,
			name+".yaml",
			manifesttest.KustomizationFrom(id.Namespace, name, "./apps", manifesttest.GitSource("", "cluster")),
		)
	}
	testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.Resources(resources...))
	slices.Sort(want)
	testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"apps/cm.yaml",
		manifesttest.ConfigMap("", "selected", map[string]string{"value": "before"}),
	)
	baseHash := testutil.GitCommitAll(
		t,
		repo,
		"before",
		&git.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@e", When: time.Unix(0, 0)}},
	)
	testutil.WriteManifests(
		t,
		root,
		"apps/cm.yaml",
		manifesttest.ConfigMap("", "selected", map[string]string{"value": "after"}),
	)
	headHash := testutil.GitCommitAll(
		t,
		repo,
		"after",
		&git.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@e", When: time.Unix(0, 0)}},
	)
	assert.NoError(
		t,
		repo.Storer.SetReference(plumbing.NewHashReference(ref, headHash)),
	)
	cache := cachetest.New(t, "", sourcecache.New)
	selected, err := baseline.AutoResolve(
		t.Context(),
		baseline.Config{Network: networktest.New(t), Path: root, Base: baseHash.String(), Cache: cache},
	)
	assert.NoError(t, err)

	cfg := treeConfig{
		RecordWork:      true,
		Cache:           cache,
		Concurrency:     2,
		Input:           selected.Source,
		BaseInput:       selected.BaseInput,
		ExternalChanges: selected.Changes,
		SelfURLs:        []string{url},
	}
	return selectedSelfFixture{
		root: root, source: source, entry: entry, admissions: admissions,
		want: want, cfg: cfg,
	}
}

func unchangedNamedSelectionRoots(t *testing.T) [2]string {
	t.Helper()
	roots := [2]string{t.TempDir(), t.TempDir()}
	for _, root := range roots {
		writeCluster(t, root, "same", "same")
		testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.Resources("ks-a.yaml", "ks-b.yaml", "hr.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"ks-a.yaml",
			&kustomizev1.Kustomization{
				Name:      "app-a",
				Namespace: "flux-system",
				Labels:    map[string]string{"team": "platform"},
				Spec: kustomizev1.KustomizationSpec{
					Interval:        metav1.Duration{Duration: time.Hour},
					Path:            "./apps/app-a",
					SourceRef:       manifesttest.GitSource("flux-system", "flux-system"),
					TargetNamespace: "workloads",
					Prune:           true,
					Wait:            true,
					Suspend:         true,
				},
			},
		)
		testutil.WriteManifests(
			t,
			root,
			"hr.yaml",
			&helmv2.HelmRelease{
				Name:      "release",
				Namespace: "flux-system",
				Labels:    map[string]string{"team": "platform"},
				Spec: helmv2.HelmReleaseSpec{
					Interval:        metav1.Duration{Duration: time.Hour},
					ReleaseName:     "chosen-name",
					TargetNamespace: "workloads",
					Suspend:         true,
					Chart: &helmv2.HelmChartTemplate{
						Spec: helmv2.HelmChartTemplateSpec{
							Chart:   "demo",
							Version: "2.3.4",
							SourceRef: &helmv2.CrossNamespaceObjectReference{
								Kind: sourcev1.HelmRepositoryKind,
								Name: "charts",
							},
						},
					},
					Values: manifesttest.JSON(map[string]string{"payload": "must-not-be-retained"}),
				},
			},
		)
	}
	return roots
}

func (f *selectedSelfFixture) assertPreparation(
	t *testing.T,
	preparation map[manifest.WorkKey]manifest.WorkCounts,
	side int,
) {
	t.Helper()
	source := f.source
	bootstrapKey := manifest.WorkKey{
		Owner:  manifest.BootstrapSourceID,
		Source: manifest.BootstrapSourceID,
		Phase:  manifest.WorkPreparation,
	}
	assert.Equal(t, preparation[bootstrapKey], manifest.WorkCounts{})
	rootEntries := uint64(29)
	if side == 0 {
		rootEntries = 69
	}
	assertWitnessPreparations(
		t,
		preparation,
		map[manifest.WorkKey]manifest.WorkCounts{
			{Source: source, Phase: manifest.WorkPreparation}: {FileEntries: 2, ReaderEdges: 1},
			{Source: manifest.BootstrapSourceID, Phase: manifest.WorkPreparation}: {
				Attempts:       3,
				Completed:      3,
				FileEntries:    rootEntries,
				ReaderEdges:    12,
				OwnerPrepares:  3,
				RawKeyPrepares: 0,
			},
			{Owner: source, Source: source, Phase: manifest.WorkPreparation}: {
				Attempts:      1,
				Completed:     1,
				FileEntries:   2,
				ReaderEdges:   1,
				OwnerPrepares: 1,
			},
		},
	)
}

func (f *selectedSelfFixture) assertRecords(
	t *testing.T,
	rendered Rendered,
	side int,
	cold bool,
) map[manifest.WorkKey]manifest.WorkCounts {
	t.Helper()
	source := f.source
	preparation := map[manifest.WorkKey]manifest.WorkCounts{}
	var cacheInput string
	for recordIndex := range rendered.Result.Work {
		record := &rendered.Result.Work[recordIndex]
		assert.Equal(t, record.Key.Tree, manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)})
		assert.Equal(t, record.Counts.RemoteTransfers, uint64(0))
		if record.Key.Phase == manifest.WorkAcquisition {
			assert.Equal(t, record.Key.Owner, source)
			assert.Equal(t, record.Key.Source, source)
			assert.Equal(t, record.Key.Input, "")
		} else if record.Key.Phase != manifest.WorkPreparation {
			assert.Equal(t, record.Key.Source, manifest.BootstrapSourceID)
		}
		if record.Key.Phase == manifest.WorkPreparation {
			key := record.Key
			key.Input, key.Tree = "", manifest.TreeID{}
			counts := preparation[key]
			counts.Add(&record.Counts)
			preparation[key] = counts
		}
		if record.Key.Phase == manifest.WorkCache {
			want := manifest.WorkCounts{Attempts: 1, Completed: 1, CacheService: 1}
			if cold && record.Key.Owner == (manifest.NamedResource{}) {
				want.CacheService = 0
			}
			assert.Equal(t, record.Counts, want)
			assert.Equal(t, record.Key.Input != "", true)
			if cacheInput == "" {
				cacheInput = record.Key.Input
			}
			assert.Equal(t, record.Key.Input, cacheInput)
		}
	}
	return preparation
}

func (f *selectedSelfFixture) assertBootstrap(t *testing.T) {
	t.Helper()
	cfg, want := f.cfg, f.want
	for side := range 2 {
		one := cfg
		if side == 0 {
			one.Input, one.BaseInput = cfg.BaseInput, cfg.Input
		}
		one.Path = one.Input.LocalPath
		one.ID = manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)}
		o, err := newTestOrchestrator(t, one.Tree, one.Config)
		assert.NoError(t, err)
		assert.NoError(t, o.bootstrap(t.Context()))
		var execution *controllerbase.Execution
		o.tasks.Go(t.Context(), "bootstrap-proof", func(ctx context.Context) {
			execution = o.src.ReconcileNode(ctx, manifest.BootstrapSourceID, manifest.DrainNone, schedule.Result{})
		})
		o.tasks.BlockTillDone()
		assert.Equal(
			t,
			workCounts(o.freezeWork(), manifest.BootstrapSourceID, manifest.WorkPreparation),
			manifest.WorkCounts{Attempts: 1, Completed: 1, OwnerPrepares: 1},
		)
		execution.Close()
		if side == 0 {
			assert.Equal(t, len(selectionNamesForTest(o.selection, o.store, o.index)), 0)
		} else {
			assert.Diff(t, selectionNamesForTest(o.selection, o.store, o.index), want)
		}
		t.Logf("current-only side=%d exact keep=%v", side, selectionNamesForTest(o.selection, o.store, o.index))
		o.stop()
	}
}
