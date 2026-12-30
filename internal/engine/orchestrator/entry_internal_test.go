package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/kustomize"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

//nolint:paralleltest // The qualification witnesses replace the process-wide logger.
func TestRender_EntryDeclarationQualifiesOpaqueApplier(t *testing.T) {
	t.Run("settled_candidates", testRenderChangedLiteralEntryDrainsSettledCandidates)
	t.Run("supplied applications", testSuppliedApplications)
	for _, scenario := range []string{"declaration", "templated_group", "mutable_chart", "nested_chart", "nested_unchanged", "incomplete_inputs", "content", "owned_source"} {
		t.Run(scenario, func(t *testing.T) {
			testRenderEntryDeclarationQualifiesOpaqueApplierCase(
				t,
				&scenario,
			)
		},
		)
	}
}

func testRenderEntryDeclarationQualifiesOpaqueApplierCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()
	declaration := (*testCaseInput) != "content" && (*testCaseInput) != "owned_source"
	nested := (*testCaseInput) == "nested_chart" || (*testCaseInput) == "nested_unchanged"
	workload := "workload"
	if (*testCaseInput) == "owned_source" {
		workload = "entry/workload"
	}
	root, original, chart := testutil.TempDir(t), testutil.TempDir(t), t.TempDir()
	const url = "https://example.test/entry/repo"
	for _, dir := range []string{root, original} {
		testutil.GitInit(t, dir)
		testutil.WriteFile(
			t,
			dir,
			"entry/source.yaml",
			manifesttest.YAML(
				manifesttest.GitRepository("apps", "self", "https://example.test/entry/repo"),
			),
		)
		testutil.WriteFile(
			t,
			dir,
			"entry/chart.yaml",
			manifesttest.YAML(
				&sourcev1.OCIRepository{
					Name:      "chart",
					Namespace: "apps",
					Spec: sourcev1.OCIRepositorySpec{
						URL:       "oci://fixture.invalid/chart",
						Reference: &sourcev1.OCIRepositoryRef{Tag: "1.0.0"},
					},
				},
			),
		)
		testutil.WriteManifests(
			t,
			dir,
			"entry/generator.yaml",
			&helmv2.HelmRelease{
				Name:      "generator",
				Namespace: "apps",
				Spec: helmv2.HelmReleaseSpec{
					Interval: metav1.Duration{Duration: time.Hour},
					ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "chart"},
				},
			},
		)
		owner := manifesttest.KustomizationFrom("apps", "child", "./"+workload, manifesttest.GitSource("", "self"))
		owner.Spec.Interval.Duration = time.Hour
		testutil.WriteManifests(t, dir, "entry/child.yaml", owner)
		testutil.WriteFile(t, dir, workload+"/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(
			t,
			dir,
			workload+"/cm.yaml",
			manifesttest.ConfigMap("apps", "workload", map[string]string{"value": "old"}),
		)
		if *testCaseInput == "content" {
			testutil.WriteManifests(t, dir, "entry/sibling/child.yaml", manifesttest.ConfigMap("apps", "sibling", nil))
			unrelated := testutil.HelmRelease(
				"unrelated",
				"apps",
				"unrelated-chart",
				manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "self"},
			)
			unrelated.Spec.Interval.Duration = time.Hour
			testutil.WriteManifests(t, dir, "entry/unrelated.yaml", unrelated)
			testutil.WriteFile(
				t,
				dir,
				"unrelated-chart/Chart.yaml",
				manifesttest.ChartMetadata("unrelated", "1.0.0"),
			)
			testutil.WriteFile(
				t,
				dir,
				"unrelated-chart/templates/application.yaml",
				manifesttest.YAML(
					&fluxopv1.FluxInstance{
						Name:      "unrelated",
						Namespace: "apps",
						Spec: fluxopv1.FluxInstanceSpec{
							Sync: &fluxopv1.Sync{
								Name: "unrelated-sync",
								Kind: sourcev1.GitRepositoryKind,
								URL:  "https://example.test/entry/repo",
								Ref:  "refs/heads/main",
								Path: "./unrelated",
							},
						},
					},
				),
			)
			testutil.WriteFile(t, dir, "unrelated/kustomization.yaml", manifesttest.Resources("cm.yaml"))
			testutil.WriteManifests(t, dir, "unrelated/cm.yaml", manifesttest.ConfigMap("apps", "unrelated", nil))
		}
		if (*testCaseInput) == "owned_source" {
			testutil.WriteFile(t, dir, workload+"/kustomization.yaml", manifesttest.Resources("cm.yaml", "input.yaml"))
			testutil.WriteFile(
				t,
				dir,
				workload+"/input.yaml",
				manifesttest.YAML(
					&sourcev1.OCIRepository{
						Name:      "input",
						Namespace: "apps",
						Spec: sourcev1.OCIRepositorySpec{
							URL:       "oci://fixture.invalid/input",
							Reference: &sourcev1.OCIRepositoryRef{Tag: "old"},
						},
					},
				),
			)
		}
	}
	syncPath := "./entry"
	if *testCaseInput == "content" {
		syncPath = "./entry/sibling"
	}
	testutil.WriteFile(t, chart, "fixture/Chart.yaml", manifesttest.ChartMetadata("fixture", "1.0.0"))
	testutil.WriteFile(
		t,
		chart,
		"fixture/templates/application.yaml",
		manifesttest.YAML(
			&fluxopv1.FluxInstance{
				Name:      "applies-entry",
				Namespace: "apps",
				Spec: fluxopv1.FluxInstanceSpec{
					Sync: &fluxopv1.Sync{
						Name: "self",
						Kind: sourcev1.GitRepositoryKind,
						URL:  "https://example.test/entry/repo",
						Ref:  "refs/heads/main",
						Path: syncPath,
					},
				},
			},
		),
	)
	if (*testCaseInput) == "templated_group" {
		fluxInstance := &unstructured.Unstructured{
			Object: manifesttest.Document(
				&metav1.PartialObjectMetadata{
					APIVersion: "{{ printf \"%s.%s\" \"fluxcd\" \"controlplane.io/v1\" }}",
					Kind:       "FluxInstance",
					Name:       "applies-entry",
					Namespace:  "apps",
				},
			),
		}
		fluxInstance.Object["spec"] = map[string]any{
			"sync": map[string]any{
				"name": "self",
				"kind": "GitRepository",
				"url":  "https://example.test/entry/repo",
				"ref":  "refs/heads/main",
				"path": "./entry",
			},
		}
		testutil.WriteFile(
			t,
			chart,
			"fixture/templates/application.yaml",
			manifesttest.YAML(fluxInstance),
		)
	}
	var charts map[manifest.NamedResource]string
	if nested {
		child := t.TempDir()
		charts = map[manifest.NamedResource]string{
			{Group: manifest.SourceDomain, Kind: manifest.KindOCIRepository, Namespace: "apps", Name: "nested-chart"}: child,
		}
		for _, dir := range []string{root, original} {
			testutil.WriteFile(
				t,
				dir,
				"entry/nested-chart.yaml",
				manifesttest.YAML(
					&sourcev1.OCIRepository{
						Name:      "nested-chart",
						Namespace: "apps",
						Spec: sourcev1.OCIRepositorySpec{
							URL:       "oci://fixture.invalid/nested",
							Reference: &sourcev1.OCIRepositoryRef{Tag: "1.0.0"},
						},
					},
				),
			)
		}
		testutil.WriteFile(t, child, "fixture/Chart.yaml", manifesttest.ChartMetadata("fixture", "1.0.0"))
		testutil.WriteFile(
			t,
			child,
			"fixture/templates/application.yaml",
			manifesttest.YAML(
				&fluxopv1.FluxInstance{
					Name:      "{{ .Values.applier }}",
					Namespace: "apps",
					Spec: fluxopv1.FluxInstanceSpec{
						Sync: &fluxopv1.Sync{
							Name: "self",
							Kind: sourcev1.GitRepositoryKind,
							URL:  "https://example.test/entry/repo",
							Ref:  "refs/heads/main",
							Path: "./entry",
						},
					},
				},
			),
		)
		testutil.WriteManifests(
			t,
			chart,
			"fixture/templates/application.yaml",
			&helmv2.HelmRelease{
				Name:      "nested",
				Namespace: "apps",
				Spec: helmv2.HelmReleaseSpec{
					Interval: metav1.Duration{Duration: time.Hour},
					ChartRef: &helmv2.CrossNamespaceSourceReference{
						Kind: sourcev1.OCIRepositoryKind,
						Name: "nested-chart",
					},
					Values: manifesttest.JSON(map[string]string{"applier": "applies-entry"}),
				},
			},
		)
	}
	before := testDirectoryInput(t, original)
	file := workload + "/cm.yaml"
	switch {
	case declaration:
		file = "entry/child.yaml"
		childOwner := manifesttest.KustomizationFrom("apps", "child", "./workload", manifesttest.GitSource("", "self"))
		childOwner.Spec.Interval.Duration = time.Hour
		childOwner.Spec.Timeout = &metav1.Duration{Duration: 2 * time.Minute}
		testutil.WriteManifests(t, root, file, childOwner)
	case (*testCaseInput) == "owned_source":
		file = workload + "/input.yaml"
		testutil.WriteFile(
			t,
			root,
			file,
			manifesttest.YAML(
				&sourcev1.OCIRepository{
					Name:      "input",
					Namespace: "apps",
					Spec: sourcev1.OCIRepositorySpec{
						URL:       "oci://fixture.invalid/input",
						Reference: &sourcev1.OCIRepositoryRef{Tag: "new"},
					},
				},
			),
		)
	default:
		testutil.WriteManifests(
			t,
			root,
			file,
			manifesttest.ConfigMap("apps", "workload", map[string]string{"value": "new"}),
		)
	}
	testRenderEntryDeclarationQualifiesOpaqueApplierCaseTail(
		t,
		&testRenderEntryDeclarationQualifiesOpaqueApplierCaseTailInputs{
			root:          &root,
			url:           url,
			before:        &before,
			file:          &file,
			testCaseInput: &testCaseInput,
			chart:         &chart,
			charts:        &charts,
			nested:        &nested,
			declaration:   &declaration,
		},
	)
}

func testRenderEntryDeclarationQualifiesOpaqueApplierCaseTail(
	t *testing.T,
	tailCaseInput *testRenderEntryDeclarationQualifiesOpaqueApplierCaseTailInputs,
) {
	t.Helper()
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""
	cfg := Config{CacheDir: t.TempDir(), Concurrency: 2}
	input := testDirectoryInput(t, *tailCaseInput.root)
	changes, err := change.Detect(t.Context(), *tailCaseInput.before, input, change.DetectConfig{
		Candidates: map[string]bool{*tailCaseInput.file: false},
	})
	assert.NoError(t, err)
	tree := Tree{
		Path:            filepath.Join((*tailCaseInput.root), "entry"),
		RepoRoot:        (*tailCaseInput.root),
		SelfURLs:        []string{tailCaseInput.url},
		Input:           input,
		BaseInput:       (*tailCaseInput.before),
		ExternalChanges: changes,
	}
	scenario := **tailCaseInput.testCaseInput
	primeCache := persistent && scenario == "content"
	comparisons := []Tree{tree, tree}
	if primeCache {
		prime := tree
		prime.BaseInput, prime.ExternalChanges = nil, nil
		comparisons = []Tree{tree, prime, tree}
	}
	wantFetches := int64(0)
	if scenario == "owned_source" {
		wantFetches = 1
	}
	for run := range comparisons {
		priming := primeCache && run == 1
		applier := tailCaseInput.entryApplicationApplier(t, run)
		var logs bytes.Buffer
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
		t.Cleanup(func() { slog.SetDefault(previous) })
		o, err := newTestOrchestrator(t, comparisons[run], cfg)
		assert.NoError(t, err)
		fetcher := &countedChartFetcher{
			chart:      (*tailCaseInput.chart),
			charts:     (*tailCaseInput.charts),
			incomplete: scenario == "incomplete_inputs",
		}
		o.src.Fetchers[manifest.KindOCIRepository] = fetcher
		warmNested := run == 1 && persistent && scenario == "nested_unchanged"
		rebindNested := observeWarmNestedBindings(t, o, applier, warmNested)
		assert.NoError(t, o.bootstrap(t.Context()))
		id := testutil.HelmReleaseID("apps", "generator")
		unrelated := testutil.HelmReleaseID("apps", "unrelated")
		calls := map[manifest.NamedResource]*atomic.Int64{id: {}, unrelated: {}}
		admitted := map[manifest.NamedResource]*atomic.Int64{id: {}, unrelated: {}}
		nested := testutil.HelmReleaseID("apps", "nested")
		switch {
		case primeCache && run == 2:
			assertSiblingEntryReceipt(t, o)
		case *tailCaseInput.nested:
			calls[nested], admitted[nested] = new(atomic.Int64), new(atomic.Int64)
		}
		o.controllers.HelmRelease = countedNodeController{o.hrc, calls, admitted}
		err = o.run(t.Context())
		assert.FatalIf(t, err != nil, "render entry: %v\n%s", err, logs.String())
		rebindNested()
		entryApplicationWorkResult1 := entryApplicationWork(t, &logs)
		renders, reused := entryApplicationWorkResult1.renders, entryApplicationWorkResult1.reused
		slog.SetDefault(previous)
		wantReuse := 0
		if run == 1 && persistent &&
			slices.Contains([]string{"declaration", "templated_group", "nested_unchanged"}, scenario) {
			wantReuse = 1
		}
		switch {
		case priming:
			assert.Equal(t, fetcher.calls.Load(), int64(1))
			assert.Equal(t, o.entryBinding.Producer, testutil.KustomizationID("apps", "self"))
			assert.Equal(t, o.entryBinding.Entry != nil && o.entryBinding.Entry.Receipt != nil, true)
		case *tailCaseInput.declaration:
			tailCaseInput.assertEntryApplicationDeclaration(t, o, applier, &logs)
			if wantReuse == 0 {
				tailCaseInput.assertEntryApplicationRendered(t, fetcher, renders, run)
				assert.Equal(t, o.selection.Snapshot().Reconcile(id), true)
			} else {
				tailCaseInput.assertEntryApplicationReused(t, fetcher, renders, admitted[id])
			}
		default:
			assert.Equal(t, renders, 0)
			assert.Equal(t, fetcher.calls.Load(), wantFetches)
			assert.Equal(t, admitted[id].Load(), int64(0))
			assert.Equal(t, admitted[unrelated].Load(), int64(0))
		}
		assert.Equal(t, reused, wantReuse)
		tailCaseInput.assertNestedAdmissions(t, admitted[nested], run, persistent)
		t.Logf(
			"run=%d declaration=%t priming=%t renders=%d fetches=%d admissions=%d reused=%d persist=%t",
			run, (*tailCaseInput.declaration), priming, renders,
			fetcher.calls.Load(),
			admitted[id].Load(),
			reused,
			persistent,
		)
		o.stop()
		assert.NoError(t, o.cache.Close())
	}
}

func assertSiblingEntryReceipt(t *testing.T, o *Orchestrator) {
	t.Helper()
	stored := o.ksc.Trees.PreviousEntry(t.Context(), kustomize.RenderRequest{
		Source: o.cfg.Input, SubPath: "entry",
	})
	assert.FatalIf(t, stored.Receipt == nil, "comparison cannot read the primed sibling receipt")
	parsed, err := manifest.ParseDoc(stored.Application, manifest.ParseDocOptions{})
	assert.NoError(t, err)
	application, ok := manifest.ApplicationFor(parsed.Object)
	assert.FatalIf(t, !ok, "stored receipt has no application")
	assert.Equal(t, manifest.NormalizeClaimBase(application.Path), "entry/sibling")
}

type testRenderEntryDeclarationQualifiesOpaqueApplierCaseTailInputs struct {
	root *string

	url string

	before **store.
		SourceArtifact

	file *string

	testCaseInput **string

	chart *string

	charts *map[manifest.
		NamedResource]string

	nested *bool

	declaration *bool
}

type entryWork struct {
	renders int
	reused  int
}

func entryApplicationWork(t *testing.T, logs *bytes.Buffer) entryWork {
	t.Helper()
	renders, reused := 0, 0
	for line := range bytes.Lines(logs.Bytes()) {
		var event struct {
			Message string `json:"msg"`
		}
		assert.NoError(t, json.Unmarshal(line, &event))
		if event.Message == "helm: render" {
			renders++
		}
		if event.Message == "discovery: entry application reused" {
			reused++
		}
	}
	return entryWork{renders: renders, reused: reused}
}

func (i *testRenderEntryDeclarationQualifiesOpaqueApplierCaseTailInputs) assertEntryApplicationDeclaration(
	t *testing.T, o *Orchestrator, applier string, logs *bytes.Buffer,
) {
	t.Helper()
	instance := manifest.NamedResource{
		Group: manifest.FluxOperatorDomain, Kind: fluxopv1.FluxInstanceKind,
		Namespace: "apps", Name: applier,
	}
	assert.Equal(t, o.entryBinding.Producer, testutil.KustomizationID("apps", "self"))
	assert.Equal(t, slices.ContainsFunc(o.store.Productions(o.entryBinding.Producer, o.index),
		func(production manifest.Production) bool { return production.Declaration == instance }), true)
	owner := testutil.HelmReleaseID("apps", "generator")
	if *i.nested {
		owner = testutil.HelmReleaseID("apps", "nested")
	}
	assert.Equal(t, slices.ContainsFunc(o.store.Productions(o.entryBinding.Producer, nil),
		func(production manifest.Production) bool {
			return production.Declaration == instance && production.Owner == owner
		}), true)
	_, _, output := o.store.GetEmission(o.entryBinding.Producer)
	found := false
	for _, occurrence := range output.Manifests {
		doc := occurrence.Document
		if doc["kind"] == manifest.KindKustomization &&
			doc["metadata"].(map[string]any)["name"] == "child" {
			assert.Equal(t, doc["spec"].(map[string]any)["timeout"], any((2 * time.Minute).String()))
			found = true
		}
	}
	output.Finish()
	assert.Equal(t, found, true)
	_, ok := o.store.GetObject(o.entryBinding.Producer).(*manifest.Kustomization)
	if !ok {
		t.Fatalf("entry producer absent after qualification: %v\n%s", o.entryBinding, logs.String())
	}
	assert.Equal(t, o.entryBinding.Entry == nil, (*(*i.testCaseInput)) == "incomplete_inputs")
	if o.entryBinding.Entry == nil && (*(*i.testCaseInput)) != "incomplete_inputs" {
		t.Log(logs.String())
	}
}

type entryAcceptanceHandler struct {
	slog.Handler

	observe func()
}

//nolint:gocritic // slog.Handler takes a record by value.
func (h entryAcceptanceHandler) Handle(ctx context.Context, record slog.Record) error {
	if record.Message == "orchestrator: entry accepted" {
		h.observe()
	}
	return h.Handler.Handle(ctx, record)
}

func observeWarmNestedBindings(t *testing.T, o *Orchestrator, applier string, enabled bool) func() {
	t.Helper()
	if !enabled {
		return func() {}
	}
	acceptances := 0
	slog.SetDefault(slog.New(entryAcceptanceHandler{
		Handler: slog.Default().Handler(),
		observe: func() {
			acceptances++
			assertWarmNestedBinding(t, o, applier)
		},
	}))
	return func() {
		assert.Equal(t, acceptances, 1)
		producer := o.entryBinding.Producer
		o.admission.AddApplication(o.store, o.store.GetDeclaration(producer))
		accepted, err := o.admitEntry(t.Context())
		assert.NoError(t, err)
		assert.Equal(t, accepted, true)
		assert.Equal(t, acceptances, 2)
	}
}

func assertWarmNestedBinding(t *testing.T, o *Orchestrator, applier string) {
	t.Helper()
	binding := o.entryBinding
	owner := testutil.HelmReleaseID("apps", "nested")
	instance := manifest.NamedResource{
		Group: manifest.FluxOperatorDomain, Kind: fluxopv1.FluxInstanceKind, Namespace: "apps", Name: applier,
	}
	assert.Equal(t, binding.Producer, testutil.KustomizationID("apps", "self"))
	assert.Equal(t, binding.SupportOwner, owner)
	assert.ErrorIf(
		t,
		binding.Entry == nil || binding.Entry.Receipt == nil,
		"warm binding to %s lost its receipt",
		binding.Producer,
	)
	assert.Equal(t, slices.ContainsFunc(o.store.Productions(binding.Producer, nil), func(p manifest.Production) bool {
		return p.Owner == owner && p.Declaration == instance
	}), true)
}

func (i *testRenderEntryDeclarationQualifiesOpaqueApplierCaseTailInputs) assertNestedAdmissions(
	t *testing.T, admitted *atomic.Int64, run int, persistent bool,
) {
	t.Helper()
	if admitted == nil {
		return
	}
	t.Logf("run=%d nested admissions=%d", run, admitted.Load())
	if run == 1 && *(*i.testCaseInput) == "nested_unchanged" && persistent {
		assert.Equal(t, admitted.Load(), int64(0))
	}
}

func (i *testRenderEntryDeclarationQualifiesOpaqueApplierCaseTailInputs) assertEntryApplicationRendered(
	t *testing.T, fetcher *countedChartFetcher, renders, run int,
) {
	t.Helper()
	expected := 1
	if *i.nested {
		expected = 2
	}
	assert.Equal(t, fetcher.calls.Load(), int64(expected))
	if (*(*i.testCaseInput)) != "incomplete_inputs" || run == 0 {
		assert.Equal(t, renders, expected)
	}
}

func (i *testRenderEntryDeclarationQualifiesOpaqueApplierCaseTailInputs) assertEntryApplicationReused(
	t *testing.T, fetcher *countedChartFetcher, renders int, admission *atomic.Int64,
) {
	t.Helper()
	assert.Equal(t, renders, 0)
	expected := int64(1)
	if *i.nested {
		expected = 2
	}
	assert.Equal(t, fetcher.calls.Load(), expected)
	assert.Equal(t, admission.Load(), int64(0))
}

func (i *testRenderEntryDeclarationQualifiesOpaqueApplierCaseTailInputs) entryApplicationApplier(
	t *testing.T,
	run int,
) string {
	t.Helper()
	applier := "applies-entry"
	if (*(*i.testCaseInput)) == "mutable_chart" && run == 1 {
		applier = "changed-applier"
		testutil.WriteManifests(
			t,
			(*i.chart),
			"fixture/templates/application.yaml",
			&fluxopv1.FluxInstance{
				Name:      "changed-applier",
				Namespace: "apps",
				Spec: fluxopv1.FluxInstanceSpec{
					Sync: &fluxopv1.Sync{
						Name: "self",
						Kind: sourcev1.GitRepositoryKind,
						URL:  i.url,
						Ref:  "refs/heads/main",
						Path: "./entry",
					},
				},
			},
		)
	}
	if (*(*i.testCaseInput)) == "nested_chart" && run == 1 {
		applier = "changed-applier"
		testutil.WriteManifests(
			t,
			(*i.chart),
			"fixture/templates/application.yaml",
			&helmv2.HelmRelease{
				Name:      "nested",
				Namespace: "apps",
				Spec: helmv2.HelmReleaseSpec{
					Interval: metav1.Duration{Duration: time.Hour},
					ChartRef: &helmv2.CrossNamespaceSourceReference{
						Kind: sourcev1.OCIRepositoryKind,
						Name: "nested-chart",
					},
					Values: manifesttest.JSON(map[string]string{"applier": "changed-applier"}),
				},
			},
		)
	}
	return applier
}
