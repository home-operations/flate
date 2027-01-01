package orchestrator

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	chartv2 "helm.sh/helm/v4/pkg/chart/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/baseline"
	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/controllers/kustomization"
	"github.com/home-operations/flate/internal/engine/depwait"
	"github.com/home-operations/flate/internal/engine/discovery"
	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/admissiontest"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestOrchestratorExistence_PromotionDoesNotAdmitControllerSiblings(t *testing.T) {
	t.Parallel()
	dir := testutil.TempDir(t)
	release := testutil.HelmRelease(
		"raw-hr",
		"apps",
		"charts/demo",
		manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "source", Namespace: "apps"},
	)
	release.Spec.Interval.Duration = 0
	testutil.WriteManifests(
		t,
		dir,
		"bundle.yaml",
		manifesttest.ConfigMap("apps", "selected", map[string]string{"value": "selected"}),
		release,
		manifesttest.KustomizationFrom(
			"apps",
			"raw-ks",
			"./apps",
			kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.GitRepositoryKind, Name: "source"},
		),
		&fluxopv1.ResourceSet{Name: "raw-rs", Namespace: "apps"},
		&metav1.PartialObjectMetadata{
			APIVersion: "seaweed.seaweedfs.com/v1",
			Kind:       manifest.KindBucket,
			Name:       "foreign-source",
			Namespace:  "apps",
		},
	)
	id := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "selected"}
	idx := loader.New(store.New())
	idx.Index.Records[id] = manifest.DiscoveryRecord{
		Authored: id,
		Path:     filepath.Join(dir, "bundle.yaml"),
		Productions: []manifest.Production{
			{Authored: id, Source: manifest.BootstrapSourceID, Path: filepath.Join(dir, "bundle.yaml")},
		},
	}
	st := store.New()
	idx.Store = st
	input, _, err := baseline.Directories{}.Admit(t.Context(), dir, dir, manifest.WorkScope{})
	assert.NoError(t, err)
	st.SetArtifact(manifest.BootstrapSourceID, input)
	e := &orchestratorExistence{DiscoveryIndex: idx.Index, o: &Orchestrator{
		store: idx.Store, index: idx.Index, cfg: treeConfig{Config: Config{}},
		ksc: &kustomization.Controller{Controller: base.New(st, nil)},
	}}
	t.Run("index-only", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, idx.Index.Records[id].Declaration, manifest.BaseManifest(nil))
		promoted, err := e.Promote(t.Context(), selection.PrepareRequest{Reads: nil}, id)
		assert.FatalIf(t, err != nil || !promoted || st.GetObject(id) == nil, "%v", "selected data must be admitted")
		for _, excluded := range []manifest.NamedResource{
			testutil.HelmReleaseID("apps", "raw-hr"),
			testutil.KustomizationID("apps", "raw-ks"),
			{Group: fluxopv1.GroupVersion.Group, Kind: manifest.KindResourceSet, Namespace: "apps", Name: "raw-rs"},
			{Group: sourcev1.GroupVersion.Group, Kind: manifest.KindBucket, Namespace: "apps", Name: "foreign-source"},
		} {
			assert.ErrorIf(t, st.GetObject(excluded) != nil, "runtime promotion admitted %s", excluded)
		}
	})
}

func TestOrchestratorExistence_PromotionPreservesSelectedContent(t *testing.T) {
	t.Parallel()
	dir := testutil.TempDir(t)
	values := manifesttest.YAML(map[string]string{"greeting": "selected"})
	testutil.WriteFile(t, dir, "bundle.yaml", manifesttest.Manifests(
		manifesttest.ConfigMap("authored", "selected", map[string]string{"values.yaml": values}),
		manifesttest.ConfigMap("apps", "excluded", map[string]string{"value": "excluded"}),
		manifesttest.GitRepository("apps", "chart", "https://example.test/chart.git"),
		manifesttest.GitRepository("apps", "excluded-source", "https://example.test/excluded.git"),
	))
	st := store.New()
	hr := &manifest.HelmRelease{
		Name:      "consumer",
		Namespace: "apps",
		Chart: manifest.HelmChart{
			Source: manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindGitRepository,
				Namespace: "apps",
				Name:      "chart",
			},
		},
		HelmReleaseSpec: helmv2.HelmReleaseSpec{
			Chart: &helmv2.HelmChartTemplate{
				Spec: helmv2.HelmChartTemplateSpec{
					Chart:   "chart",
					Version: "",
					SourceRef: &helmv2.CrossNamespaceObjectReference{
						Kind:       manifest.KindGitRepository,
						Name:       "chart",
						Namespace:  "apps",
						APIVersion: manifest.SourceDomain + "/v1",
					},
				},
			},
			ValuesFrom: []manifest.ValuesReference{{Kind: manifest.KindConfigMap, Name: "selected"}},
		},
	}
	st.AddObject(hr)
	selected := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "selected"}
	excluded := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "excluded"}
	chart := manifest.NamedResource{
		Group:     sourcev1.GroupVersion.Group,
		Kind:      manifest.KindGitRepository,
		Namespace: "apps",
		Name:      "chart",
	}
	excludedSource := manifest.NamedResource{
		Group:     sourcev1.GroupVersion.Group,
		Kind:      manifest.KindGitRepository,
		Namespace: "apps",
		Name:      "excluded-source",
	}
	files := map[manifest.NamedResource]string{
		hr.Named():     "consumer.yaml",
		selected:       "bundle.yaml",
		excluded:       "bundle.yaml",
		chart:          "bundle.yaml",
		excludedSource: "bundle.yaml",
	}
	idx, session := admissiontest.New(
		t,
		admissiontest.Config{
			Changes:   detectChanges(t, []string{"consumer.yaml"}, []string{"consumer.yaml"}),
			Index:     indexForTest(files),
			Inventory: st,
		},
	)
	admissiontest.Commit(t, session, nil)
	input, _, err := baseline.Directories{}.Admit(t.Context(), dir, dir, manifest.WorkScope{})
	assert.NoError(t, err)
	st.SetArtifact(manifest.BootstrapSourceID, input)
	testutil.WriteFile(
		t,
		dir,
		"kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: "apps", Resources: []string{"bundle.yaml"}}),
	)
	idx.SourceRoot = dir
	idx.Options.Session = session
	_, err = idx.Load(t.Context(), dir, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, idx.FinalizeIndex(t.Context(), dir, true))
	controller := base.New(st, nil)
	controller.Configure(base.Options{Session: session, Index: idx.Index, Loader: idx})
	e := &orchestratorExistence{DiscoveryIndex: idx.Index, o: &Orchestrator{
		store:     idx.Store,
		index:     idx.Index,
		loader:    idx,
		cfg:       treeConfig{Config: Config{}},
		selection: session,
		ksc:       &kustomization.Controller{Controller: controller},
	}}
	size := len(selectionNamesForTest(session, st, idx.Index))
	reads := &store.ReadSet{}
	reads.Init(st, hr.Named(), nil)
	defer reads.Retire()
	reads.RequireData(chart)
	reads.RequireData(selected)
	{
		promoted, err := e.Promote(
			t.Context(),
			selection.PrepareRequest{Reads: reads},
			selected,
		)
		assert.FatalIf(t, err != nil || !promoted || st.GetObject(selected) == nil ||
			st.GetObject(chart) == nil, "%v", "selected values and required chart source must be admitted")
	}
	{
		got := st.GetObject(selected).(*manifest.ConfigMap).Data["values.yaml"]
		assert.ErrorIf(t, got != values, "selected values = %v", got)
	}
	for _, id := range []manifest.NamedResource{excluded, excludedSource} {
		{
			promoted, err := e.Promote(
				t.Context(),
				selection.PrepareRequest{Reads: nil},
				id,
			)
			assert.ErrorIf(t, err != nil || promoted || st.GetObject(id) != nil ||
				session.Snapshot().Reconcile(id), "excluded sibling %s must remain absent", id)
		}
	}
	assert.ErrorIf(
		t,
		len(selectionNamesForTest(session, st, idx.Index)) != size,
		"%v",
		"ordering promotion must not expand keep",
	)
	st.AddObject(&manifest.ConfigMap{Name: "excluded", Namespace: "apps"})
	{
		promoted, err := e.Promote(t.Context(), selection.PrepareRequest{Reads: nil}, excluded)
		assert.ErrorIf(t, err != nil || promoted, "%v", "availability must not bypass admission")
	}
}

func TestOrchestratorExistence_ExistingDataUsesNewSourceEvidence(t *testing.T) {
	t.Parallel()
	dir := testutil.TempDir(t)
	file := "settings.yaml"
	testutil.WriteManifests(
		t,
		dir,
		file,
		manifesttest.ConfigMap("apps", "settings", map[string]string{"value": "selected"}),
	)
	st := store.New()
	source := &manifest.GitRepository{Name: "source", Namespace: "apps"}
	data := &manifest.ConfigMap{Name: "settings", Namespace: "apps", Data: map[string]any{"value": "selected"}}
	st.AddObject(source)
	st.AddObject(data)
	id := data.Named()
	index := indexForTest(map[manifest.NamedResource]string{id: file})
	record := index.Records[id]
	record.Path = filepath.Join(dir, file)
	record.Productions = []manifest.Production{{Authored: id, Source: source.Named(), Path: record.Path, File: file}}
	index.Records[id] = record
	filterLoader, session := admissiontest.New(
		t,
		admissiontest.Config{
			Changes:   detectChanges(t, []string{file}, []string{file}),
			Index:     index,
			Inventory: st,
			Root:      dir,
		},
	)
	admissiontest.Commit(t, session, nil)
	assert.FatalIf(
		t,
		session.Snapshot().Reconcile(id),
		"%v",
		"unavailable source evidence must not admit existing data",
	)
	input, _, err := baseline.Directories{}.Admit(t.Context(), dir, dir, manifest.WorkScope{})
	assert.NoError(t, err)
	st.SetArtifact(source.Named(), input)
	controller := base.New(st, nil)
	controller.Configure(base.Options{Session: session, Loader: filterLoader, Index: index})
	e := &orchestratorExistence{DiscoveryIndex: index, o: &Orchestrator{
		store: st, index: index, selection: session, loader: filterLoader,
		ksc: &kustomization.Controller{Controller: controller},
	}}
	var reads store.ReadSet
	reads.Init(st, testutil.KustomizationID("apps", "reader"), nil)
	defer reads.Close()
	reads.RequireData(id)
	{
		promoted, err := e.Promote(t.Context(), selection.PrepareRequest{Reads: &reads}, id)
		assert.FatalIf(
			t,
			err != nil || !promoted || !session.Snapshot().Reconcile(id),
			"%v",
			"new source evidence must admit the existing changed data",
		)
	}
	assert.Equal(t, st.GetObject(id).(*manifest.ConfigMap).Data["value"], "selected")
}

func TestOrchestratorExistence_FileIndexNamespaceConvention(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, recorded, requested string
		raw, want                 bool
	}{
		{"exact", "apps", "apps", true, true},
		{"inherited namespace", "", "apps", true, true},
		{"explicit other namespace", "other", "apps", true, false},
		{"bare query cannot match explicit", "apps", "", true, false},
		{"generated object", "apps", "apps", false, false},
		{"bare generated object", "", "apps", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			idx := loader.New(store.New())
			id := testutil.HelmReleaseID(tc.recorded, "target")
			if tc.raw {
				idx.Index.Records[id] = manifest.DiscoveryRecord{Authored: id, Path: "target.yaml"}
			} else {
				idx.Index.Records[id] = manifest.DiscoveryRecord{File: "target.yaml"}
			}
			e := &orchestratorExistence{DiscoveryIndex: idx.Index, o: &Orchestrator{store: idx.Store, index: idx.Index}}
			id.Namespace = tc.requested
			{
				got := e.IsFileIndexed(id)
				assert.ErrorIf(t, got != tc.want, "IsFileIndexed(%s) = %v, want %v", id, got, tc.want)
			}
		})
	}
}

func TestOrchestratorExistence_MissingBootstrapSources(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, kind                     string
		absentDeclaration, stale, want bool
	}{
		{name: "oci", kind: manifest.KindOCIRepository, want: true},
		{name: "helm", kind: manifest.KindHelmRepository},
		{name: "bucket", kind: manifest.KindBucket, want: true},
		{name: "external", kind: manifest.KindExternalArtifact},
		{name: "git", kind: manifest.KindGitRepository, want: true},
		{name: "missing requesting declaration", kind: manifest.KindGitRepository, absentDeclaration: true},
		{name: "invalid reads", kind: manifest.KindGitRepository, stale: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := testutil.TempDir(t)
			testutil.WriteFile(t, root, "apps/decoy", "working tree")
			st := store.New()
			result, err := runDiscovery(t.Context(), discovery.Config{Path: root, Store: st})
			assert.NoError(t, err)
			consumer := &manifest.Kustomization{
				Name:      "consumer",
				Namespace: "apps",
				SourceRef: kustomizev1.CrossNamespaceSourceReference{
					Kind: tc.kind, Name: "missing", Namespace: "sources",
				},
			}
			if !tc.absentDeclaration {
				st.AddObject(consumer)
			}
			var reads store.ReadSet
			reads.Init(st, consumer.Named(), nil)
			defer reads.Retire()
			if tc.stale {
				marker := &manifest.ConfigMap{Name: "marker", Namespace: "apps"}
				reads.GetObject(marker.Named())
				st.AddObject(marker)
				assert.FatalIf(t, reads.Valid(), "%v", "fixture reads remain valid")
			}
			controller := base.New(st, nil)
			controller.Configure(base.Options{})
			o := &Orchestrator{
				store:     st,
				index:     result.Index,
				admission: result.Admission,
				ksc:       &kustomization.Controller{Controller: controller},
			}
			e := &orchestratorExistence{DiscoveryIndex: result.Index, o: o}
			id := manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      tc.kind,
				Namespace: "sources",
				Name:      "missing",
			}
			promoted, err := e.Promote(t.Context(), selection.PrepareRequest{Reads: &reads}, id)
			assert.NoError(t, err)
			assert.Equal(t, promoted, tc.want)
			if promoted {
				assert.NoError(t, constructDiscoveredSource(t.Context(), st, result.Admission, id))
			}
			if !tc.want {
				assert.FatalIf(
					t,
					st.GetObject(id) != nil || st.GetArtifact(id, store.ArtifactContent) != nil,
					"%v",
					"unresolved source was published",
				)
				{
					status, ok := st.GetStatus(id)
					assert.FatalIf(t, ok && status.Status == store.StatusReady, "%v", "unresolved source became ready")
				}
			} else {
				assert.FatalIf(
					t,
					st.GetObject(id) == nil || st.GetArtifact(id, store.ArtifactContent) == nil,
					"%v",
					"manifest source did not publish its alias",
				)
			}
		})
	}
	t.Run("final alias warnings", func(t *testing.T) {
		t.Parallel()
		testOrchestratorExistenceFinalAliasWarnings(t)
	})
}

func testOrchestratorExistenceFinalAliasWarnings(t *testing.T) {
	t.Helper()
	root := testutil.TempDir(t)
	testutil.WriteFile(t, root, "apps/decoy", "working tree")
	aliases := []manifest.NamedResource{
		{Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "sources", Name: "zeta"},
		{Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "sources", Name: "alpha"},
	}
	run := func() *Result {
		o, err := newTestOrchestrator(t, Tree{Path: root, RepoRoot: root}, Config{Concurrency: 2})
		assert.NoError(t, err)
		assert.NoError(t, o.bootstrap(t.Context()))
		assert.Equal(t, o.selection != nil, true)
		assert.Equal(t, o.selection.Snapshot().Output(manifest.NamedResource{}), true)
		assert.Equal(t, o.preparation == nil, true)
		o.configureControllers()
		consumer := &manifest.Kustomization{Name: "consumer", Namespace: "apps"}
		o.store.AddObject(consumer)
		existence := &orchestratorExistence{DiscoveryIndex: o.index, o: o}
		for _, id := range aliases {
			consumer = &manifest.Kustomization{
				Name:      "consumer",
				Namespace: "apps",
				SourceRef: kustomizev1.CrossNamespaceSourceReference{
					Kind: id.Kind, Name: id.Name, Namespace: id.Namespace,
				},
			}
			o.store.AddObject(consumer)
			var reads store.ReadSet
			reads.Init(o.store, consumer.Named(), nil)
			promoted, promoteErr := existence.Promote(t.Context(), selection.PrepareRequest{Reads: &reads}, id)
			reads.Retire()
			assert.NoError(t, promoteErr)
			assert.Equal(t, promoted, true)
			assert.NoError(t, constructDiscoveredSource(t.Context(), o.store, o.admission, id))
			assert.Equal(t, o.store.GetObject(id) != nil, true)
			assert.Equal(t, o.store.GetArtifact(id, store.ArtifactContent) != nil, true)
			status, ok := o.store.GetStatus(id)
			assert.Equal(t, ok, true)
			assert.Equal(t, status.Status, store.StatusReady)
		}
		o.tasks.BlockTillDone()
		result, collectErr := o.collectResult(t.Context(), nil)
		assert.NoError(t, collectErr)
		t.Cleanup(result.Close)
		return result
	}
	first, second := run(), run()
	assert.Diff(t, second.Warnings, first.Warnings)
	var warnings []manifest.Warning
	for i := range first.Warnings {
		warning := &first.Warnings[i]
		if warning.Category == manifest.WarnBootstrapAliases {
			warnings = append(warnings, *warning)
		}
	}
	assert.Diff(t, warnings, []manifest.Warning{
		{
			Category: manifest.WarnBootstrapAliases,
			Message:  "aliased multiple bootstrap sources to the working tree; cross-repo refs render against the wrong tree",
			Detail:   []string{aliases[1].String(), aliases[0].String(), root},
			Count:    1,
		},
	})
}

func TestRender_BootstrapAliasConsumerOrder(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		order string
		valid bool
	}{
		{order: "chart first"},
		{order: "manifests first"},
		{order: "chart only"},
		{order: "chart first", valid: true},
		{order: "manifests first", valid: true},
	} {
		t.Run(fmt.Sprintf("%s/valid=%t", tc.order, tc.valid), func(t *testing.T) {
			t.Parallel()
			root := bootstrapAliasFixture(t, tc.valid)
			first := renderBootstrapAliasOrder(t, root, tc.order, tc.valid)
			defer first.Close()
			second := renderBootstrapAliasOrder(t, root, tc.order, tc.valid)
			defer second.Close()
			firstBody, err := json.Marshal(first.Manifests)
			assert.NoError(t, err)
			secondBody, err := json.Marshal(second.Manifests)
			assert.NoError(t, err)
			assert.Equal(t, string(firstBody), string(secondBody))
			assert.Equal(t, len(second.Failed), len(first.Failed))
			for id, failure := range second.Failed {
				want, exists := first.Failed[id]
				assert.Equal(t, exists, true)
				gotJSON, gotErr := json.Marshal(failure)
				assert.NoError(t, gotErr)
				wantJSON, wantErr := json.Marshal(want)
				assert.NoError(t, wantErr)
				assert.Equal(t, string(gotJSON), string(wantJSON))
			}
			assert.Diff(t, second.Blocked, first.Blocked)
			assert.Diff(t, second.Orphans, first.Orphans)
			assert.Diff(t, second.Warnings, first.Warnings)
		})
	}
}

func bootstrapAliasFixture(t *testing.T, valid bool) string {
	t.Helper()
	root := testutil.TempDir(t)
	testutil.WriteManifests(t, root, "flux/empty.yaml", manifesttest.ConfigMap("", "entry", nil))
	testutil.WriteFile(
		t,
		root,
		"payload/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Resources: []string{"hello.yaml"}}),
	)
	testutil.WriteManifests(t, root, "payload/hello.yaml", manifesttest.ConfigMap("apps", "hello", nil))
	if valid {
		testutil.WriteFile(
			t,
			root,
			"shared/Chart.yaml",
			manifesttest.YAML(chartv2.Metadata{APIVersion: chartv2.APIVersionV2, Name: "shared", Version: "1.0.0"}),
		)
		testutil.WriteManifests(
			t,
			root,
			"shared/templates/result.yaml",
			manifesttest.ConfigMap("apps", "chart-result", nil),
		)
	}
	return root
}

func renderBootstrapAliasOrder(t *testing.T, root, order string, valid bool) *Result {
	t.Helper()
	input := testDirectoryInput(t, root)
	input.Revision = "1.0.0@sha256:" + strings.Repeat("a", 64)
	input.Digest = "sha256:" + strings.Repeat("a", 64)
	o, err := newTestOrchestrator(
		t,
		Tree{Path: filepath.Join(root, "flux"), RepoRoot: root, Input: input},
		Config{Concurrency: 2},
	)
	assert.NoError(t, err)
	assert.NoError(t, o.bootstrap(t.Context()))
	o.configureControllers()
	id := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindOCIRepository,
		Namespace: "apps",
		Name:      "shared",
	}
	chart := &manifest.HelmRelease{
		Name:      "chart",
		Namespace: "apps",
		ChartRef:  &helmv2.CrossNamespaceSourceReference{Kind: id.Kind, Name: id.Name},
	}
	ks := &manifest.Kustomization{
		Name:      "consumer",
		Namespace: "apps",
		Path:      "./payload",
		SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: id.Kind, Name: id.Name},
	}
	o.store.AddObject(chart)
	if order != "chart only" {
		o.store.AddObject(ks)
	}
	existence := &orchestratorExistence{DiscoveryIndex: o.index, o: o}
	promote := func(consumer manifest.BaseManifest) bool {
		var reads store.ReadSet
		reads.Init(o.store, consumer.Named(), nil)
		defer reads.Retire()
		promoted, promoteErr := existence.Promote(t.Context(), selection.PrepareRequest{Reads: &reads}, id)
		assert.NoError(t, promoteErr)
		return promoted
	}
	if order != "manifests first" {
		assert.Equal(t, promote(chart), false)
		assert.Equal(t, o.store.GetObject(id) == nil, true)
		assert.Equal(t, o.store.GetArtifact(id, store.ArtifactContent) == nil, true)
		var reads store.ReadSet
		reads.Init(o.store, chart.Named(), nil)
		waiter := depwait.Waiter{Store: &reads, Missing: depwait.NewMissingPolicy(nil)}
		classified := waiter.Classify(
			t.Context(),
			manifest.DependencyRef{NamedResource: id, ArtifactOnly: true},
			manifest.DrainNone,
		)
		assert.Equal(t, classified.Kind, schedule.Blocked)
		if order == "chart only" {
			classified = waiter.Classify(
				t.Context(),
				manifest.DependencyRef{NamedResource: id, ArtifactOnly: true},
				manifest.DrainCascade,
			)
			assert.Equal(t, classified.Kind, schedule.DependencyFailed)
		}
		reads.Retire()
	}
	if order != "chart only" {
		assert.Equal(t, promote(ks), true)
		assert.NoError(t, constructDiscoveredSource(t.Context(), o.store, o.admission, id))
		artifact := o.store.GetArtifact(id, store.ArtifactContent)
		input := artifact.(*store.SourceArtifact)
		content, readErr := fs.ReadFile(input.FS, "payload/hello.yaml")
		assert.NoError(t, readErr)
		assert.Equal(t, string(content), manifesttest.Manifests(manifesttest.ConfigMap("apps", "hello", nil)))
		object := o.store.GetObject(id)
		assert.Equal(t, promote(chart), true)
		assert.Equal(t, o.store.GetArtifact(id, store.ArtifactContent) == artifact, true)
		assert.Equal(t, o.store.GetObject(id) == object, true)
	}
	fetcher := &generatedOCIFetcher{err: errors.New("unexpected remote fetch")}
	o.src.Fetchers[id.Kind] = fetcher
	result, err := o.collectResult(t.Context(), o.run(t.Context()))
	assert.Equal(t, err != nil, !valid)
	assert.Equal(t, fetcher.calls.Load(), int64(0))
	failure, failed := result.Failed[chart.Named()]
	assert.FatalIf(t, valid && failed, "valid shared chart failed: %+v", failure)
	assert.Equal(t, failed, !valid)
	switch {
	case valid:
		assert.Equal(t, len(result.Failed), 0)
		assert.Equal(t, len(result.Blocked), 0)
		assert.Equal(t, configMapNames(result)["chart-result"], true)
		assert.Equal(t, configMapNames(result)["hello"], true)
	case order == "chart only":
		assert.Equal(t, failure.IsDependencyFailure(), true)
	default:
		assert.Equal(t, failure.IsDependencyFailure(), false)
		assert.Equal(t, strings.Contains(failure.Message, "Chart.yaml"), true)
		status, ready := o.store.GetStatus(ks.Named())
		assert.Equal(t, ready, true)
		assert.Equal(t, status.Status, store.StatusReady)
	}
	o.stop()
	return result
}

func TestOrchestratorExistence_BootstrapRoutes(t *testing.T) {
	t.Parallel()
	for _, route := range []string{"full", "selected", "prepared"} {
		t.Run(route, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			l := loader.New(st)
			t.Cleanup(l.Close)
			result, err := runDiscovery(t.Context(), discovery.Config{Path: t.TempDir(), Store: st, Loader: l})
			assert.NoError(t, err)
			t.Cleanup(result.Close)
			consumer := &manifest.Kustomization{
				Name:      "consumer",
				Namespace: "apps",
				Path:      "./payload",
				SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: manifest.KindOCIRepository, Name: "shared"},
			}
			st.AddObject(consumer)
			controller := base.New(st, nil)
			o := &Orchestrator{
				store:     st,
				loader:    l,
				index:     result.Index,
				admission: result.Admission,
				ksc:       &kustomization.Controller{Controller: controller},
			}
			options := base.Options{Loader: l, Index: result.Index}
			if route == "selected" {
				o.selection, err = selection.New(
					st,
					l,
					selection.Request{Roots: []manifest.NamedResource{consumer.Named()}},
				)
				assert.NoError(t, err)
				options.Session = o.selection
			}
			if route == "prepared" {
				o.preparation = &selection.AdmissionResult{}
			}
			controller.Configure(options)
			if route == "selected" {
				accepted, acceptErr := controller.KeepEmitted(
					t.Context(),
					manifest.NamedResource{},
					selection.PrepareRequest{Generation: []store.Child{{Obj: consumer}}},
				)
				assert.NoError(t, acceptErr)
				assert.Equal(t, accepted, true)
			}
			existence := &orchestratorExistence{DiscoveryIndex: result.Index, o: o}
			var reads store.ReadSet
			reads.Init(st, consumer.Named(), nil)
			defer reads.Retire()
			promoted, err := existence.Promote(
				t.Context(),
				selection.PrepareRequest{Reads: &reads},
				consumer.SourceID(),
			)
			assert.NoError(t, err)
			assert.Equal(t, promoted, true)
			assert.NoError(t, constructDiscoveredSource(t.Context(), st, result.Admission, consumer.SourceID()))
			assert.Equal(t, st.GetObject(consumer.SourceID()) != nil, true)
			assert.Equal(t, st.GetArtifact(consumer.SourceID(), store.ArtifactContent) != nil, true)
		})
	}
}

func TestOrchestratorExistence_PromotionRejectsIndexedController(t *testing.T) {
	t.Parallel()
	root := testutil.TempDir(t)
	file := "kubernetes/components/cluster-settings/cluster-settings.yaml"
	bundle := manifesttest.Manifests(
		manifesttest.Kustomization("apps", "materializer", "./payload"),
		manifesttest.ConfigMap("apps", "sibling", map[string]string{"value": "retained"}),
	)
	testutil.WriteFile(t, root, file, bundle)
	input, _, err := baseline.Directories{}.Admit(t.Context(), root, root, manifest.WorkScope{})
	assert.NoError(t, err)
	counted := &countedProducerFS{FS: input.FS}
	input.FS = counted
	st := store.New()
	st.SetArtifact(manifest.BootstrapSourceID, input)
	declaration := &manifest.Kustomization{Name: "materializer", Namespace: "apps", Path: "./payload"}
	id := declaration.Named()
	index := indexForTest(map[manifest.NamedResource]string{id: file})
	record := index.Records[id]
	record.Declaration, record.Authored, record.Path = declaration, id, filepath.Join(root, filepath.FromSlash(file))
	record.Productions = []manifest.Production{{Authored: id, Path: record.Path, Source: manifest.BootstrapSourceID}}
	index.Records[id] = record
	existence := orchestratorExistence{DiscoveryIndex: index, o: &Orchestrator{store: st, index: index}}
	promoted, err := existence.Promote(t.Context(), selection.PrepareRequest{}, id)
	assert.NoError(t, err)
	assert.Equal(t, promoted, false)
	assert.Equal(t, counted.reads.Load(), int32(0))
	assert.Equal(t, st.GetObject(id), manifest.BaseManifest(nil))
	sibling := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "sibling"}
	assert.Equal(t, st.GetObject(sibling), manifest.BaseManifest(nil))
	data, err := fs.ReadFile(input.FS, file)
	assert.NoError(t, err)
	assert.Equal(t, string(data), bundle)
}
