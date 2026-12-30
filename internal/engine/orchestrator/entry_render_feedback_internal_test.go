package orchestrator

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/helm"
	"github.com/home-operations/flate/internal/engine/selection"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_EntryRenderFeedback(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, edit, marker string
		accepted           []string
		policyOnly         bool
		repeatMarker       bool
	}{
		{name: "omission", edit: "omit", marker: "before", accepted: []string{"before"}},
		{name: "convergence", marker: "after", accepted: []string{"before", "after"}},
		{name: "longer chain", edit: "converge", marker: "after", accepted: []string{"before", "middle", "after"}},
		{name: "cycle", edit: "cycle", marker: "middle", accepted: []string{"before", "middle"}},
		{name: "policy only", edit: "policy", marker: "before", accepted: []string{"before"}, policyOnly: true},
		{name: "equal markers", edit: "sequence", marker: "before", accepted: []string{"before", "before"}, repeatMarker: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			repo := feedbackChart(t, tc.edit)
			const path = "kubernetes/apps"
			release := testutil.HelmReleaseID("flux-system", "flux-instance")
			run, witness := renderEntryFeedbackFixture(t, repo, path, release)
			cycle := tc.edit == "cycle"
			assert.Equal(t, run.Err != nil, cycle)
			want := witness.assertAcceptances(repo, tc.accepted, tc.repeatMarker, tc.policyOnly)
			assertEntryFeedbackWork(t, run, release, want)
			t.Logf("accepted Helm keys and markers: %+v", want)
			witness.assertRejection(run, want[0].Key, cycle)
			if tc.policyOnly {
				effective, ok := run.store.GetDeclaration(release).(*manifest.HelmRelease)
				assert.FatalIf(t, !ok || effective.Upgrade == nil || effective.Upgrade.Remediation == nil,
					"missing patched generator policy")
				assert.Equal(t, effective.Upgrade.Remediation.Retries, 3)
			}
			entry := manifest.NewEntryKustomization(manifest.BootstrapSourceID, path, manifest.NamedResource{}).Named()
			assert.Equal(t, run.entryBinding.Key, entry)
			assert.Equal(t, run.entryBinding.Producer == entry, tc.edit == "omit")
			docs := outputByParent(run.Result.Manifests)[release]
			for _, doc := range docs {
				if doc["kind"] != manifest.KindConfigMap {
					continue
				}
				data, _ := doc["data"].(map[string]any)
				assert.Equal(t, data["marker"], any(tc.marker))
				return
			}
			t.Fatal("missing marker output")
		})
	}
}

func feedbackChart(t *testing.T, mode string) string {
	t.Helper()
	instance := plexInstance("sync", "", nil)
	instance.Spec.Sync.Path = "./{{ .Values.area }}/{{ .Values.directory }}"
	source := manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "bootstrap"}
	release := testutil.HelmRelease("flux-instance", instance.Namespace, "charts/bootstrap", source)
	values := map[string]string{"area": "kubernetes", "directory": "apps", "marker": "before", "target": "after"}
	update := manifesttest.AddSpec("values/marker", "{{ .Values.target }}")
	switch mode {
	case "policy":
		update = manifesttest.AddSpec("upgrade", helmv2.Upgrade{Remediation: &helmv2.UpgradeRemediation{Retries: 3}})
	case "sequence":
		update = manifesttest.AddSpec("values/sequence", "second")
	case "converge", "cycle":
		values["first"], values["middle"] = values["marker"], "middle"
		if mode == "cycle" {
			values["target"] = values["first"]
		}
		update = manifesttest.AddSpec(
			"values/marker",
			"{{ ternary .Values.middle .Values.target (eq .Values.marker .Values.first) }}",
		)
	}
	release.Spec.Values = manifesttest.JSON(values)
	manifesttest.PatchSync(
		instance, "sync-service-account",
		[]fluxpatch.Patch{
			{
				Target: &fluxpatch.Selector{
					Kind:      helmv2.HelmReleaseKind,
					Name:      release.Name,
					Namespace: instance.Namespace,
				},
				Patch: manifesttest.YAML([]fluxpatch.JSON6902{update}),
			},
		},
	)
	body := manifesttest.YAML(instance)
	if mode == "omit" {
		body = "{{- if eq .Values.area .Values.directory }}\n" + body + "{{- end }}\n"
	}
	marker := manifesttest.ConfigMap(instance.Namespace, "witness", map[string]string{"marker": "{{ .Values.marker }}"})
	const dir = plexApps + "/ns/"
	return newPlexCheckout(t, map[string]string{
		dir + "kustomization.yaml":    manifesttest.Resources("source.yaml", "instance-release.yaml"),
		dir + "instance-release.yaml": manifesttest.YAML(release),
		dir + "source.yaml": manifesttest.YAML(
			manifesttest.GitRepository(instance.Namespace, source.Name, plexOrigin),
		),
		"charts/bootstrap/Chart.yaml":            manifesttest.ChartMetadata(source.Name, "1.0.0"),
		"charts/bootstrap/templates/marker.yaml": manifesttest.YAML(marker),
		plexTemplate:                             body,
	})
}

type entryFeedbackAcceptance struct {
	Key, Marker string
}

func assertEntryFeedbackWork(
	t *testing.T, run *Rendered, release manifest.NamedResource, accepted []entryFeedbackAcceptance,
) {
	t.Helper()
	chart := manifest.NamedResource{
		Group: manifest.SourceDomain, Kind: manifest.KindHelmChart,
		Namespace: release.Namespace, Name: "flux-system-flux-instance",
	}
	want := make(map[manifest.WorkKey]manifest.WorkCounts, len(accepted))
	for _, item := range accepted {
		key := manifest.WorkKey{Tree: run.ID, Owner: release, Source: chart, Phase: manifest.WorkHelm, Input: item.Key}
		want[key] = manifest.WorkCounts{Attempts: 1, Completed: 1}
	}
	assert.Equal(t, len(want), len(accepted))
	got := make(map[manifest.WorkKey]manifest.WorkCounts)
	for i := range run.Result.Work {
		row := &run.Result.Work[i]
		if row.Key.Owner == release && row.Key.Phase == manifest.WorkHelm {
			got[row.Key] = row.Counts
		}
	}
	assert.Diff(t, got, want)
}

type entryFeedbackWitness struct {
	t         *testing.T
	o         *Orchestrator
	release   manifest.NamedResource
	probe     *helm.Client
	emissions []*store.Emission
}

func (w *entryFeedbackWitness) assertAcceptances(
	repo string, markers []string, repeatMarker, policyOnly bool,
) []entryFeedbackAcceptance {
	w.t.Helper()
	ctx := w.t.Context()
	emissions := w.emissions
	var previous *manifest.RenderReceipt
	raw, err := os.ReadFile(filepath.Join(repo, "kubernetes", "apps", "ns", "instance-release.yaml"))
	assert.NoError(w.t, err)
	docs, err := testutil.SplitDocs(raw)
	assert.NoError(w.t, err)
	assert.FatalIf(w.t, len(docs) != 1, "expected one authored HelmRelease")
	spec := docs[0]["spec"].(map[string]any)
	values := spec["values"].(map[string]any)
	readDeclaration := func() *manifest.HelmRelease {
		parsed, err := manifest.ParseDoc(docs[0], manifest.ParseDocOptions{})
		assert.NoError(w.t, err)
		return parsed.Object.(*manifest.HelmRelease)
	}
	pairs := make([]entryFeedbackAcceptance, 0, len(markers))
	for i, marker := range markers {
		values["marker"] = marker
		if repeatMarker && i == 1 {
			values["sequence"] = "second"
		}
		expected := readDeclaration()
		key := w.probeAdmission(ctx, expected, nil).Key
		if i > 0 && marker == markers[i-1] {
			assert.Equal(w.t, w.matchesReceipt(ctx, expected, key, previous), false)
		}
		start := len(emissions)
		for len(emissions) > 0 && w.matchesReceipt(ctx, expected, key, emissions[0].Render) {
			w.assertMarker(emissions[0], marker)
			previous = emissions[0].Render
			emissions = emissions[1:]
			// The remediation edit changes the receipt content while preserving the Helm key.
			if policyOnly && len(emissions) > 0 && !w.matchesReceipt(ctx, expected, key, emissions[0].Render) {
				spec["upgrade"] = map[string]any{"remediation": map[string]any{"retries": 3}}
				expected = readDeclaration()
			}
		}
		assert.FatalIf(w.t, len(emissions) == start, "missing receipt for marker %q and key %q", marker, key)
		pairs = append(pairs, entryFeedbackAcceptance{Key: key, Marker: marker})
	}
	assert.Equal(w.t, len(emissions), 0)
	return pairs
}

func (w *entryFeedbackWitness) assertRejection(run *Rendered, firstKey string, cycle bool) {
	w.t.Helper()
	failure := run.Result.Failed[w.release]
	assert.Equal(w.t, failure.Status == store.StatusFailed, cycle)
	if !cycle {
		return
	}
	hr, ok := w.o.store.GetDeclaration(w.release).(*manifest.HelmRelease)
	assert.FatalIf(w.t, !ok, "missing rejected Helm declaration")
	rejected := w.probeAdmission(w.t.Context(), hr, nil).Key
	assert.Equal(w.t, rejected, firstKey)
	w.t.Logf("rejected Helm key: %q", rejected)
	const diagnostic = "generated sync root requests a previous Helm render key"
	assert.Equal(w.t, failure.Message, diagnostic)
	assert.Equal(w.t, slices.ContainsFunc(run.Result.Warnings, func(warning manifest.Warning) bool {
		return warning.Resource == w.release && warning.Category == manifest.WarnDependencyCycle &&
			warning.Message == diagnostic
	}), true)
}

func (w *entryFeedbackWitness) probeAdmission(
	ctx context.Context, hr *manifest.HelmRelease, previous *helm.RenderAdmission,
) helm.RenderAdmission {
	w.t.Helper()
	sources := helm.NewSources(w.o.store, w.o.index)
	prepared, err := helm.Prepare(hr, sources.Declaration, nil, w.probe.ValuesCache())
	assert.NoError(w.t, err)
	var observed helm.RenderAdmission
	stop := errors.New("stop before Helm rendering")
	_, _, err = w.probe.Template(ctx, prepared, prepared.Values, helm.RenderOptions{
		Options: w.o.hrc.Options, Sources: sources, Previous: previous,
		Admit: func(admission helm.RenderAdmission) (bool, error) {
			observed = admission
			return false, stop
		},
	})
	assert.Equal(w.t, errors.Is(err, stop), true)
	assert.Equal(w.t, observed.Key != "", true)
	return observed
}

func (w *entryFeedbackWitness) matchesReceipt(
	ctx context.Context, hr *manifest.HelmRelease, key string, receipt *manifest.RenderReceipt,
) bool {
	admission := w.probeAdmission(ctx, hr, &helm.RenderAdmission{Key: key, Accepted: true, Receipt: receipt})
	return admission.Accepted && admission.Key == key && admission.Receipt == receipt
}

func (w *entryFeedbackWitness) observe(id manifest.NamedResource, payload any) {
	w.t.Helper()
	if id != w.release {
		return
	}
	emission, ok := payload.(*store.Emission)
	if !ok || !emission.Complete || emission.Render == nil {
		return
	}
	// Retain the accepted payload so assertions can run after later declarations have been published.
	w.emissions = append(w.emissions, emission)
}

func (w *entryFeedbackWitness) assertMarker(emission *store.Emission, want string) {
	w.t.Helper()
	for i := range emission.Manifests {
		doc := emission.Manifests[i].Document
		if doc["kind"] != manifest.KindConfigMap || manifest.DocMetadata(doc).Name != "witness" {
			continue
		}
		data, _ := doc["data"].(map[string]any)
		marker, _ := data["marker"].(string)
		assert.Equal(w.t, marker, want)
		return
	}
	w.t.Error("accepted Helm emission is missing the witness marker")
}

func renderEntryFeedbackFixture(
	t *testing.T, repo, path string, release manifest.NamedResource,
) (*Rendered, *entryFeedbackWitness) {
	t.Helper()
	invocation := prepareOrderingTrees(t, []Tree{{
		ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
		RepoRoot: repo,
		Path:     filepath.Join(repo, path),
		SelfURLs: []string{"https://example.invalid/fixture"},
	}}, &Config{Concurrency: 2, RecordWork: true})
	run := &invocation.results[0]
	o := run.Orchestrator
	cache, err := sourcecache.New(t.Context(), "")
	assert.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, cache.Close()) })
	witness := &entryFeedbackWitness{t: t, o: o, release: release, probe: helm.NewClient(cache, nil)}
	// A retained assessment can publish during settlement without re-entering the controller.
	unsubscribe := o.store.AddListener(store.EventArtifactUpdated, witness.observe, false)
	defer unsubscribe()
	invocation.renderTrees(t.Context())
	assert.FatalIf(t, run.Result == nil || len(witness.emissions) == 0, "missing accepted render result: %v", run.Err)
	t.Cleanup(run.Result.Close)
	return run, witness
}

func TestRenderTrees_EntryQualificationLatePrivateDependencies(t *testing.T) {
	t.Parallel()
	root := feedbackChart(t, "")
	const entry = "kubernetes/apps"
	const ns = entry + "/ns/"
	testutil.WriteFile(
		t,
		root,
		ns+"kustomization.yaml",
		manifesttest.Resources("source.yaml", "values.yaml", "generator.yaml"),
	)
	assert.NoError(t, os.Remove(filepath.Join(root, ns+"instance-release.yaml")))
	testutil.WriteManifests(
		t,
		root,
		ns+"values.yaml",
		manifesttest.KustomizationFrom("flux-system", "values", "./values", manifesttest.GitSource("", "bootstrap")),
	)
	generator := manifesttest.KustomizationFrom(
		"flux-system",
		"generator",
		"./generator",
		manifesttest.GitSource("", "bootstrap"),
	)
	generator.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "values"}}
	testutil.WriteManifests(t, root, ns+"generator.yaml", generator)
	testutil.WriteFile(t, root, "values/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"values/cm.yaml",
		manifesttest.ConfigMap(
			"flux-system",
			"feedback-values",
			map[string]string{"values.yaml": manifesttest.YAML(map[string]string{"marker": "from-prerequisite"})},
		),
	)
	testutil.WriteFile(t, root, "generator/kustomization.yaml", manifesttest.Resources("release.yaml"))
	release := testutil.HelmRelease(
		"flux-instance",
		"flux-system",
		"charts/bootstrap",
		manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "bootstrap"},
	)
	release.Spec.Interval.Duration = 10 * time.Minute
	release.Spec.Values = manifesttest.JSON(map[string]string{"area": "kubernetes", "directory": "apps"})
	release.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: "ConfigMap", Name: "feedback-values"}}
	testutil.WriteManifests(t, root, "generator/release.yaml", release)
	runs, err := renderTreesForTest(t.Context(), t, []Tree{{
		ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
		RepoRoot: root,
		Path:     filepath.Join(root, entry),
		SelfURLs: []string{"https://example.invalid/fixture"},
	}}, Config{Concurrency: 2, RecordWork: true})
	assert.NoError(t, err)
	assert.FatalIf(t, len(runs) != 1 || runs[0].Result == nil, "missing render result: %v", runs)
	run := &runs[0]
	assert.Equal(t, run.entryBinding.Producer, testutil.KustomizationID("flux-system", "sync"))
	releaseID := testutil.HelmReleaseID("flux-system", "flux-instance")
	docs := outputByParent(run.Result.Manifests)[releaseID]
	for _, doc := range docs {
		if manifest.DocKind(doc) == manifest.KindConfigMap {
			data, _ := doc["data"].(map[string]any)
			assert.Equal(t, data["marker"], any("from-prerequisite"))
			return
		}
	}
	t.Fatal("missing marker output")
}

func TestRenderTrees_GeneratedRootCoverageDiff(t *testing.T) {
	t.Parallel()
	const entry = "kubernetes/apps/media"
	const rootTemplate = "charts/bootstrap/templates/instance.yaml"
	const plexTemplate = "charts/plex/templates/config.yaml"
	const siblingValue = "kubernetes/apps/outside/workload/value.yaml"
	const self = "https://example.invalid/fixture"
	for _, tc := range []struct {
		name  string
		order [2]int
	}{
		{name: "forward", order: [2]int{0, 1}},
		{name: "reverse", order: [2]int{1, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var trees [2]Tree
			for i, value := range []string{"before", "after"} {
				files := plexFiles(entry, plexInstance("sync", "media", manifesttest.UpgradePatches(nil, 2+i)), false)
				files[plexApps+"/kustomization.yaml"] = manifesttest.Resources("media", "outside")
				files[plexApps+"/outside/kustomization.yaml"] = manifesttest.Resources("sibling.yaml")
				files[plexApps+"/outside/sibling.yaml"] = manifesttest.YAML(
					manifesttest.KustomizationFrom(
						"media",
						"outside",
						"./"+plexApps+"/outside/workload",
						manifesttest.GitSource("flux-system", "bootstrap"),
					),
				)
				files[plexApps+"/outside/workload/kustomization.yaml"] = manifesttest.Resources("value.yaml")
				for file, name := range map[string]string{plexTemplate: "plex", siblingValue: "outside"} {
					files[file] = manifesttest.YAML(
						manifesttest.ConfigMap("media", name, map[string]string{"value": value}),
					)
				}
				root := newPlexCheckout(t, files)
				trees[i] = Tree{
					RepoRoot: root,
					Path:     filepath.Join(root, entry),
					Input:    testDirectoryInput(t, root),
					SelfURLs: []string{self},
				}
			}
			var pair [2]Tree
			for side, version := range tc.order {
				pair[side] = trees[version]
				pair[side].ID = manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)}
				pair[side].BaseInput = trees[1-version].Input
				pair[side].ExternalChanges = detectChanges(
					t,
					[]string{rootTemplate, plexTemplate, siblingValue},
					[]string{rootTemplate, plexTemplate, siblingValue},
				)
			}
			runs, err := renderTreesForTest(t.Context(), t, pair[:], Config{
				Concurrency: 2, Selection: selection.Request{Changed: true}, RecordWork: true,
			})
			assert.NoError(t, err)
			assert.FatalIf(t, len(runs) != 2, "missing comparison result: %v", runs)
			key := manifest.NewEntryKustomization(manifest.BootstrapSourceID, entry, manifest.NamedResource{}).Named()
			for side, version := range tc.order {
				run := &runs[side]
				assert.Equal(t, run.entryBinding.Key, key)
				assert.Equal(t, run.entryBinding.Producer, testutil.KustomizationID("flux-system", "sync"))
				assert.Equal(t, run.entryBinding.Descendant, entry)
				entryProjection := run.entryBinding.Projection()
				_, listed := entryProjection.Documents[testutil.KustomizationID("media", "plex")]
				assert.Equal(t, listed, true)
				assert.Diff(t, configMapNames(run.Result), map[string]bool{"plex": true})
				plex := testutil.HelmReleaseID("media", "plex")
				effective, ok := run.store.GetDeclaration(plex).(*manifest.HelmRelease)
				assert.FatalIf(
					t,
					!ok || effective.Upgrade == nil || effective.Upgrade.Remediation == nil,
					"missing patched Plex policy",
				)
				assert.Equal(t, effective.Upgrade.Remediation.Retries, 2+version)
				docs := outputByParent(run.Result.Manifests)[plex]
				assert.FatalIf(t, len(docs) != 1, "missing Plex emission: %v", docs)
				assert.Diff(t, docs[0]["data"], map[string]any{"value": []string{"before", "after"}[version]})
			}
		})
		t.Run("sync overlap "+tc.name, func(t *testing.T) {
			t.Parallel()
			testGeneratedRootOverlapDiff(t, tc.order, self)
		})
	}
}

func TestRenderTrees_GeneratedRootIdentityScope(t *testing.T) {
	t.Parallel()
	const apps = "kubernetes/apps"
	const media = apps + "/media"
	repo := scopedInstance(t)
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(
			[]byte(manifesttest.YAML(manifesttest.ConfigMap("", "remote", map[string]string{"from": "remote"}))),
		)
	}))
	t.Cleanup(remote.Close)
	target := func(name string) *types.Selector { return &types.Selector{Kind: manifest.KindConfigMap, Name: name} }
	remove := manifesttest.Document(manifesttest.ConfigMap("", "collision", nil))
	remove["$patch"] = "delete"
	shared := target("shared")
	shared.AnnotationSelector = "!config.kubernetes.io/origin"
	sibling := manifesttest.ConfigMap("", "sibling", nil)
	sibling.Annotations = map[string]string{"config.kubernetes.io/origin": "path: media/local.yaml"}
	testutil.WriteFile(t, repo, apps+"/kustomization.yaml", manifesttest.YAML(types.Kustomization{
		Resources: []string{"media", "sibling"},
		ConfigMapGenerator: []types.ConfigMapArgs{
			{Name: "hashed", Behavior: "merge", LiteralSources: []string{"FROM=root"}},
		},
		Patches: []types.Patch{
			{
				Target: target("relocated"),
				Patch:  manifesttest.JSONPatch("replace", "/metadata/namespace", "relocated-by-root"),
			},
			{Target: target("renamed"), Patch: manifesttest.JSONPatch("replace", "/metadata/name", "renamed-by-root")},
			{Target: target("collision"), Patch: manifesttest.YAML(remove)},
			{
				Target: target("sibling-collision"),
				Patch: manifesttest.YAML(
					[]fluxpatch.JSON6902{
						{Op: "replace", Path: "/metadata/name", Value: manifesttest.JSON("collision")},
						{Op: "copy", From: "/metadata/annotations", Path: "/data"},
					},
				),
			},
			{Target: shared, Patch: manifesttest.JSONPatch("replace", "/data/from", "patched-by-root")},
			{Target: target("sibling"), Patch: manifesttest.YAML(sibling)},
		},
	}))
	testutil.WriteFile(
		t,
		repo,
		media+"/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				Resources: []string{
					"flux-instance.yaml",
					"local.yaml",
					"../shared.yaml",
					remote.URL + "/remote.yaml",
				},
				ConfigMapGenerator: []types.ConfigMapArgs{{Name: "hashed", LiteralSources: []string{"FROM=media"}}},
			},
		),
	)
	testutil.WriteManifests(
		t,
		repo,
		media+"/local.yaml",
		manifesttest.ConfigMap("", "collision", map[string]string{"from": "media"}),
		manifesttest.ConfigMap("", "renamed", map[string]string{"from": "media"}),
		manifesttest.ConfigMap("media", "relocated", map[string]string{"from": "media"}),
	)
	testutil.WriteManifests(
		t,
		repo,
		apps+"/shared.yaml",
		manifesttest.ConfigMap("", "shared", map[string]string{"from": "shared"}),
	)
	testutil.WriteFile(t, repo, apps+"/sibling/kustomization.yaml", manifesttest.Resources("config.yaml"))
	testutil.WriteManifests(
		t,
		repo,
		apps+"/sibling/config.yaml",
		&corev1.ConfigMap{Name: "sibling-collision", Annotations: map[string]string{"from": "sibling"}},
		manifesttest.ConfigMap("", "sibling", map[string]string{"from": "sibling"}),
	)
	input := Tree{
		ID:       manifest.TreeID{Cluster: "."},
		RepoRoot: repo,
		Path:     filepath.Join(repo, media),
		Input:    testDirectoryInput(t, repo),
		SelfURLs: []string{"https://github.com/example/fleet.git"},
	}
	runs, err := renderTreesForTest(t.Context(), t, []Tree{input}, Config{Concurrency: 2})
	assert.NoError(t, err)
	assert.FatalIf(t, len(runs) != 1 || runs[0].Result == nil, "missing render result: %v", runs)
	run := &runs[0]
	root := testutil.KustomizationID("flux-system", "flux-system")
	assert.Equal(t, run.entryBinding.Producer, root)
	assert.Equal(t, run.entryBinding.Descendant, media)
	data := make(map[string]any)
	for _, doc := range outputByParent(run.Result.Manifests)[root] {
		if manifest.DocKind(doc) == manifest.KindConfigMap {
			data[manifest.DocIdentity(doc).Name] = doc["data"]
		}
	}
	assert.Diff(t, data, map[string]any{
		"collision": map[string]any{
			"from": "sibling",
			"internal.config.kubernetes.io/previousKinds":      "ConfigMap",
			"internal.config.kubernetes.io/previousNames":      "sibling-collision",
			"internal.config.kubernetes.io/previousNamespaces": "default",
		},
		"shared": map[string]any{"from": "patched-by-root"},
		"remote": map[string]any{"from": "remote"},
	})
	input.Path = filepath.Join(repo, apps)
	full, err := renderTreesForTest(t.Context(), t, []Tree{input}, Config{Concurrency: 2})
	assert.NoError(t, err)
	assert.FatalIf(t, len(full) != 1 || full[0].Result == nil, "missing equal-path result: %v", full)
	equal := make(map[string]any)
	for _, doc := range outputByParent(full[0].Result.Manifests)[root] {
		id := manifest.DocIdentity(doc)
		switch {
		case id.Name == "relocated":
			equal["namespace"] = id.Namespace
		case strings.HasPrefix(id.Name, "hashed-"):
			equal["generated"] = doc["data"]
		}
	}
	assert.Diff(t, equal, map[string]any{
		"namespace": "relocated-by-root",
		"generated": map[string]any{"FROM": "root"},
	})
}
