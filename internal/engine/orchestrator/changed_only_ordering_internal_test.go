package orchestrator

import (
	"cmp"
	"path/filepath"
	"testing"
	"time"

	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	git "github.com/go-git/go-git/v6"
	gitconfig "github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing/object"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/baseline"
	"github.com/home-operations/flate/internal/engine/selection"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/networktest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_ChangedOnlyProjectedOrderingWork(t *testing.T) {
	t.Parallel()
	for _, tc := range []orderingProjection{
		{name: "direct", web: 1, direct: true},
		{name: "kustomization", web: 1, kustomize: true},
		{name: "dependency-patch", web: 1},
		{name: "renamed-reader", reader: "web2", web: 1},
		{name: "descendant", descendant: true, web: 1},
		{name: "selector", selector: true, web: 1},
		{name: "strategic", strategic: true, web: 1, outside: 1},
		{name: "unrelated-edit", strategic: true, outside: 1, unrelatedEdit: true},
		{name: "reader-kind", changeKind: true, web: 1},
		{name: "target", patchTarget: true, web: 1},
		{name: "target-and-producer", patchTarget: true, web: 1, renamedProducer: "database-renamed"},
		{name: "flux-patch", flux: true, web: 1},
		{name: "config-map-only", configMapOnly: true, web: 1},
		{name: "readiness-expression", expression: true, web: 1, values: 1},
		{name: "target-addition", addTarget: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := tc.repository(t)
			base := "HEAD~1"
			old := testutil.HelmReleaseID("web", "db")
			next := testutil.HelmReleaseID("web", "database")
			wantHelm := [2]map[manifest.NamedResource]uint64{{old: 1}, {next: 1}}
			wantBlocked := [2][]manifest.NamedResource{nil, {old}}
			reader := testutil.HelmReleaseID("web", cmp.Or(tc.reader, "web"))
			switch {
			case tc.configMapOnly:
				wantBlocked[manifest.TreeHead] = nil
			case tc.kustomize:
				reader = testutil.KustomizationID("flux-system", "app")
				wantHelm = [2]map[manifest.NamedResource]uint64{{}, {}}
				wantBlocked[manifest.TreeHead] = []manifest.NamedResource{
					testutil.KustomizationID("flux-system", "infra"),
				}
			case tc.addTarget:
				base = "HEAD"
				wantBlocked[manifest.TreeHead] = nil
			case tc.unrelatedEdit:
				base = "HEAD"
				wantHelm = [2]map[manifest.NamedResource]uint64{{}, {}}
				wantBlocked[manifest.TreeHead] = nil
				testutil.WriteManifests(
					t,
					root,
					"outside/config.yaml",
					manifesttest.ConfigMap("", "outside", map[string]string{"version": "changed"}),
				)
			}
			cache := cachetest.New(t, "", sourcecache.New)
			resolved, err := baseline.AutoResolve(t.Context(), baseline.Config{
				Network: networktest.New(t), Path: filepath.Join(root, "flux"),
				Base: base, Cache: cache,
			})
			assert.NoError(t, err)
			runs, err := renderTreesForTest(t.Context(), t, scopeInputTrees(resolved, resolved.SelfURLs), Config{
				Cache: cache, Concurrency: 2, RecordWork: true, Selection: selection.Request{Changed: true},
			})
			assert.Equal(t, err != nil, !tc.unrelatedEdit && !tc.addTarget && !tc.configMapOnly)
			assert.Equal(t, len(runs), 2)
			for _, run := range runs {
				side := run.ID.Side
				assert.FatalIf(t, run.Result == nil, "side %d missing result: %v", side, err)
				failure, failed := run.Result.Failed[reader]
				assert.Equal(t, failed, len(wantBlocked[side]) > 0)
				assert.Diff(t, failure.BlockedBy(), wantBlocked[side])
				helm := witnessWork(run.Result.Work, manifest.WorkHelm)
				kustomize := witnessWork(run.Result.Work, manifest.WorkKustomize)
				t.Logf("side %d: Kustomize %v, Helm %v", run.ID.Side, kustomize, helm)
				if tc.addTarget {
					assert.Equal(t, helm[reader], uint64(0))
				} else {
					assert.Diff(t, helm, wantHelm[side])
				}
				_, deletedEdgeFailed := run.Result.Failed[testutil.HelmReleaseID("web", "without-dependency")]
				assert.Equal(t, deletedEdgeFailed, false)
				assert.Equal(t, kustomize[testutil.KustomizationID("flux-system", "outside")], tc.outside)
				assert.Equal(t, kustomize[testutil.KustomizationID("flux-system", "web")], tc.web)
				assert.Equal(t, kustomize[testutil.KustomizationID("flux-system", "values")], tc.values)
				if tc.renamedProducer != "" {
					producer := [2]string{"database", tc.renamedProducer}[side]
					assert.Equal(t, kustomize[testutil.KustomizationID("flux-system", producer)], uint64(1))
				}
			}
		})
	}
}

type orderingProjection struct {
	name, reader, renamedProducer                                                      string
	web, values, outside                                                               uint64
	addTarget, kustomize, configMapOnly, unrelatedEdit                                 bool
	direct, descendant, selector, changeKind, flux, strategic, patchTarget, expression bool
}

func (p *orderingProjection) repository(t *testing.T) string {
	t.Helper()
	source := manifesttest.GitRepository("flux-system", "cluster", "https://example.test/readiness.git")
	source.Spec.Interval.Duration = time.Minute
	ref := manifesttest.GitSource(source.Namespace, source.Name)
	owner := func(name string) *kustomizev1.Kustomization {
		o := manifesttest.KustomizationFrom(source.Namespace, name, "./"+name, ref)
		o.Spec.Prune, o.Spec.Interval = true, source.Spec.Interval
		return o
	}
	database, web := owner("database"), owner("web")
	release := &helmv2.HelmRelease{Name: "web", Spec: helmv2.HelmReleaseSpec{
		Interval: source.Spec.Interval, Chart: &helmv2.HelmChartTemplate{Spec: helmv2.HelmChartTemplateSpec{
			Chart:     "./chart",
			SourceRef: &helmv2.CrossNamespaceObjectReference{Kind: ref.Kind, Name: ref.Name, Namespace: ref.Namespace},
		}},
	}}
	target := release.DeepCopy()
	target.Name, target.Namespace = "db", "web"
	files := map[string]string{
		"flux/source.yaml":            manifesttest.YAML(source),
		"flux/database.yaml":          manifesttest.YAML(database),
		"database/kustomization.yaml": manifesttest.Resources("db.yaml"),
		"database/db.yaml":            manifesttest.YAML(target),
		"chart/Chart.yaml":            manifesttest.ChartMetadata("demo", "1.0.0"),
		"chart/templates/app.yaml":    manifesttest.YAML(manifesttest.ConfigMap("", "{{ .Release.Name }}", nil)),
		"web/kustomization.yaml":      manifesttest.Resources("nested"),
	}
	var updated string
	if p.kustomize {
		reader := owner("app")
		reader.Spec.Path = "./empty"
		infra := reader.DeepCopy()
		infra.Name = "infra"
		files["database/db.yaml"] = manifesttest.YAML(infra)
		files["empty/kustomization.yaml"] = manifesttest.Resources("namespace.yaml")
		files["empty/namespace.yaml"] = manifesttest.YAML(&corev1.Namespace{Name: "fixture"})
		files["web/nested/web.yaml"] = manifesttest.YAML(reader)
		files["web/nested/kustomization.yaml"] = manifesttest.YAML(types.Kustomization{
			Resources: []string{"web.yaml"}, Patches: []types.Patch{
				{
					Target: &types.Selector{Kind: kustomizev1.KustomizationKind, Name: reader.Name},
					Patch: manifesttest.JSONPatch(
						"add",
						"/spec/dependsOn",
						[]kustomizev1.DependencyReference{{Name: infra.Name}},
					),
				},
			},
		})
		infra.Name = "infrastructure"
		updated = manifesttest.YAML(infra)
	} else {
		p.readerPackage(files, web, release)
		if p.strategic {
			files["flux/outside.yaml"] = manifesttest.YAML(owner("outside"))
		}
		if p.expression {
			files["flux/values.yaml"] = manifesttest.YAML(owner("values"))
		}
	}
	files["flux/web.yaml"] = manifesttest.YAML(web)
	root := testutil.WriteTree(t, files)
	repository := orderingGit(t, root, source.Spec.URL)
	switch {
	case p.kustomize:
		testutil.WriteFile(t, root, "database/db.yaml", updated)
	case p.patchTarget:
		patch := types.Patch{
			Target: &types.Selector{Kind: helmv2.HelmReleaseKind, Name: target.Name},
			Patch:  manifesttest.JSONPatch("replace", "/metadata/name", "database"),
		}
		testutil.WriteFile(t, root, "database/kustomization.yaml", manifesttest.YAML(types.Kustomization{
			Resources: []string{"db.yaml"}, Patches: []types.Patch{patch},
		}))
		if p.renamedProducer != "" {
			database.Name = p.renamedProducer
			testutil.WriteFile(t, root, "flux/database.yaml", manifesttest.YAML(database))
		}
	default:
		target.Name = "database"
		testutil.WriteFile(t, root, "database/db.yaml", manifesttest.YAML(target))
	}
	testutil.GitCommitAll(
		t,
		repository,
		"renamed prerequisite",
		&git.CommitOptions{Author: &object.Signature{Name: "fixture", Email: "fixture@example.test"}},
	)
	if p.addTarget {
		target.Name = "db"
		testutil.WriteFile(t, root, "database/added.yaml", manifesttest.YAML(target))
		testutil.WriteFile(t, root, "database/kustomization.yaml", manifesttest.Resources("db.yaml", "added.yaml"))
	}
	return root
}

func (p *orderingProjection) readerPackage(
	files map[string]string,
	web *kustomizev1.Kustomization,
	reader *helmv2.HelmRelease,
) {
	k := types.Kustomization{Namespace: "web", Resources: []string{"web.yaml"}}
	target := &types.Selector{Kind: helmv2.HelmReleaseKind, Name: reader.Name}
	deps := []helmv2.DependencyReference{{Name: "db"}}
	patch := manifesttest.JSONPatch("add", "/spec/dependsOn", deps)
	file := "web/nested/web.yaml"
	if p.descendant {
		file = "web/nested/child/web.yaml"
		k.Resources = []string{"child"}
		files["web/nested/child/kustomization.yaml"] = manifesttest.Resources("web.yaml")
	}
	if p.selector {
		first := types.Patch{
			Target: &types.Selector{Kind: target.Kind, Name: target.Name},
			Patch:  manifesttest.JSONPatch("add", "/metadata/labels", map[string]string{"stage": "test"}),
		}
		k.Patches = append(k.Patches, first)
		target.LabelSelector = "stage=test"
	}
	switch {
	case p.direct:
		reader.Spec.DependsOn = deps
		patch = ""
	case p.expression:
		reader.Spec.DependsOn = deps
		addOrderingExpression(files, &k, reader)
		patch = ""
	case p.flux:
		web.Spec.Patches = []fluxpatch.Patch{
			{Target: &fluxpatch.Selector{Kind: target.Kind, Name: target.Name}, Patch: patch},
		}
		patch = ""
	case p.changeKind:
		reader.Spec.DependsOn = deps
		target.Kind = manifest.KindConfigMap
		patch = manifesttest.YAML([]fluxpatch.JSON6902{
			{Op: "replace", Path: "/apiVersion", Value: manifesttest.JSON(helmv2.GroupVersion.String())},
			{Op: "replace", Path: "/kind", Value: manifesttest.JSON(helmv2.HelmReleaseKind)},
			{Op: "add", Path: "/spec", Value: manifesttest.JSON(reader.Spec)},
		})
	case p.configMapOnly:
		target.Kind = manifest.KindConfigMap
		patch = manifesttest.MergePatch(
			&corev1.ConfigMap{Name: reader.Name, Labels: map[string]string{"patched": "true"}},
		)
	case p.reader != "":
		patch = manifesttest.YAML([]fluxpatch.JSON6902{
			{Op: "replace", Path: "/metadata/name", Value: manifesttest.JSON(p.reader)},
			{Op: "add", Path: "/spec/dependsOn", Value: manifesttest.JSON(deps)},
		})
	case p.strategic:
		patch = manifesttest.MergePatch(
			&helmv2.HelmRelease{Name: reader.Name, Spec: helmv2.HelmReleaseSpec{DependsOn: deps}},
		)
		addStrategicOrdering(files, &k, reader)
	}
	if patch != "" {
		k.Patches = append(k.Patches, types.Patch{Target: target, Patch: patch})
	}
	if target.Kind == manifest.KindConfigMap {
		files[file] = manifesttest.YAML(manifesttest.ConfigMap("", reader.Name, nil))
	} else {
		files[file] = manifesttest.YAML(reader)
	}
	files["web/nested/kustomization.yaml"] = manifesttest.YAML(k)
}

func addStrategicOrdering(files map[string]string, k *types.Kustomization, reader *helmv2.HelmRelease) {
	other := reader.DeepCopy()
	other.Name = "without-dependency"
	other.Spec.DependsOn = []helmv2.DependencyReference{{Name: "db"}}
	k.Resources = append(k.Resources, "without-dependency.yaml")
	files["web/nested/without-dependency.yaml"] = manifesttest.YAML(other)
	remove := manifesttest.Document(other)
	remove["spec"] = map[string]any{"dependsOn": nil}
	k.Patches = []types.Patch{
		{Target: &types.Selector{Kind: helmv2.HelmReleaseKind, Name: other.Name}, Patch: manifesttest.YAML(remove)},
	}
	outside := manifesttest.ConfigMap("", "outside", map[string]string{"version": "original"})
	files["outside/config.yaml"] = manifesttest.YAML(outside)
	files["outside/kustomization.yaml"] = manifesttest.YAML(types.Kustomization{
		Resources: []string{"config.yaml"}, Patches: []types.Patch{
			{
				Target: &types.Selector{Kind: manifest.KindConfigMap, Name: outside.Name},
				Patch: manifesttest.MergePatch(
					&corev1.ConfigMap{Name: outside.Name, Labels: map[string]string{"patched": "true"}},
				),
			},
		},
	})
}

func addOrderingExpression(files map[string]string, k *types.Kustomization, reader *helmv2.HelmRelease) {
	reader.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: manifest.KindConfigMap, Name: "values"}}
	other := reader.DeepCopy()
	other.Name, other.Spec.DependsOn = "values-owner", nil
	reader.Spec.DependsOn = append(reader.Spec.DependsOn, helmv2.DependencyReference{
		Name:      other.Name,
		ReadyExpr: "self.spec.valuesFrom[0].name.startsWith('values-') && dep.spec.valuesFrom[0].name.startsWith('values-')",
	})
	files["values/owner.yaml"] = manifesttest.YAML(other)
	k.Configurations = []string{"references.yaml"}
	k.ConfigMapGenerator = []types.ConfigMapArgs{{Name: "values", LiteralSources: []string{"hello=world"}}}
	values := *k
	values.Resources = []string{"owner.yaml"}
	values.ConfigMapGenerator = []types.ConfigMapArgs{{Name: "values", LiteralSources: []string{"hello=dependency"}}}
	files["values/kustomization.yaml"] = manifesttest.YAML(values)
	files["values/references.yaml"] = testutil.ValuesReferences(manifest.KindConfigMap)
	files["web/nested/references.yaml"] = testutil.ValuesReferences(manifest.KindConfigMap)
}

func orderingGit(t *testing.T, root, remote string) *git.Repository {
	t.Helper()
	repository := testutil.GitInit(t, root)
	if remote != "" {
		_, err := repository.CreateRemote(&gitconfig.RemoteConfig{Name: git.DefaultRemoteName, URLs: []string{remote}})
		assert.NoError(t, err)
	}
	testutil.GitCommitAll(
		t,
		repository,
		"base",
		&git.CommitOptions{Author: &object.Signature{Name: "fixture", Email: "fixture@example.test"}},
	)
	return repository
}

func emittedPrerequisite(t *testing.T, producer, reader, target manifest.NamedResource) string {
	t.Helper()
	namespace := reader.Namespace
	consumer := manifesttest.Kustomization(namespace, reader.Name, "./consumer")
	consumer.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: target.Name}}
	consumer.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"VALUE": "before"}}
	dependency := manifesttest.Kustomization(namespace, target.Name, "./dependency")
	files := map[string]string{
		"dependency/kustomization.yaml": manifesttest.Resources("output.yaml"),
		"dependency/output.yaml": manifesttest.YAML(
			manifesttest.ConfigMap(namespace, "dependency-output", map[string]string{"value": "stable"}),
		),
		"consumer/kustomization.yaml": manifesttest.Resources("output.yaml"),
		"consumer/output.yaml": manifesttest.YAML(
			manifesttest.ConfigMap(namespace, "consumer-output", map[string]string{"value": "${VALUE}"}),
		),
	}
	var remote string
	if producer.Kind == helmv2.HelmReleaseKind {
		source := manifesttest.GitRepository(namespace, namespace, "https://example.test/cluster.git")
		remote = source.Spec.URL
		dependency.Spec.SourceRef = manifesttest.GitSource(namespace, source.Name)
		consumer.Spec.SourceRef = dependency.Spec.SourceRef
		release := &helmv2.HelmRelease{Name: producer.Name, Namespace: namespace, Spec: helmv2.HelmReleaseSpec{
			Chart: &helmv2.HelmChartTemplate{Spec: helmv2.HelmChartTemplateSpec{
				Chart:     "charts/emitter",
				SourceRef: &helmv2.CrossNamespaceObjectReference{Kind: sourcev1.GitRepositoryKind, Name: source.Name},
			}},
		}}
		files["flux/source.yaml"] = manifesttest.YAML(source)
		files["flux/emitter.yaml"] = manifesttest.YAML(release)
		files["charts/emitter/Chart.yaml"] = manifesttest.ChartMetadata(producer.Name, "1.0.0")
		files["charts/emitter/templates/dependency.yaml"] = manifesttest.YAML(dependency)
	} else {
		dependency.Name = "raw"
		files["flux/kustomization.yaml"] = manifesttest.Resources("consumer.yaml", "producer.yaml", "unrelated.yaml")
		files["flux/producer.yaml"] = manifesttest.YAML(
			manifesttest.Kustomization(namespace, producer.Name, "./producer"),
		)
		files["producer/kustomization.yaml"] = manifesttest.YAML(types.Kustomization{
			Resources: []string{"dependency.yaml"}, NamePrefix: "generated-", NameSuffix: "-done",
		})
		files["producer/dependency.yaml"] = manifesttest.YAML(dependency)
		files["flux/unrelated.yaml"] = manifesttest.YAML(
			manifesttest.Kustomization(namespace, "unrelated", "./unrelated"),
		)
		files["unrelated/kustomization.yaml"] = manifesttest.Resources("output.yaml")
		files["unrelated/output.yaml"] = manifesttest.YAML(manifesttest.ConfigMap(namespace, "unrelated-output", nil))
	}
	files["flux/consumer.yaml"] = manifesttest.YAML(consumer)
	root := testutil.WriteTree(t, files)
	orderingGit(t, root, remote)
	consumer.Spec.PostBuild.Substitute["VALUE"] = "after"
	testutil.WriteFile(t, root, "flux/consumer.yaml", manifesttest.YAML(consumer))
	return filepath.Join(root, "flux")
}

func TestRenderTrees_ChangedOnlyGeneratedOrderingWork(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		producer, prerequisite, reader manifest.NamedResource
		phase                          manifest.WorkPhase
		producerAttempts               uint64
	}{
		{
			producer:     testutil.HelmReleaseID("flux-system", "emitter"),
			prerequisite: testutil.KustomizationID("flux-system", "rendered-dependency"),
			reader:       testutil.KustomizationID("flux-system", "consumer"), phase: manifest.WorkHelm,
			producerAttempts: 1,
		},
		{
			producer:     testutil.KustomizationID("apps", "producer"),
			prerequisite: testutil.KustomizationID("apps", "generated-raw-done"),
			reader:       testutil.KustomizationID("apps", "consumer"), phase: manifest.WorkKustomize,
			producerAttempts: 2,
		},
	} {
		t.Run(tc.producer.Kind, func(t *testing.T) {
			t.Parallel()
			entry := emittedPrerequisite(t, tc.producer, tc.reader, tc.prerequisite)
			cache := cachetest.New(t, "", sourcecache.New)
			resolved, err := baseline.AutoResolve(t.Context(), baseline.Config{
				Network: networktest.New(t), Path: entry, Base: "HEAD", Cache: cache,
			})
			assert.NoError(t, err)
			trees := scopeInputTrees(resolved, resolved.SelfURLs)
			runs, err := renderTreesForTest(t.Context(), t, trees, Config{
				Cache: cache, Concurrency: 2, RecordWork: true, Selection: selection.Request{Changed: true},
			})
			assert.NoError(t, err)
			assert.Equal(t, len(runs), 2)
			var producerAttempts uint64
			for _, run := range runs {
				kustomize := witnessWork(run.Result.Work, manifest.WorkKustomize)
				helm := witnessWork(run.Result.Work, manifest.WorkHelm)
				t.Logf("side %d: Kustomize %v, Helm %v", run.ID.Side, kustomize, helm)
				producerAttempts += workCounts(run.Result.Work, tc.producer, tc.phase).Attempts
				assert.Equal(t, kustomize[tc.prerequisite], uint64(0))
				assert.Equal(t, kustomize[tc.reader], uint64(1))
				assert.Equal(t, run.store.GetDeclaration(tc.prerequisite) != nil, true)
			}
			assert.Equal(t, producerAttempts, tc.producerAttempts)
		})
	}
}
