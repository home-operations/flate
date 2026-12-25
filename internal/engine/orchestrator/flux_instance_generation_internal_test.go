package orchestrator

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

//nolint:paralleltest,tparallel // Each step mutates the same orchestrator in order.
func TestRender_FluxInstanceGenerationWithdrawal(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	const url = "https://example.test/sync"
	testutil.WriteFile(t, root, "entry/kustomization.yaml", manifesttest.Resources("parent.yaml"))
	testutil.WriteManifests(t, root, "entry/parent.yaml", manifesttest.Kustomization("apps", "parent", "./initial"))
	testutil.WriteFile(t, root, "payload/kustomization.yaml", manifesttest.Resources())
	for _, dir := range []string{"initial", "replacement", "empty"} {
		resources := manifesttest.Resources()
		if dir != "empty" {
			resources = manifesttest.Resources("instance.yaml")
			testutil.WriteFile(
				t,
				root,
				dir+"/instance.yaml",
				manifesttest.YAML(
					&fluxopv1.FluxInstance{
						Name:      "instance",
						Namespace: "apps",
						Spec: fluxopv1.FluxInstanceSpec{
							Sync: &fluxopv1.Sync{
								Name: dir,
								Kind: sourcev1.GitRepositoryKind,
								URL:  "https://example.test/sync",
								Ref:  "refs/heads/main",
								Path: "./payload",
							},
						},
					},
				),
			)
		}
		testutil.WriteFile(t, root, dir+"/kustomization.yaml", resources)
	}
	o, err := newTestOrchestrator(t, Tree{
		Path: filepath.Join(root, "entry"), RepoRoot: root, SelfURLs: []string{url},
	}, Config{CacheDir: t.TempDir(), Concurrency: 2})
	assert.NoError(t, err)
	assert.NoError(t, o.bootstrap(t.Context()))
	parentID := testutil.KustomizationID("apps", "parent")
	instanceID := manifest.NamedResource{
		Group: manifest.FluxOperatorDomain, Kind: fluxopv1.FluxInstanceKind, Namespace: "apps", Name: "instance",
	}
	for _, step := range []struct {
		path, withdrawn string
	}{
		{path: "initial"},
		{path: "replacement", withdrawn: "initial"},
		{path: "empty", withdrawn: "replacement"},
	} {
		t.Run(step.path, func(t *testing.T) {
			parent := bindingLifecycleObject(
				t,
				manifesttest.YAML(manifesttest.Kustomization("apps", "parent", "./"+step.path)),
			)
			o.store.AddObject(parent.Object, parent.Document)
			if step.withdrawn == "" {
				assert.NoError(t, o.run(t.Context()))
			} else {
				assertSyncWithdrawalBeforeConsumption(t, o, parentID, step.withdrawn)
			}
			for _, name := range []string{"initial", "replacement"} {
				if name == step.path || name == step.withdrawn {
					assertFluxInstanceSyncAuthority(t, o.store, &syncAuthority{
						name: name, present: name == step.path, parent: parentID, instance: instanceID,
					})
				}
			}
			assert.Equal(t, o.store.GetDeclaration(instanceID) != nil, step.path != "empty")
			output, ok := o.store.GetArtifact(parentID, store.ArtifactContent).(*store.Emission)
			assert.FatalIf(
				t,
				!ok || !output.Complete || !output.OutputReads.Valid(),
				"parent did not publish complete output",
			)
		})
	}
}

func assertSyncWithdrawalBeforeConsumption(
	t *testing.T,
	o *Orchestrator,
	parentID manifest.NamedResource,
	withdrawn string,
) {
	t.Helper()
	owner := manifesttest.Kustomization("apps", "dependent", "./payload")
	owner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "parent"}}
	dependent := bindingLifecycleObject(
		t,
		manifesttest.YAML(owner),
	)
	o.store.AddObject(dependent.Object, dependent.Document)
	o.store.UpdateStatus(parentID, store.StatusInfo{Status: store.StatusPending})
	probed := make(chan struct{}, 1)
	o.controllers.Kustomization = &syncWithdrawalController{
		reconcileController: o.ksc,
		base:                o.ksc.Controller,
		tasks:               o.tasks,
		parent:              parentID,
		dependent:           dependent.Object.Named(),
		assessed:            make(chan struct{}),
		consume: func(reads *store.ReadSet) {
			for _, id := range syncIdentities(withdrawn) {
				assert.ErrorIf(t, reads.GetDeclaration(id) != nil, "dependent can still consume %s", id)
			}
			select {
			case probed <- struct{}{}:
			default:
			}
		},
	}
	assert.NoError(t, o.runDAG(t.Context()))
	assert.Equal(t, len(probed), 1)
}

type syncAuthority struct {
	name             string
	present          bool
	parent, instance manifest.NamedResource
}

func assertFluxInstanceSyncAuthority(t *testing.T, st *store.Store, want *syncAuthority) {
	t.Helper()
	for _, id := range syncIdentities(want.name) {
		assert.ErrorIf(t, (st.GetDeclaration(id) != nil) != want.present,
			"authority for %s does not match the parent output", id)
		productions := st.Productions(id, nil)
		assert.Equal(t, slices.ContainsFunc(productions, func(p manifest.Production) bool {
			return p.Owner == want.parent && p.Declaration == want.instance
		}), want.present)
	}
}

func syncIdentities(name string) [2]manifest.NamedResource {
	return [2]manifest.NamedResource{
		testutil.KustomizationID("apps", name),
		{Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "apps", Name: name},
	}
}

type syncWithdrawalController struct {
	reconcileController

	base              *base.Controller
	tasks             *task.Service
	parent, dependent manifest.NamedResource
	assessed          chan struct{}
	consume           func(*store.ReadSet)
}

func (c *syncWithdrawalController) ReconcileNode(
	ctx context.Context, id manifest.NamedResource, level manifest.DrainLevel, previous schedule.Result,
) *base.Execution {
	if id == c.parent {
		c.tasks.YieldSlot(func() {
			select {
			case <-c.assessed:
			case <-ctx.Done():
			}
		})
	}
	if id != c.dependent {
		return c.reconcileController.ReconcileNode(ctx, id, level, previous)
	}
	execution := new(base.Execution)
	execution.Init(c.base, id)
	execution.Take(previous)
	execution.Dispatch(ctx, level, execution,
		func(run *base.Execution, ctx context.Context, obj *manifest.Kustomization, level manifest.DrainLevel) error {
			_, err := run.RequireRefresh(ctx, obj, manifest.GateInputs, level)
			select {
			case <-c.assessed:
			default:
				close(c.assessed)
			}
			if err != nil {
				return err
			}
			c.consume(&run.Reads)
			return nil
		},
	)
	return execution
}

type plexSyncFixture struct {
	authored, patched bool
	request           selection.Request
	overlay           string
}

func renderPlexSyncFixture(t *testing.T, fixture plexSyncFixture) (*Orchestrator, *Result) {
	t.Helper()
	named := fixture.overlay != ""
	var values map[string]string
	if named {
		values = map[string]string{"mode": "patched"}
	}
	instance := plexInstance("sync", "media", manifesttest.UpgradePatches(values, 2))
	if !fixture.patched {
		instance.Spec.Kustomize = nil
	}
	root := testutil.WriteTree(t, plexFiles(plexApps, instance, named))
	if fixture.overlay == "conditional" {
		addPlexQualificationCandidates(t, root, instance)
	}
	switch fixture.overlay {
	case "namespaces":
		encloseDisjointPlexPackages(t, root, instance)
		testutil.WriteFile(
			t,
			root,
			"kubernetes/apps/independent/kustomization.yaml",
			manifesttest.Resources("plex.yaml"),
		)
		testutil.WriteManifests(
			t,
			root,
			"kubernetes/apps/independent/plex.yaml",
			manifesttest.KustomizationFrom(
				"other",
				"plex",
				"./sibling",
				manifesttest.GitSource("flux-system", "bootstrap"),
			),
		)
	case "disjoint":
		encloseDisjointPlexPackages(t, root, instance)
		addSecondPlexRoot(t, root, "other-flux", "7m")
	case "overlap":
		addSecondPlexRoot(t, root, "a-other-flux", "1h")
		testutil.WriteFile(
			t,
			root,
			"kubernetes/apps/kustomization.yaml",
			manifesttest.Resources(
				"source.yaml",
				"bootstrap/bootstrap.yaml",
				"plex.yaml",
				"sibling.yaml",
				"independent",
			),
		)
	case "shared":
		const packagePath = "kubernetes/apps/"
		writeOtherPlex(t, root, packagePath+"other-plex.yaml")
		resources := manifesttest.Resources(
			"source.yaml",
			"bootstrap/bootstrap.yaml",
			"plex.yaml",
			"sibling.yaml",
			"other-plex.yaml",
		)
		testutil.WriteFile(t, root, packagePath+"kustomization.yaml", resources)
	}
	if fixture.authored {
		testutil.WriteManifests(t, root, plexApps+"/instance.yaml", instance)
		testutil.WriteFile(
			t,
			root,
			plexApps+"/kustomization.yaml",
			manifesttest.Resources("source.yaml", "instance.yaml", "plex.yaml"),
		)
	}
	repo := testutil.GitInit(t, root)
	hash := testutil.GitCommitAll(
		t,
		repo,
		"fixture",
		&git.CommitOptions{
			Author: &object.Signature{Name: "fixture", Email: "fixture@example.invalid", When: time.Unix(0, 0)},
		},
	)
	ref := plumbing.NewHashReference(plumbing.NewBranchReferenceName("main"), hash)
	assert.NoError(t, repo.Storer.SetReference(ref))
	path := filepath.Join(root, "kubernetes", "apps")
	if fixture.overlay != "" {
		path = root
	}
	o, err := newTestOrchestrator(t, Tree{
		Path:     path,
		RepoRoot: root,
		SelfURLs: []string{"https://example.invalid/fixture"},
	}, Config{CacheDir: t.TempDir(), Concurrency: 2, RecordWork: true, Selection: fixture.request})
	assert.NoError(t, err)
	result, err := o.render(t.Context(), t)
	assert.NoError(t, err)
	return o, result
}

func encloseDisjointPlexPackages(t *testing.T, root string, instance *fluxopv1.FluxInstance) {
	t.Helper()
	const apps = "kubernetes/apps/"
	testutil.WriteFile(t, root, apps+"primary/kustomization.yaml", manifesttest.Resources("plex.yaml"))
	assert.NoError(t, os.Rename(filepath.Join(root, apps+"plex.yaml"), filepath.Join(root, apps+"primary/plex.yaml")))
	testutil.WriteFile(t, root, apps+"kustomization.yaml",
		manifesttest.Resources("source.yaml", "bootstrap/bootstrap.yaml", "primary", "sibling.yaml", "independent"))
	instance.Spec.Sync.Path += "/primary"
	testutil.WriteManifests(t, root, plexTemplate, instance)
}

func addSecondPlexRoot(t *testing.T, root, instance, interval string) {
	t.Helper()
	const packagePath = "kubernetes/apps/independent"
	testutil.WriteFile(t, root, packagePath+"/kustomization.yaml", manifesttest.Resources("plex.yaml"))
	writeOtherPlex(t, root, packagePath+"/plex.yaml")
	testutil.WriteFile(
		t,
		root,
		"charts/bootstrap/templates/other.yaml",
		manifesttest.YAML(
			&fluxopv1.FluxInstance{
				Name:      instance,
				Namespace: "flux-system",
				Spec: fluxopv1.FluxInstanceSpec{
					Distribution: fluxopv1.Distribution{Version: "2.6.x"},
					Sync: &fluxopv1.Sync{
						Name: "other-sync",
						Kind: sourcev1.GitRepositoryKind,
						URL:  "https://example.invalid/fixture",
						Ref:  "refs/heads/main",
						Path: "./kubernetes/apps/independent",
					},
					Kustomize: &fluxopv1.Kustomize{
						Patches: []fluxpatch.Patch{
							{
								Target: &fluxpatch.Selector{
									Kind:      kustomizev1.KustomizationKind,
									Name:      "other-sync",
									Namespace: "flux-system",
								},
								Patch: manifesttest.JSONPatch(
									"add",
									"/spec/patches",
									[]fluxpatch.Patch{
										{
											Target: &fluxpatch.Selector{
												Kind:      kustomizev1.KustomizationKind,
												Name:      "plex",
												Namespace: "other",
											},
											Patch: manifesttest.JSONPatch("replace", "/spec/interval", interval),
										},
									},
								),
							},
						},
					},
				},
			},
		),
	)
}

func writeOtherPlex(t *testing.T, root, path string) {
	t.Helper()
	plex := manifesttest.KustomizationFrom(
		"other",
		"plex",
		"./second",
		manifesttest.GitSource("flux-system", "bootstrap"),
	)
	plex.Spec.Interval.Duration = time.Hour
	testutil.WriteManifests(t, root, path, plex)
	testutil.WriteFile(t, root, "second/kustomization.yaml", manifesttest.Resources("config.yaml"))
	testutil.WriteManifests(t, root, "second/config.yaml", manifesttest.ConfigMap("", "second", nil))
}

const (
	plexApps     = "kubernetes/apps"
	plexTemplate = "charts/bootstrap/templates/instance.yaml"
	plexOrigin   = "https://example.invalid/fixture"
)

func plexInstance(syncName, namespace string, edits []fluxpatch.JSON6902) *fluxopv1.FluxInstance {
	instance := &fluxopv1.FluxInstance{Name: "flux", Namespace: "flux-system", Spec: fluxopv1.FluxInstanceSpec{
		Distribution: fluxopv1.Distribution{Version: "2.6.x", Registry: "ghcr.io/fluxcd"},
		Cluster:      &fluxopv1.Cluster{Multitenant: true},
		Sync: &fluxopv1.Sync{
			Name: syncName,
			Kind: sourcev1.GitRepositoryKind,
			URL:  plexOrigin,
			Ref:  "refs/heads/main",
			Path: "./" + plexApps,
		},
	}}
	if edits == nil {
		return instance
	}
	workload := manifesttest.PatchRelease(namespace, "plex", edits)
	var account string
	if syncName != "" {
		account = "sync-service-account"
	}
	manifesttest.PatchSync(instance, account, workload)
	return instance
}

func plexFiles(entry string, instance *fluxopv1.FluxInstance, named bool) map[string]string {
	source := manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Namespace: "flux-system", Name: "bootstrap"}
	owner := func(namespace, name, dir string) *kustomizev1.Kustomization {
		ks := manifesttest.KustomizationFrom(
			namespace,
			name,
			"./"+dir,
			manifesttest.GitSource(source.Namespace, source.Name),
		)
		ks.Spec.Interval.Duration = time.Hour
		return ks
	}
	installer := testutil.HelmRelease("flux-instance", source.Namespace, "charts/bootstrap", source)
	installer.Spec.Chart.Spec.SourceRef.Namespace = ""
	release := testutil.HelmRelease("plex", "media", "charts/plex", source)
	for _, hr := range []*helmv2.HelmRelease{installer, release} {
		hr.Spec.Interval.Duration = 10 * time.Minute
	}
	files := map[string]string{
		"charts/bootstrap/Chart.yaml": manifesttest.ChartMetadata(source.Name, "1.0.0"),
		"charts/plex/Chart.yaml":      manifesttest.ChartMetadata(release.Name, "1.0.0"),
		"plex/kustomization.yaml":     manifesttest.Resources("release.yaml"),
		"plex/release.yaml":           manifesttest.YAML(release),
		entry + "/source.yaml": manifesttest.YAML(
			manifesttest.GitRepository(source.Namespace, source.Name, plexOrigin),
		),
		entry + "/plex.yaml": manifesttest.YAML(owner(release.Namespace, release.Name, release.Name)),
	}
	if instance != nil {
		files[plexTemplate] = manifesttest.YAML(instance)
	}
	cm := manifesttest.ConfigMap(release.Namespace, release.Name, nil)
	if named {
		factory := entry + "/bootstrap/factory"
		files[entry+"/kustomization.yaml"] = manifesttest.Resources(
			"source.yaml",
			"bootstrap/bootstrap.yaml",
			"plex.yaml",
			"sibling.yaml",
		)
		files[entry+"/bootstrap/bootstrap.yaml"] = manifesttest.YAML(owner(source.Namespace, source.Name, factory))
		files[factory+"/kustomization.yaml"] = manifesttest.Resources("release.yaml")
		files[factory+"/release.yaml"] = manifesttest.YAML(installer)
		files[entry+"/sibling.yaml"] = manifesttest.YAML(owner(release.Namespace, "sibling", "sibling"))
		files["sibling/kustomization.yaml"] = manifesttest.Resources("config.yaml")
		files["sibling/config.yaml"] = manifesttest.YAML(manifesttest.ConfigMap(release.Namespace, "sibling", nil))
		cm.Data = map[string]string{"mode": "{{ .Values.mode | default \"plain\" }}"}
	} else {
		files[entry+"/kustomization.yaml"] = manifesttest.Resources(
			"source.yaml",
			"instance-release.yaml",
			"plex.yaml",
		)
		files[entry+"/instance-release.yaml"] = manifesttest.YAML(installer)
	}
	files["charts/plex/templates/config.yaml"] = manifesttest.YAML(cm)
	return files
}

func addPlexQualificationCandidates(t *testing.T, root string, primary *fluxopv1.FluxInstance) {
	t.Helper()
	const factory = plexApps + "/bootstrap/factory"
	candidates := []string{"a-ineligible", "a-path", "b-conditional", "z-later"}
	resources := make([]string, 1, len(candidates)+1)
	resources[0] = "release.yaml"
	for _, name := range candidates {
		candidate := primary.DeepCopy()
		candidate.Name, candidate.Spec.Sync.Name = name, name
		candidate.Spec.Kustomize = nil
		switch name {
		case "a-ineligible":
			candidate.Spec.Sync.URL = "https://unrelated.invalid/fixture"
		case "a-path":
			candidate.Spec.Sync.Path = "./sibling"
		}
		if candidate.Spec.Sync.URL != primary.Spec.Sync.URL || candidate.Spec.Sync.Path != primary.Spec.Sync.Path {
			candidate.Spec.Kustomize = &fluxopv1.Kustomize{Patches: []fluxpatch.Patch{
				{
					Target: &fluxpatch.Selector{Kind: kustomizev1.KustomizationKind},
					Patch: manifesttest.JSONPatch(
						"add",
						"/metadata/annotations",
						map[string]string{"review": "annotation"},
					),
				},
			}}
		}
		body := manifesttest.YAML(candidate)
		if name == "b-conditional" {
			body = "{{ if .Values.emit }}\n---\n" + body + "---\n{{ end }}\n"
		}
		chart := "charts/" + name
		testutil.WriteFile(t, root, chart+"/Chart.yaml", manifesttest.ChartMetadata(name, "1.0.0"))
		testutil.WriteFile(t, root, chart+"/templates/instance.yaml", body)
		release := testutil.HelmRelease(
			name,
			candidate.Namespace,
			chart,
			manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "bootstrap"},
		)
		release.Spec.Interval.Duration = 10 * time.Minute
		resources = append(resources, name+".yaml")
		testutil.WriteManifests(t, root, factory+"/"+name+".yaml", release)
	}
	testutil.WriteFile(t, root, factory+"/kustomization.yaml", manifesttest.Resources(resources...))
}

func newPlexCheckout(t *testing.T, files map[string]string) string {
	t.Helper()
	root, repo := testutil.TaggedTree(t, plexOrigin, "start", files)
	head, err := repo.Head()
	assert.NoError(t, err)
	assert.NoError(t, repo.Storer.SetReference(plumbing.NewHashReference(plumbing.Main, head.Hash())))
	return root
}
