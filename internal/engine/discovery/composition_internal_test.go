package discovery

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	fluxmeta "github.com/fluxcd/pkg/apis/meta"
	"sigs.k8s.io/kustomize/api/types"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	basecontroller "github.com/home-operations/flate/internal/engine/controllers/base"
	sourcectrl "github.com/home-operations/flate/internal/engine/controllers/source"
	"github.com/home-operations/flate/internal/engine/depwait"
	"github.com/home-operations/flate/internal/engine/kustomize"
	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestDiscovery_IndexedIncludeDeclaration(t *testing.T) {
	t.Parallel()
	for _, indexed := range []bool{false, true} {
		name := "missing declaration with stale content"
		if indexed {
			name = "indexed outside entry"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			st := store.New()
			including := &manifest.GitRepository{
				Name:      "including",
				Namespace: "ns",
				Include: []sourcev1.GitRepositoryInclude{
					{GitRepositoryRef: manifest.LocalObjectReference{Name: "input"}},
				},
			}
			st.AddObject(including)
			reference := including.Composition().Includes[0].Reference
			files := fstest.MapFS{"entry/kustomization.yaml": {Data: []byte(manifesttest.Resources())}}
			if indexed {
				files["declarations/input.yaml"] = manifesttest.ManifestFile(
					manifesttest.GitRepository("ns", "input", "https://input.invalid/repo"),
				)
			}
			bootstrap := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files}
			st.SetArtifact(manifest.BootstrapSourceID, bootstrap)
			st.SetArtifact(
				reference.NamedResource,
				&store.SourceArtifact{
					Content: "stale",
					FS:      fstest.MapFS{"file": {Data: []byte("stale readable content")}},
				},
			)
			l := loader.New(st)
			defer l.Close()
			l.SourceRoot = root
			configureSelection(t, l, selection.Request{Changed: true})
			_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
			assert.Equal(t, l.IsFileIndexed(reference.NamedResource), indexed)
			assert.Equal(t, st.GetDeclaration(reference.NamedResource), manifest.BaseManifest(nil))
			if indexed {
				record, _ := l.Index.Lookup(reference.NamedResource)
				assert.Equal(t, record.File, "declarations/input.yaml")
				assert.Equal(
					t,
					strings.HasPrefix(record.Path, filepath.Join(root, "entry")+string(filepath.Separator)),
					false,
				)
			}
			a := &Admission{
				store:  st,
				loader: l,
				input:  bootstrap,
				path:   filepath.Join(root, "entry"),
				resolvedSources: &entrySourcePublisher{
					store:   st,
					mutable: map[manifest.NamedResource]entryResolution{},
				},
			}
			var reads store.ReadSet
			reads.Init(st, including.Named(), nil)
			defer reads.Retire()
			accepted, err := a.Publish(
				t.Context(),
				reference.NamedResource,
				&reads,
				func(child store.Child) (bool, error) {
					reads.Admit(child, manifest.BootstrapSourceID, manifest.NamedResource{})
					return true, nil
				},
			)
			assert.NoError(t, err)
			assert.Equal(t, accepted, indexed)
			assert.Equal(t, st.GetDeclaration(reference.NamedResource) != nil, indexed)
			assert.Equal(t, a.resolvedSources.snapshot()[reference.NamedResource].synthetic, false)
			var check store.ReadSet
			check.Init(st, including.Named(), nil)
			defer check.Retire()
			waiter := depwait.Waiter{Store: &check, Missing: depwait.NewMissingPolicy(nil)}
			result := waiter.Classify(t.Context(), reference.DependencyRef, manifest.DrainCascade)
			want := schedule.DependencyFailed
			if indexed {
				want = schedule.Terminal
			}
			assert.Equal(t, result.Kind, want)
			if !indexed {
				st.SetArtifact(reference.NamedResource, nil)
				consumer := &manifest.Kustomization{
					Name:      "ordinary",
					Namespace: "ns",
					SourceRef: kustomizev1.CrossNamespaceSourceReference{
						Kind: manifest.KindGitRepository,
						Name: "input",
					},
				}
				st.AddObject(consumer)
				var ordinary store.ReadSet
				ordinary.Init(st, consumer.Named(), nil)
				defer ordinary.Retire()
				accepted, err = a.Publish(
					t.Context(),
					reference.NamedResource,
					&ordinary,
					func(store.Child) (bool, error) { return true, nil },
				)
				assert.NoError(t, err)
				assert.Equal(t, accepted, true)
				assert.Equal(t, a.resolvedSources.snapshot()[reference.NamedResource].synthetic, true)
			}
		})
	}
}

func TestDiscovery_ComposedSeedOwnership(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"initial", "runtime"} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			st := store.New()
			cacheOwner := cachetest.New(t, "", cache.New)
			trees := kustomize.NewTreeCache(cacheOwner, nil, nil)

			release := func(name string) *fstest.MapFile {
				nameRelease := testutil.HelmRelease(
					name,
					"ns",
					"charts/demo",
					manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "including", Namespace: "ns"},
				)
				nameRelease.Spec.Interval.Duration = 0
				return manifesttest.ManifestFile(nameRelease)
			}
			owner := &manifest.Kustomization{
				Name:      "owner",
				Namespace: "ns",
				Path:      "./apps",
				SourceRef: kustomizev1.CrossNamespaceSourceReference{
					Kind: manifest.KindGitRepository,
					Name: "including",
				},
			}
			including := &manifest.GitRepository{
				Name:      "including",
				Namespace: "ns",
				URL:       "https://self.invalid/repo",
				Include: []sourcev1.GitRepositoryInclude{
					{
						GitRepositoryRef: manifest.LocalObjectReference{Name: "input"},
						FromPath:         "claimed.yaml",
						ToPath:           "apps/claimed.yaml",
					},
				},
			}
			otherSource := &manifest.GitRepository{
				Name:      "other",
				Namespace: including.Namespace,
				URL:       including.URL,
				Include:   slices.Clone(including.Include),
			}
			otherSource.Include[0].FromPath = "other.yaml"
			otherOwner := owner.Clone()
			otherOwner.Name, otherOwner.SourceRef.Name = "other-owner", otherSource.Name
			input := &manifest.GitRepository{Name: "input", Namespace: "ns", URL: "https://input.invalid/repo"}
			base := fstest.MapFS{
				"owner.yaml": {
					Data: []byte(
						manifesttest.YAML(
							manifesttest.KustomizationFrom(
								"ns",
								"owner",
								"./apps",
								manifesttest.GitSource("", "including"),
							),
						),
					),
				},
				"orphan.yaml":             release("orphan"),
				"apps/kustomization.yaml": {Data: []byte(manifesttest.Resources("claimed.yaml"))},
			}
			base["other-owner.yaml"] = &fstest.MapFile{
				Data: []byte(
					manifesttest.YAML(
						manifesttest.KustomizationFrom(
							"ns",
							"other-owner",
							"./apps",
							manifesttest.GitSource("", "other"),
						),
					),
				),
			}
			st.AddObject(otherOwner)
			st.AddObject(otherSource)
			st.AddObject(input)
			st.SetArtifact(
				input.Named(),
				&store.SourceArtifact{
					Content: "input",
					FS: fstest.MapFS{
						"claimed.yaml": release("claimed"),
						"other.yaml":   release("other-claimed"),
					},
				},
			)
			st.AddObject(owner)
			if phase == "initial" {
				st.AddObject(including)
			}
			cfg := Config{
				Input:    &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: base},
				Path:     root,
				RepoRoot: root,
				SelfURLs: []string{"https://self.invalid/repo"},
				Store:    st,
				Cache:    cacheOwner,
				Trees:    trees,
			}
			if phase == "runtime" {
				cfg.PrepareDocuments = basecontroller.PrepareDocuments
				d, err := Begin(t.Context(), cfg)
				assert.NoError(t, err)
				defer d.Close()
				assert.NoError(t, constructTestSources(t.Context(), d))
				_, err = d.resolveTestSources(t.Context(), false)
				assert.NoError(t, err)
				a := d.finishAdmission(t.Context())
				st.AddObject(including)
				var reads store.ReadSet
				reads.Init(st, owner.Named(), nil)
				defer reads.Retire()
				accepted, err := a.Publish(
					t.Context(),
					including.Named(),
					&reads,
					func(child store.Child) (bool, error) {
						reads.Admit(child, manifest.BootstrapSourceID, manifest.NamedResource{})
						return true, nil
					},
				)
				assert.NoError(t, err)
				assert.Equal(t, accepted, false)
				reads.Retire()
				reads.Init(st, owner.Named(), nil)
				accepted, err = a.Publish(
					t.Context(),
					including.Named(),
					&reads,
					func(child store.Child) (bool, error) {
						reads.Admit(child, manifest.BootstrapSourceID, manifest.NamedResource{})
						return true, nil
					},
				)
				assert.NoError(t, err)
				assert.Equal(t, accepted, true)
				tasks := task.NewBounded(2)
				controller := sourcectrl.New(st, tasks, cacheOwner)
				controller.Configure(sourcectrl.FetchOptions{Admission: a}, cache.RetryConfig{})
				var constructErr error
				tasks.Go(t.Context(), "construct source", func(ctx context.Context) {
					constructErr = controller.Construct(ctx, including.Named())
				})
				tasks.BlockTillDone()
				assert.NoError(t, constructErr)
			}
			result, err := Run(t.Context(), cfg)
			assert.NoError(t, err)
			defer result.Close()
			claimed, orphan := testutil.HelmReleaseID("ns", "claimed"), testutil.HelmReleaseID("ns", "orphan")
			record, indexed := result.Index.Lookup(claimed)
			assert.Equal(t, indexed, true)
			assert.Equal(t, record.Parent, owner.Named())
			completed := st.GetArtifact(including.Named(), store.ArtifactContent).(*store.SourceArtifact)
			prefix, relErr := filepath.Rel(root, filepath.Join(completed.LocalPath, "apps"))
			assert.NoError(t, relErr)
			assert.Diff(t, result.Index.Claims[filepath.ToSlash(prefix)+"/"], []manifest.NamedResource{owner.Named()})
			assert.Equal(t, slices.Contains(result.Index.Claims["apps/"], owner.Named()), false)
			assert.Equal(t, st.GetDeclaration(claimed), manifest.BaseManifest(nil))
			otherClaimed := testutil.HelmReleaseID("ns", "other-claimed")
			otherRecord, otherIndexed := result.Index.Lookup(otherClaimed)
			assert.Equal(t, otherIndexed, true)
			assert.Equal(t, otherRecord.Parent, otherOwner.Named())
			otherArtifact := st.GetArtifact(otherSource.Named(), store.ArtifactContent).(*store.SourceArtifact)
			assert.Equal(t, completed.LocalPath == otherArtifact.LocalPath, false)
			assert.Equal(
				t,
				completed.HistoryIdentity() == otherArtifact.HistoryIdentity(),
				false,
			)
			for _, owned := range []struct {
				id, owner, source manifest.NamedResource
				artifact          *store.SourceArtifact
			}{
				{claimed, owner.Named(), including.Named(), completed},
				{otherClaimed, otherOwner.Named(), otherSource.Named(), otherArtifact},
			} {
				productions := st.Productions(owned.id, result.Index)
				file, relErr := filepath.Rel(root, filepath.Join(owned.artifact.LocalPath, "apps", "claimed.yaml"))
				assert.NoError(t, relErr)
				assert.Diff(
					t,
					productions,
					[]manifest.Production{
						{Owner: owned.owner, Authored: owned.id, Source: owned.source, File: filepath.ToSlash(file)},
						{
							Owner: owned.owner, Authored: owned.id, Source: owned.source, File: filepath.ToSlash(file),
							Path: filepath.Join(owned.artifact.LocalPath, "apps", "claimed.yaml"),
						},
					},
				)
				data, readErr := fs.ReadFile(owned.artifact.FS, "apps/claimed.yaml")
				assert.NoError(t, readErr)
				assert.Diff(t, data, release(owned.id.Name).Data)
			}

			record, indexed = result.Index.Lookup(orphan)
			assert.Equal(t, indexed, true)
			assert.Equal(t, record.Parent, manifest.NamedResource{})
			assert.Equal(t, st.GetDeclaration(orphan) != nil, true)
			_, statErr := fs.Stat(base, "apps/claimed.yaml")
			assert.Equal(t, errors.Is(statErr, fs.ErrNotExist), true)
			data, readErr := fs.ReadFile(base, "apps/kustomization.yaml")
			assert.NoError(t, readErr)
			assert.Equal(t, string(data), manifesttest.Resources("claimed.yaml"))
		})
	}
}

func TestDiscovery_ComposedBootstrapWaitsForInputs(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	input := &manifest.GitRepository{Name: "input", Namespace: "ns"}
	including := &manifest.GitRepository{
		Name:      "including",
		Namespace: "ns",
		Include:   []sourcev1.GitRepositoryInclude{{GitRepositoryRef: manifest.LocalObjectReference{Name: "input"}}},
	}
	owner := &manifest.Kustomization{
		Name:      "owner",
		Namespace: "ns",
		Path:      "./entry",
		SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: manifest.KindGitRepository, Name: "including"},
	}
	for _, object := range []manifest.BaseManifest{input, including, owner} {
		st.AddObject(object)
	}
	bootstrap := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{}}
	selected := &store.SourceArtifact{
		LocalPath: filepath.Join(root, "selected"),
		LocalRoot: root,
		Provider:  store.ProviderAlias,
		FS:        fstest.MapFS{},
	}
	a := &Admission{
		store:       st,
		input:       bootstrap,
		entryDemand: true,
		path:        filepath.Join(root, "entry"),
		resolvedSources: &entrySourcePublisher{store: st, mutable: map[manifest.NamedResource]entryResolution{
			including.Named(): {object: including, input: bootstrap, artifact: selected},
		}},
	}
	l := loader.New(st)
	t.Cleanup(l.Close)
	q := &entryQualification{loader: l, trees: testTrees(t)}
	a.qualification = q
	var previous kustomize.EntryEvidence
	for _, value := range []string{"before", "after"} {
		st.SetArtifact(input.Named(), &store.SourceArtifact{Content: value, FS: fstest.MapFS{}})
		if value == "after" {
			var reads store.ReadSet
			reads.Init(st, owner.Named(), nil)
			evidence := applicationEvidence{object: owner}
			matched, err := a.readApplication(t.Context(), st, &reads, &evidence)
			assert.NoError(t, err)
			assert.Equal(t, matched, false)
			assert.Equal(t, q.pending, true)
			assert.Equal(t, evidence.source.artifact, (*store.SourceArtifact)(nil))
			reads.Retire()
		}
		support := new(store.ReadSet)
		support.Init(st, including.Named(), nil)
		t.Cleanup(support.Retire)
		support.GetArtifact(input.Named(), store.ArtifactContent)
		completed := (&store.SourceArtifact{Provider: store.ProviderAlias, Extent: store.ExtentComposed, ComposedFrom: selected, Content: value, LocalPath: filepath.Join(root, "virtual"), LocalRoot: filepath.Join(root, "virtual"), FS: fstest.MapFS{
			"entry/kustomization.yaml": {Data: []byte(manifesttest.Resources("included.yaml"))},
			"entry/included.yaml":      manifesttest.ManifestFile(manifesttest.ConfigMap("", "included", map[string]string{"value": value})),
		}}).WithReads(
			support,
		)
		st.SetArtifact(including.Named(), completed)
		var reads store.ReadSet
		reads.Init(st, owner.Named(), nil)
		t.Cleanup(reads.Retire)
		evidence := applicationEvidence{object: owner}
		matched, err := a.readApplication(t.Context(), st, &reads, &evidence)
		assert.NoError(t, err)
		assert.Equal(t, matched, true)
		assert.Equal(t, evidence.source.artifact, completed)
		assert.Equal(t, a.reachesEntry(&evidence.application), true)
		if value == "before" {
			binding := completed.Input(store.ArtifactContent | store.ArtifactRevision)
			binding.LocalPath, binding.LocalRoot = "", ""
			previous = kustomize.EntryEvidence{
				Application: testutil.ObjectDocument(owner),
				Receipt:     manifest.NewRenderReceipt("entry", func(a, b any) bool { return a == b }),
				Inputs: []kustomize.EntryInput{
					{Resource: including.Named(), Content: completed.Content, Binding: binding},
				},
			}
		}
		q.previous, q.matches = previous, nil
		walk := qualificationWalk{q: q, admission: a, store: st, reads: &reads}
		reused, pending := walk.reusePrevious(t.Context(), q.previous.Owner)
		assert.Equal(t, reused, value == "before")
		assert.Equal(t, pending, false)
		request := preparedRequest(t, &Config{}, owner, evidence.source.artifact)
		documents, _, renderErr := kustomize.Render(t.Context(), q.trees, request, cache.RetryConfig{})
		assert.NoError(t, renderErr)
		assert.Equal(t, len(documents), 1)
		assert.Diff(
			t,
			documents[0].Document,
			manifesttest.Document(manifesttest.ConfigMap("", "included", map[string]string{"value": value})),
		)
		data, readErr := fs.ReadFile(evidence.source.artifact.FS, "entry/included.yaml")
		assert.NoError(t, readErr)
		assert.Equal(
			t,
			string(data),
			manifesttest.YAML(manifesttest.ConfigMap("", "included", map[string]string{"value": value})),
		)
	}
}

func TestEntryPrerequisites_ComposedSupport(t *testing.T) {
	t.Parallel()
	st := store.New()
	input := &manifest.GitRepository{Name: "input", Namespace: "ns"}
	including := &manifest.GitRepository{
		Name:      "including",
		Namespace: "ns",
		Include:   []sourcev1.GitRepositoryInclude{{GitRepositoryRef: manifest.LocalObjectReference{Name: "input"}}},
	}
	owner := &manifest.Kustomization{
		Name:      "owner",
		Namespace: "ns",
		SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: manifest.KindGitRepository, Name: "including"},
	}
	for _, object := range []manifest.BaseManifest{input, including, owner} {
		st.AddObject(object)
	}
	st.SetArtifact(input.Named(), &store.SourceArtifact{Content: "one", FS: fstest.MapFS{}})
	var support store.ReadSet
	support.Init(st, including.Named(), nil)
	defer support.Close()
	support.GetArtifact(input.Named(), store.ArtifactContent)
	st.SetArtifact(
		including.Named(),
		(&store.SourceArtifact{Content: "composed", FS: fstest.MapFS{}}).WithReads(&support),
	)
	var reads store.ReadSet
	reads.Init(st, owner.Named(), nil)
	defer reads.Close()
	l := loader.New(st)
	defer l.Close()
	e := entryPrerequisites{loader: l, reads: &reads}
	assert.Equal(t, e.eligible(owner, nil), true)
	assert.Equal(t, reads.Valid(), true)
	st.SetArtifact(input.Named(), &store.SourceArtifact{Content: "two", FS: fstest.MapFS{}})
	assert.Equal(t, reads.Valid(), false)
}

func TestAdmission_PublishRequiredDeclaration(t *testing.T) {
	t.Parallel()
	for _, required := range []bool{false, true} {
		name := "ordinary"
		if required {
			name = "include"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			input := &manifest.GitRepository{Name: "input", Namespace: "ns", URL: "https://input.invalid/repository"}
			including := &manifest.GitRepository{
				Name:      "including",
				Namespace: "ns",
				Include: []sourcev1.GitRepositoryInclude{
					{GitRepositoryRef: manifest.LocalObjectReference{Name: "input"}},
				},
			}
			var owner manifest.BaseManifest = including
			if !required {
				owner = &manifest.Kustomization{
					Name:      "owner",
					Namespace: "ns",
					SourceRef: kustomizev1.CrossNamespaceSourceReference{
						Kind: manifest.KindGitRepository,
						Name: "input",
					},
				}
			}
			st.AddObject(owner)
			bootstrap := &store.SourceArtifact{
				Provider:  store.ProviderInput,
				LocalPath: t.TempDir(),
				FS:        fstest.MapFS{},
			}
			a := &Admission{
				store: st,
				input: bootstrap,
				resolvedSources: &entrySourcePublisher{store: st, mutable: map[manifest.NamedResource]entryResolution{
					input.Named(): {object: input, input: bootstrap},
				}},
			}
			var reads store.ReadSet
			reads.Init(st, owner.Named(), nil)
			defer reads.Close()
			var accepted store.Child
			published, err := a.Publish(t.Context(), input.Named(), &reads, func(child store.Child) (bool, error) {
				accepted = child
				return true, nil
			})
			assert.NoError(t, err)
			assert.Equal(t, published, required)
			assert.Equal(t, accepted.Obj == input, required)
			assert.Equal(t, st.GetDeclaration(input.Named()) == input, required)
			assert.Equal(t, st.GetArtifact(input.Named(), store.ArtifactContent), store.Artifact(nil))
		})
	}
}

func TestAdmission_RequiredIncludeCannotRestoreAlias(t *testing.T) {
	t.Parallel()
	for _, id := range []manifest.NamedResource{
		{Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "ns", Name: "input"},
		manifest.BootstrapSourceID,
	} {
		t.Run(id.Name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			including := &manifest.GitRepository{
				Name:      "including",
				Namespace: id.Namespace,
				Include: []sourcev1.GitRepositoryInclude{
					{GitRepositoryRef: manifest.LocalObjectReference{Name: id.Name}},
				},
			}
			required := including.Composition().Includes[0].Reference
			entry := &manifest.Kustomization{
				Name:      "reader",
				Namespace: id.Namespace,
				SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: manifest.KindGitRepository, Name: id.Name},
			}
			ordinary := slices.Collect(manifest.References(entry, manifest.ReferenceRelations))[0]
			for _, order := range []string{"required first", "required last"} {
				t.Run(order, func(t *testing.T) {
					t.Parallel()
					refs := []manifest.Reference{required, ordinary}
					if order == "required last" {
						slices.Reverse(refs)
					}
					groups := map[manifest.NamedResource]*entrySourceGroup{}
					for _, ref := range refs {
						addEntrySource(groups, ref.NamedResource, including.Named(), &ref)
					}
					assert.Equal(t, groups[required.NamedResource].reference.RequiresDeclaration, true)
				})
			}
			input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{}}
			old, _ := required.NamedResource.BindLocal(root)
			previous := entryResolution{object: old, input: input, synthetic: true}
			a := &Admission{
				store: store.New(),
				input: input,
				resolvedSources: &entrySourcePublisher{
					mutable: map[manifest.NamedResource]entryResolution{required.NamedResource: previous},
				},
			}
			resolved := a.classifySource(required.NamedResource, &sourceRequest{reference: required})
			assert.Equal(t, resolved.synthetic, false)
			assert.Equal(t, resolved.object, manifest.BaseManifest(nil))
			restored := a.classifySource(ordinary.NamedResource, &sourceRequest{reference: ordinary})
			assert.Equal(t, restored.synthetic, true)
			assert.Equal(t, restored.object, old)
		})
	}
}

func TestDiscovery_PreparedIncludeAuthority(t *testing.T) {
	t.Parallel()
	for _, changed := range []bool{false, true} {
		t.Run(fmt.Sprintf("changed_%t", changed), func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			st := store.New()
			cacheOwner := cachetest.New(t, "", cache.New)
			trees := kustomize.NewTreeCache(cacheOwner, nil, nil)

			files := fstest.MapFS{
				"entry/kustomization.yaml": {
					Data: []byte(
						manifesttest.YAML(
							types.Kustomization{
								Resources: []string{"source.yaml", "owner.yaml", "instance.yaml"},
								Patches: []types.Patch{
									{
										Target: &types.Selector{Kind: sourcev1.GitRepositoryKind, Name: "including"},
										Patch: manifesttest.JSONPatch(
											"replace",
											"/spec/include/0/repository/name",
											"prepared-input",
										),
									},
									{
										Target: &types.Selector{Kind: kustomizev1.KustomizationKind, Name: "owner"},
										Patch:  manifesttest.JSONPatch("replace", "/spec/sourceRef/name", "including"),
									},
									{
										Target: &types.Selector{Kind: fluxopv1.FluxInstanceKind, Name: "flux"},
										Patch: manifesttest.JSONPatch(
											"replace",
											"/spec/sync/name",
											"prepared-projected",
										),
									},
								},
							},
						),
					),
				},
				"entry/source.yaml": manifesttest.ManifestFile(
					&sourcev1.GitRepository{
						Name:      "including",
						Namespace: "ns",
						Spec: sourcev1.GitRepositorySpec{
							URL: "https://self.invalid/repo",
							Include: []sourcev1.GitRepositoryInclude{
								{
									GitRepositoryRef: fluxmeta.LocalObjectReference{Name: "raw-input"},
									FromPath:         "payload.yaml",
									ToPath:           "leaf/copied.yaml",
								},
							},
						},
					},
				),
				"entry/owner.yaml": manifesttest.ManifestFile(
					manifesttest.KustomizationFrom("ns", "owner", "./leaf", manifesttest.GitSource("", "raw-source")),
				),
				"entry/instance.yaml": manifesttest.ManifestFile(
					&fluxopv1.FluxInstance{
						Name:      "flux",
						Namespace: "ns",
						Spec: fluxopv1.FluxInstanceSpec{
							Sync: &fluxopv1.Sync{
								Kind: sourcev1.GitRepositoryKind,
								Name: "raw-projected",
								URL:  "https://projected.invalid/repo",
								Ref:  "refs/heads/main",
								Path: "./entry",
							},
						},
					},
				),
				"leaf/kustomization.yaml": {Data: []byte(manifesttest.Resources("copied.yaml"))},
			}
			bootstrap := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files}
			d, err := Begin(t.Context(), Config{
				Path: filepath.Join(root, "entry"), Input: bootstrap, Store: st,
				SelfURLs: []string{"https://self.invalid/repo"}, Cache: cacheOwner, Trees: trees,
				PrepareDocuments: basecontroller.PrepareDocuments,
				Selection:        selection.Request{Changed: changed},
			})
			assert.NoError(t, err)
			defer d.Close()
			assert.NoError(t, constructTestSources(t.Context(), d))
			d.loader.SourceRoot = root
			_, err = d.loader.Load(t.Context(), filepath.Join(root, "entry"), manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			assert.NoError(t, d.loader.FinalizeIndex(t.Context(), root, false))
			assert.Equal(t, d.loader.Options.Session.Snapshot().Output(manifest.NamedResource{}), !changed)
			including := (&manifest.GitRepository{Name: "including", Namespace: "ns"}).Named()
			rawInput := (&manifest.GitRepository{Name: "raw-input", Namespace: "ns"}).Named()
			rawSource := (&manifest.GitRepository{Name: "raw-source", Namespace: "ns"}).Named()
			rawProjected := (&manifest.GitRepository{Name: "raw-projected", Namespace: "ns"}).Named()
			evidence := selection.CaptureRoot(d.loader.RootEvidence(including, nil), d.loader.Store, d.loader.Index)
			assert.Equal(t, evidence.Occurrence.RequiresBuild, true)
			assert.Equal(t, evidence.Record.Builder, "")
			groups := map[manifest.NamedResource]*entrySourceGroup{}
			assert.NoError(t, d.addLoadedSources(t.Context(), groups, true))
			assert.Equal(t, groups[including], (*entrySourceGroup)(nil))
			assert.Equal(t, groups[rawInput], (*entrySourceGroup)(nil))
			pathObjects := d.loader.PathObjects(nil)
			assert.Equal(t, len(pathObjects), 2)
			for _, child := range pathObjects {
				assert.Equal(t, child.RequiresBuild, true)
			}
			groups = map[manifest.NamedResource]*entrySourceGroup{}
			d.addPathSources(groups, true)
			assert.Equal(t, groups[rawSource], (*entrySourceGroup)(nil))
			assert.Equal(t, groups[rawProjected], (*entrySourceGroup)(nil))
			groups = map[manifest.NamedResource]*entrySourceGroup{}
			d.addMissingIndexedSources(groups)
			assert.Equal(t, groups[rawInput], (*entrySourceGroup)(nil))
			assert.Equal(t, groups[rawSource], (*entrySourceGroup)(nil))
			parent := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "entry", manifest.NamedResource{})
			st.AddObject(parent)
			_, preparationErr := d.prepareProducer(t.Context(), parent, bootstrap, nil)
			assert.NoError(t, preparationErr)
			evidence = selection.CaptureRoot(d.loader.RootEvidence(including, nil), d.loader.Store, d.loader.Index)
			assert.Equal(t, evidence.Record.Builder != "", true)
			groups = map[manifest.NamedResource]*entrySourceGroup{}
			assert.NoError(t, d.addLoadedSources(t.Context(), groups, true))
			preparedInput := (&manifest.GitRepository{Name: "prepared-input", Namespace: "ns"}).Named()
			assert.FatalIf(t, groups[preparedInput] == nil, "prepared include reference missing")
			assert.Equal(t, groups[preparedInput].reference.RequiresDeclaration, true)
			assert.Equal(t, groups[rawInput], (*entrySourceGroup)(nil))
			assert.Equal(t, groups[rawSource], (*entrySourceGroup)(nil))
			assert.Equal(t, groups[rawProjected], (*entrySourceGroup)(nil))
			groups = map[manifest.NamedResource]*entrySourceGroup{}
			d.addPathSources(groups, true)
			assert.FatalIf(t, groups[including] == nil, "prepared ordinary source missing")
			projected := (&manifest.GitRepository{Name: "prepared-projected", Namespace: "ns"}).Named()
			assert.FatalIf(t, groups[projected] == nil, "prepared projected source missing")
			assert.Equal(t, groups[projected].projected, true)
			groups = map[manifest.NamedResource]*entrySourceGroup{}
			d.addMissingIndexedSources(groups)
			if !changed {
				assert.Equal(t, evidence.Scope.EntryKustomize, true)
				assert.Equal(t, evidence.Scope.Eligibility != selection.RootInactive, true)
				assert.FatalIf(
					t,
					groups[including] == nil,
					"prepared active-entry ordinary reference missing in full mode",
				)
			}
			for _, child := range d.prepared[parent.Named()].children {
				st.AddObject(child.Obj, child.Doc)
			}
			input := &manifest.GitRepository{Name: "prepared-input", Namespace: "ns", URL: "https://input.invalid/repo"}
			st.AddObject(input)
			payload := manifesttest.YAML(manifesttest.ConfigMap("ns", "copied", nil))
			st.SetArtifact(input.Named(), &store.SourceArtifact{Content: "input", FS: fstest.MapFS{
				"payload.yaml": {Data: []byte(payload)},
			}})
			assert.NoError(t, constructTestSources(t.Context(), d))
			_, err = d.resolveTestSources(t.Context(), true)
			assert.NoError(t, err)
			completed, ok := st.GetArtifact(including, store.ArtifactContent).(*store.SourceArtifact)
			assert.FatalIf(t, !ok, "prepared composed tree missing")
			data, err := fs.ReadFile(completed.FS, "leaf/copied.yaml")
			assert.NoError(t, err)
			assert.Equal(t, string(data), payload)
			assert.Equal(t, st.GetObject(rawInput), manifest.BaseManifest(nil))
			assert.Equal(t, st.GetArtifact(rawInput, store.ArtifactContent), store.Artifact(nil))
		})
	}
}
