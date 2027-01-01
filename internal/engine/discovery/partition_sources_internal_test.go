package discovery

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"testing/fstest"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/gittree"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestPlan_SourceOccurrenceIsolation(t *testing.T) {
	t.Parallel()
	for _, changed := range []bool{false, true} {
		t.Run(fmt.Sprintf("changed_%t", changed), func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			files := fstest.MapFS{}
			for _, side := range []string{"left", "right"} {
				repo := manifesttest.GitRepository("apps", "cluster", "https://example.invalid/"+side)
				if side == "right" {
					repo.Spec.Reference = &sourcev1.GitRepositoryRef{Branch: side}
				}
				files[side+"/kustomization.yaml"] = &fstest.MapFile{
					Data: []byte(manifesttest.Resources("source.yaml", "owner.yaml")),
				}
				files[side+"/source.yaml"] = manifesttest.ManifestFile(repo)
				files["workload/"+side+"/kustomization.yaml"] = &fstest.MapFile{
					Data: []byte(manifesttest.Resources("cm.yaml")),
				}
				files["workload/"+side+"/cm.yaml"] = &fstest.MapFile{
					Data: []byte(manifesttest.YAML(manifesttest.ConfigMap("", side+"-marker", nil))),
				}
				files[side+"/owner.yaml"] = &fstest.MapFile{
					Data: []byte(
						manifesttest.YAML(
							manifesttest.KustomizationFrom(
								"apps",
								"owner",
								"./workload/"+side,
								manifesttest.GitSource("", "cluster"),
							),
						),
					),
				}
			}
			view, _, err := gittree.New(t.Context(), nil, plumbing.ZeroHash,
				gittree.ViewOptions{Mode: gittree.Direct, Current: files})
			assert.NoError(t, err)
			owner, err := cache.New(t.Context(), t.TempDir())
			assert.NoError(t, err)
			defer func() { assert.NoError(t, owner.Close()) }()
			input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: view}
			cfg := Config{
				Cache:     owner,
				Input:     input,
				Path:      root,
				SelfURLs:  []string{"https://example.invalid/left"},
				Selection: selection.Request{Changed: changed},
			}
			entries, err := Plan(t.Context(), cfg)
			assert.NoError(t, err)
			assert.Equal(t, len(entries), 2)
			restored, err := Plan(t.Context(), cfg)
			assert.NoError(t, err)
			assert.Equal(t, len(restored), len(entries))

			for i, side := range []string{"left", "right"} {
				entry := &restored[i]
				assert.Equal(t, entry.ID, entries[i].ID)
				assert.Equal(t, entry.Path, entries[i].Path)
				assert.Equal(t, entry.Path, filepath.Join(root, side))
				cfg.Path, cfg.Entry, cfg.Store = entry.Path, entry, store.New()
				session, err := beginTest(t.Context(), cfg)
				assert.NoError(t, err)
				t.Cleanup(session.Close)
				occurrences, err := session.clusterRootsTest(t.Context())
				assert.NoError(t, err)
				assertSourceScopeMarkers(t, occurrences, side == "left")
				source := restoredSource(t, session, side)
				artifact := cfg.Store.GetArtifact(source.Named(), store.ArtifactContent)
				if side == "left" {
					assert.FatalIf(
						t,
						artifact == nil || len(entry.prepared.aliasViews) != 1,
						"local source lost its view: %+v",
						entry,
					)
				} else {
					assert.Equal(t, source.Reference.Branch, "right")
					assert.FatalIf(
						t,
						artifact != nil || len(entry.prepared.aliasViews) != 0,
						"external source borrowed its sibling's view: %+v",
						entry,
					)
				}
			}
		})
	}
}

func restoredSource(t *testing.T, session *Session, side string) *manifest.GitRepository {
	t.Helper()
	var source *manifest.GitRepository
	for child, sourceErr := range session.loader.Sources(t.Context()) {
		assert.NoError(t, sourceErr)
		source = child.Obj.(*manifest.GitRepository)
	}
	assert.FatalIf(t, source == nil, "%s source missing", side)
	assert.Equal(t, source.URL, "https://example.invalid/"+side)

	return source
}

func TestClusterRoots_SourceScope(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name                    string
		changed                 bool
		localRoot, externalRoot string
	}{
		{name: "changed_false/local_first", localRoot: "left", externalRoot: "right"},
		{name: "changed_false/local_last", localRoot: "right", externalRoot: "left"},
		{name: "changed_true/local_first", changed: true, localRoot: "left", externalRoot: "right"},
		{name: "changed_true/local_last", changed: true, localRoot: "right", externalRoot: "left"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			files := fstest.MapFS{
				tt.localRoot + "/kustomization.yaml": {
					Data: []byte(manifesttest.Resources("owner.yaml", "source.yaml")),
				},
				tt.localRoot + "/source.yaml": manifesttest.ManifestFile(
					manifesttest.GitRepository("apps", "cluster", "https://example.invalid/left"),
				),
				tt.localRoot + "/owner.yaml": manifesttest.ManifestFile(
					manifesttest.KustomizationFrom(
						"apps",
						"left",
						"./workload/left",
						manifesttest.GitSource("", "cluster"),
					),
				),
				tt.externalRoot + "/kustomization.yaml": {
					Data: []byte(manifesttest.Resources("owner.yaml", "source.yaml")),
				},
				tt.externalRoot + "/owner.yaml": manifesttest.ManifestFile(
					manifesttest.KustomizationFrom(
						"apps",
						"right",
						"./workload/right",
						manifesttest.GitSource("", "cluster"),
					),
				),
				tt.externalRoot + "/source.yaml": manifesttest.ManifestFile(
					&sourcev1.GitRepository{
						Name:      "cluster",
						Namespace: "apps",
						Spec: sourcev1.GitRepositorySpec{
							URL:       "https://external.invalid/right",
							Reference: &sourcev1.GitRepositoryRef{Branch: "right"},
						},
					},
				),
				"workload/left/kustomization.yaml": {Data: []byte(manifesttest.Resources("cm.yaml"))},
				"workload/left/cm.yaml": manifesttest.ManifestFile(
					manifesttest.ConfigMap("", "left-marker", nil),
				),
				"workload/right/kustomization.yaml": {Data: []byte(manifesttest.Resources("cm.yaml"))},
				"workload/right/cm.yaml": manifesttest.ManifestFile(
					manifesttest.ConfigMap("", "right-marker", nil),
				),
			}
			input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files}
			d := newDiscoverer(&Config{
				Path: root, Input: input, Store: store.New(),
				SelfURLs: []string{"https://example.invalid/left"}, Selection: selection.Request{Changed: tt.changed},
			})
			_, err := d.resolveTestSources(t.Context(), false)
			assert.NoError(t, err)
			d.loader.SourceRoot = root
			_, err = d.loader.Load(t.Context(), root, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			roots, err := d.clusterRootsTest(t.Context())
			assert.NoError(t, err)
			assert.Equal(t, len(roots), 2)
			assert.Equal(t, roots[0].Path, "left")
			assert.Equal(t, roots[1].Path, "right")
			restored, err := d.clusterRootsTest(t.Context())
			assert.NoError(t, err)
			assert.Equal(t, len(restored), len(roots))
			for i, candidate := range roots {
				assert.Equal(t, restored[i].Path, candidate.Path)
				assert.Equal(t, len(restored[i].Occurrences), len(candidate.Occurrences))
				for j, occurrence := range candidate.Occurrences {
					assert.Equal(t, restored[i].Occurrences[j].Identity, occurrence.Identity)
					assert.Equal(t, restored[i].Occurrences[j].Declaration, occurrence.Declaration)
				}
				assertSourceScopeMarkers(t, []clusterRoot{candidate}, candidate.Path == tt.localRoot)
			}
		})
	}
}

func assertSourceScopeMarkers(t *testing.T, roots []clusterRoot, local bool) {
	t.Helper()
	leftMarker := false
	for i := range roots {
		for j := range roots[i].Occurrences {
			occurrence := &roots[i].Occurrences[j]
			leftMarker = leftMarker || occurrence.Identity.Name == "left-marker"
			assert.Equal(t, occurrence.Identity.Name == "right-marker", false)
		}
	}
	assert.Equal(t, leftMarker, local)
}

func TestClusterRoots_SourceConstruction(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	files := fstest.MapFS{
		"left/kustomization.yaml": {
			Data: []byte(manifesttest.Resources("deferred.yaml", "raw.yaml", "owner.yaml", "source.yaml")),
		},
		"left/deferred.yaml": manifesttest.ManifestFile(
			manifesttest.KustomizationFrom("apps", "deferred", "./workload/right", manifesttest.GitSource("", "raw")),
		),
		"left/raw.yaml": manifesttest.ManifestFile(
			manifesttest.GitRepository("apps", "raw", "https://example.invalid/left"),
		),
		"left/owner.yaml": manifesttest.ManifestFile(
			manifesttest.KustomizationFrom("apps", "left", "./workload/left", manifesttest.GitSource("", "cluster")),
		),
		"left/source.yaml": manifesttest.ManifestFile(
			manifesttest.GitRepository("apps", "cluster", "https://example.invalid/left"),
		),
		"right/kustomization.yaml": {Data: []byte(manifesttest.Resources("owner.yaml", "source.yaml"))},
		"right/owner.yaml": manifesttest.ManifestFile(
			manifesttest.KustomizationFrom("apps", "right", "./workload/right", manifesttest.GitSource("", "cluster")),
		),
		"right/source.yaml": manifesttest.ManifestFile(
			&sourcev1.GitRepository{
				Name:      "cluster",
				Namespace: "apps",
				Spec: sourcev1.GitRepositorySpec{
					URL:       "https://external.invalid/right",
					Reference: &sourcev1.GitRepositoryRef{Branch: "right"},
				},
			},
		),
		"workload/left/kustomization.yaml":  {Data: []byte(manifesttest.Resources("cm.yaml"))},
		"workload/left/cm.yaml":             manifesttest.ManifestFile(manifesttest.ConfigMap("", "left-marker", nil)),
		"workload/right/kustomization.yaml": {Data: []byte(manifesttest.Resources("cm.yaml"))},
		"workload/right/cm.yaml":            manifesttest.ManifestFile(manifesttest.ConfigMap("", "right-marker", nil)),
	}
	st := store.New()
	d, err := Begin(t.Context(), Config{
		Path: root, Input: &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files}, Store: st,
		SelfURLs: []string{"https://example.invalid/left"},
	})
	assert.NoError(t, err)
	t.Cleanup(d.Close)
	assert.NoError(t, constructTestSources(t.Context(), d))
	d.loader.SourceRoot = root
	_, err = d.loader.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	occurrences, err := d.loader.Occurrences(t.Context(), filepath.Join(root, "left"), "")
	assert.NoError(t, err)
	var seeds []selection.OccurrenceFacts
	for _, name := range []string{"deferred", "raw", "left", "cluster"} {
		for _, occurrence := range occurrences {
			if occurrence.Identity.Name == name {
				occurrence.RequiresBuild = name == "deferred" || name == "raw"
				seeds = append(seeds, occurrence)
			}
		}
	}
	assert.Equal(t, len(seeds), 4)
	external, err := d.loader.Occurrences(t.Context(), filepath.Join(root, "right"), "")
	assert.NoError(t, err)
	planner := &entryPlanner{
		session: d, inputs: map[string]*store.SourceArtifact{root: d.cfg.Input},
		coordinates: map[selection.OccurrenceID]bool{}, seen: map[occurrenceKey]rootVisitState{},
		roots: []clusterRoot{{Path: "left", seeds: seeds}, {Path: "right", seeds: external}},
	}
	d.planner = planner
	_, err = d.clusterRoots(t.Context())
	assert.Equal(t, errors.Is(err, errPendingSources), true)
	assert.Equal(t, d.planner == planner, true)
	assert.Equal(t, planner.head, 2)
	assert.Equal(t, len(planner.roots[0].Occurrences), 2)
	assert.Equal(t, planner.roots[0].Occurrences[0].Declaration, seeds[0].Declaration)
	assert.Equal(t, planner.roots[0].Occurrences[1].Declaration, seeds[1].Declaration)
	raw := seeds[1].Identity
	visit := rootVisit{occurrence: &seeds[2], scope: &planner.scope}
	source, err := planner.source(t.Context(), &planner.roots[0], &rootApplication{
		visit: &visit, application: manifest.EntryApplication{Source: raw},
	}, &manifest.Reference{NamedResource: raw})
	assert.NoError(t, err)
	assert.Equal(t, source.input == nil, true)
	_, acquired := d.resolvedSources.snapshot()[raw]
	assert.Equal(t, acquired, false)
	assert.Equal(t, st.GetArtifact(raw, store.ArtifactContent), nil)
	assert.Diff(t, d.PendingSources(), []manifest.NamedResource{seeds[3].Identity})
	assert.Equal(t, st.GetArtifact(seeds[3].Identity, store.ArtifactContent), nil)
	assert.NoError(t, constructTestSources(t.Context(), d))
	assert.Equal(t, st.GetArtifact(seeds[3].Identity, store.ArtifactContent) != nil, true)
	roots, err := d.clusterRoots(t.Context())
	assert.NoError(t, err)
	assert.Equal(t, len(roots), 2)
	for i, candidate := range roots {
		counts := map[selection.OccurrenceID]int{}
		for _, occurrence := range candidate.Occurrences {
			counts[occurrence.Declaration]++
		}
		for _, count := range counts {
			assert.Equal(t, count, 1)
		}
		for _, seed := range [][]selection.OccurrenceFacts{seeds, external}[i] {
			assert.Equal(t, counts[seed.Declaration], 1)
		}
		assertSourceScopeMarkers(t, []clusterRoot{candidate}, candidate.Path == "left")
	}
	_, acquired = d.resolvedSources.snapshot()[raw]
	assert.Equal(t, acquired, false)
	assert.Equal(t, st.GetArtifact(raw, store.ArtifactContent), nil)
}

func TestLoadExpansions_SourceContent(t *testing.T) {
	t.Parallel()
	for _, path := range []string{"./", "./apps/b"} {
		for _, fetched := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/fetched=%t", path, fetched), func(t *testing.T) {
				t.Parallel()
				root, mount := t.TempDir(), t.TempDir()
				st := store.New()
				st.SetArtifact(
					manifest.BootstrapSourceID,
					&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
						"apps/b/child.yaml": manifesttest.ManifestFile(
							manifesttest.Kustomization("apps", "local-only", "./payload"),
						),
					}},
				)
				source := &manifest.OCIRepository{Name: "bundle", Namespace: "apps"}
				st.AddObject(source)
				ks := &manifest.Kustomization{
					Name:      "load",
					Namespace: "apps",
					Path:      path,
					SourceRef: kustomizev1.CrossNamespaceSourceReference{
						Kind: manifest.KindOCIRepository,
						Name: source.Name,
					},
				}
				if fetched {
					artifact := &store.SourceArtifact{LocalPath: mount, FS: fstest.MapFS{
						"apps/b/child.yaml": manifesttest.ManifestFile(
							manifesttest.Kustomization("apps", "remote-only", "./payload"),
						),
					}}
					st.SetArtifact(source.Named(), artifact)
				}
				var recorder manifest.WorkRecorder
				work := recorder.Scope()
				d := newDiscoverer(&Config{Path: root, Store: st, Work: work})
				t.Cleanup(d.Close)
				d.loader.SourceRoot = root
				other := *ks
				other.Name = "same-path"
				owners := []*manifest.Kustomization{ks, &other}
				added, err := d.loadExpansions(t.Context(), root, owners)
				assert.NoError(t, err)
				_, local := d.loader.Index.Lookup(testutil.KustomizationID("apps", "local-only"))
				_, remote := d.loader.Index.Lookup(testutil.KustomizationID("apps", "remote-only"))
				assert.Equal(t, local, false)
				assert.Equal(t, remote, fetched)
				want := 0
				if fetched {
					want = 1
				}
				assert.Equal(t, added, want)
				added, err = d.loadExpansions(t.Context(), root, owners)
				assert.NoError(t, err)
				assert.Equal(t, added, 0)
				record := work.Source(source.Named()).Record(manifest.WorkPreparation, filepath.Join(mount, path))
				assert.Equal(t, record.Counts.OwnerPrepares, uint64(want))
			})
		}
	}
}
