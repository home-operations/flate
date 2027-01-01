package selection

import (
	"cmp"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"testing/fstest"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_SourceCoordinates(t *testing.T) {
	t.Parallel()
	for _, origin := range []string{"/workspace/selected", "/workspace", "/mounted"} {
		t.Run(origin, func(t *testing.T) {
			t.Parallel()
			root := "/workspace/selected"
			if origin == "/mounted" {
				root = "/mounted/selected"
			}
			file := "input.txt"
			if origin != root {
				file = "selected/input.txt"
			}
			other := filepath.ToSlash(filepath.Join(filepath.Dir(file), "other.txt"))
			var sources [2]*store.SourceArtifact
			for side := range sources {
				sources[side] = &store.SourceArtifact{
					LocalPath: "/mounted", LocalRoot: origin, Provider: store.ProviderAlias,
					FS: fstest.MapFS{
						file:  {Data: fmt.Appendf(nil, "%d", side)},
						other: {Data: fmt.Appendf(nil, "%d", side)},
					},
				}
			}
			changes, err := change.Detect(t.Context(), sources[0], sources[1], change.DetectConfig{})
			assert.NoError(t, err)
			st := store.New()
			st.SetArtifact(manifest.BootstrapSourceID, sources[1])
			facts := &solverFacts{
				sources: map[manifest.NamedResource]SourceFacts{
					manifest.BootstrapSourceID: {
						Source:  manifest.BootstrapSourceID,
						Context: SourceContext{Root: root},
						Delta:   changes,
						Input:   sources[1],
						Origin:  origin,
						Files:   []SourceFile{{Path: file, Indexed: "input.txt"}, {Path: other, Indexed: "other.txt"}},
						Paired:  true,
					},
				},
			}
			c := solverClosure(t, st, facts)
			c.context.Root = root
			coordinates2 := c.coordinates(
				new(manifest.Production{
					Source: manifest.BootstrapSourceID,
					File:   file,
					Path:   filepath.Join(sources[1].LocalPath, file),
				}),
			)
			relative, indexed := coordinates2.relative, coordinates2.indexed
			assert.Equal(t, relative, file)
			assert.Equal(t, indexed, "input.txt")
			inverse, known := sources[1].SourcePath(root, indexed)
			assert.Equal(t, known, true)
			assert.Equal(t, inverse, file)
			assert.Equal(
				t,
				c.affectedCoordinates(file, sources[1], true),
				affectedLocation{base: file, prefix: indexed, known: true},
			)
			assert.Equal(
				t,
				c.affectedCoordinates(file, sources[1], false),
				affectedLocation{base: indexed, prefix: indexed, known: true},
			)
			assert.Equal(t, c.comparisonIndexedFile(file, sources[1], true), indexed)
			assert.Equal(t, c.fileChanged(c.boundSource(manifest.BootstrapSourceID), "input.txt").changed, true)
			evidence := c.boundSource(manifest.BootstrapSourceID)
			assert.Equal(t, c.inputsChanged(manifest.BootstrapSourceID, []string{"other.txt"}), true)
			assert.Equal(t, c.inputsChanged(manifest.BootstrapSourceID, []string{"../selected/input.txt"}), false)
			assert.Equal(t, c.comparisonInputLocal(evidence, changes, indexed), origin == root)
			assert.Diff(t, slices.Collect(evidence.indexedFiles(nil)), []string{"input.txt", "other.txt"})
		})
	}
	t.Run("failed_production_mapping", func(t *testing.T) {
		t.Parallel()
		source := manifest.BootstrapSourceID
		id := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "input"}
		input := &store.SourceArtifact{LocalPath: "/mounted", LocalRoot: "relative", Provider: store.ProviderAlias}
		facts := &solverFacts{sources: map[manifest.NamedResource]SourceFacts{
			source: {
				Source: source,
				Input:  input,
				Delta:  detectChanges(t, []string{"input.yaml"}, []string{"input.yaml"}),
				Paired: true,
			},
		}}
		c := solverClosure(t, store.New(), facts)
		c.context.Root = "/workspace"
		c.states[id] = admissionState{productionsKnown: true, productions: []manifest.Production{
			{Source: source, File: "input.yaml", Path: "/mounted/input.yaml"},
		}}
		assert.Equal(t, c.affectedProductions(id, &manifest.DiscoveryRecord{}).fileOwned, false)
	})
	t.Run("failed_unbound_input_mapping", func(t *testing.T) {
		t.Parallel()
		source := manifest.BootstrapSourceID
		dependency := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "input"}
		consumer := manifest.NamedResource{Kind: manifest.KindKustomization, Namespace: "apps", Name: "consumer"}
		facts := &solverFacts{index: manifest.DiscoveryIndex{
			Claims: map[string][]manifest.NamedResource{"unrelated/": {consumer}},
		}}
		c := solverClosure(t, store.New(), facts)
		c.context.Root = "/workspace"
		input := &store.SourceArtifact{LocalPath: "/mounted", LocalRoot: "relative", Provider: store.ProviderAlias}
		changed := c.comparisonRecordChanged(
			dependency,
			change.InputChange{File: "input.yaml", Unbound: true},
			&comparisonInput{
				consumer: consumer, dependency: dependency, source: source,
				input: input, paired: true, delta: detectChanges(t, []string{"input.yaml"}, []string{"input.yaml"}),
			},
		)
		assert.Equal(t, changed, false)
	})
}

func TestAdmission_SourceCoordinateClaims(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, origin, file, indexed, prefix string
		pinned, failed                      bool
	}{
		{name: "nested_alias", origin: "/workspace", file: "selected/app/input.txt", indexed: "app/input.txt", prefix: "app"},
		{name: "pinned", origin: "/workspace", file: "app/input.txt", indexed: "../../mounted/app/input.txt", prefix: "../../mounted/app", pinned: true},
		{name: "external", origin: "/outside", file: "app/input.txt", indexed: "../../outside/app/input.txt", prefix: "../../outside/app"},
		{name: "failed", origin: "relative", file: "app/input.txt", failed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			input := &store.SourceArtifact{
				LocalPath: "/mounted",
				LocalRoot: tc.origin,
				Provider:  map[bool]store.SourceProvider{true: store.ProviderAlias}[!tc.pinned],
			}
			if tc.pinned {
				input.Content = "pinned"
			}
			source := manifest.BootstrapSourceID
			owner := manifest.NamedResource{Kind: manifest.KindKustomization, Namespace: "apps", Name: "reader"}
			delta := detectChanges(t, []string{tc.file}, []string{tc.file})
			evidence := SourceFacts{
				Source: source, Input: input, Delta: delta, Paired: true,
				Files: []SourceFile{{Path: tc.file, Indexed: tc.indexed}},
			}
			facts := &solverFacts{
				sources: map[manifest.NamedResource]SourceFacts{source: evidence},
				index: manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					owner: {
						ContentRoots: map[manifest.NamedResource][]string{
							source: {filepath.ToSlash(filepath.Dir(tc.file))},
						},
					},
				}},
			}
			c := solverClosure(t, store.New(), facts)
			c.context.Root = "/workspace/selected"
			assert.Equal(
				t,
				c.coordinates(
					&manifest.Production{Source: source, File: tc.file, Path: filepath.Join(input.LocalPath, tc.file)},
				),
				productionCoordinates{relative: tc.file, indexed: tc.indexed},
			)
			assert.Equal(
				t,
				c.changedProduction(
					manifest.Production{
						Source: source,
						Owner:  owner,
						File:   tc.file,
						Path:   filepath.Join(input.LocalPath, tc.file),
					},
				),
				!tc.failed,
			)
			var wantFiles []string
			if !tc.failed {
				wantFiles = append(wantFiles, tc.indexed)
			}
			assert.Diff(t, slices.Collect(c.boundSource(source).indexedFiles(nil)), wantFiles)
			assert.Equal(t, c.comparisonIndexedFile(tc.file, input, true), tc.indexed)
			pairedLocation, unpairedLocation := affectedLocation{}, affectedLocation{}
			if !tc.failed {
				pairedLocation = affectedLocation{
					base: filepath.ToSlash(filepath.Dir(tc.file)), prefix: tc.prefix, known: true,
				}
				unpairedLocation = affectedLocation{base: tc.prefix, prefix: tc.prefix, known: true}
			}
			assert.Equal(t, c.affectedCoordinates(filepath.ToSlash(filepath.Dir(tc.file)), input, true), pairedLocation)
			assert.Equal(
				t,
				c.affectedCoordinates(filepath.ToSlash(filepath.Dir(tc.file)), input, false),
				unpairedLocation,
			)
			assert.Equal(t, c.comparisonInputLocal(&evidence, delta, "app/input.txt"), false)
			reader := &manifest.FileReader{Reader: owner, Source: source}
			file := "app/input.txt"
			if !tc.failed {
				file = tc.indexed
			}
			assert.Equal(t, c.changedClaim(reader, file, false), !tc.failed)
			if !tc.failed {
				assert.Equal(t, c.fileChanged(&evidence, file).path, tc.file)
			}
		})
	}
	t.Run("failed_file_evidence", func(t *testing.T) {
		t.Parallel()
		source := manifest.BootstrapSourceID
		facts := &solverFacts{sources: map[manifest.NamedResource]SourceFacts{
			source: {
				Input:  &store.SourceArtifact{LocalPath: "/workspace"},
				Paired: true,
				Delta: detectChanges(
					t,
					[]string{"input.txt"},
					[]string{"input.txt"},
				),
				Files: []SourceFile{{Path: "input.txt"}},
			},
		}}
		c := solverClosure(t, store.New(), facts)
		c.context.Root = "/workspace"
		assert.Equal(t, len(slices.Collect(c.boundSource(source).indexedFiles(nil))), 0)
		assert.Equal(
			t,
			c.affectedCoordinates(".", facts.sources[source].Input, true),
			affectedLocation{base: ".", known: true},
		)
		assert.Equal(
			t,
			c.affectedSourceRoots(
				manifest.NamedResource{},
				source,
				&SourceReadPaths{Roots: []string{"."}},
				&manifest.DiscoveryRecord{},
			),
			affectedResult{settled: true},
		)
	})
}

func TestAdmission_FileCoordinates(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, root, file string
		delta            *change.Set
		input            *store.SourceArtifact
		paired, want     bool
	}{
		{name: "nil", file: "file"},
		{name: "unpaired", delta: detectChanges(t, []string{"file"}, []string{"file"}), input: &store.SourceArtifact{LocalPath: "relative"}, root: "/work", file: "file", want: true},
		{name: "paired_without_input", delta: detectChanges(t, []string{"file"}, []string{"file"}), root: "/work", paired: true, file: "file", want: true},
		{name: "normalized", delta: detectChanges(t, []string{"file"}, []string{"file"}), input: &store.SourceArtifact{LocalPath: "/work"}, root: "/work", paired: true, file: "dir/../file", want: true},
		{name: "origin", delta: detectChanges(t, []string{"nested/file"}, []string{"nested/file"}), input: &store.SourceArtifact{LocalPath: "/work"}, root: "/work/nested", paired: true, file: "file", want: true},
		{name: "failed_coordinates", delta: detectChanges(t, []string{"file"}, []string{"file"}), input: &store.SourceArtifact{LocalPath: "relative"}, root: "/work", paired: true, file: "file"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			facts := &solverFacts{sources: map[manifest.NamedResource]SourceFacts{
				manifest.BootstrapSourceID: {Delta: tc.delta, Input: tc.input, Paired: tc.paired},
			}}
			c := solverClosure(t, store.New(), facts)
			c.context.Root = tc.root
			assert.Equal(t, c.fileChanged(c.boundSource(manifest.BootstrapSourceID), tc.file).changed, tc.want)
		})
	}
	t.Run("ordinary reference to another owner's file", func(t *testing.T) {
		t.Parallel()
		const file = "app/nested/input.yaml"
		source := manifest.BootstrapSourceID
		consumer := &manifest.Kustomization{Name: "consumer", Namespace: "apps"}
		id := consumer.Named()
		owner := (&manifest.Kustomization{Name: "owner", Namespace: "apps"}).Named()
		delta := detectChanges(t, []string{file}, nil)
		for _, tc := range []struct {
			name, path string
			subtree    bool
			changed    bool
		}{
			{name: "explicit file", path: file, changed: true},
			{name: "claimed subtree", path: "app", subtree: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				facts := &solverFacts{
					index: manifest.DiscoveryIndex{
						Claims: map[string][]manifest.NamedResource{"app/": {id}, "app/nested/": {owner}},
					},
					sources: map[manifest.NamedResource]SourceFacts{source: {
						Delta: delta, Files: []SourceFile{{Path: file, Indexed: file}},
					}},
					occurrences: map[manifest.NamedResource]OccurrenceFacts{id: {
						Identity: id, Object: consumer, CatalogKnown: true, Refs: []manifest.Reference{{
							NamedResource: source, Use: "artifact", ArtifactOnly: true,
							Files: []string{tc.path}, Subtree: tc.subtree,
						}},
					}},
				}
				assert.Diff(t, facts.index.OwnersOfFile(file).Owners, []manifest.NamedResource{owner})
				c := solverClosure(t, store.New(), facts)
				c.evaluationContext = t.Context()
				c.proposal.Request.Changes = delta
				assert.Equal(t, c.affectedContentReads(id, consumer, &manifest.DiscoveryRecord{}),
					affectedResult{changed: tc.changed, settled: true})
			})
		}
	})
	declaration := (&manifest.ResourceSet{Name: "materializer", Namespace: "apps"}).Named()
	const file = "materializer.yaml"
	for _, tc := range []declarationCoordinateCase{
		{name: "mapped_declaration", origin: "/work", stable: true},
		{name: "unmapped_declaration", origin: "relative"},
		{name: "unmapped_nofile", origin: "relative", noFile: true},
		{name: "mapped_raw_declaration_owned_by_builder", origin: "/work", transformed: true},
		{name: "different_authored_file", origin: "/work", authoredFile: "other.yaml"},
		{name: "different_mount", origin: "/work", mount: "/other"},
		{name: "stale_snapshot", origin: "/work", stale: true},
		{name: "built_at_origin", origin: "/work", mount: "/work", built: true, stable: true},
		{name: "built_at_local_mount", origin: "/work", built: true},
		{name: "built_without_catalog", origin: "/work", mount: "/work", built: true, unindexed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.run(t, declaration, file)
		})
	}

	for _, staleSide := range []manifest.TreeSide{manifest.TreeBase, manifest.TreeHead} {
		t.Run(fmt.Sprintf("invalidated_snapshot_%d", staleSide), func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			stores := [2]*store.Store{store.New(), store.New()}
			input := &store.SourceArtifact{LocalPath: root, Content: "checkout", FS: fstest.MapFS{file: {}}}
			dependency := &manifest.ConfigMap{Name: "input", Namespace: "apps"}
			stale := stores[staleSide]
			stale.AddObject(dependency)
			var reads store.ReadSet
			reads.Init(stale, manifest.BootstrapSourceID, nil)
			t.Cleanup(reads.Retire)
			assert.Equal(t, reads.GetObject(dependency.Named()), manifest.BaseManifest(dependency))
			for _, st := range stores {
				st.SetArtifact(manifest.BootstrapSourceID, input)
			}
			stale.SetArtifact(manifest.BootstrapSourceID, input.WithReads(&reads))
			changes, err := change.Qualify(t.Context(), nil, change.SourcePair{Stores: stores}, manifest.WorkScope{})
			assert.NoError(t, err)
			stores[manifest.TreeHead].SetArtifact(manifest.BootstrapSourceID, input)
			updated := new(*dependency)
			updated.Data = map[string]any{"value": "changed"}
			stale.AddObject(updated)
			assert.Equal(t, reads.Valid(), false)

			record := manifest.DiscoveryRecord{Authored: declaration, File: file}
			facts := &solverFacts{
				store:   stores[manifest.TreeHead],
				changes: changes,
				context: SourceContext{Root: root, Side: manifest.TreeHead, SideKnown: true},
				index: manifest.DiscoveryIndex{
					Records: map[manifest.NamedResource]manifest.DiscoveryRecord{declaration: record},
				},
				sources: map[manifest.NamedResource]SourceFacts{manifest.BootstrapSourceID: {Paired: true}},
				occurrences: map[manifest.NamedResource]OccurrenceFacts{
					declaration: {
						Identity: declaration, Authored: declaration, Located: true, CatalogKnown: true,
						Declaration: OccurrenceID{Source: root, File: file},
					},
				},
			}
			c := solverClosure(t, facts.store, facts)
			c.context = facts.context
			evidence := c.boundSource(manifest.BootstrapSourceID)
			assert.Equal(t, evidence.CurrentSnapshot && evidence.Delta != nil && evidence.Input.Available(), true)
			assert.Equal(
				t,
				c.compareDeclarationFile(declaration, manifest.NamedResource{}, &record, true),
				declarationStability{},
			)
		})
	}
}

type declarationCoordinateCase struct {
	name, origin, authoredFile, mount string
	transformed, built, unindexed     bool
	noFile, stale, stable             bool
}

func (tc declarationCoordinateCase) run(t *testing.T, declaration manifest.NamedResource, file string) {
	t.Helper()
	input := &store.SourceArtifact{
		LocalPath: "/mounted", LocalRoot: tc.origin, Provider: store.ProviderAlias,
		FS: fstest.MapFS{file: {Data: []byte("same content")}},
	}
	delta, err := change.Detect(t.Context(), input, input, change.DetectConfig{})
	assert.NoError(t, err)
	record := manifest.DiscoveryRecord{Authored: declaration, File: file}
	records := map[manifest.NamedResource]manifest.DiscoveryRecord{}
	if tc.transformed {
		owner := &manifest.Kustomization{Name: "transformer", Namespace: "apps"}
		record.Productions = []manifest.Production{{Owner: owner.Named(), Declaration: declaration}}
	}
	if tc.built {
		owner := (&manifest.Kustomization{Name: "builder", Namespace: "apps"}).Named()
		record.Parent, record.BuilderOwner, record.Builder = owner, owner, "kustomization.yaml"
		record.Productions = []manifest.Production{
			{Owner: owner, Authored: declaration, Declaration: declaration, File: file},
		}
		records[owner] = manifest.DiscoveryRecord{Authored: owner, File: "owner.yaml"}
	}
	records[declaration] = record
	authoredFile := cmp.Or(tc.authoredFile, file)
	if tc.noFile {
		authoredFile = ""
	}
	occurrences := map[manifest.NamedResource]OccurrenceFacts{
		declaration: {
			Identity:     declaration,
			Authored:     declaration,
			Located:      true,
			CatalogKnown: true,
			Declaration: OccurrenceID{
				Source: cmp.Or(tc.mount, input.LocalPath),
				File:   authoredFile,
			},
		},
	}
	if tc.unindexed {
		authored := declaration
		authored.Name = "original"
		record.Authored = authored
		record.Productions[0].Authored = authored
		record.Productions[0].Declaration = authored
		records[declaration] = record
		records[authored] = manifest.DiscoveryRecord{Authored: authored, File: file}
		occurrence := occurrences[declaration]
		occurrence.Identity, occurrence.Authored = authored, authored
		occurrences[authored] = occurrence
		delete(occurrences, declaration)
	}
	facts := &solverFacts{
		index: manifest.DiscoveryIndex{Records: records},
		sources: map[manifest.NamedResource]SourceFacts{
			manifest.BootstrapSourceID: {
				Input: input, Origin: tc.origin, Delta: delta, Paired: true, CurrentSnapshot: !tc.stale,
				Snapshots: [2]*store.SourceArtifact{input, input},
			},
		},
		occurrences: occurrences,
	}
	c := solverClosure(t, store.New(), facts)
	c.context.Root = "/work"
	assert.Equal(
		t,
		store.RawDeclarationAuthority(facts.SelectionIndex(), declaration, false),
		!tc.transformed && !tc.built,
	)
	assert.Equal(t, c.compareDeclarationFile(declaration, manifest.NamedResource{}, &record, true),
		declarationStability{stable: tc.stable, known: tc.stable})
}

func TestAdmission_DeclarationMountSource(t *testing.T) {
	t.Parallel()
	for _, aliasMounted := range []bool{false, true} {
		t.Run(strconv.FormatBool(aliasMounted), func(t *testing.T) {
			t.Parallel()
			root := "/workspace"
			bootstrap := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{}}
			alias := &store.SourceArtifact{
				LocalPath: "/alias",
				LocalRoot: root,
				Provider:  store.ProviderAlias,
				FS:        fstest.MapFS{},
			}
			source := (&manifest.GitRepository{Name: "self", Namespace: "flux-system"}).Named()
			id := (&manifest.Kustomization{Name: "cluster", Namespace: "flux-system"}).Named()
			mounted, want := bootstrap, manifest.BootstrapSourceID
			if aliasMounted {
				mounted, want = alias, source
			}

			st := store.New()
			st.SetArtifact(manifest.BootstrapSourceID, bootstrap)
			st.SetArtifact(source, alias)
			facts := &solverFacts{
				store: st,
				sources: map[manifest.NamedResource]SourceFacts{
					source: {Source: source, Input: alias},
				},
				occurrences: map[manifest.NamedResource]OccurrenceFacts{
					id: {
						Identity: id, Authored: id,
						Declaration: OccurrenceID{Source: mounted.LocalPath, File: "cluster.yaml"},
						Mounted:     mounted, CatalogKnown: true,
					},
				},
			}

			c := solverClosure(t, st, facts)
			c.states[id] = admissionState{productionsKnown: true, productions: []manifest.Production{{Source: source}}}
			assert.Equal(t, c.source(id), source)

			var reads store.ReadSet
			reads.Init(st, id, nil)
			defer reads.Retire()
			c.objects, c.proposal.reads = &reads, &reads

			input, support := c.hydrationSource(id, facts.occurrences[id].Mounted)
			assert.Equal(t, input == mounted, true)
			assert.Equal(t, support, want)
			assert.Equal(t, reads.Valid(), true)

			st.SetArtifact(source, &store.SourceArtifact{LocalPath: "/replacement", FS: fstest.MapFS{}})
			assert.Equal(t, reads.Valid(), !aliasMounted)
		})
	}
}

func TestAdmission_DeclarationMountLifetime(t *testing.T) {
	t.Parallel()
	source := (&manifest.GitRepository{Name: "self", Namespace: "flux-system"}).Named()
	id := (&manifest.Kustomization{Name: "cluster", Namespace: "flux-system"}).Named()
	for _, tc := range []struct {
		name         string
		aliasMounted bool
		committed    bool
		absent       bool
		stale        bool
		replaced     manifest.NamedResource
		wantReads    int
	}{
		{name: "bootstrap replacement", replaced: manifest.BootstrapSourceID, wantReads: 1},
		{name: "alias survives bootstrap replacement", aliasMounted: true, replaced: manifest.BootstrapSourceID, wantReads: 1},
		{name: "absent mount", absent: true, replaced: source},
		{name: "stale bootstrap", stale: true, replaced: manifest.BootstrapSourceID, wantReads: 1},
		{name: "stale alias", aliasMounted: true, stale: true, replaced: source, wantReads: 1},
		{name: "committed mount", aliasMounted: true, committed: true, replaced: source, wantReads: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			bootstrap := &store.SourceArtifact{
				Provider:  store.ProviderInput,
				LocalPath: "/workspace",
				FS:        fstest.MapFS{},
			}
			alias := &store.SourceArtifact{
				LocalPath: "/alias",
				Provider:  map[bool]store.SourceProvider{true: store.ProviderAlias}[!tc.committed],
				FS:        fstest.MapFS{},
			}
			mounted, want := bootstrap, manifest.BootstrapSourceID
			if tc.aliasMounted {
				mounted, want = alias, source
			}
			st := store.New()
			st.SetArtifact(manifest.BootstrapSourceID, bootstrap)
			st.SetArtifact(source, alias)
			facts := &solverFacts{
				sources: map[manifest.NamedResource]SourceFacts{
					manifest.BootstrapSourceID: {Source: manifest.BootstrapSourceID, Input: bootstrap},
					source:                     {Source: source, Input: alias},
				},
				occurrences: map[manifest.NamedResource]OccurrenceFacts{
					id: {
						Identity: id, Authored: id,
						Declaration: OccurrenceID{Source: mounted.LocalPath, File: "cluster.yaml"},
						Mounted:     mounted, CatalogKnown: true,
					},
				},
			}
			if tc.absent {
				occurrence := facts.occurrences[id]
				occurrence.Mounted = nil
				facts.occurrences[id] = occurrence
			}
			c := solverClosure(t, st, facts)
			c.states[id] = admissionState{productionsKnown: true, productions: []manifest.Production{{Source: source}}}
			var reads store.ReadSet
			reads.Init(st, id, nil)
			defer reads.Retire()
			tracked := &admissionArtifactReads{admissionReader: &reads, bySource: map[manifest.NamedResource]int{}}
			c.objects, c.proposal.reads = tracked, &reads
			replace, done := make(chan struct{}), make(chan struct{})
			go func() {
				<-replace
				st.SetArtifact(tc.replaced, &store.SourceArtifact{LocalPath: "/replacement", FS: fstest.MapFS{}})
				close(done)
			}()
			if tc.stale {
				close(replace)
				<-done
			}
			input, support := c.hydrationSource(id, facts.occurrences[id].Mounted)
			if tc.absent || tc.stale {
				assert.Equal(t, input == nil, true)
				assert.Equal(t, support, manifest.NamedResource{})
			} else {
				assert.Equal(t, input == mounted, true)
				assert.Equal(t, support, want)
			}
			assert.Equal(t, reads.Valid(), true)
			assert.Equal(t, len(tracked.bySource), tc.wantReads)
			_, captured := tracked.bySource[want]
			assert.Equal(t, captured, !tc.absent)
			if !tc.stale {
				close(replace)
				<-done
				assert.Equal(t, reads.Valid(), tc.absent || tc.replaced != want)
			}
		})
	}
}
