package discovery

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/fstest"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestSourceRoots_SettledDiscovery(t *testing.T) {
	t.Parallel()
	for _, projected := range []bool{false, true} {
		name := "indexed declaration"
		if projected {
			name = "discarded prediction"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			root := testutil.TempDir(t)
			st := store.New()
			id := manifest.NamedResource{
				Group: manifest.SourceDomain, Kind: manifest.KindOCIRepository, Name: "app", Namespace: "apps",
			}
			testutil.WriteFile(t, root, "scan/placeholder.txt", "")
			if !projected {
				testutil.WriteFile(
					t,
					root,
					"scan/source.yaml",
					manifesttest.YAML(
						&sourcev1.OCIRepository{
							Name:      "app",
							Namespace: "apps",
							Spec: sourcev1.OCIRepositorySpec{
								URL: "oci://fixture.invalid/app",
								Reference: &sourcev1.OCIRepositoryRef{
									Digest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
								},
							},
						},
					),
				)
			}
			scan := filepath.Join(root, "scan")
			d, err := Begin(t.Context(), Config{
				Path: scan, RepoRoot: root, Store: st,
				SourceRoots: []string{"apps/app=missing"}, Selection: selection.Request{Changed: true},
			})
			assert.NoError(t, err)
			t.Cleanup(d.Close)
			assert.NoError(t, constructTestSources(t.Context(), d))
			a := d.admission()
			if projected {
				object := &manifest.OCIRepository{
					Name: id.Name, Namespace: id.Namespace,
					URL: "oci://fixture.invalid/app",
				}
				published, resolveErr := d.resolveEntrySource(t.Context(), a, id, &entrySourceGroup{
					object: object, projected: true, scoped: true, entry: true,
				})
				assert.NoError(t, resolveErr)
				assert.Equal(t, published, false)
				assert.Equal(t, d.resolvedSources.snapshot()[id].provider, store.ProviderGenerator)
				evidence := a.SourceRootEvidence()
				assert.Equal(t, len(evidence.ids), 0)
				assert.FatalIf(t, !errors.Is(ValidateSourceRoots([]SourceRootEvidence{evidence}), manifest.ErrInput),
					"discarded prediction matched the selector")

				a = d.finishAdmission(t.Context())
				late := *object
				st.AddDeclaration(store.Declaration{Obj: &late})
				reads := aliasRequestReads(t, st, id)
				assert.Equal(t, reads.GetDeclaration(id), manifest.BaseManifest(&late))
				published, err = a.Publish(t.Context(), id, reads, func(store.Child) (bool, error) {
					t.Fatal("acceptance ran after a directory error")
					return false, nil
				})
				assert.Equal(t, published, false)
				assert.FatalIf(t, !errors.Is(err, manifest.ErrInput), "late publication error = %v", err)
				assert.Equal(t, strings.Contains(err.Error(), id.String()+`: local source path "missing"`), true)
				return
			}
			_, err = d.loader.Load(t.Context(), scan, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			assert.NoError(t, d.loader.FinalizeIndex(t.Context(), scan, false))
			assert.Equal(t, d.loader.IsFileIndexed(id), true)
			assert.Equal(t, st.GetDeclaration(id), nil)
			evidence := a.SourceRootEvidence()
			assert.Diff(t, evidence.ids, []manifest.NamedResource{id})
			assert.NoError(t, ValidateSourceRoots([]SourceRootEvidence{evidence}))
		})
	}
}

func TestSourceRoots_BadDirectory(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, directory, component string
		projected, declared        bool
		cause                      error
		prepare                    func(*testing.T, string)
	}{
		{
			name: "resolve projected source with declaration", directory: "missing", projected: true, declared: true,
			component: "missing", cause: fs.ErrNotExist,
		},
		{
			name: "publish declared source with nonbinding reference", directory: "missing", declared: true,
			component: "missing", cause: fs.ErrNotExist,
		},
		{
			name: "publish undeclared source with binding reference", directory: "missing",
			component: "missing", cause: fs.ErrNotExist,
		},
		{
			name: "intermediate symlink", directory: "link/nested", declared: true,
			component: "link", cause: fs.ErrPermission,
			prepare: func(t *testing.T, root string) {
				t.Helper()
				testutil.WriteFile(t, root, "target/nested/input.yaml", "")
				assert.NoError(t, os.Symlink("target", filepath.Join(root, "link")))
			},
		},
		{
			name: "intermediate file", directory: "file/nested", declared: true,
			component: "file", cause: syscall.ENOTDIR,
			prepare: func(t *testing.T, root string) {
				t.Helper()
				testutil.WriteFile(t, root, "file", "")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			if tc.prepare != nil {
				tc.prepare(t, root)
			}
			st := store.New()
			source := &manifest.GitRepository{Name: "app", Namespace: "apps", URL: "https://fixture.invalid/authored"}
			id := source.Named()
			d, err := Begin(t.Context(), Config{
				Path: root, Store: st, SourceRoots: []string{"apps/app=" + tc.directory},
			})
			assert.NoError(t, err)
			t.Cleanup(d.Close)
			assert.NoError(t, constructTestSources(t.Context(), d))
			if tc.declared {
				st.AddDeclaration(store.Declaration{Obj: source})
			}

			var published bool
			if tc.projected {
				projected := *source
				projected.URL = "https://fixture.invalid/projected"
				published, err = d.resolveEntrySource(t.Context(), d.admission(), id, &entrySourceGroup{
					object: &projected, projected: true, scoped: true, entry: true,
				})
			} else {
				a := d.finishAdmission(t.Context())
				var reads *store.ReadSet
				if tc.declared {
					reads = &store.ReadSet{}
					reads.Init(st, id, nil)
					t.Cleanup(reads.Retire)
				} else {
					reads = aliasRequestReads(t, st, id)
				}
				assert.FatalIf(t, !reads.Valid(), "source publication requires valid reads")
				published, err = a.Publish(t.Context(), id, reads, func(store.Child) (bool, error) {
					t.Fatal("acceptance ran after a directory error")
					return false, nil
				})
			}
			assert.Equal(t, published, false)
			assert.FatalIf(t, !errors.Is(err, manifest.ErrInput) || !errors.Is(err, tc.cause),
				"expected source directory error for %s, got %v", tc.directory, err)
			assert.Equal(t, strings.HasPrefix(err.Error(), id.String()+`: local source path "`+tc.directory+`":`), true)
			pathError, ok := errors.AsType[*fs.PathError](err)
			assert.FatalIf(t, !ok, "missing filesystem error: %v", err)
			assert.Equal(t, pathError.Path, tc.component)
		})
	}
}

func TestPlan_CatalogScopeWithConfiguredSource(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{}}
	st := store.New()
	roots, err := ParseSourceRoots([]string{"apps/source=nested"})
	assert.NoError(t, err)
	prepared, err := roots.Prepare(root)
	assert.NoError(t, err)
	d := newDiscoverer(&Config{Input: input, Store: st, PreparedSourceRoots: prepared})
	t.Cleanup(d.Close)
	d.admission()

	source := &manifest.GitRepository{Name: "source", Namespace: "apps", URL: "https://fixture.invalid/site"}
	id := source.Named()
	seed := selection.OccurrenceFacts{
		Declaration: selection.OccurrenceID{Source: root, File: "nested/apps/sync.yaml"},
		Application: true, Path: "./apps", Source: id,
	}
	declaration := selection.OccurrenceFacts{
		Declaration: selection.OccurrenceID{Source: root, File: "nested/apps/source.yaml"},
		Identity:    id, Catalog: source,
	}
	sibling := selection.OccurrenceFacts{
		Declaration: selection.OccurrenceID{Source: root, File: "nested/apps-sibling/source.yaml"},
	}
	planner := entryPlanner{
		session:     d,
		catalog:     rootScope{occurrences: []selection.OccurrenceFacts{seed, declaration, sibling}},
		coordinates: map[selection.OccurrenceID]bool{},
	}
	assert.NoError(t, planner.start(t.Context(), &clusterRoot{seeds: []selection.OccurrenceFacts{seed}}))
	assert.FatalIf(t, len(planner.catalogView.occurrences) != 2, "catalog = %+v", planner.catalogView.occurrences)
	assert.Equal(t, planner.catalogView.occurrences[0].Declaration, seed.Declaration)
	assert.Equal(t, planner.catalogView.occurrences[1].Declaration, declaration.Declaration)
	assert.Equal(t, st.GetDeclaration(id), nil)
}

func TestBootstrapRoot_OCIWithDigestKeepsConfiguredOrigin(t *testing.T) {
	t.Parallel()
	root, mount := t.TempDir(), t.TempDir()
	id := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindOCIRepository,
		Name:      "app",
		Namespace: "apps",
	}
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{}}
	fetched := &store.SourceArtifact{
		Provider: store.ProviderFetch, LocalPath: mount, FS: fstest.MapFS{"clusters/payload/data.yaml": {}},
	}
	application := &manifest.EntryApplication{Path: "clusters/payload", Source: id}
	occurrence := &selection.OccurrenceFacts{Declaration: selection.OccurrenceID{
		Source: root, File: "clusters/outside/application.yaml",
	}}
	for _, explicit := range []bool{false, true} {
		var roots *PreparedSourceRoots
		if explicit {
			statements, err := ParseSourceRoots([]string{"apps/app=nested"})
			assert.NoError(t, err)
			roots, err = statements.Prepare(root)
			assert.NoError(t, err)
		}
		session := &Session{
			cfg:            Config{Path: root, Input: input, PreparedSourceRoots: roots},
			entryAdmission: &Admission{store: store.New(), sourceRoots: roots, input: input},
		}
		planner := entryPlanner{session: session}
		assert.Equal(
			t,
			planner.bootstrapRoot(
				&clusterRoot{Path: "clusters"},
				occurrence,
				&scopedSource{input: fetched},
				application,
			),
			false,
		)
	}
}

func TestSourceRoots_Statements(t *testing.T) {
	t.Parallel()
	root := testutil.TempDir(t)
	testutil.WriteFile(t, root, "scan/placeholder.txt", "")
	for _, tc := range []struct {
		name, input string
		want        sourceRootStatement
		invalid     bool
	}{
		{name: "first equals sign", input: "sync=apps=a", want: sourceRootStatement{name: "sync", directory: "apps=a"}},
		{
			name:  "qualified absolute directory",
			input: "team/sync=" + filepath.Join(root, "apps"),
			want:  sourceRootStatement{namespace: "team", name: "sync", directory: "apps"},
		},
		{name: "admitted root", input: "sync=" + root, want: sourceRootStatement{name: "sync", directory: "."}},
		{name: "missing reference directory", input: filepath.Join(root, "missing"), invalid: true},
		{name: "reference file", input: filepath.Join(root, "scan", "placeholder.txt"), invalid: true},
		{name: "empty selector", input: "=apps", invalid: true},
		{name: "empty directory", input: "sync=", invalid: true},
		{name: "empty namespace", input: "/sync=apps", invalid: true},
		{name: "missing qualified name", input: "team/=apps", invalid: true},
		{name: "extra slash", input: "team/other/sync=apps", invalid: true},
		{name: "relative escape", input: "sync=../other", invalid: true},
		{name: "absolute escape", input: "sync=" + t.TempDir(), invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			input := []string{tc.input}
			session, err := Begin(t.Context(), Config{
				Store: store.New(), RepoRoot: root, Path: filepath.Join(root, "scan"), SourceRoots: input,
			})
			if session != nil {
				defer session.Close()
			}
			assert.Diff(t, input, []string{tc.input})
			if tc.invalid {
				assert.FatalIf(t, !errors.Is(err, manifest.ErrInput), "expected input error, got %v", err)
				return
			}
			assert.NoError(t, err)
			coordinates := session.cfg.PreparedSourceRoots
			assert.FatalIf(t, coordinates == nil || len(coordinates.statements) != 1,
				"unexpected coordinates: %v", coordinates)
			assert.Equal(t, coordinates.statements[0], tc.want)
		})
	}
}

func TestSourceRoots_SettledIdentities(t *testing.T) {
	t.Parallel()
	git := manifest.BootstrapSourceID
	oci := manifest.NamedResource{
		Group: manifest.SourceDomain, Kind: manifest.KindOCIRepository, Namespace: git.Namespace, Name: git.Name,
	}
	other := git
	other.Namespace = "team"
	for _, tc := range []struct {
		name  string
		input []string
		sides [][]manifest.NamedResource
		want  string
	}{
		{
			name:  "deduplicates selectors and comparison identities",
			input: []string{git.Name + "=apps", git.NamespacedName() + "=./apps", git.Name + "=apps"},
			sides: [][]manifest.NamedResource{{git}, {git}},
		},
		{
			name:  "source on one side",
			input: []string{git.Name + "=apps"},
			sides: [][]manifest.NamedResource{nil, {git}},
		},
		{
			name:  "conflicting coordinates",
			input: []string{git.Name + "=apps", git.NamespacedName() + "=other"},
			sides: [][]manifest.NamedResource{{git}},
			want:  "conflicting source root directories for " + git.String() + `: "apps" and "other"`,
		},
		{
			name:  "same namespace different kinds",
			input: []string{git.NamespacedName() + "=apps"},
			sides: [][]manifest.NamedResource{{oci, git}},
			want:  "source root selector \"" + git.NamespacedName() + "\" is ambiguous: " + git.String() + ", " + oci.String(),
		},
		{
			name:  "namespaces on separate sides",
			input: []string{git.Name + "=apps"},
			sides: [][]manifest.NamedResource{{git}, {other}},
			want:  "source root selector \"" + git.Name + "\" is ambiguous: " + git.String() + ", " + other.String() + "; use [namespace/]name",
		},
		{
			name:  "unknown after settlement",
			input: []string{"missing=apps"},
			sides: [][]manifest.NamedResource{nil},
			want:  `source root selector "missing" did not match a source`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			parsed, err := ParseSourceRoots(tc.input)
			assert.NoError(t, err)
			roots, err := parsed.Prepare(t.TempDir())
			assert.NoError(t, err)
			evidence := make([]SourceRootEvidence, len(tc.sides))
			for i, ids := range tc.sides {
				evidence[i] = SourceRootEvidence{roots: roots, ids: ids}
			}
			err = ValidateSourceRoots(evidence)
			if tc.want == "" {
				assert.NoError(t, err)
				return
			}
			assert.FatalIf(t, !errors.Is(err, manifest.ErrInput), "expected input error, got %v", err)
			assert.Equal(t, err.Error(), tc.want)
		})
	}
}
