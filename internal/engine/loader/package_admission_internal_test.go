package loader

import (
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestPackages_RootAdmission(t *testing.T) {
	t.Parallel()
	source := manifesttest.YAML(
		&sourcev1.OCIRepository{
			Name:      "cluster",
			Namespace: "flux-system",
			Spec:      sourcev1.OCIRepositorySpec{URL: "oci://fixture.invalid/cluster"},
		},
	)
	configMap := manifesttest.YAML(manifesttest.ConfigMap("", "values", nil))
	for _, tc := range []struct {
		name     string
		files    map[string]string
		inactive string
		want     map[string]bool
	}{
		{
			name:  "plain runnable roots",
			files: map[string]string{"one/source.yaml": source, "two/source.yaml": source, "data/cm.yaml": configMap},
			want:  map[string]bool{"one": true, "two": true, "data": true},
		},
		{
			name:  "native operands",
			files: map[string]string{"one/kustomization.yaml": manifesttest.Resources("../operand"), "operand/kustomization.yaml": manifesttest.Resources("source.yaml"), "operand/source.yaml": source},
			want:  map[string]bool{"one": true, "operand": false},
		},
		{
			name: "shared native operand",
			files: map[string]string{
				"one/kustomization.yaml":    manifesttest.Resources("../shared"),
				"two/kustomization.yaml":    manifesttest.Resources("../shared"),
				"shared/kustomization.yaml": manifesttest.Resources("source.yaml"),
				"shared/source.yaml":        source,
			},
			want: map[string]bool{"one": true, "two": true, "shared": false},
		},
		{
			name: "generator only",
			files: map[string]string{
				"gen/kustomization.yaml": manifesttest.YAML(types.Kustomization{ConfigMapGenerator: []types.ConfigMapArgs{{Name: "generated", LiteralSources: []string{"value=retained"}}}}),
			},
			want: map[string]bool{"gen": true},
		},
		{
			name: "inactive generator only",
			files: map[string]string{
				"gen/kustomization.yaml": manifesttest.YAML(types.Kustomization{ConfigMapGenerator: []types.ConfigMapArgs{{Name: "generated", LiteralSources: []string{"value=retained"}}}}),
			},
			inactive: "gen/kustomization.yaml",
			want:     map[string]bool{"gen": false},
		},
		{
			name: "owned generator only",
			files: map[string]string{
				"one/kustomization.yaml": manifesttest.Resources("../gen"),
				"gen/kustomization.yaml": manifesttest.YAML(types.Kustomization{ConfigMapGenerator: []types.ConfigMapArgs{{Name: "generated", LiteralSources: []string{"value=retained"}}}}),
			},
			want: map[string]bool{"one": true, "gen": false},
		},
		{
			name: "components and generators",
			files: map[string]string{
				"one/kustomization.yaml":       manifesttest.YAML(types.Kustomization{Components: []string{"../component"}, ConfigMapGenerator: []types.ConfigMapArgs{{Name: "values", FileSources: []string{"../generated/source.yaml"}}}}),
				"component/kustomization.yaml": manifesttest.YAML(types.Kustomization{APIVersion: types.ComponentVersion, Kind: types.ComponentKind, Resources: []string{"source.yaml"}}),
				"component/source.yaml":        source,
				"generated/source.yaml":        source,
			},
			want: map[string]bool{"one": true, "generated": false},
		},
		{
			name: "explicit composition",
			files: map[string]string{
				"kustomization.yaml":     manifesttest.Resources("one", "two"),
				"one/kustomization.yaml": manifesttest.Resources("source.yaml"), "one/source.yaml": source,
				"two/kustomization.yaml": manifesttest.Resources("source.yaml"), "two/source.yaml": source,
			},
			want: map[string]bool{".": true, "one": false, "two": false},
		},
		{
			name: "application ownership",
			files: map[string]string{
				"one/owner.yaml":  manifesttest.YAML(manifesttest.Kustomization("apps", "one", "./two")),
				"two/source.yaml": source,
			},
			want: map[string]bool{"one": true, "two": false},
		},
		{
			name: "nested claims preserve sibling prefixes",
			files: map[string]string{
				"one/owner.yaml":          manifesttest.YAML(manifesttest.Kustomization("apps", "one", "./two")),
				"two/source.yaml":         source,
				"two/nested/source.yaml":  source,
				"two-sibling/source.yaml": source,
			},
			want: map[string]bool{"one": true, "two": false, "two/nested": false, "two-sibling": true},
		},
		{
			name: "host case and separators in application claims",
			files: map[string]string{
				"one/owner.yaml":          manifesttest.YAML(manifesttest.Kustomization("apps", "one", "./TWO\\K")),
				"two/k/source.yaml":       source,
				"two/k-other/source.yaml": source,
			},
			want: map[string]bool{"one": true, "two/k": runtime.GOOS != "windows", "two/k-other": true},
		},
		{
			name: "native and application claims agree",
			files: map[string]string{
				"one/kustomization.yaml": manifesttest.Resources("owner.yaml", "../two"),
				"one/owner.yaml":         manifesttest.YAML(manifesttest.Kustomization("apps", "one", "./two")),
				"two/kustomization.yaml": manifesttest.Resources("source.yaml"),
				"two/source.yaml":        source,
			},
			want: map[string]bool{"one": true, "two": false},
		},
		{
			name: "mutual application ownership",
			files: map[string]string{
				"one/owner.yaml": manifesttest.YAML(manifesttest.Kustomization("apps", "one", "./two")),
				"two/owner.yaml": manifesttest.YAML(manifesttest.Kustomization("apps", "two", "./one")),
			},
			want: map[string]bool{"one": true, "two": false},
		},
		{
			name: "transitive application cycle",
			files: map[string]string{
				"one/owner.yaml":   manifesttest.YAML(manifesttest.Kustomization("apps", "one", "./two")),
				"two/owner.yaml":   manifesttest.YAML(manifesttest.Kustomization("apps", "two", "./three")),
				"three/owner.yaml": manifesttest.YAML(manifesttest.Kustomization("apps", "three", "./one")),
			},
			want: map[string]bool{"one": true, "two": false, "three": false},
		},
		{
			name: "transitively owned application cycle",
			files: map[string]string{
				"outer/owner.yaml": manifesttest.YAML(manifesttest.Kustomization("apps", "outer", "./one")),
				"one/owner.yaml":   manifesttest.YAML(manifesttest.Kustomization("apps", "one", "./two")),
				"two/owner.yaml":   manifesttest.YAML(manifesttest.Kustomization("apps", "two", "./three")),
				"three/owner.yaml": manifesttest.YAML(manifesttest.Kustomization("apps", "three", "./one")),
			},
			want: map[string]bool{"outer": true, "one": false, "two": false, "three": false},
		},
		{
			name: "self application anchors",
			files: map[string]string{
				"one/owner.yaml": manifesttest.YAML(manifesttest.KustomizationFrom("apps", "same", "./one", manifesttest.GitSource("", "local"))),
				"two/owner.yaml": manifesttest.YAML(manifesttest.KustomizationFrom("apps", "same", "./two", manifesttest.GitSource("", "local"))),
			},
			want: map[string]bool{"one": true, "two": true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for _, compact := range []bool{false, true} {
				t.Run(strconv.FormatBool(compact), func(t *testing.T) {
					t.Parallel()
					assertPackageAdmissionForTest(
						t,
						packageAdmissionLoaderForTest(t, tc.files, compact, tc.inactive),
						tc.want,
					)
				})
			}
		})
	}
}

func packageAdmissionLoaderForTest(t *testing.T, contents map[string]string, compact bool, inactive string) *Loader {
	t.Helper()
	root := t.TempDir()
	files := fstest.MapFS{}
	for name, body := range contents {
		files[name] = &fstest.MapFile{Data: []byte(body)}
	}
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files},
	)
	l := New(st)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: compact})
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	if inactive != "" {
		l.ensureScopes()
		staticScope{loader: l}.SetEligibility(filepath.Join(root, inactive), selection.RootInactive)
	}
	return l
}

func assertPackageAdmissionForTest(t *testing.T, l *Loader, want map[string]bool) {
	t.Helper()

	for range 2 {
		packages, err := l.Packages(t.Context())
		assert.NoError(t, err)
		got := map[string]bool{}
		for _, p := range packages {
			got[p.Path] = p.Independent
			for i := range p.Occurrences {
				occurrence := &p.Occurrences[i]
				coordinate := rootCoordinate{
					declaration: physicalOccurrence(
						occurrence,
					).Declaration,
					identity: occurrence.Identity,
					context:  p.Path,
				}
				assert.Equal(
					t,
					l.roots.occurrences[coordinate].occurrence.Declaration,
					physicalOccurrence(occurrence).Declaration,
				)
				scope := &l.roots.occurrences[coordinate].scope
				assert.Equal(t, scope.PackagePaths[scope.PackageIndex], p.Path)
			}
		}
		assert.Diff(t, got, want)
	}
}

func TestPackages_AliasApplicationOwnership(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	files := fstest.MapFS{
		"one/owner.yaml": manifesttest.ManifestFile(
			manifesttest.KustomizationFrom("apps", "owner", "./two", manifesttest.GitSource("", "self")),
		),
		"two/cm.yaml":         manifesttest.ManifestFile(manifesttest.ConfigMap("apps", "child", nil)),
		"two-sibling/cm.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("apps", "sibling", nil)),
	}
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files},
	)
	source := &manifest.GitRepository{Name: "self", Namespace: "apps"}
	st.AddObject(source)
	st.SetArtifact(source.Named(), &store.SourceArtifact{
		LocalPath: t.TempDir(), LocalRoot: root, Provider: store.ProviderAlias, FS: files,
	})
	l := New(st)
	defer l.Close()
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: true})
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	packages, err := l.Packages(t.Context())
	assert.NoError(t, err)
	got := make(map[string]bool, len(packages))
	for _, pkg := range packages {
		got[pkg.Path] = pkg.Independent
	}
	assert.Diff(t, got, map[string]bool{"one": true, "two": false, "two-sibling": true})
}

func TestPackages_UnboundSourceScope(t *testing.T) {
	t.Parallel()
	for _, pinnedDirectory := range []string{"one", "two"} {
		files := map[string]string{
			"one/owner.yaml": manifesttest.YAML(
				manifesttest.KustomizationFrom(
					"apps",
					"owner",
					"./target",
					manifesttest.GitSource("", "cluster"),
				),
			),
			"target/source.yaml": manifesttest.YAML(
				&sourcev1.OCIRepository{
					Name:      "target",
					Namespace: "apps",
					Spec:      sourcev1.OCIRepositorySpec{URL: "oci://fixture.invalid/target"},
				},
			),
		}
		commit := strings.Repeat("c", 40)
		for _, dir := range []string{"one", "two"} {
			source := manifesttest.GitRepository("apps", "cluster", "https://fixture.invalid/"+dir)
			if dir == pinnedDirectory {
				source.Spec.Reference = &sourcev1.GitRepositoryRef{Commit: commit}
			}
			files[dir+"/source.yaml"] = manifesttest.YAML(source)
		}
		for _, compact := range []bool{false, true} {
			t.Run(pinnedDirectory+"/"+strconv.FormatBool(compact), func(t *testing.T) {
				t.Parallel()
				l := packageAdmissionLoaderForTest(t, files, compact, "")
				assertPackageAdmissionForTest(t, l, map[string]bool{"one": true, "two": true, "target": true})
				objects, err := l.Occurrences(t.Context(), filepath.Join(l.SourceRoot, pinnedDirectory), "")
				assert.NoError(t, err)
				var ref *sourcev1.GitRepositoryRef
				for i := range objects {
					if objects[i].Identity.Kind == sourcev1.GitRepositoryKind {
						child, err := l.OccurrenceObject(t.Context(), &objects[i], nil)
						assert.NoError(t, err)
						ref = child.Obj.(*manifest.GitRepository).Reference
					}
				}
				assert.Diff(t, ref, &sourcev1.GitRepositoryRef{Commit: commit})
			})
		}
	}
}

func TestPackages_AdmissionRetiresWorkingTreeEvidence(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name            string
		native, compact bool
	}{
		{"full native", true, false},
		{"compact native", true, true},
		{"full plain", false, false},
		{"compact plain", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			st := store.New()
			source := &manifest.GitRepository{Name: "cluster", Namespace: "control"}
			st.AddObject(source)
			files := fstest.MapFS{
				"flux/owner.yaml": manifesttest.ManifestFile(
					manifesttest.KustomizationFrom("control", "root", "./apps", manifesttest.GitSource("", "cluster")),
				),
				"apps/phantom.yaml": manifesttest.ManifestFile(
					manifesttest.Kustomization("control", "phantom", "./phantom"),
				),
			}
			if tc.native {
				files["apps/kustomization.yaml"] = &fstest.MapFile{Data: []byte(manifesttest.Resources("phantom.yaml"))}
			}
			st.SetArtifact(
				manifest.BootstrapSourceID,
				&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files},
			)
			l := New(st)
			l.SourceRoot = root
			configureSelection(t, l, selection.Request{Changed: tc.compact})
			_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			packages, err := l.Packages(t.Context())
			assert.NoError(t, err)
			for _, pkg := range packages {
				if pkg.Path == "apps" {
					assert.Equal(t, pkg.Independent, true)
				}
			}
			pin := filepath.Join(root, ".pin")
			st.SetArtifact(source.Named(), &store.SourceArtifact{
				Provider:  store.ProviderCommit,
				LocalPath: pin, LocalRoot: root, Content: "committed", FS: fstest.MapFS{
					"apps/kustomization.yaml": {Data: []byte(manifesttest.Resources("cm.yaml"))},
					"apps/cm.yaml":            manifesttest.ManifestFile(manifesttest.ConfigMap("", "pinned", nil)),
				},
			})
			_, err = l.Load(t.Context(), filepath.Join(pin, "apps"), manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			assert.NoError(t, l.Admit(t.Context(), root))
			packages, err = l.Packages(t.Context())
			assert.NoError(t, err)
			for _, pkg := range packages {
				if pkg.Path == "apps" {
					assert.Equal(t, pkg.Independent, false)
				}
			}
		})
	}
}

func TestOccurrenceObject_SourceDeclarations(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		compact bool
		changed bool
		raw     bool
	}{
		{name: "false"},
		{name: "true", compact: true, changed: true},
		{name: "eager_collection", compact: true},
		{name: "noncompact", raw: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			files := sourceDeclarationsForTest(tc.compact)
			reads := map[string]*atomic.Int64{}
			for name := range files {
				reads[name] = &atomic.Int64{}
			}
			input := &store.SourceArtifact{
				Provider:  store.ProviderInput,
				LocalPath: root,
				FS:        parsedReadFS{FS: files, reads: reads},
			}
			st := store.New()
			st.SetArtifact(manifest.BootstrapSourceID, input)
			l := New(st)
			l.SourceRoot = root
			if !tc.raw {
				configureSelection(t, l, selection.Request{Changed: tc.changed})
			}
			_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			before := map[string]int64{}
			for name, count := range reads {
				before[name] = count.Load()
			}
			assertSourceDeclarationsForTest(t, l, input, tc.compact)
			if !tc.changed {
				for name, count := range reads {
					assert.Equal(t, count.Load(), before[name])
				}
			}
		})
	}
}

func sourceDeclarationsForTest(compact bool) fstest.MapFS {
	files := fstest.MapFS{}
	for _, dir := range []string{"one", "two"} {
		source := func(suffix, letter string) *sourcev1.GitRepository {
			obj := manifesttest.GitRepository("apps", "cluster", "https://fixture.invalid/"+dir+suffix)
			obj.Spec.Reference = &sourcev1.GitRepositoryRef{Commit: strings.Repeat(letter, 40)}
			return obj
		}
		first, second := source("", "a"), source("-second", "b")
		body := "{}\n---\n" + manifesttest.Manifests(first, second)
		if compact {
			body = "{}\n---\n" + manifesttest.YAML(manifesttest.List(first, second))
		}
		files[dir+"/source.yaml"] = &fstest.MapFile{Data: []byte(body)}
	}
	return files
}

func assertSourceDeclarationsForTest(t *testing.T, l *Loader, input *store.SourceArtifact, compact bool) {
	t.Helper()
	for _, dir := range []string{"one", "two"} {
		occurrences, err := l.Occurrences(t.Context(), filepath.Join(input.LocalPath, dir), "")
		assert.NoError(t, err)
		assert.FatalIf(
			t,
			len(occurrences) != 2,
			"source occurrences: %+v; document: %+v",
			occurrences,
			l.documents.cache[filepath.Join(input.LocalPath, dir, "source.yaml")],
		)
		for _, index := range []int{1, 0} {
			occurrence := &occurrences[index]
			coordinate := selection.OccurrenceID{
				Source:   input.LocalPath,
				File:     dir + "/source.yaml",
				Document: index + 1,
			}
			if compact {
				coordinate.Document, coordinate.Item = 1, index
			}
			assert.Equal(t, occurrence.Declaration, coordinate)
			child, err := l.OccurrenceObject(t.Context(), occurrence, input)
			assert.NoError(t, err)
			assert.FatalIf(t, child.Obj == nil, "missing source occurrence: %+v", occurrence)
			git := child.Obj.(*manifest.GitRepository)
			suffix := ""
			if index == 1 {
				suffix = "-second"
			}
			assert.Equal(t, git.URL, "https://fixture.invalid/"+dir+suffix)
			commit := strings.Repeat("a", 40)
			if index == 1 {
				commit = strings.Repeat("b", 40)
			}
			assert.Equal(t, git.Reference.Commit, commit)
			if compact && !l.documents.eager {
				assert.Equal(t, occurrence.Object, manifest.BaseManifest(nil))
			}
		}
	}
}

func TestOccurrenceObject_SourceReplacement(t *testing.T) {
	t.Parallel()
	for _, compact := range []bool{false, true} {
		t.Run(strconv.FormatBool(compact), func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			input := func(side string) *store.SourceArtifact {
				return &store.SourceArtifact{
					Provider:  store.ProviderInput,
					LocalPath: root,
					Content:   side,
					FS: fstest.MapFS{
						"source.yaml": manifesttest.ManifestFile(
							manifesttest.GitRepository("apps", "cluster", "https://fixture.invalid/"+side),
						),
					},
				}
			}
			first, second := input("first"), input("second")
			st := store.New()
			st.SetArtifact(manifest.BootstrapSourceID, first)
			l := New(st)
			l.SourceRoot = root
			configureSelection(t, l, selection.Request{Changed: compact})
			_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			packages, err := l.Packages(t.Context())
			assert.NoError(t, err)
			assert.FatalIf(t, len(packages) != 1 || len(packages[0].Occurrences) != 1, "packages=%+v", packages)
			occurrence := packages[0].Occurrences[0]
			dispatchPair(l, func() {
				child, hydrateErr := l.OccurrenceObject(t.Context(), &occurrence, first)
				source, ok := child.Obj.(*manifest.GitRepository)
				assert.ErrorIf(t, hydrateErr != nil, "hydrate source: %v", hydrateErr)
				assert.ErrorIf(t, !ok || source.URL != "https://fixture.invalid/first", "source: %v", source)
			})
			child, err := l.OccurrenceObject(t.Context(), &occurrence, first)
			assert.NoError(t, err)
			child.Doc["metadata"].(map[string]any)["name"] = "caller-owned"
			child, err = l.OccurrenceObject(t.Context(), &occurrence, first)
			assert.NoError(t, err)
			assert.Equal(t, child.Doc["metadata"].(map[string]any)["name"], any("cluster"))
			prepared := l.ParsedInputs()
			other := New(st)
			other.SourceRoot, other.Options.ParsedInputs = root, prepared
			configureSelection(t, other, selection.Request{Changed: compact})
			_, err = other.Load(t.Context(), root, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			child, err = other.OccurrenceObject(t.Context(), &occurrence, first)
			assert.NoError(t, err)
			assert.Equal(t, child.Obj.(*manifest.GitRepository).URL, "https://fixture.invalid/first")
			st.SetArtifact(manifest.BootstrapSourceID, second)
			_, err = l.Load(t.Context(), root, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			assert.Equal(t, len(l.roots.identities), 0)
			for _, evidence := range l.roots.occurrences {
				assert.Equal(t, selection.Root(evidence.view()).Independent, false)
			}
			child, err = l.OccurrenceObject(t.Context(), &occurrence, second)
			assert.NoError(t, err)
			assert.Equal(t, child.Obj.(*manifest.GitRepository).URL, "https://fixture.invalid/second")
			child, err = other.OccurrenceObject(t.Context(), &occurrence, second)
			assert.NoError(t, err)
			assert.Equal(t, child.Obj.(*manifest.GitRepository).URL, "https://fixture.invalid/second")
		})
	}
}

func TestEntryRoots_DeclarationCoordinates(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	admitForTest(st, root)
	files := fstest.MapFS{}
	for _, path := range []string{"one", "two"} {
		files[path+"/producer.yaml"] = &fstest.MapFile{
			Data: []byte(
				manifesttest.YAML(
					&fluxopv1.ResourceSet{
						Name:      "same",
						Namespace: "apps",
						Spec:      fluxopv1.ResourceSetSpec{Resources: []*apix.JSON{}},
					},
				),
			),
		}
	}
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files},
	)
	l := New(st)
	l.SourceRoot = root
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	_, err = l.Packages(t.Context())
	assert.NoError(t, err)
	assert.NoError(t, l.Admit(t.Context(), root))
	roots := l.EntryRoots(nil, nil)
	assert.FatalIf(t, len(roots) != 2, "entry roots=%+v", roots)
	assert.Equal(t, roots[0].Identity, roots[1].Identity)
	assert.Equal(t, roots[0].Declaration, selection.OccurrenceID{Source: root, File: "one/producer.yaml"})
	assert.Equal(t, roots[1].Declaration, selection.OccurrenceID{Source: root, File: "two/producer.yaml"})
}
