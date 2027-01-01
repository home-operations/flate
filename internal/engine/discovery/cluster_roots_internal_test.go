package discovery

import (
	"context"
	"errors"
	"io/fs"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"sigs.k8s.io/kustomize/api/types"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestClusterEntries_BootstrapPackage(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, scan, builder string
		packagePath         string
		explicitAncestor    bool
		grouped             bool
		denied              bool
	}{
		{
			name: "repository root", scan: ".", builder: "cluster/flux/bootstrap/kustomization.yaml",
			packagePath: "cluster/flux/bootstrap",
		},
		{
			name: "sync directory", scan: "cluster/flux", builder: "cluster/flux/bootstrap/kustomization.yaml",
			packagePath: "cluster/flux/bootstrap",
		},
		{
			name: "sync builder", scan: ".", builder: "cluster/flux/kustomization.yaml",
			packagePath: "cluster/flux",
		},
		{
			name: "unreadable sync builder", scan: ".", builder: "cluster/flux/kustomization.yaml",
			denied: true,
		},
		{
			name: "grouped roots", scan: ".", builder: "cluster/flux/bootstrap/kustomization.yaml",
			packagePath: "cluster/flux/bootstrap", grouped: true,
		},
		{
			name: "explicit ancestor", scan: "cluster", builder: "cluster/flux/bootstrap/kustomization.yaml",
			explicitAncestor: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			input := &store.SourceArtifact{
				LocalPath: root,
				FS:        deniedBuilderFS{MapFS: fstest.MapFS{tt.builder: {}}, denied: tt.denied},
			}
			roots := []clusterRoot{{
				Path: "cluster/flux/bootstrap", packageBuild: &plannedPackage{},
				anchors:    []bootstrapAnchor{{target: "cluster/flux", source: manifest.BootstrapSourceID}},
				qualifying: []selection.OccurrenceID{{Source: root}},
			}}
			wantPackages := 1
			if tt.grouped {
				secondary := roots[0]
				secondary.Path = "cluster/flux/secondary"
				secondary.packageBuild = &plannedPackage{}
				roots = append(roots, secondary)
				wantPackages++
			}
			scan := filepath.Join(root, tt.scan)
			entries, err := new(Session).clusterEntries(roots, input, scan)
			if tt.denied {
				assert.Equal(t, errors.Is(err, fs.ErrPermission), true)
				assert.Equal(t, errors.Is(err, manifest.ErrInput), true)
				assert.Equal(t, len(entries), 0)
				return
			}
			assert.NoError(t, err)
			assert.FatalIf(t, len(entries) != 1, "entries = %+v", entries)
			assert.Equal(t, entries[0].ID, manifest.ClusterID("cluster/flux"))
			assert.Equal(t, entries[0].Path, scan)
			relative := "cluster/flux"
			target := filepath.Join(root, relative)
			if tt.explicitAncestor {
				relative, target = tt.scan, ""
			}
			assert.Equal(t, entries[0].target, target)
			prepared := entryInputs{input: *input}
			prepared.collectEntryOperands(&entries[0], roots, relative, false)
			assert.Equal(t, len(prepared.packages), wantPackages)
			assert.Equal(t, entries[0].packagePath, tt.packagePath)
			entries[0].prepared = &entryInputs{input: *input, parsed: new(loader.ParsedInputs)}
			session := newDiscoverer(&Config{Input: input, Path: scan, Store: store.New(), Entry: &entries[0]})
			t.Cleanup(session.Close)
			known := session.entryBuilder.matches(input, target)
			file := session.entryBuilder.file
			assert.Equal(t, known, !tt.explicitAncestor)
			wantBuilder := ""
			if tt.packagePath == "cluster/flux" {
				wantBuilder = tt.builder
			}
			assert.Equal(t, file, wantBuilder)
		})
	}
}

func TestBindEntryApplications_BootstrapLayouts(t *testing.T) {
	t.Parallel()
	original := manifesttest.Resources("cm.yaml", "other.yaml")
	for _, tc := range []struct {
		name, builder, value string
		wantFirst            string
		wantBound, wantError bool
	}{
		{name: "equal", builder: original, value: "old", wantFirst: "inventory"},
		{name: "reordered", builder: manifesttest.Resources("other.yaml", "cm.yaml"), value: "old", wantFirst: "other"},
		{
			name: "different", builder: original, value: "new",
			wantFirst: "inventory", wantBound: true,
		},
		{
			name: "failed inventory", value: "old", wantBound: true, wantError: true,
			builder: manifesttest.YAML(types.Kustomization{Resources: []string{"cm.yaml", "other.yaml"}, Patches: []types.Patch{{Target: &types.Selector{Kind: "ConfigMap"}, Patch: manifesttest.JSONPatch("replace", "/missing/key", "rejected")}}}),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for _, reverse := range []bool{false, true} {
				left := bootstrapLayoutSession(t, "entry/bootstrap", "old", original)
				right := bootstrapLayoutSession(t, "entry", tc.value, tc.builder)
				first, second := left, right
				if reverse {
					first, second = right, left
				}
				assert.NoError(t, first.BindEntryApplications(t.Context(), second, new(change.Set), true))
				assertBootstrapLayoutBinding(t, left, "inventory", bindingExpectation{bound: tc.wantBound})
				assertBootstrapLayoutBinding(t, right, tc.wantFirst, bindingExpectation{
					bound: tc.wantBound, failed: tc.wantError,
				})
			}
		})
	}
	t.Run("canceled second capture", testCanceledBootstrapCapture)
}

type bindingExpectation struct {
	bound, failed bool
}

func assertBootstrapLayoutBinding(t *testing.T, side *Session, wantFirst string, want bindingExpectation) {
	t.Helper()
	relative, err := filepath.Rel(side.cfg.Input.LocalPath, side.entryCoordinates.packagePath)
	assert.NoError(t, err)
	path := filepath.ToSlash(relative)
	id := manifest.NewEntryKustomization(manifest.BootstrapSourceID, path, manifest.NamedResource{}).Named()
	frame := side.prepared[id]
	assert.FatalIf(t, frame == nil, "missing inventory for %s", path)
	if wantFirst != "" {
		assert.FatalIf(t, len(frame.children) != 2, "expected two inventory documents for %s", path)
		assert.Equal(t, frame.children[0].Obj.Named().Name, wantFirst)
	}
	key, bound := store.Bindings(side.loader.Index).Slot(id)
	assert.Equal(t, bound, want.bound)
	if bound {
		wantKey := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "entry", manifest.NamedResource{}).Named()
		assert.Equal(t, side.binding.Producer, id)
		assert.Equal(t, side.binding.Path, path)
		assert.Equal(t, side.binding.Source, manifest.BootstrapSourceID)
		assert.Equal(t, key, wantKey)
		assert.Equal(t, side.binding.Failure != nil, want.failed)
	}
}

func testCanceledBootstrapCapture(t *testing.T) {
	t.Parallel()
	original := manifesttest.Resources("cm.yaml", "other.yaml")
	for _, reverse := range []bool{false, true} {
		first := bootstrapLayoutSession(t, "entry/bootstrap", "old", original)
		second := bootstrapLayoutSession(t, "entry", "old", original)
		if reverse {
			first, second = second, first
		}
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		var captured *store.ReadSet
		prepare := second.cfg.PrepareDocuments
		second.cfg.PrepareDocuments = func(owner manifest.BaseManifest, docs []manifest.DocOccurrence) {
			captured = first.entryAdmission.qualification.proposal
			assert.FatalIf(t, captured == nil, "the first capture must finish before cancellation")
			artifact := captured.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent)
			assert.FatalIf(t, artifact == nil, "the first proposal must hold the bootstrap artifact")
			cancel()
			prepare(owner, docs)
		}
		err := first.BindEntryApplications(ctx, second, new(change.Set), true)
		assert.Equal(t, errors.Is(err, context.Canceled), true)
		assert.FatalIf(t, captured == nil, "the first capture must finish before cancellation")
		assert.Equal(t, captured.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent), nil)
		assert.Equal(t, first.entryAdmission.qualification.proposal, nil)
		assert.Equal(t, second.entryAdmission.qualification.proposal, nil)
		assert.Equal(t, first.binding, Binding{})
		assert.Equal(t, second.binding, Binding{})
	}
}

func TestSameEntryInventory_DuplicateIdentity(t *testing.T) {
	t.Parallel()
	object := &manifest.ConfigMap{Name: "inventory"}
	first := store.Child{Obj: object, Doc: map[string]any{"value": "first"}}
	second := store.Child{Obj: object, Doc: map[string]any{"value": "second"}}
	for _, tc := range []struct {
		name  string
		right []store.Child
		equal bool
	}{
		{name: "same occurrences", right: []store.Child{second, first, first}, equal: true},
		{name: "different counts", right: []store.Child{second, first, second}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			left, right := new(declarationPreparation), new(declarationPreparation)
			left.children, right.children = []store.Child{first, second, first}, tc.right
			assert.Equal(t, left.sameEntryInventory(right), tc.equal)
			assert.Equal(t, right.sameEntryInventory(left), tc.equal)
			assert.Equal(t, left.children[0].Doc["value"], "first")
			assert.Equal(t, right.children[0].Doc["value"], "second")
		})
	}
}

func TestBindEntryApplications_QualifiedBootstrapOwner(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		reverse bool
	}{
		{name: "application first"},
		{name: "application second", reverse: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			left := bootstrapLayoutSession(t, "entry/bootstrap", "${version}", manifesttest.Resources("cm.yaml"))
			right := bootstrapLayoutSession(t, "entry", "${version}", manifesttest.Resources("cm.yaml"))
			app := &manifest.Kustomization{Name: "bootstrap", Namespace: "apps", Path: "./entry/bootstrap"}
			app.PostBuild = &kustomizev1.PostBuild{
				SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindConfigMap, Name: "values"}},
			}
			left.cfg.Store.AddObject(app)
			left.admission().AddApplication(left.cfg.Store, app)
			first, second := left, right
			if tc.reverse {
				first, second = right, left
			}
			assert.NoError(t, first.BindEntryApplications(t.Context(), second, new(change.Set), true))
			assert.Equal(t, left.binding, Binding{})
			assert.Equal(t, right.binding, Binding{})
			frame := left.prepared[app.Named()]
			assert.FatalIf(t, frame == nil || frame.complete, "expected an incomplete application inventory")

			left.cfg.Store.AddObject(&manifest.ConfigMap{
				Name: "values", Namespace: "apps", Data: map[string]any{"version": "qualified"},
			})
			assert.NoError(t, first.BindEntryApplications(t.Context(), second, new(change.Set), true))
			assert.Equal(t, left.binding.Producer, app.Named())
			frame = left.prepared[app.Named()]
			assert.FatalIf(
				t, frame == nil || !frame.complete || len(frame.children) != 1,
				"missing qualified inventory",
			)
			assert.Equal(t, frame.children[0].Doc["data"].(map[string]any)["version"], "qualified")
			literal := manifest.NewEntryKustomization(
				manifest.BootstrapSourceID, "entry", manifest.NamedResource{},
			).Named()
			assert.Equal(t, right.binding.Producer, literal)
			assert.Equal(t, left.binding.Key, right.binding.Key)
		})
	}
}

func bootstrapLayoutSession(t *testing.T, pkg, value, builder string) *Session {
	t.Helper()
	root := t.TempDir()
	input := &store.SourceArtifact{
		LocalPath: root, Provider: store.ProviderInput, FS: fstest.MapFS{
			pkg + "/kustomization.yaml": {Data: []byte(builder)},
			pkg + "/cm.yaml": manifesttest.ManifestFile(
				manifesttest.ConfigMap("", "inventory", map[string]string{"version": value}),
			),
			pkg + "/other.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "other", nil)),
		},
	}
	path := filepath.Join(root, "entry")
	entry := &Entry{
		Path: path, Input: input, target: path, packagePath: pkg,
		prepared: &entryInputs{input: *input, parsed: new(loader.ParsedInputs)},
	}
	cfg := testConfig(t, Config{
		Input: input, Path: path, Store: store.New(), Entry: entry,
		Selection: selection.Request{Changed: true}, Changes: new(change.Set),
	})
	session, err := BeginTest(t.Context(), cfg)
	assert.NoError(t, err)
	t.Cleanup(session.Close)
	ready, err := session.Load(t.Context())
	assert.NoError(t, err)
	assert.Equal(t, ready, true)
	assert.Equal(t, session.entryScanPath(), path)
	return session
}

func TestClusterRoots_PinnedOwnership(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		claims [][2]string
		want   []string
	}{
		{name: "unclaimed", want: []string{"a", "b", "c"}},
		{name: "repeated claim", claims: [][2]string{{"a", "b"}, {"a", "b"}}, want: []string{"a", "c"}},
		{name: "retired claims", claims: [][2]string{{"a", "b"}, {"b", "c"}}, want: []string{"a", "c"}},
		{name: "owner sorts later", claims: [][2]string{{"c", "a"}}, want: []string{"b", "c"}},
		{name: "mutual owner with downstream", claims: [][2]string{{"b", "c"}, {"c", "b"}, {"b", "a"}}, want: []string{"b"}},
		{name: "mutual ownership", claims: [][2]string{{"a", "b"}, {"b", "a"}}, want: []string{"a", "c"}},
		{name: "self ownership", claims: [][2]string{{"a", "a"}}, want: []string{"a", "b", "c"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			roots := []clusterRoot{{Path: "a"}, {Path: "b"}, {Path: "c"}}
			for i := range roots {
				roots[i].pinned = map[string]struct{}{}
				for _, claim := range tc.claims {
					if roots[i].Path != claim[0] {
						continue
					}
					roots[i].pinned[claim[1]+"/"] = struct{}{}
				}
			}
			d := &Session{
				cfg: Config{Input: &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir()}},
			}
			paths := func(roots []clusterRoot) []string {
				result := make([]string, len(roots))
				for i := range roots {
					result[i] = roots[i].Path
				}
				slices.Sort(result)
				return result
			}
			assert.Diff(t, paths(d.unpinnedRoots(slices.Clone(roots))), tc.want)
			slices.Reverse(roots)
			assert.Diff(t, paths(d.unpinnedRoots(roots)), tc.want)
		})
	}
}

func TestClusterRoots_PartitionAnchors(t *testing.T) {
	t.Parallel()
	input := &store.SourceArtifact{LocalPath: string(filepath.Separator)}
	root := clusterRoot{
		anchors: []bootstrapAnchor{
			{target: "apps"},
			{target: "apps/nested"},
			{target: "apps/./nested"},
			{target: "K-only"},
			{target: "."},
			{target: "K"},
			{target: "K"},
			{target: "K/K"},
			{target: "K/K/a"},
		},
	}
	declarations := []selection.OccurrenceID{
		{Source: input.LocalPath, File: "apps", Document: 1},
		{Source: input.LocalPath, File: "apps/nested/objects.yaml", Document: 1},
		{Source: input.LocalPath, File: "apps/nested/objects.yaml", Document: 2},
		{Source: input.LocalPath, File: "apps-other/object.yaml", Document: 1},
		{Source: input.LocalPath, File: "K-only/object.yaml", Document: 1},
		{Source: input.LocalPath, File: "K/file.yaml", Document: 1},
		{Source: input.LocalPath, File: "K/K/a/object.yaml", Document: 1},
	}
	for _, declaration := range declarations {
		root.seeds = append(root.seeds, selection.OccurrenceFacts{Declaration: declaration})
	}
	partitions := root.partitionAnchors(input)
	wantPartitions := [][]selection.OccurrenceID{
		declarations[:1], declarations[1:3], nil, nil, declarations[3:5],
		declarations[5:6], nil, nil, declarations[6:],
	}
	if runtime.GOOS == "windows" {
		wantPartitions[3] = declarations[4:5]
		wantPartitions[4] = declarations[3:4]
		wantPartitions[5] = nil
		wantPartitions[6] = declarations[5:6]
	}
	next := 0
	for i, want := range wantPartitions {
		if len(want) == 0 {
			continue
		}
		assert.FatalIf(t, next >= len(partitions), "missing partition for %s", root.anchors[i].target)
		part := &partitions[next]
		assert.Equal(t, part.Path, root.anchors[i].target)
		got := make([]selection.OccurrenceID, 0, len(part.seeds))
		for j := range part.seeds {
			got = append(got, part.seeds[j].Declaration)
		}
		assert.Diff(t, got, want)
		next++
	}
	assert.Equal(t, len(partitions), next)
	root.seeds = root.seeds[1:3]
	assert.Equal(t, len(root.partitionAnchors(input)), 1)
}

func TestPlan_ClusterRootsWithAppBases(t *testing.T) {
	t.Parallel()
	root := testutil.TempDir(t)
	for _, name := range []string{"main", "test", "utility"} {
		testutil.WriteManifests(
			t,
			root,
			"kubernetes/clusters/"+name+"/apps.yaml",
			manifesttest.Kustomization("flux-system", "cluster-apps", "./kubernetes/apps/"+name),
		)
		testutil.WriteFile(t, root, "kubernetes/apps/"+name+"/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"kubernetes/apps/"+name+"/cm.yaml",
			manifesttest.ConfigMap("", "workload", nil),
		)
	}
	for _, name := range []string{"create", "vibecraft"} {
		testutil.WriteFile(
			t,
			root,
			"kubernetes/apps/base/"+name+"/kustomization.yaml",
			manifesttest.Resources("source.yaml", "cm.yaml"),
		)
		testutil.WriteFile(
			t,
			root,
			"kubernetes/apps/base/"+name+"/source.yaml",
			manifesttest.YAML(
				&sourcev1.OCIRepository{
					Name: name,
					Spec: sourcev1.OCIRepositorySpec{URL: "oci://fixture.invalid/" + name},
				},
			),
		)
		testutil.WriteManifests(
			t,
			root,
			"kubernetes/apps/base/"+name+"/cm.yaml",
			manifesttest.ConfigMap("", "shared", nil),
		)
	}
	for range 2 {
		entries, err := Plan(t.Context(), Config{Path: root})
		assert.NoError(t, err)
		paths := make([]string, 0, len(entries))
		for _, entry := range entries {
			paths = append(paths, entry.Path)
		}
		assert.Diff(
			t,
			paths,
			[]string{
				filepath.Join(root, "kubernetes", "clusters", "main"),
				filepath.Join(root, "kubernetes", "clusters", "test"),
				filepath.Join(root, "kubernetes", "clusters", "utility"),
			},
		)
	}
}

func TestPlan_InterleavedCompatiblePackages(t *testing.T) {
	t.Parallel()
	root := testutil.TempDir(t)
	for _, name := range []string{"x", "y", "z"} {
		testutil.WriteFile(t, root, "a/"+name+"/kustomization.yaml", manifesttest.Resources("objects.yaml"))
		var contents strings.Builder
		contents.WriteString(
			manifesttest.YAML(
				&sourcev1.OCIRepository{
					Name: name,
					Spec: sourcev1.OCIRepositorySpec{URL: "oci://fixture.invalid/" + name},
				},
			),
		)
		for _, identity := range []string{"X", "Z"} {
			if name == "x" && identity == "Z" || name == "z" && identity == "X" {
				continue
			}
			contents.WriteString(
				"---\n" + manifesttest.Manifests(manifesttest.ConfigMap("", strings.ToLower(identity), nil)),
			)
		}
		testutil.WriteFile(t, root, "a/"+name+"/objects.yaml", contents.String())
	}
	entries, err := Plan(t.Context(), Config{Path: root})
	assert.NoError(t, err)
	assert.Equal(t, len(entries), 1)
	assert.Equal(t, entries[0].Path, root)
	assert.Equal(t, entries[0].aggregate, true)
}

func TestPlan_DependentNamespacePackages(t *testing.T) {
	t.Parallel()
	root := testutil.TempDir(t)
	for _, namespace := range []string{"storage", "workloads"} {
		owner := manifesttest.Kustomization(namespace, namespace, "./apps/"+namespace+"/app")
		if namespace == "workloads" {
			owner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "storage", Namespace: "storage"}}
		}
		testutil.WriteFile(t, root, "apps/"+namespace+"/kustomization.yaml", manifesttest.Resources("ks.yaml"))
		testutil.WriteFile(
			t,
			root,
			"apps/"+namespace+"/ks.yaml",
			manifesttest.YAML(owner),
		)
		testutil.WriteFile(t, root, "apps/"+namespace+"/app/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(t, root, "apps/"+namespace+"/app/cm.yaml", manifesttest.ConfigMap("", namespace, nil))
	}
	for range 2 {
		entries, err := Plan(t.Context(), Config{Path: filepath.Join(root, "apps"), RepoRoot: root})
		assert.NoError(t, err)
		ids := make([]manifest.ClusterID, len(entries))
		for i := range entries {
			ids[i] = entries[i].ID
		}
		assert.Diff(t, ids, []manifest.ClusterID{"apps"})
		assert.FatalIf(t, len(entries) != 1, "namespace packages produced %d entries", len(entries))
		assert.Equal(t, entries[0].Path, filepath.Join(root, "apps"))
		assert.Equal(t, entries[0].aggregate, true)
	}
}

func TestPlan_AncestorBootstrapSiblingApplication(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	files := fstest.MapFS{}
	write := func(path, body string) { files[path] = &fstest.MapFile{Data: []byte(body)} }
	write(
		"entry/flux-system/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				Resources: []string{"sync.yaml"},
				Patches: []types.Patch{
					{
						Target: &types.Selector{Kind: kustomizev1.KustomizationKind, Name: "flux-system"},
						Patch:  manifesttest.JSONPatch("add", "/spec/prune", true),
					},
				},
			},
		),
	)
	write(
		"entry/flux-system/sync.yaml",
		manifesttest.Manifests(
			manifesttest.GitRepository("flux-system", "cluster", "https://fixture.invalid/repo"),
			manifesttest.KustomizationFrom(
				"flux-system",
				"flux-system",
				"./entry",
				manifesttest.GitSource("", "cluster"),
			),
		),
	)
	write(
		"entry/apps/ks.yaml",
		manifesttest.YAML(
			&kustomizev1.Kustomization{
				Name:      "apps",
				Namespace: "flux-system",
				Spec: kustomizev1.KustomizationSpec{
					Path:      "./workloads",
					SourceRef: manifesttest.GitSource("", "cluster"),
					DependsOn: []kustomizev1.DependencyReference{{Name: "unavailable"}},
				},
			},
		),
	)
	write("workloads/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	write("workloads/cm.yaml", manifesttest.YAML(manifesttest.ConfigMap("", "workload", nil)))
	cfg := testConfig(
		t,
		Config{
			Input:    &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files},
			Path:     filepath.Join(root, "entry"),
			RepoRoot: root,
			SelfURLs: []string{"https://fixture.invalid/repo"},
		},
	)
	entries, err := Plan(t.Context(), cfg)
	assert.NoError(t, err)
	assert.Equal(t, len(entries), 1)
	assert.Equal(t, entries[0].ID, manifest.ClusterID("entry"))
	assert.Equal(t, entries[0].aggregate, false)
	cfg.Input, cfg.Entry, cfg.Path, cfg.Store = entries[0].Input, &entries[0], entries[0].Path, store.New()
	result, err := Run(t.Context(), cfg)
	assert.NoError(t, err)
	defer result.Close()
	apps := testutil.KustomizationID("flux-system", "apps")
	record, found := result.Index.Lookup(apps)
	assert.Equal(t, found, true)
	assert.Equal(t, record.Authored, apps)
	assert.Equal(t, record.Parent, testutil.KustomizationID("flux-system", "flux-system"))
	assert.Equal(t, result.Binding.Producer, testutil.KustomizationID("flux-system", "flux-system"))
}

func TestPlan_CustomBootstrapSource(t *testing.T) {
	t.Parallel()
	for _, scan := range []string{".", "clusters/dev", "clusters/dev/flux-system"} {
		t.Run(scan, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			source := manifest.NamedResource{
				Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "flux-system", Name: "fleet",
			}
			input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
				"clusters/dev/flux-system/kustomization.yaml": {Data: []byte(manifesttest.Resources("sync.yaml"))},
				"clusters/dev/flux-system/sync.yaml": {Data: []byte(
					manifesttest.Manifests(
						manifesttest.GitRepository("flux-system", "fleet", "https://fixture.invalid/fleet.git"),
						manifesttest.KustomizationFrom(
							"flux-system",
							"flux-system",
							"./clusters/dev",
							manifesttest.GitSource("", "fleet"),
						),
					),
				)},
				"clusters/dev/apps.yaml": manifesttest.ManifestFile(
					manifesttest.KustomizationFrom(
						"flux-system",
						"apps",
						"./workloads",
						manifesttest.GitSource("", "fleet"),
					),
				),
				"workloads/kustomization.yaml": {Data: []byte(manifesttest.Resources("cm.yaml"))},
				"workloads/cm.yaml":            manifesttest.ManifestFile(manifesttest.ConfigMap("", "workload", nil)),
			}}
			entries, err := Plan(t.Context(), testConfig(t, Config{Input: input, Path: filepath.Join(root, scan)}))
			assert.NoError(t, err)
			assert.FatalIf(t, len(entries) != 1, "got %d planned entries, want one", len(entries))
			binding := entries[0].prepared.sources[source]
			assert.FatalIf(t, binding.artifact == nil, "no local binding for %s", source)
			assert.Equal(t, binding.object.Named(), source)
			assert.Equal(t, binding.entry, true)
			assert.Equal(t, binding.input, input)
			assert.Equal(t, (binding.artifact.Provider == store.ProviderAlias), true)
			assert.Equal(t, binding.artifact.OriginPath(binding.artifact.LocalPath), root)
			assert.Equal(t, binding.artifact.LocalPath == root, false)
		})
	}
}

func TestEntryPlanner_BootstrapAuthority(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		path          string
		file          string
		requiresBuild bool
		competing     bool
		bound         bool
	}{
		{name: "authored", path: "./tenants/x", file: "tenants/x/sync.yaml", bound: true},
		{name: "competing source", path: "./tenants/x", file: "tenants/x/sync.yaml", competing: true},
		{name: "omitted path", file: "tenants/x/sync.yaml"},
		{name: "requires build", path: "./tenants/x", file: "tenants/x/sync.yaml", requiresBuild: true},
		{name: "target outside checkout", path: "./tenants/../../", file: "tenants/x/sync.yaml"},
		{name: "declaration outside target", path: "./tenants/y", file: "tenants/x/sync.yaml"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{}}
			st := store.New()
			fleet := &manifest.GitRepository{Name: "fleet", Namespace: manifest.DefaultNamespace}
			fleet.URL = "https://fixture.invalid/fleet.git"
			owner := &manifest.Kustomization{
				Name: "sync", Namespace: fleet.Namespace, Path: tc.path,
				SourceRef: kustomizev1.CrossNamespaceSourceReference{
					Kind: manifest.KindGitRepository, Name: fleet.Name,
				},
			}
			cfg := testConfig(t, Config{Store: st, Input: input, Path: filepath.Join(root, "tenants", "x", "nested")})
			d := newDiscoverer(&cfg)
			t.Cleanup(d.Close)
			admission := d.admission()
			occurrence := d.loader.ProducerFacts(owner).Occurrence
			occurrence.Object = nil
			occurrence.RequiresBuild = tc.requiresBuild
			occurrence.Declaration = selection.OccurrenceID{Source: root, File: tc.file}
			occurrences := []selection.OccurrenceFacts{occurrence}

			existing := &manifest.GitRepository{Name: "existing", Namespace: fleet.Namespace}
			var binding *store.SourceArtifact
			if tc.competing {
				binding = &store.SourceArtifact{
					LocalPath: t.TempDir(), LocalRoot: root, FS: input.FS, Provider: store.ProviderAlias,
				}
				st.AddObject(existing)
				st.SetArtifact(existing.Named(), binding)
				other := *owner
				other.Name, other.SourceRef.Name = "existing", existing.Name
				competing := d.loader.ProducerFacts(&other).Occurrence
				competing.Declaration = selection.OccurrenceID{Source: root, File: "tenants/x/existing.yaml"}
				occurrences = append(occurrences, competing)
			}

			planner := entryPlanner{session: d, scope: rootScope{occurrences: occurrences}}
			application, valid := owner.EntryApplication()
			assert.Equal(t, valid, true)
			entry, err := planner.scopedEntry(t.Context(), application.Source, fleet, &planner.scope)
			assert.NoError(t, err)
			resolved, err := admission.resolve(t.Context(), fleet.Named(), &sourceRequest{
				object: fleet, entry: entry == entryAccepted,
			})
			assert.NoError(t, err)
			assert.Equal(t, resolved.artifact != nil, tc.bound)
			if tc.competing {
				assert.Equal(t, st.GetArtifact(existing.Named(), store.ArtifactContent), store.Artifact(binding))
			}
		})
	}
}
