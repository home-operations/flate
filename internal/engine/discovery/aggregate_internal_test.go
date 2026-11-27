package discovery

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	kustypes "sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/yaml"

	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/tree"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

type builderProbeFS struct {
	fstest.MapFS

	probes map[string]int
}

func (f builderProbeFS) Stat(name string) (fs.FileInfo, error) {
	if slices.Contains(manifest.KustomizeBuilderFilenames, path.Base(name)) {
		f.probes[path.Dir(name)]++
	}
	return f.MapFS.Stat(name)
}

func TestAggregateInput_PackageEvidence(t *testing.T) {
	t.Parallel()
	run := func(t *testing.T, authored bool) {
		t.Helper()
		const root = "/virtual/aggregate"
		files := fstest.MapFS{
			"package/kustomization.yaml": {Data: []byte("resources: [object.yaml]\nnamespace: transformed\n")},
			"package/object.yaml": {
				Data: []byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: package}\n"),
			},
			"plain.yaml": {
				Data: []byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: plain}\n"),
			},
		}
		if authored {
			files["kustomization.yaml"] = &fstest.MapFile{Data: []byte("resources: [plain.yaml]\n")}
		}
		probes := make(map[string]int)
		input := &store.SourceArtifact{
			Provider:  store.ProviderInput,
			LocalPath: root, LocalRoot: "/virtual/origin", Content: "immutable-original",
			FS: builderProbeFS{MapFS: files, probes: probes},
		}
		packages := []loader.PackageEvidence{
			{Path: "package", Independent: true},
			{Path: ".", Independent: true, Occurrences: []selection.OccurrenceFacts{
				{Declaration: selection.OccurrenceID{Source: root, File: "plain.yaml"}},
				{Declaration: selection.OccurrenceID{Source: root, File: "plain.yaml", Document: 1}},
			}},
		}
		builder, err := nativeEntry(input.FS, ".")
		assert.NoError(t, err)
		entry := aggregateEntry{requested: root, directory: ".", authored: builder != ""}
		rootProbes, childProbes := probes["."], probes["package"]
		aggregate, err := aggregateInput(input, entry, func() ([]loader.PackageEvidence, error) {
			if authored {
				t.Fatal("authored input requested aggregate packages")
			}
			return packages, nil
		})
		if !authored {
			assert.Equal(t, rootProbes > 0, true)
			assert.Equal(t, probes["."], rootProbes)
			assert.Equal(t, probes["package"] > childProbes, true)
		}
		assert.NoError(t, err)
		assert.Equal(t, input.Content, "immutable-original")
		file := filepath.Join(root, "plain.yaml")
		assert.Equal(t, aggregate.OriginPath(file), input.OriginPath(file))
		data, err := fs.ReadFile(aggregate.FS, "kustomization.yaml")
		assert.NoError(t, err)
		var document kustypes.Kustomization
		assert.NoError(t, yaml.Unmarshal(data, &document))
		if authored {
			assert.Equal(t, aggregate, input)
			assert.Diff(t, document.Resources, []string{"plain.yaml"})
		} else {
			assert.Equal(t, aggregate.Content, "")
			assert.Equal(t, aggregate.ContentFingerprint == nil, true)
			assert.Diff(t, document.Resources, []string{"package", "plain.yaml"})
			_, statErr := fs.Stat(input.FS, "kustomization.yaml")
			assert.Equal(t, statErr != nil, true)
			a := &Admission{input: aggregate}
			literal, literalErr := a.literalEntry(root, ".")
			assert.NoError(t, literalErr)
			assert.Equal(t, literal, nil)
			a.entryDemand = true
			literal, literalErr = a.literalEntry(root, ".")
			assert.NoError(t, literalErr)
			assert.Equal(t, literal != nil, true)
		}

		configured := *input
		configured.LocalRoot = root
		cfg := testConfig(t, Config{Input: &configured, Path: root})
		st := store.New()
		st.SetArtifact(manifest.BootstrapSourceID, &configured)
		l := loader.New(st)
		t.Cleanup(l.Close)
		l.SourceRoot = root
		configureSelection(t, l, selection.Request{})
		_, err = l.Load(t.Context(), root, manifest.NamedResource{}, nil)
		assert.NoError(t, err)
		a := &Admission{input: &configured, loader: l, packageRender: cfg.packagePreparation()}
		owner := manifest.NewEntryKustomization(manifest.BootstrapSourceID, ".", manifest.NamedResource{})
		want := entryDocuments{{Kind: manifest.KindConfigMap, Name: "plain"}: {}}
		if !authored {
			want[manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "transformed", Name: "package"}] = struct{}{}
		}
		documents, children, err := a.requestedInventory(t.Context(), owner)
		assert.NoError(t, err)
		assert.Diff(t, documents, want)

		a.qualification = &entryQualification{prepared: map[manifest.NamedResource]*declarationPreparation{
			owner.Named(): {
				declarationRender: declarationRender{owner: owner, source: &configured, children: children},
				complete:          true,
			},
		}}
		documents, prepared, err := a.requestedInventory(t.Context(), owner)
		assert.NoError(t, err)
		assert.Diff(t, documents, want)
		assert.Equal(t, &prepared[0], &children[0])

		if !authored {
			entries, err := Plan(t.Context(), cfg)
			assert.NoError(t, err)
			assert.FatalIf(t, len(entries) != 1 || !entries[0].aggregate, "expected one planned aggregate")
			a.qualification = nil
			a.plannedEntry = &entries[0]
			a.loader = loader.New(store.New())
			t.Cleanup(a.loader.Close)
			documents, _, err := a.requestedInventory(t.Context(), owner)
			assert.NoError(t, err)
			assert.Diff(t, documents, want)
		}
	}
	t.Run("generated", func(t *testing.T) {
		t.Parallel()
		run(t, false)
	})
	t.Run("authored", func(t *testing.T) {
		t.Parallel()
		run(t, true)
	})
}

func TestAggregateInput_PackageAvailability(t *testing.T) {
	t.Parallel()
	const root = "/virtual/aggregate"
	unavailable := errors.New("package listing unavailable")
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "empty package list"},
		{name: "failed package list", err: unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			input := &store.SourceArtifact{LocalPath: root, FS: fstest.MapFS{}}
			actual, err := aggregateInput(
				input,
				aggregateEntry{requested: root, directory: "."},
				func() ([]loader.PackageEvidence, error) {
					return nil, tc.err
				},
			)
			assert.Equal(t, err, tc.err)
			if tc.err == nil {
				assert.Equal(t, actual, input)
			}
		})
	}
}

func TestRequestedInventory_BuilderlessEntry(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
		"apps/kustomization.yaml": {Data: []byte("resources: [settings.yaml]\nnamespace: apps\n")},
		"apps/settings.yaml":      {Data: []byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: settings}\n")},
		"loose.yaml":              {Data: []byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: loose}\n")},
	}}
	st := store.New()
	st.SetArtifact(manifest.BootstrapSourceID, input)
	l := loader.New(st)
	t.Cleanup(l.Close)
	l.SourceRoot = root
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	cfg := testConfig(t, Config{Input: input, Path: root})
	entries, err := Plan(t.Context(), cfg)
	assert.NoError(t, err)
	assert.FatalIf(t, len(entries) != 1 || !entries[0].aggregate, "expected one planned aggregate: %v", entries)
	planned := entries[0].Input
	data, err := fs.ReadFile(planned.FS, "kustomization.yaml")
	assert.NoError(t, err)
	var builder kustypes.Kustomization
	assert.NoError(t, yaml.Unmarshal(data, &builder))
	assert.Diff(t, builder.Resources, []string{"apps", "loose.yaml"})

	owner := manifest.NewEntryKustomization(manifest.BootstrapSourceID, ".", manifest.NamedResource{})
	a := Admission{input: input, path: root, loader: l, packageRender: cfg.packagePreparation()}
	plannedFrame, err := a.packageInventory(t.Context(), owner, planned)
	assert.NoError(t, err)
	documents, children, err := a.requestedInventory(t.Context(), owner)
	assert.NoError(t, err)
	assert.Diff(t, documents, inventoryDocuments(plannedFrame.children, plannedFrame.failedDocuments))
	assert.FatalIf(
		t, len(children) != 2 || len(children) != len(plannedFrame.children),
		"got %d cold children and %d planned children", len(children), len(plannedFrame.children),
	)
	for i := range children {
		assert.Diff(t, children[i].Doc, plannedFrame.children[i].Doc)
		assert.Equal(t, children[i].Ordinal, plannedFrame.children[i].Ordinal)
	}

	t.Run("cold package lookup error", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		emptyDocuments, emptyChildren, lookupErr := a.requestedInventory(ctx, owner)
		assert.Equal(t, lookupErr, context.Canceled)
		assert.Equal(t, len(emptyDocuments), 0)
		assert.Equal(t, len(emptyChildren), 0)
	})
	t.Run("matching prepared frame", func(t *testing.T) {
		t.Parallel()
		failed := manifest.DocOccurrence{Document: map[string]any{
			"apiVersion": "helm.toolkit.fluxcd.io/v2", "kind": "HelmRelease",
			"metadata": map[string]any{"name": "failed", "namespace": "apps"},
		}}
		prepared := Admission{input: input, path: root, session: &Session{
			prepared: map[manifest.NamedResource]*declarationPreparation{
				owner.Named(): {complete: true, declarationRender: declarationRender{
					owner: owner, source: input, children: children, failedDocuments: []manifest.DocOccurrence{failed},
				}},
			},
		}}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		got, retained, err := prepared.requestedInventory(ctx, owner)
		assert.NoError(t, err)
		want := make(entryDocuments, len(documents)+1)
		maps.Copy(want, documents)
		want[manifest.DocIdentity(failed.Document)] = struct{}{}
		assert.Diff(t, got, want)
		assert.FatalIf(t, len(retained) != len(children), "retained %d children", len(retained))
		for i := range retained {
			assert.Diff(t, retained[i].Doc, children[i].Doc)
		}
	})
}

func TestPlan_BootstrapRootClusters(t *testing.T) {
	t.Parallel()
	for _, style := range []string{
		"gotk-sync", "equivalent", "same-named instances", "disjoint identities", "rootless", "child applications",
		"shared classic", "shared instances", "authored parent", "shared member",
	} {
		t.Run(style, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			files := bootstrapRootFiles(style)
			for range 2 {
				entries, err := Plan(t.Context(), Config{
					Input: &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files}, Path: root,
					SelfURLs: []string{
						"https://fixture.invalid/repo",
						"https://fixture.invalid/first",
						"https://fixture.invalid/second",
					},
				})
				assert.NoError(t, err)
				if style == "rootless" || style == "child applications" {
					assert.Equal(t, len(entries), 1)
					assert.Equal(t, entries[0].Path, root)
					assert.Equal(t, entries[0].aggregate, true)
					_, builderErr := fs.Stat(entries[0].Input.FS, "kustomization.yaml")
					assert.NoError(t, builderErr)
					continue
				}
				assert.FatalIf(t, len(entries) != 2, "want two bootstrap entries, got %v", entries)
				for i, side := range []string{"first", "second"} {
					assertClusterEntry(t, &entries[i], side, style)
				}
			}
		})
	}
}

func assertClusterEntry(t *testing.T, entry *Entry, side, style string) {
	t.Helper()
	assert.Equal(t, entry.ID, manifest.ClusterID(side))
	assert.Equal(t, entry.Path, filepath.Join(entry.Input.LocalPath, side))
	switch style {
	case "authored parent":
		assert.Diff(t, entry.prepared.publicOperands, []manifest.NamedResource{
			testutil.KustomizationID("apps", side),
		})
	case "shared classic", "shared instances":
		assertBootstrapSource(t, entry, side, style == "shared instances")
	}
}

func assertBootstrapSource(t *testing.T, entry *Entry, side string, generated bool) {
	t.Helper()
	root := entry.Input.LocalPath
	assert.Equal(t, entry.target, filepath.Join(root, side))
	source := manifest.NamedResource{
		Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "apps", Name: "cluster",
	}
	resolution := entry.prepared.sources[source]
	git, ok := resolution.object.(*manifest.GitRepository)
	assert.FatalIf(t, !ok, "%s did not retain its source declaration", side)
	assert.Equal(t, git.URL, "https://fixture.invalid/"+side)
	assert.Equal(t, resolution.entry, true)
	assert.FatalIf(t, resolution.artifact == nil, "%s did not retain its local source", side)
	assert.Equal(t, resolution.artifact.OriginPath(resolution.artifact.LocalPath), root)
	for i := range resolution.producers {
		assert.Equal(t, resolution.producers[i].declaration.File, side+"/root.yaml")
	}
	if generated {
		assert.Equal(t, len(resolution.producers) > 0, true)
	} else {
		owner := testutil.KustomizationID("apps", "same")
		assert.Equal(t, slices.Contains(entry.prepared.publicOperands, owner), true)
	}
}

func TestClusterEntries_CoalescesBootstrapEvidence(t *testing.T) {
	t.Parallel()
	input := &store.SourceArtifact{LocalPath: t.TempDir(), FS: fstest.MapFS{}}
	roots := []clusterRoot{
		{
			Path:       "cluster",
			anchors:    []bootstrapAnchor{{target: "cluster", source: manifest.BootstrapSourceID}},
			qualifying: []selection.OccurrenceID{{Source: input.LocalPath}},
		},
		{
			Path:         "cluster/sync",
			packageBuild: &plannedPackage{},
			anchors:      []bootstrapAnchor{{target: "cluster", source: manifest.BootstrapSourceID}},
			qualifying:   []selection.OccurrenceID{{Source: input.LocalPath}},
		},
	}
	operands := make([]manifest.NamedResource, 0, len(roots))
	for i, name := range []string{"first", "second"} {
		operand := testutil.KustomizationID("apps", name)
		operands = append(operands, operand)
		roots[i].seeds = []selection.OccurrenceFacts{{Identity: operand}}
	}
	entries, err := new(Session).clusterEntries(roots, input, input.LocalPath)
	assert.NoError(t, err)
	assert.FatalIf(t, len(entries) != 1, "got %d entries for the same bootstrap target", len(entries))
	assert.Equal(t, entries[0].ID, manifest.ClusterID("cluster"))
	var prepared entryInputs
	prepared.collectEntryOperands(&entries[0], roots, ".", false)
	assert.Diff(t, prepared.publicOperands, operands)
	assert.Equal(t, entries[0].packagePath, "cluster/sync")
}

func TestPlan_RequestedApplication(t *testing.T) {
	t.Parallel()
	for _, exists := range []bool{false, true} {
		t.Run(fmt.Sprintf("target exists %t", exists), func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			files := fstest.MapFS{
				"root.yaml": {
					Data: []byte(
						"apiVersion: kustomize.toolkit.fluxcd.io/v1\nkind: Kustomization\nmetadata: {name: apps, namespace: apps}\nspec: {path: ./apps, sourceRef: {kind: GitRepository, name: cluster}}\n",
					),
				},
			}
			if exists {
				files["apps/kustomization.yaml"] = &fstest.MapFile{Data: []byte("resources: []\n")}
			}
			entries, err := Plan(
				t.Context(),
				Config{
					Input: &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files},
					Path:  root,
				},
			)
			assert.NoError(t, err)
			assert.Equal(t, len(entries), 1)
			assert.Equal(t, entries[0].ID, manifest.ClusterID("."))
			assert.Equal(t, entries[0].Path, root)
			assert.Equal(t, entries[0].aggregate, false)
		})
	}
}

func TestClusterRoots_ListOccurrences(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
			"input.yaml": {
				Data: []byte(
					"apiVersion: v1\nkind: List\nitems:\n- apiVersion: v1\n  kind: ConfigMap\n  metadata: {name: same}\n- apiVersion: v1\n  kind: ConfigMap\n  metadata: {name: same}\n",
				),
			},
		}},
	)
	l := loader.New(st)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: true})
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	occurrences, err := l.Occurrences(t.Context(), root, "")
	assert.NoError(t, err)
	assert.Equal(t, len(occurrences), 2)
	assert.Equal(t, occurrences[0].Declaration == occurrences[1].Declaration, false)
	entries, err := new(Session).clusterEntries([]clusterRoot{
		{Path: "a", Occurrences: occurrences[:1]},
		{Path: "b", Occurrences: occurrences[1:]},
	}, &store.SourceArtifact{LocalPath: root}, root)
	assert.NoError(t, err)
	assert.Equal(t, len(entries), 1)
	assert.Equal(t, entries[0].aggregate, true)
}

func TestAggregateInput_PreservesSymlinks(t *testing.T) {
	t.Parallel()
	const root = "/virtual/aggregate-links"
	builder := tree.NewBuilder(nil)
	assert.NoError(
		t,
		builder.AddFile("plain.yaml", []byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: plain}\n"), 0o644),
	)
	assert.NoError(t, builder.AddSymlink("linked.yaml", "plain.yaml"))
	authored, err := builder.Build()
	assert.NoError(t, err)
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, Content: "authored", FS: authored}
	packages := []loader.PackageEvidence{
		{Path: ".", Independent: true, Occurrences: []selection.OccurrenceFacts{
			{Declaration: selection.OccurrenceID{Source: root, File: "linked.yaml"}},
		}},
	}
	aggregate, err := aggregateInput(
		input,
		aggregateEntry{requested: root, directory: "."},
		func() ([]loader.PackageEvidence, error) {
			return packages, nil
		},
	)
	assert.NoError(t, err)
	target, err := fs.ReadLink(aggregate.FS, "linked.yaml")
	assert.NoError(t, err)
	assert.Equal(t, target, "plain.yaml")
	info, err := fs.Lstat(aggregate.FS, "linked.yaml")
	assert.NoError(t, err)
	assert.Equal(t, info.Mode()&fs.ModeSymlink != 0, true)
	_, err = fs.Stat(authored, "kustomization.yaml")
	assert.Equal(t, err != nil, true)
}

func TestPlan_BootstrapRootClustersLatePreparation(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	cfg := testConfig(t, Config{
		Path: root, SelfURLs: []string{"https://fixture.invalid/repo"},
		Input: &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
			"producer/kustomization.yaml": {
				Data: []byte(
					"resources: [settings.yaml, instance.yaml]\nreplacements:\n- source: {kind: ConfigMap, name: settings, fieldPath: data.target}\n  targets:\n  - select: {kind: FluxInstance, name: late}\n    fieldPaths: [spec.sync.path]\n",
				),
			},
			"producer/settings.yaml": {
				Data: []byte(
					"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: settings, namespace: apps}\ndata: {target: './'}\n",
				),
			},
			"producer/instance.yaml": {
				Data: []byte(
					"apiVersion: fluxcd.controlplane.io/v1\nkind: FluxInstance\nmetadata: {name: late, namespace: apps}\nspec:\n  sync: {kind: GitRepository, name: cluster, url: 'https://fixture.invalid/repo', ref: 'refs/heads/main', path: './not-the-entry'}\n",
				),
			},
		}},
	})
	entries, err := Plan(t.Context(), cfg)
	assert.NoError(t, err)
	assert.Equal(t, len(entries), 1)
	assert.Equal(t, entries[0].ID, manifest.ClusterID("."))
	assert.Equal(t, entries[0].aggregate, true)
	cfg.Input, cfg.Entry, cfg.Path, cfg.Store = entries[0].Input, &entries[0], entries[0].Path, store.New()
	result, err := Run(t.Context(), cfg)
	assert.NoError(t, err)
	defer result.Close()
	assert.Equal(
		t,
		manifest.DiagnosticFor(result.Binding.Producer, cfg.Store.GetObject(result.Binding.Producer)).Resource,
		testutil.KustomizationID("apps", "cluster"),
	)
	instance := manifest.NamedResource{
		Group: manifest.FluxOperatorDomain, Kind: "FluxInstance", Namespace: "apps", Name: "late",
	}
	assert.Equal(t, slices.ContainsFunc(cfg.Store.Productions(result.Binding.Producer, result.Index),
		func(production manifest.Production) bool { return production.Declaration == instance },
	), true)
	assert.Equal(t, result.Binding.Path, "")
}

func TestPlan_BootstrapRootPatchErrors(t *testing.T) {
	t.Parallel()
	const replicaPatch = "op: replace\n      path: /spec/replicas\n      value: 2"
	for _, tc := range []struct {
		name, transforms, patch, volumes, cause string
	}{
		{name: "valid replica patch", patch: replicaPatch},
		{
			name: "invalid output sort order", transforms: "sortOptions: {order: unknown}\n",
			patch: replicaPatch, cause: "the field 'sortOptions.order' must be one of [fifo, legacy]",
		},
		{
			name: "name reference on authored volumes", patch: replicaPatch, volumes: "4",
			cause: "spec/template/spec/volumes/configMap/name",
		},
		{name: "incorrect path key", patch: "op: replace\n      Path: /spec/replicas\n      value: 2", cause: "missing path"},
		{name: "failed patch test", patch: "op: test\n      path: /spec/replicas\n      value: 9", cause: "test failed"},
		{
			name: "common labels on patched template", transforms: "commonLabels: {app: fixture}\n",
			patch: "op: replace\n      path: /spec/template\n      value: broken", cause: "expected sequence or mapping node",
		},
		{
			name: "labels on patched selector", transforms: "labels: [{pairs: {app: fixture}, includeSelectors: true}]\n",
			patch: "op: replace\n      path: /spec/selector\n      value: 4", cause: "expected sequence or mapping node",
		},
		{
			name:  "name reference on patched volumes",
			patch: "op: replace\n      path: /spec/template/spec/volumes\n      value: 4",
			cause: "spec/template/spec/volumes/configMap/name",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			files := bootstrapRootFiles("disjoint identities")
			files["first/kustomization.yaml"] = &fstest.MapFile{Data: []byte(
				"resources: [root.yaml, deployment.yaml]\n" + tc.transforms + "patches:\n- target: {kind: Deployment}\n  patch: |-\n    - " +
					tc.patch + "\n",
			)}
			volumes := cmp.Or(tc.volumes, "[{name: settings, configMap: {name: settings}}]")
			files["first/deployment.yaml"] = &fstest.MapFile{Data: []byte(
				`apiVersion: apps/v1
kind: Deployment
metadata: {name: app, namespace: apps}
spec:
  replicas: 1
  selector:
    matchLabels: {app: fixture}
  template:
    metadata:
      labels: {app: fixture}
    spec:
      containers: [{name: app, image: app}]
      volumes: ` + volumes + "\n",
			)}
			entries, err := Plan(t.Context(), testConfig(t, Config{
				Input: &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files}, Path: root,
			}))
			if tc.cause == "" {
				assert.NoError(t, err)
				assert.Equal(t, len(entries), 2)
				return
			}
			assert.FatalIf(
				t, len(entries) != 0 || err == nil || !strings.Contains(err.Error(), tc.cause),
				"entries = %d, plan error = %v", len(entries), err,
			)
		})
	}
}

func bootstrapRootFiles(style string) fstest.MapFS {
	files := fstest.MapFS{}
	shared := style == "shared classic" || style == "shared instances"
	distinct := style == "disjoint identities" || style == "authored parent"
	for _, side := range []string{"first", "second"} {
		files[side+"/kustomization.yaml"] = &fstest.MapFile{Data: []byte("resources: [root.yaml, cm.yaml]\n")}
		files[side+"/cm.yaml"] = &fstest.MapFile{
			Data: []byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: " + side + "}\n"),
		}
		name := "same"
		if distinct {
			name = side
		}
		document := "apiVersion: kustomize.toolkit.fluxcd.io/v1\nkind: Kustomization\nmetadata: {name: " + name + ", namespace: apps}\nspec: {path: ./" + side + "}\n"
		if style == "child applications" {
			delete(files, side+"/kustomization.yaml")
			document = "apiVersion: kustomize.toolkit.fluxcd.io/v1\nkind: Kustomization\nmetadata: {name: " + side + ", namespace: apps}\nspec: {path: ./" + side + "/app, sourceRef: {kind: GitRepository, name: cluster}}\n"
			files[side+"/app/kustomization.yaml"] = &fstest.MapFile{Data: []byte("resources: [cm.yaml]\n")}
			files[side+"/app/cm.yaml"] = &fstest.MapFile{
				Data: []byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: " + side + "-child}\n"),
			}
		}
		if style == "same-named instances" || style == "shared instances" {
			document = "apiVersion: fluxcd.controlplane.io/v1\nkind: FluxInstance\nmetadata: {name: same, namespace: apps}\nspec:\n  sync: {kind: GitRepository, name: cluster, url: 'https://fixture.invalid/repo', ref: 'refs/heads/main', path: './" + side + "'}\n"
		}
		if style == "gotk-sync" || style == "shared classic" {
			document = "apiVersion: source.toolkit.fluxcd.io/v1\nkind: GitRepository\nmetadata: {name: cluster, namespace: apps}\nspec: {url: 'https://fixture.invalid/repo'}\n---\napiVersion: kustomize.toolkit.fluxcd.io/v1\nkind: Kustomization\nmetadata: {name: same, namespace: apps}\nspec: {path: ./" + side + ", sourceRef: {kind: GitRepository, name: cluster}}\n"
		}
		if style == "rootless" {
			document = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: " + side + "-root}\n"
		}
		if shared {
			document = strings.ReplaceAll(document, "https://fixture.invalid/repo", "https://fixture.invalid/"+side)
			files[side+"/kustomization.yaml"] = &fstest.MapFile{
				Data: []byte("resources: [root.yaml, cm.yaml, apps.yaml]\n"),
			}
			files[side+"/apps.yaml"] = &fstest.MapFile{Data: []byte(testutil.KustomizationYAML(
				"apps", "apps", "  path: ./shared\n  sourceRef: {kind: GitRepository, name: cluster}\n",
			))}
		}
		files[side+"/root.yaml"] = &fstest.MapFile{Data: []byte(document)}
	}
	if shared {
		files["shared/kustomization.yaml"] = &fstest.MapFile{Data: []byte("resources: [workload.yaml]\n")}
		files["shared/workload.yaml"] = &fstest.MapFile{Data: []byte(testutil.KustomizationYAML(
			"workload", "apps", "  path: ./payload\n  sourceRef: {kind: GitRepository, name: cluster}\n",
		))}
		files["payload/kustomization.yaml"] = &fstest.MapFile{Data: []byte("resources: [cm.yaml]\n")}
		files["payload/cm.yaml"] = &fstest.MapFile{
			Data: []byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: shared}\n"),
		}
	}
	if style == "authored parent" {
		files["kustomization.yaml"] = &fstest.MapFile{Data: []byte("resources: [first, second]\n")}
	}
	if style == "shared member" {
		addSharedMember(files)
	}
	return files
}

func addSharedMember(files fstest.MapFS) {
	for _, entry := range []struct{ side, target string }{{"first", "first"}, {"second", "private"}} {
		files[entry.side+"/root.yaml"] = &fstest.MapFile{Data: []byte(
			"apiVersion: source.toolkit.fluxcd.io/v1\nkind: GitRepository\nmetadata: {name: cluster, namespace: apps}\nspec: {url: 'https://fixture.invalid/repo'}\n---\n" +
				testutil.KustomizationYAML(
					entry.side,
					"apps",
					"  path: ./"+entry.target+"\n  sourceRef: {kind: GitRepository, name: cluster}\n",
				),
		)}
	}
	files["first/kustomization.yaml"].Data = []byte("resources: [root.yaml, cm.yaml, attach.yaml]\n")
	files["first/attach.yaml"] = &fstest.MapFile{Data: []byte(testutil.KustomizationYAML(
		"attach", "apps", "  path: ./second/shared\n  sourceRef: {kind: GitRepository, name: cluster}\n",
	))}
	files["second/kustomization.yaml"].Data = []byte("resources: [root.yaml, shared]\n")
	files["second/shared/kustomization.yaml"] = &fstest.MapFile{Data: []byte("resources: [app.yaml]\n")}
	files["second/shared/app.yaml"] = &fstest.MapFile{Data: []byte(testutil.KustomizationYAML(
		"shared", "apps", "  path: ./shared\n  sourceRef: {kind: GitRepository, name: cluster}\n",
	))}
	for _, path := range []string{"private", "shared"} {
		files[path+"/kustomization.yaml"] = &fstest.MapFile{Data: []byte("resources: [cm.yaml]\n")}
		files[path+"/cm.yaml"] = &fstest.MapFile{
			Data: []byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: " + path + "}\n"),
		}
	}
	delete(files, "second/cm.yaml")
}

func TestBindEntry_BuilderView(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	const relative = "entry/nested"
	const child = relative + "/child"
	directory := filepath.FromSlash(relative)
	requested := filepath.Join(root, directory)
	authored := (&store.SourceArtifact{
		LocalPath: root,
		LocalRoot: root,
		FS: fstest.MapFS{
			child + "/kustomization.yaml": {Data: []byte("resources: []\n")},
		},
	}).WithReads(new(store.ReadSet))
	aggregate, err := aggregateInput(
		authored,
		aggregateEntry{requested: requested, directory: directory},
		func() ([]loader.PackageEvidence, error) {
			return []loader.PackageEvidence{{Path: child, Independent: true}}, nil
		},
	)
	assert.NoError(t, err)
	assert.Equal(t, aggregate.SameMaterial(authored, store.ArtifactContent), false)

	session := &Session{cfg: Config{Input: aggregate, Path: requested}}
	authoredBuilder, err := session.hasEntryBuilder(session.cfg.Input)
	assert.NoError(t, err)
	assert.Equal(t, authoredBuilder, true)
	for _, tc := range []struct {
		name                  string
		entryDemand, hasEntry bool
	}{
		{name: "authored"},
		{name: "demanded overlay", entryDemand: true, hasEntry: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			a := Admission{input: aggregate, path: requested, entryDemand: tc.entryDemand, session: session}
			entry, err := a.literalEntry(requested, relative)
			assert.NoError(t, err)
			assert.Equal(t, entry != nil, tc.hasEntry)
		})
	}
}

type entryBuilderReadFS struct {
	fstest.MapFS

	reads int
}

func (f *entryBuilderReadFS) ReadFile(name string) ([]byte, error) {
	f.reads++
	return f.MapFS.ReadFile(name)
}

func TestSession_EntryBuilderCache(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	input := &store.SourceArtifact{LocalPath: root, FS: fstest.MapFS{}}
	files := &entryBuilderReadFS{MapFS: fstest.MapFS{
		"entry/kustomization.yml": {Data: []byte("resources: []\n")},
	}}
	replace := &store.SourceArtifact{LocalPath: root, FS: files}
	d := Session{}
	check := func(want bool) {
		t.Helper()
		present, err := d.hasEntryBuilder(d.cfg.Input)
		assert.NoError(t, err)
		assert.Equal(t, present, want)
	}
	check(false)
	d.cfg.Input, d.cfg.Path = input, filepath.Join(root, "entry")
	check(false)
	replace.Content = "same"
	d.cfg.Input = replace
	check(true)
	assert.Equal(t, files.reads, 1)
	same := *replace
	d.cfg.Input = &same
	check(true)
	assert.Equal(t, files.reads, 1)
	remounted := *replace
	remounted.LocalPath = d.cfg.Path
	d.cfg.Input = &remounted
	check(false)
	d.cfg.Input = replace
	check(true)
	d.cfg.Path = root
	check(false)
}
