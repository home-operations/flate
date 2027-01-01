package discovery

import (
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

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	kustypes "sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/yaml"

	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/tree"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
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
			"package/kustomization.yaml": {
				Data: []byte(
					manifesttest.YAML(
						kustypes.Kustomization{Resources: []string{"object.yaml"}, Namespace: "transformed"},
					),
				),
			},
			"package/object.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "package", nil)),
			"plain.yaml":          manifesttest.ManifestFile(manifesttest.ConfigMap("", "plain", nil)),
		}
		if authored {
			files["kustomization.yaml"] = &fstest.MapFile{Data: []byte(manifesttest.Resources("plain.yaml"))}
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
			a.entryCoordinates = &entryCoordinates{plannedInput: entries[0].Input, requestedPath: entries[0].Path}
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
		"apps/kustomization.yaml": {
			Data: []byte(
				manifesttest.YAML(kustypes.Kustomization{Resources: []string{"settings.yaml"}, Namespace: "apps"}),
			),
		},
		"apps/settings.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "settings", nil)),
		"loose.yaml":         manifesttest.ManifestFile(manifesttest.ConfigMap("", "loose", nil)),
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
		failed := manifest.DocOccurrence{
			Document: manifesttest.Document(&helmv2.HelmRelease{Name: "failed", Namespace: "apps"}),
		}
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
				"root.yaml": manifesttest.ManifestFile(
					manifesttest.KustomizationFrom("apps", "apps", "./apps", manifesttest.GitSource("", "cluster")),
				),
			}
			if exists {
				files["apps/kustomization.yaml"] = &fstest.MapFile{Data: []byte(manifesttest.Resources())}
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
			"input.yaml": manifesttest.ManifestFile(
				manifesttest.List(manifesttest.ConfigMap("", "same", nil), manifesttest.ConfigMap("", "same", nil)),
			),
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
		builder.AddFile("plain.yaml", []byte(manifesttest.YAML(manifesttest.ConfigMap("", "plain", nil))), 0o644),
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
					manifesttest.YAML(
						kustypes.Kustomization{
							Resources: []string{"settings.yaml", "instance.yaml"},
							Replacements: []kustypes.ReplacementField{
								{
									Source: &kustypes.SourceSelector{
										Kind:      "ConfigMap",
										Name:      "settings",
										FieldPath: "data.target",
									},
									Targets: []*kustypes.TargetSelector{
										{
											Select: &kustypes.Selector{
												Kind: fluxopv1.FluxInstanceKind,
												Name: "late",
											},
											FieldPaths: []string{"spec.sync.path"},
										},
									},
								},
							},
						},
					),
				),
			},
			"producer/settings.yaml": manifesttest.ManifestFile(
				manifesttest.ConfigMap("apps", "settings", map[string]string{"target": "./"}),
			),
			"producer/instance.yaml": manifesttest.ManifestFile(
				&fluxopv1.FluxInstance{
					Name:      "late",
					Namespace: "apps",
					Spec: fluxopv1.FluxInstanceSpec{
						Sync: &fluxopv1.Sync{
							Kind: sourcev1.GitRepositoryKind,
							Name: "cluster",
							URL:  "https://fixture.invalid/repo",
							Ref:  "refs/heads/main",
							Path: "./not-the-entry",
						},
					},
				},
			),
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
		Group: manifest.FluxOperatorDomain, Kind: fluxopv1.FluxInstanceKind, Namespace: "apps", Name: "late",
	}
	assert.Equal(t, slices.ContainsFunc(cfg.Store.Productions(result.Binding.Producer, result.Index),
		func(production manifest.Production) bool { return production.Declaration == instance },
	), true)
	assert.Equal(t, result.Binding.Path, "")
}

func TestPlan_BootstrapRootPatchErrors(t *testing.T) {
	t.Parallel()
	replicaPatch := manifesttest.JSONPatch("replace", "/spec/replicas", 2)
	labels := map[string]string{"app": "fixture"}
	for _, tc := range []struct {
		name, patch, cause string
		transforms         kustypes.Kustomization
		invalidVolumes     bool
	}{
		{name: "valid replica patch", patch: replicaPatch},
		{
			name: "invalid output sort order", transforms: kustypes.Kustomization{SortOptions: &kustypes.SortOptions{Order: "unknown"}},
			patch: replicaPatch, cause: "the field 'sortOptions.order' must be one of [fifo, legacy]",
		},
		{
			name: "name reference on authored volumes", patch: replicaPatch, invalidVolumes: true,
			cause: "spec/template/spec/volumes/configMap/name",
		},
		{name: "incorrect path key", patch: strings.Replace(replicaPatch, "\"path\"", "\"Path\"", 1), cause: "missing path"},
		{name: "failed patch test", patch: manifesttest.JSONPatch("test", "/spec/replicas", 9), cause: "test failed"},
		{
			//nolint:staticcheck // This test exercises Kustomize support for a deprecated field.
			name: "common labels on patched template", transforms: kustypes.Kustomization{CommonLabels: labels},
			patch: manifesttest.JSONPatch("replace", "/spec/template", "broken"), cause: "expected sequence or mapping node",
		},
		{
			name: "labels on patched selector", transforms: kustypes.Kustomization{Labels: []kustypes.Label{{Pairs: labels, IncludeSelectors: true}}},
			patch: manifesttest.JSONPatch("replace", "/spec/selector", 4), cause: "expected sequence or mapping node",
		},
		{
			name:  "name reference on patched volumes",
			patch: manifesttest.JSONPatch("replace", "/spec/template/spec/volumes", 4),
			cause: "spec/template/spec/volumes/configMap/name",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			files := bootstrapRootFiles("disjoint identities")
			config := tc.transforms
			config.Resources = []string{"root.yaml", "deployment.yaml"}
			config.Patches = []kustypes.Patch{{Target: &kustypes.Selector{Kind: "Deployment"}, Patch: tc.patch}}
			files["first/kustomization.yaml"] = &fstest.MapFile{Data: []byte(manifesttest.YAML(config))}
			app := &appsv1.Deployment{Name: "app", Namespace: "apps"}
			app.Spec.Replicas = new(int32(1))
			app.Spec.Selector = &metav1.LabelSelector{MatchLabels: labels}
			app.Spec.Template.Labels = labels
			pod := &app.Spec.Template.Spec
			pod.Containers = []corev1.Container{{Name: "app", Image: "app"}}
			pod.Volumes = []corev1.Volume{
				{Name: "settings", ConfigMap: &corev1.ConfigMapVolumeSource{Name: "settings"}},
			}
			deployment := manifesttest.Document(app)
			if tc.invalidVolumes {
				assert.NoError(
					t,
					unstructured.SetNestedField(deployment, int64(4), "spec", "template", "spec", "volumes"),
				)
			}
			files["first/deployment.yaml"] = &fstest.MapFile{Data: []byte(manifesttest.YAML(deployment))}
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
		files[side+"/kustomization.yaml"] = &fstest.MapFile{
			Data: []byte(manifesttest.Resources("root.yaml", "cm.yaml")),
		}
		files[side+"/cm.yaml"] = &fstest.MapFile{
			Data: []byte(manifesttest.YAML(manifesttest.ConfigMap("", side, nil))),
		}
		name := "same"
		if distinct {
			name = side
		}
		document := manifesttest.YAML(manifesttest.Kustomization("apps", name, "./"+side))
		if style == "child applications" {
			delete(files, side+"/kustomization.yaml")
			document = manifesttest.YAML(
				manifesttest.KustomizationFrom("apps", side, "./"+side+"/app", manifesttest.GitSource("", "cluster")),
			)
			files[side+"/app/kustomization.yaml"] = &fstest.MapFile{Data: []byte(manifesttest.Resources("cm.yaml"))}
			files[side+"/app/cm.yaml"] = &fstest.MapFile{
				Data: []byte(manifesttest.YAML(manifesttest.ConfigMap("", side+"-child", nil))),
			}
		}
		if style == "same-named instances" || style == "shared instances" {
			document = manifesttest.YAML(
				&fluxopv1.FluxInstance{
					Name:      "same",
					Namespace: "apps",
					Spec: fluxopv1.FluxInstanceSpec{
						Sync: &fluxopv1.Sync{
							Kind: sourcev1.GitRepositoryKind,
							Name: "cluster",
							URL:  "https://fixture.invalid/repo",
							Ref:  "refs/heads/main",
							Path: "./" + side,
						},
					},
				},
			)
		}
		if style == "gotk-sync" || style == "shared classic" {
			document = manifesttest.Manifests(
				manifesttest.GitRepository("apps", "cluster", "https://fixture.invalid/repo"),
				manifesttest.KustomizationFrom("apps", "same", "./"+side, manifesttest.GitSource("", "cluster")),
			)
		}
		if style == "rootless" {
			document = manifesttest.YAML(manifesttest.ConfigMap("", side+"-root", nil))
		}
		if shared {
			document = strings.ReplaceAll(document, "https://fixture.invalid/repo", "https://fixture.invalid/"+side)
			files[side+"/kustomization.yaml"] = &fstest.MapFile{
				Data: []byte(manifesttest.Resources("root.yaml", "cm.yaml", "apps.yaml")),
			}
			files[side+"/apps.yaml"] = manifesttest.ManifestFile(
				manifesttest.KustomizationFrom("apps", "apps", "./shared", manifesttest.GitSource("", "cluster")),
			)
		}
		files[side+"/root.yaml"] = &fstest.MapFile{Data: []byte(document)}
	}
	if shared {
		files["shared/kustomization.yaml"] = &fstest.MapFile{Data: []byte(manifesttest.Resources("workload.yaml"))}
		files["shared/workload.yaml"] = manifesttest.ManifestFile(
			manifesttest.KustomizationFrom("apps", "workload", "./payload", manifesttest.GitSource("", "cluster")),
		)
		files["payload/kustomization.yaml"] = &fstest.MapFile{Data: []byte(manifesttest.Resources("cm.yaml"))}
		files["payload/cm.yaml"] = manifesttest.ManifestFile(manifesttest.ConfigMap("", "shared", nil))
	}
	if style == "authored parent" {
		files["kustomization.yaml"] = &fstest.MapFile{Data: []byte(manifesttest.Resources("first", "second"))}
	}
	if style == "shared member" {
		addSharedMember(files)
	}
	return files
}

func addSharedMember(files fstest.MapFS) {
	for _, entry := range []struct{ side, target string }{{"first", "first"}, {"second", "private"}} {
		files[entry.side+"/root.yaml"] = &fstest.MapFile{Data: []byte(
			manifesttest.Manifests(
				manifesttest.GitRepository("apps", "cluster", "https://fixture.invalid/repo"),
				manifesttest.KustomizationFrom(
					"apps",
					entry.side,
					"./"+entry.target,
					manifesttest.GitSource("", "cluster"),
				),
			),
		)}
	}
	files["first/kustomization.yaml"].Data = []byte(manifesttest.Resources("root.yaml", "cm.yaml", "attach.yaml"))
	files["first/attach.yaml"] = manifesttest.ManifestFile(
		manifesttest.KustomizationFrom("apps", "attach", "./second/shared", manifesttest.GitSource("", "cluster")),
	)
	files["second/kustomization.yaml"].Data = []byte(manifesttest.Resources("root.yaml", "shared"))
	files["second/shared/kustomization.yaml"] = &fstest.MapFile{Data: []byte(manifesttest.Resources("app.yaml"))}
	files["second/shared/app.yaml"] = manifesttest.ManifestFile(
		manifesttest.KustomizationFrom("apps", "shared", "./shared", manifesttest.GitSource("", "cluster")),
	)
	for _, path := range []string{"private", "shared"} {
		files[path+"/kustomization.yaml"] = &fstest.MapFile{Data: []byte(manifesttest.Resources("cm.yaml"))}
		files[path+"/cm.yaml"] = &fstest.MapFile{
			Data: []byte(manifesttest.YAML(manifesttest.ConfigMap("", path, nil))),
		}
	}
	delete(files, "second/cm.yaml")
}
