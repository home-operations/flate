package loader

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"helm.sh/helm/v4/pkg/chart/common"
	"sigs.k8s.io/kustomize/api/types"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type declarationReadFS struct {
	fs.FS

	opens atomic.Int64
}

func (f *declarationReadFS) Open(name string) (fs.File, error) {
	f.opens.Add(1)
	return f.FS.Open(name)
}

func TestWithReaders_ReusesCompleteDeclarations(t *testing.T) {
	t.Parallel()
	for _, changed := range []bool{false, true} {
		t.Run(
			strconv.FormatBool(changed),
			func(t *testing.T) {
				t.Parallel()
				var loaders [2]*Loader
				var stores [2]*store.Store
				var inputs [2]*declarationReadFS
				id := manifest.NamedResource{
					Group:     manifest.SourceDomain,
					Kind:      manifest.KindOCIRepository,
					Namespace: "apps",
					Name:      "chart",
				}
				for side := range loaders {
					value := 0
					if changed {
						value = side
					}
					doc := manifesttest.Document(
						&sourcev1.OCIRepository{
							Name:      "chart",
							Namespace: "apps",
							Spec:      sourcev1.OCIRepositorySpec{URL: "oci://fixture.invalid/chart"},
						},
					)
					doc["spec"].(map[string]any)["undiscovered"] = value
					input := &declarationReadFS{FS: fstest.MapFS{
						"entry/source.yaml": {
							Data: []byte(manifesttest.YAML(doc)),
						},
					}}
					root := fmt.Sprintf("/virtual/declaration-reuse/%d", side)
					st := store.New()
					st.SetArtifact(
						manifest.BootstrapSourceID,
						&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input},
					)
					l := New(st)
					l.SourceRoot = root
					configureSelection(t, l, selection.Request{Changed: true})
					_, err := l.Load(t.Context(), filepath.Join(root, "entry"), manifest.NamedResource{}, nil)
					assert.NoError(t, err)
					assert.NoError(t, l.Admit(t.Context(), root))
					assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
					loaders[side], stores[side], inputs[side] = l, st, input
				}
				changes, err := change.Qualify(
					t.Context(),
					detectChanges(
						t,
						[]string{"entry/source.yaml"},
						[]string{"entry/source.yaml"},
					),
					change.SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
					manifest.WorkScope{},
				)
				assert.NoError(t, err)
				_, err = loaders[0].CompleteDeclarations(
					t.Context(),
					selection.DemandDeclarations(manifest.TreeBase, changes, loaders[0].Index),
				)
				assert.NoError(t, err)
				_, err = loaders[1].CompleteDeclarations(
					t.Context(),
					selection.DemandDeclarations(manifest.TreeHead, changes, loaders[1].Index),
				)
				assert.NoError(t, err)
				assert.NoError(t, loaders[0].FinalizeIndex(t.Context(), loaders[0].SourceRoot, true))
				assert.NoError(t, loaders[1].FinalizeIndex(t.Context(), loaders[1].SourceRoot, true))
				for _, input := range inputs {
					input.opens.Store(0)
				}
				for range 2 {
					_, err = loaders[0].CompleteDeclarations(
						t.Context(),
						selection.DemandDeclarations(manifest.TreeBase, changes, loaders[0].Index),
					)
					assert.NoError(t, err)
					_, err = loaders[1].CompleteDeclarations(
						t.Context(),
						selection.DemandDeclarations(manifest.TreeHead, changes, loaders[1].Index),
					)
					assert.NoError(t, err)
					changes, err = changes.WithReaders(
						t.Context(),
						[2]*manifest.DiscoveryIndex{loaders[0].Index, loaders[1].Index},
						[2]map[manifest.NamedResource]inputprojection.Projection{
							loaders[0].InputContent,
							loaders[1].InputContent,
						},
						manifest.WorkScope{},
					)
					assert.NoError(t, err)
					for _, input := range inputs {
						assert.Equal(t, input.opens.Load(), int64(0))
					}
					declarationChangedResult := changes.DeclarationChanged(
						manifest.TreeHead,
						manifest.BootstrapSourceID,
						id,
						nil,
					)
					different, known := declarationChangedResult.Changed, declarationChangedResult.Known
					assert.Equal(t, known, true)
					assert.Equal(t, different, changed)
				}
			},
		)
	}
}

func declarationMovePair(t *testing.T, scenario string, reverse bool) ([2]*Loader, *change.Set) {
	t.Helper()
	var loaders [2]*Loader
	var inputs [2]*store.SourceArtifact
	for side := range loaders {
		root := declarationMoveFiles(t, scenario, side)
		st := store.New()
		inputs[side] = &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: os.DirFS(root)}
		st.SetArtifact(manifest.BootstrapSourceID, inputs[side])
		l := New(st)
		l.SourceRoot = root
		configureSelection(t, l, selection.Request{Changed: true})
		_, err := l.Load(t.Context(), filepath.Join(root, "flux"), manifest.NamedResource{}, nil)
		assert.NoError(t, err)
		for _, directory := range []string{"old", "new", "reader"} {
			_, err := l.Load(t.Context(), filepath.Join(root, directory), manifest.NamedResource{}, nil)
			assert.NoError(t, err)
		}
		assert.NoError(t, l.Admit(t.Context(), root))
		assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
		loaders[side] = l
	}
	if scenario == "source" {
		id := manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindOCIRepository,
			Namespace: "apps",
			Name:      "chart",
		}
		record := loaders[1].Index.Records[id]
		for i := range record.Productions {
			record.Productions[i].Source.Name = "foreign"
		}
		loaders[1].Index.Records[id] = record
	}
	if reverse {
		loaders[0], loaders[1] = loaders[1], loaders[0]
		inputs[0], inputs[1] = inputs[1], inputs[0]
	}
	if scenario == "partial" {
		loaders[1].Index.CompleteSources = nil
	}
	changes, err := change.Detect(t.Context(), inputs[0], inputs[1], change.DetectConfig{})
	assert.NoError(t, err)
	for side, l := range loaders {
		_, err = l.CompleteDeclarations(
			t.Context(),
			selection.DemandDeclarations(manifest.TreeSide(side), changes, l.Index),
		)
		assert.NoError(t, err)
	}
	changes, err = changes.WithReaders(t.Context(),
		[2]*manifest.DiscoveryIndex{loaders[0].Index, loaders[1].Index},
		[2]map[manifest.NamedResource]inputprojection.Projection{loaders[0].InputContent, loaders[1].InputContent},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	for side, l := range loaders {
		l.side, l.sideKnown = manifest.TreeSide(side), true
		l.Options.Changes = changes
		assert.NoError(t, l.FinalizeIndex(t.Context(), l.SourceRoot, true))
	}
	return loaders, changes
}

func TestAdmission_UnchangedDeclarationMove(t *testing.T) {
	t.Parallel()
	for _, reverse := range []bool{false, true} {
		t.Run(strconv.FormatBool(reverse), func(t *testing.T) {
			t.Parallel()
			testUnchangedDeclarationMove(t, reverse)
		})
	}
}

func TestAdmission_DeclarationMoveChanges(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"changed", "added", "removed", "namespace", "mixed", "build_input", "partial", "source"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			loaders, _ := declarationMovePair(t, scenario, true)
			for _, l := range loaders {
				proposal, err := prepareSelection(
					t.Context(),
					t,
					l,
					selection.PrepareRequest{Changes: l.Options.Changes, Invocation: true},
				)
				assert.NoError(t, err)
				assert.Equal(
					t,
					slices.Contains(proposal.Needed, testutil.HelmReleaseID("apps", "reader")),
					scenario != "mixed" && scenario != "build_input",
				)
				if scenario == "build_input" {
					id := manifest.NamedResource{
						Group:     manifest.SourceDomain,
						Kind:      manifest.KindOCIRepository,
						Namespace: "apps",
						Name:      "chart",
					}
					occurrence, ok := l.catalogOccurrence(id)
					assert.Equal(t, ok, true)
					input := l.Store.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
					child, err := l.OccurrenceObject(t.Context(), new(occurrenceView(&occurrence)), input)
					assert.NoError(t, err)
					child.Doc["spec"].(map[string]any)["interval"] = "2h"
					child, _, _ = Prepare(manifest.DocOccurrence{Document: child.Doc}, manifest.ParseDocOptions{})
					proposal, err = prepareSelection(
						t.Context(),
						t,
						l,
						selection.PrepareRequest{Changes: l.Options.Changes, Generation: []store.Child{child}},
					)
					assert.NoError(t, err)
					assert.Equal(t, slices.Contains(proposal.Dirty, testutil.HelmReleaseID("apps", "reader")), true)
				}
				if scenario == "mixed" {
					assert.Equal(
						t,
						slices.Contains(proposal.Needed, testutil.HelmReleaseID("apps", "data-reader")),
						true,
					)
				}
			}
		})
	}
}

func declarationMoveFiles(t *testing.T, scenario string, side int) string {
	t.Helper()
	root := t.TempDir()
	testutil.WriteManifests(
		t,
		root,
		"flux/owners.yaml",
		manifesttest.KustomizationFrom(
			"apps",
			"old-owner",
			"./old",
			manifesttest.GitSource("flux-system", "flux-system"),
		),
		manifesttest.KustomizationFrom(
			"apps",
			"new-owner",
			"./new",
			manifesttest.GitSource("flux-system", "flux-system"),
		),
		manifesttest.KustomizationFrom(
			"apps",
			"reader-owner",
			"./reader",
			manifesttest.GitSource("flux-system", "flux-system"),
		),
	)
	writeDeclarationMoveSources(t, root, scenario, side)
	testutil.WriteFile(t, root, "reader/kustomization.yaml", manifesttest.Resources("release.yaml"))
	reader := &helmv2.HelmRelease{
		Name:      "reader",
		Namespace: "apps",
		Spec: helmv2.HelmReleaseSpec{
			Interval: metav1.Duration{Duration: time.Hour},
			ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "chart"},
		},
	}
	body := manifesttest.YAML(reader)
	if scenario == "mixed" {
		dataReader := reader.DeepCopy()
		dataReader.Name = "data-reader"
		dataReader.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: "ConfigMap", Name: "settings"}}
		body = manifesttest.Manifests(reader, dataReader)
	}
	testutil.WriteFile(t, root, "reader/release.yaml", body)
	return root
}

func writeDeclarationMoveSources(t *testing.T, root, scenario string, side int) {
	t.Helper()
	for i, owner := range []string{"old", "new"} {
		resources := manifesttest.Resources()
		if side == i && (scenario != "added" || side != 0) && (scenario != "removed" || side != 1) {
			resources = manifesttest.Resources("source.yaml")
			body := declarationMoveSource(scenario, side)
			testutil.WriteFile(t, root, owner+"/source.yaml", body)
			if scenario == "build_input" {
				resources += manifesttest.YAML(
					types.Kustomization{
						Patches: []types.Patch{
							{
								Target: &types.Selector{Kind: sourcev1.OCIRepositoryKind, Name: "chart"},
								Patch:  manifesttest.JSONPatch("add", "/spec/interval", strconv.Itoa(side+1)+"h"),
							},
						},
					},
				)
			}
		}
		testutil.WriteFile(t, root, owner+"/kustomization.yaml", resources)
	}
}

func testUnchangedDeclarationMove(t *testing.T, reverse bool) {
	t.Helper()

	loaders, changes := declarationMovePair(t, "move", reverse)
	for _, l := range loaders {
		for id := range l.Index.Files() {
			record, _ := l.Index.Lookup(id)
			assert.Equal(t, record.Declaration == nil, true)
		}
		for range 2 {
			proposal, err := prepareSelection(
				t.Context(),
				t,
				l,
				selection.PrepareRequest{Changes: l.Options.Changes, Invocation: true},
			)
			assert.NoError(t, err)
			var renderers []manifest.NamedResource
			for _, id := range proposal.Needed {
				if id.KindInfo().Render {
					renderers = append(renderers, id)
				}
			}
			assert.Diff(
				t,
				renderers,
				[]manifest.NamedResource{
					testutil.KustomizationID("apps", "new-owner"),
					testutil.KustomizationID("apps", "old-owner"),
				},
			)
			declarationChangedResult2 := changes.DeclarationChanged(
				l.side,
				manifest.BootstrapSourceID,
				manifest.NamedResource{
					Group:     manifest.SourceDomain,
					Kind:      manifest.KindOCIRepository,
					Namespace: "apps",
					Name:      "chart",
				},
				nil,
			)
			changed, known := declarationChangedResult2.Changed, declarationChangedResult2.Known
			assert.Equal(t, known && !changed, true)
		}
	}
}

func declarationMoveSource(scenario string, side int) string {
	namespace, tag := "apps", "same"
	if side == 1 && scenario == "changed" {
		tag = "different"
	}
	if side == 1 && scenario == "namespace" {
		namespace = "other"
	}
	chart := &sourcev1.OCIRepository{
		Name:      "chart",
		Namespace: namespace,
		Spec: sourcev1.OCIRepositorySpec{
			URL:       "oci://fixture.invalid/chart",
			Reference: &sourcev1.OCIRepositoryRef{Tag: tag},
		},
	}
	if scenario == "mixed" {
		values := manifesttest.YAML(common.Values{"value": "side-" + strconv.Itoa(side)})
		settings := manifesttest.ConfigMap("apps", "settings", map[string]string{"values.yaml": values})
		return manifesttest.Manifests(chart, settings)
	}
	return manifesttest.YAML(chart)
}
