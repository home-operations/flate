package selection

import (
	"context"
	"path"
	"testing"
	"testing/fstest"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_GeneratedKustomizeReadsSettleAcrossSnapshots(t *testing.T) {
	t.Parallel()
	const removedFile = "shared/removed.yaml"
	base := fstest.MapFS{
		removedFile: {Data: []byte("removed")}, "shared/retained.yaml": {Data: []byte("same")},
	}
	head := fstest.MapFS{"shared/retained.yaml": {Data: []byte("same")}}
	stores, source, changes := generatedReadSnapshots(t, [2]fstest.MapFS{base, head})
	consumer := &manifest.Kustomization{Name: "consumer", Namespace: "apps", Path: "app"}
	consumer.SourceRef.Kind, consumer.SourceRef.Name = source.Kind, source.Name

	for _, tc := range []struct {
		name      string
		baseFiles []string
		complete  [2]bool
		want      affectedResult
	}{
		{name: "pending non-match"},
		{name: "early base match", baseFiles: []string{removedFile}, want: affectedResult{changed: true, settled: true}},
		{name: "base complete", complete: [2]bool{true, false}},
		{name: "head complete", complete: [2]bool{false, true}},
		{name: "settled non-match", complete: [2]bool{true, true}, want: affectedResult{settled: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			facts := &solverFacts{
				store: stores[1], changes: changes,
				context: SourceContext{Side: manifest.TreeHead, SideKnown: true},
				sources: map[manifest.NamedResource]SourceFacts{source: {Paired: true}},
			}
			id := consumer.Named()
			c := solverClosure(t, stores[1], facts)
			c.context, c.evaluationContext = facts.context, t.Context()
			c.proposal.Request.Changes = changes
			calls := 0
			read := func(_ context.Context, request *SourceReadRequest) SourceReadPaths {
				calls++
				assert.Equal(t, request.Reader, id)
				assert.Equal(t, request.Declaration, manifest.BaseManifest(consumer))
				assert.Equal(t, request.Reference.NamedResource, source)
				if request.Peer {
					return SourceReadPaths{Files: tc.baseFiles, Handled: true, Complete: tc.complete[manifest.TreeBase]}
				}
				return SourceReadPaths{
					Files: []string{"shared/retained.yaml"}, Handled: true, Complete: tc.complete[manifest.TreeHead],
				}
			}
			c.facts = &chartAdmissionFacts{solverFacts: facts, local: read}
			assert.Equal(t, c.affectedContentReads(id, consumer, &manifest.DiscoveryRecord{}), tc.want)
			for ref := range manifest.References(consumer, manifest.ReferenceRelations) {
				assert.Equal(t, c.reverseChanged(id, consumer, &ref), tc.want.changed)
			}
			assert.Equal(t, calls, 2)
			paths := c.referenceReadPaths(id, consumer, &manifest.Reference{
				NamedResource: source, Use: "artifact", ArtifactOnly: true,
			}, true)
			comparison, generated := c.generatedRead(source, &paths)
			assert.Equal(t, generated, true)
			assert.Equal(t, comparison, change.Comparison{Changed: tc.want.changed, Known: tc.want.settled})
		})
	}
}

func TestAdmission_GeneratedChartReadsSettleAcrossSnapshots(t *testing.T) {
	t.Parallel()
	const removed, added = "chart/old.yaml", "dependency/new.yaml"
	stores, source, changes := generatedReadSnapshots(t, [2]fstest.MapFS{
		{removed: {Data: []byte("old")}},
		{added: {Data: []byte("new")}},
	})
	_, snapshots, _ := changes.ForSource(source)
	for _, tc := range []struct {
		name string
		side manifest.TreeSide
	}{
		{name: "head", side: manifest.TreeHead},
		{name: "base", side: manifest.TreeBase},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			facts := &solverFacts{
				store: stores[tc.side], changes: changes,
				context:     SourceContext{Side: tc.side, SideKnown: true},
				sources:     map[manifest.NamedResource]SourceFacts{source: {Paired: true}},
				occurrences: make(map[manifest.NamedResource]OccurrenceFacts),
			}
			calls := make(map[string][2]int)
			chartFacts := &chartAdmissionFacts{
				solverFacts: facts,
				read: func(_ context.Context, input *store.SourceArtifact, chart string) SourceReadPaths {
					chart = path.Clean(chart)
					side := manifest.TreeBase
					if input == snapshots[manifest.TreeHead] {
						side = manifest.TreeHead
					}
					counts := calls[chart]
					counts[side]++
					calls[chart] = counts
					switch {
					case chart == "file" && side == manifest.TreeBase:
						return SourceReadPaths{Files: []string{removed}}
					case chart == "subtree" && side == manifest.TreeHead:
						return SourceReadPaths{Roots: []string{"dependency"}}
					default:
						return SourceReadPaths{}
					}
				},
			}
			c := solverClosure(t, stores[tc.side], facts)
			c.facts = chartFacts
			c.context, c.evaluationContext = facts.context, t.Context()
			c.proposal.Request.Changes = changes

			for _, chart := range []string{"file", "subtree", "empty"} {
				consumer := &manifest.HelmRelease{Name: chart, Namespace: "apps"}
				id := consumer.Named()
				ref := manifest.Reference{
					NamedResource: source, Use: "artifact", ArtifactOnly: true, ChartPath: "./" + chart,
				}
				facts.occurrences[id] = OccurrenceFacts{
					Identity: id, Object: consumer, CatalogKnown: true, Refs: []manifest.Reference{ref},
				}
				want := affectedResult{changed: true, settled: true}
				assert.Equal(t, c.affectedContentReads(id, consumer, &manifest.DiscoveryRecord{}), want)
				ref.ChartPath = chart
				assert.Equal(t, c.reverseChanged(id, consumer, &ref), true)
				assert.Equal(t, calls[chart], [2]int{1, 1})
			}
		})
	}
	t.Run("empty delta", func(t *testing.T) {
		t.Parallel()
		files := fstest.MapFS{"chart/values.yaml": {Data: []byte("same")}}
		stores, source, changes := generatedReadSnapshots(t, [2]fstest.MapFS{files, files})
		facts := &solverFacts{
			store: stores[manifest.TreeHead], changes: changes,
			context: SourceContext{Side: manifest.TreeHead, SideKnown: true},
			sources: map[manifest.NamedResource]SourceFacts{source: {Paired: true}},
		}
		c := solverClosure(t, stores[manifest.TreeHead], facts)
		c.context, c.evaluationContext = facts.context, t.Context()
		c.proposal.preparation = new(Preparation)
		c.proposal.Request.Changes = changes
		c.facts = &chartAdmissionFacts{
			solverFacts: facts,
			read: func(context.Context, *store.SourceArtifact, string) SourceReadPaths {
				t.Fatal("empty delta must skip loader reads")
				return SourceReadPaths{}
			},
		}
		ref := manifest.Reference{NamedResource: source, Use: "artifact", ArtifactOnly: true, ChartPath: "chart"}
		_, comparison, generated := c.referenceRead(manifest.NamedResource{}, nil, &ref, func() []string {
			t.Fatal("empty delta must skip root collection")
			return nil
		})
		assert.Equal(t, generated, true)
		assert.Equal(t, comparison, change.Comparison{Known: true})

		comparison, generated = c.generatedRead(source, &SourceReadPaths{Roots: []string{"chart/../dependency"}})
		assert.Equal(t, generated, true)
		assert.Equal(t, comparison, change.Comparison{Known: true})
		assert.Equal(t, len(c.proposal.demands), 0)
	})
}

func TestAdmission_ChartReadsPreserveReferenceFiles(t *testing.T) {
	t.Parallel()
	source := manifest.BootstrapSourceID
	delta := detectChanges(t, []string{"file"}, nil)
	for _, tc := range []struct {
		name, content string
	}{
		{name: "mutable"},
		{name: "identified", content: "generation"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			input := &store.SourceArtifact{FS: fstest.MapFS{}, Content: tc.content}
			files := make([]string, 1, 4)
			files[0] = "chart/Chart.yaml"
			roots := make([]string, 1, 4)
			roots[0] = "chart/dependency"
			facts := &solverFacts{
				sources: map[manifest.NamedResource]SourceFacts{source: {
					Input: input, Snapshots: [2]*store.SourceArtifact{input.WithReads(new(store.ReadSet)), input},
					Delta: delta, Paired: true,
				}},
			}
			calls := 0
			c := solverClosure(t, store.New(), facts)
			c.context, c.evaluationContext = SourceContext{Side: manifest.TreeHead, SideKnown: true}, t.Context()
			c.facts = &chartAdmissionFacts{
				solverFacts: facts,
				read: func(context.Context, *store.SourceArtifact, string) SourceReadPaths {
					calls++
					return SourceReadPaths{Files: files, Roots: roots}
				},
			}
			ref := manifest.Reference{
				NamedResource: source, Use: "artifact", ArtifactOnly: true, ChartPath: "./chart",
				Files: []string{"./first.yaml"},
			}
			first := c.referenceReadPaths(manifest.NamedResource{}, nil, &ref, false)
			ref.ChartPath, ref.Files = "chart", []string{"second.yaml", "../invalid.yaml"}
			second := c.referenceReadPaths(manifest.NamedResource{}, nil, &ref, false)
			assert.Equal(t, calls, 1)
			assert.Diff(t, first, SourceReadPaths{
				Files: []string{"chart/Chart.yaml", "chart/Chart.yaml", "first.yaml"},
				Roots: []string{"chart/dependency", "chart/dependency"}, Handled: true, Complete: true,
			})
			assert.Diff(t, second, SourceReadPaths{
				Files: []string{"chart/Chart.yaml", "chart/Chart.yaml", "second.yaml"},
				Roots: []string{"chart/dependency", "chart/dependency"}, Handled: true, Complete: true,
			})
			assert.Diff(t, files[:cap(files)], []string{"chart/Chart.yaml", "", "", ""})
			assert.Diff(t, roots[:cap(roots)], []string{"chart/dependency", "", "", ""})
		})
	}
}

func TestAdmission_ChartReadsRetryOnSamePreparation(t *testing.T) {
	t.Parallel()
	const changedFile = "chart/values.yaml"
	source := manifest.BootstrapSourceID
	changes := detectChanges(t, []string{changedFile}, nil)
	st := store.New()
	consumer := &manifest.HelmRelease{Name: "consumer", Namespace: "apps"}
	consumer.HelmReleaseSpec.Chart = &helmv2.HelmChartTemplate{
		Spec: helmv2.HelmChartTemplateSpec{
			Chart: "./chart", SourceRef: &helmv2.CrossNamespaceObjectReference{
				Kind: source.Kind, Name: source.Name, Namespace: source.Namespace,
			},
		},
	}
	input := &store.SourceArtifact{LocalPath: t.TempDir()}
	st.SetArtifact(source, input)
	facts := &solverFacts{store: st, changes: changes, context: SourceContext{Root: input.LocalPath}}

	calls := 0
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	chartFacts := &chartAdmissionFacts{
		solverFacts: facts,
		read: func(readCtx context.Context, artifact *store.SourceArtifact, chart string) SourceReadPaths {
			assert.Equal(t, artifact.FS != nil, true)
			assert.Equal(t, chart, "chart")
			calls++
			if readCtx == ctx {
				cancel()
				return SourceReadPaths{Files: []string{"chart/partial.yaml"}}
			}
			return SourceReadPaths{Files: []string{changedFile}}
		},
	}
	session, err := New(st, chartFacts, Request{Changed: true})
	assert.NoError(t, err)
	var preparation *Preparation
	defer func() { preparation.Retire() }()
	request := PrepareRequest{
		Changes: changes, Generation: []store.Child{{Obj: consumer}},
		Preparation: &preparation,
	}

	proposal, err := session.prepareTest(t.Context(), request)
	assert.NoError(t, err)
	proposal.Retire()
	assert.Equal(t, calls, 0)

	st.SetArtifact(source, input.WithSourceView(fstest.MapFS{}))
	other := consumer.Clone()
	other.Name = "other"
	request.Generation = []store.Child{{Obj: consumer}, {Obj: other}}
	proposal, err = session.prepareTest(ctx, request)
	assert.Equal(t, err, context.Canceled)
	assert.Equal(t, proposal == nil, true)
	assert.Equal(t, calls, 2)

	request.Generation = []store.Child{{Obj: consumer}}
	for range 2 {
		facts.changes = detectChanges(t, []string{changedFile}, nil)
		request.Changes = facts.changes
		proposal, err = session.prepareTest(t.Context(), request)
		assert.NoError(t, err)
		assert.Diff(t, proposal.Selected, []manifest.NamedResource{consumer.Named()})
		proposal.Retire()
		assert.Equal(t, calls, 3)
	}
}

type chartAdmissionFacts struct {
	*solverFacts

	read  func(context.Context, *store.SourceArtifact, string) SourceReadPaths
	local func(context.Context, *SourceReadRequest) SourceReadPaths
	seen  []testReferenceRead
}

type testReferenceRead struct {
	chart  string
	source *store.SourceArtifact
	paths  SourceReadPaths
}

func (f *chartAdmissionFacts) ReadReference(ctx context.Context, req *SourceReadRequest) SourceReadPaths {
	if req.Input == nil || req.Input.FS == nil {
		return SourceReadPaths{}
	}
	chart := path.Clean(req.Reference.ChartPath)
	for i := range f.seen {
		entry := &f.seen[i]
		if entry.chart == chart && entry.source.SameMaterial(req.Input, store.ArtifactContent) {
			return entry.paths
		}
	}
	var paths SourceReadPaths
	switch {
	case f.local != nil:
		paths = f.local(ctx, req)
	case req.Reference.ChartPath != "":
		paths = f.read(ctx, req.Input, chart)
		paths.Handled = len(paths.Files)+len(paths.Roots) != 0
		paths.Complete = paths.Handled
	default:
		return paths
	}
	if ctx.Err() == nil {
		f.seen = append(f.seen, testReferenceRead{chart: chart, source: req.Input, paths: paths})
	}
	return paths
}

func generatedReadSnapshots(
	t *testing.T, files [2]fstest.MapFS,
) ([2]*store.Store, manifest.NamedResource, *change.Set) {
	t.Helper()
	generator := &manifest.RawObject{
		APIVersion: manifest.SourceExtensionsDomain + "/v1beta1",
		Kind:       manifest.KindArtifactGenerator, Name: "generator", Namespace: "apps",
	}
	artifact := generator.ExternalArtifact(metav1.ObjectMeta{Name: "output", Namespace: "apps"})
	source := artifact.Named()

	var stores [2]*store.Store
	for side := range stores {
		stores[side] = store.New()
		stores[side].AddObject(generator)
		stores[side].SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{FS: fstest.MapFS{}})
		stores[side].RecordEmitted(
			generator.Named(),
			&store.Emission{Complete: true, Children: []store.Child{{Obj: artifact}}},
			map[manifest.NamedResource]*store.SourceArtifact{
				source: {FS: files[side], Key: "apps/output"},
			},
		)
	}
	changes, err := change.Qualify(t.Context(), nil, change.SourcePair{Stores: stores}, manifest.WorkScope{})
	assert.NoError(t, err)
	return stores, source, changes
}
