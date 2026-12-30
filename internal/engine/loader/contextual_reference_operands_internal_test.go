package loader

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/home-operations/flate/internal/testutil"

	fluxmeta "github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	yaml "go.yaml.in/yaml/v4"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestSubstitutionResolution_ReferenceOperands(t *testing.T) {
	t.Parallel()
	owner := &manifest.Kustomization{Name: "owner", Namespace: "apps"}
	owner.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"ACTIVE": "true"}}
	st := store.New()
	st.AddObject(owner)
	l := New(st)
	l.Index.Records[owner.Named()] = manifest.DiscoveryRecord{Declaration: owner}
	producer := manifesttest.ExternalSecret("apps", "external", "${SECRET:-credentials}")
	assert.NoError(
		t,
		unstructured.SetNestedSlice(
			producer.Object,
			[]any{map[string]any{"secretKey": "${KEY:-token}", "remoteRef": map[string]any{"key": "remote"}}},
			"spec",
			"data",
		),
	)
	release := testutil.HelmRelease(
		"release",
		"apps",
		"./${CHART:-charts/app}",
		manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "${SOURCE:-repo}"},
	)
	release.Spec.ValuesFrom = []fluxmeta.ValuesReference{
		{Kind: "ConfigMap", Name: "${INPUT:-vars}", ValuesKey: "${KEY:-values.yaml}", Optional: true},
	}
	release.Spec.Interval.Duration = 0
	release.Spec.Chart.Spec.ValuesFiles = []string{"${FILE:-values.yaml}"}
	workload := manifesttest.KustomizationFrom(
		"apps",
		"workload",
		"./work",
		manifesttest.GitSource("${SOURCE_NS:-sources}", "repo"),
	)
	workload.Spec.Interval.Duration = time.Minute
	workload.Spec.Prune = true
	raw := manifesttest.Manifests(release, producer, workload)
	resolution := substitutionResolution{loader: l}
	for raw := range strings.SplitSeq(raw, "\n---\n") {
		var doc map[string]any
		assert.NoError(t, yaml.NewDecoder(strings.NewReader(raw)).Decode(&doc))
		child := new(
			documentReader,
		).prepareStreamObject(manifest.ParseDocOptions{}, &manifest.DocOccurrence{Document: doc})
		assert.NoError(t, child.outcome.Err)
		fact := new(occurrenceFacts).compactOccurrence(child.Obj, manifest.TemplateProjection{})
		projected, err := resolution.resolveOccurrence(
			t.Context(),
			&fact,
			&graphVisit{owner: owner.Named()},
			child.version,
		)
		assert.NoError(t, err)
		switch child.Obj.Named().Name {
		case "release":
			uses := []string{}
			view := occurrenceView(&projected)
			for ref := range view.References(manifest.ReferenceRelations) {
				uses = append(uses, ref.Use)
				switch ref.Use {
				case "source":
					assert.Equal(t, ref.Name, "repo")
					assert.Equal(t, ref.ChartPath, "./charts/app")
					assert.Diff(t, ref.Files, []string{"values.yaml"})
				case "valuesFrom":
					assert.Equal(t, ref.Name, "vars")
					assert.Equal(t, ref.Key, "values.yaml")
					assert.Equal(t, ref.Optional, true)
				}
			}
			assert.Equal(t, slices.Contains(uses, "source"), true)
			assert.Equal(t, slices.Contains(uses, "valuesFrom"), true)
			authoredView := occurrenceView(&fact)
			for ref := range authoredView.References(manifest.ReferenceRelations) {
				if ref.Use == "valuesFrom" {
					assert.Equal(t, ref.Name, "${INPUT:-vars}")
					assert.Equal(t, ref.Key, "${KEY:-values.yaml}")
				}
			}
		case "external":
			assert.Equal(t, projected.facts.targets[0].Name, "credentials")
			assert.Diff(t, projected.facts.targets[0].Keys, manifest.KeySet{Names: []string{"token"}, Complete: true})
			assert.Equal(t, fact.facts.targets[0].Name, "${SECRET:-credentials}")
			source, _, present := projected.SourcePath()
			assert.Equal(t, present, false)
			assert.Equal(t, source, manifest.NamedResource{})
		case "workload":
			source, _, present := projected.SourcePath()
			assert.Equal(t, present, true)
			assert.Equal(t, source.Namespace, "sources")
			assert.Equal(t, projected.facts.structural.SourceRef.Namespace, "sources")
			assert.Equal(t, fact.facts.structural.SourceRef.Namespace, "${SOURCE_NS:-sources}")
		}
	}
}
