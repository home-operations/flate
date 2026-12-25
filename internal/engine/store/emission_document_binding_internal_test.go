package store

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"testing/fstest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestGetEmission_CompleteFingerprint(t *testing.T) {
	t.Parallel()
	for _, complete := range []bool{false, true} {
		t.Run(fmt.Sprintf("complete=%t", complete), func(t *testing.T) {
			t.Parallel()
			s := New()
			owner := &manifest.Kustomization{Name: "producer", Namespace: "apps"}
			s.AddObject(owner)
			_, _, next := s.GetEmission(owner.Named())
			next.Complete, next.Fingerprint = true, "same"
			s.RecordEmitted(owner.Named(), &next, nil)
			sh := s.shardFor(owner.Named())
			sh.mu.Lock()
			accepted := *sh.slots[owner.Named()].current.Load()
			accepted.Complete = complete
			sh.slots[owner.Named()].current.Store(&accepted)
			sh.mu.Unlock()
			_, _, attempt := s.GetEmission(owner.Named())
			defer attempt.Finish()
			want := ""
			if complete {
				want = "same"
			}
			output, replayable := attempt.Replay("same")
			assert.Equal(t, replayable, complete)
			assert.Equal(t, output.Fingerprint, want)
			assert.Equal(t, attempt.Complete, false)
		})
	}
}

func TestGetEmission_SelectedBinding(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{manifest.KindGitRepository, manifest.KindHelmRepository} {
		t.Run("template/"+kind, func(t *testing.T) {
			t.Parallel()
			s := New()
			parsed, err := manifest.ParseDoc(
				manifesttest.Document(
					&helmv2.HelmRelease{
						Name:      "consumer",
						Namespace: "apps",
						Spec: helmv2.HelmReleaseSpec{
							Chart: &helmv2.HelmChartTemplate{
								Spec: helmv2.HelmChartTemplateSpec{
									Chart:     "app",
									SourceRef: &helmv2.CrossNamespaceObjectReference{Kind: kind, Name: "backing"},
								},
							},
						},
					},
				),
				manifest.ParseDocOptions{},
			)
			assert.NoError(t, err)
			s.AddObject(parsed.Object, parsed.Document)
			refs := slices.Collect(manifest.References(parsed.Object, manifest.ReferenceRelations))
			chart, backing := refs[0].NamedResource, refs[1].NamedResource
			input := &SourceArtifact{Key: "backing"}
			s.SetArtifact(backing, input)
			if kind == manifest.KindHelmRepository {
				child, parseErr := manifest.ParseDoc(
					manifesttest.Document(
						&sourcev1.HelmChart{
							Name:      chart.Name,
							Namespace: chart.Namespace,
							Spec: sourcev1.HelmChartSpec{
								Chart:     "app",
								SourceRef: sourcev1.LocalHelmChartSourceReference{Kind: kind, Name: "backing"},
							},
						},
					),
					manifest.ParseDocOptions{},
				)
				assert.NoError(t, parseErr)
				s.RecordEmitted(
					parsed.Object.Named(),
					&Emission{Children: []Child{{Obj: child.Object, Doc: child.Document}}},
					nil,
				)
				s.SetArtifact(chart, &SourceArtifact{Key: "own output"})
			}
			_, _, attempt := s.GetEmission(parsed.Object.Named())
			defer attempt.Finish()
			assert.Equal(t, attempt.binding.source == chart, false)
			if kind == manifest.KindGitRepository {
				assert.Equal(t, attempt.binding.source, backing)
				assert.Equal(t, attempt.binding.artifact, input)
			}
		})
	}

	for _, use := range []string{"chart", "artifact"} {
		t.Run(use, func(t *testing.T) {
			t.Parallel()
			s := New()
			source := manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindOCIRepository,
				Name:      "first",
				Namespace: "apps",
			}
			var obj manifest.BaseManifest = &manifest.HelmRelease{
				Name: "consumer", Namespace: "apps",
				ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: source.Kind, Name: source.Name},
			}
			if use == "artifact" {
				obj = &manifest.RawObject{
					APIVersion: watcherv1.GroupVersion.String(), Kind: watcherv1.ArtifactGeneratorKind,
					Name: "consumer", Namespace: "apps",
					Spec: map[string]any{"sources": []any{
						map[string]any{"kind": source.Kind, "name": source.Name},
						map[string]any{"kind": source.Kind, "name": "second"},
					}},
				}
			}
			first, second := &SourceArtifact{Key: "first"}, &SourceArtifact{Key: "second"}
			s.SetArtifact(source, first)
			other := source
			other.Name = "second"
			s.SetArtifact(other, second)
			s.AddObject(obj)
			var reads ReadSet
			reads.Init(s, obj.Named(), nil)
			defer reads.Retire()
			_, _, attempt := reads.GetEmission(obj.Named())
			defer attempt.Finish()
			assert.Equal(t, attempt.binding.source, source)
			assert.Equal(t, attempt.binding.artifact, first)
			attempt.Children, attempt.Complete = []Child{emissionChild("partial", "first")}, true
			s.RecordEmitted(obj.Named(), &attempt, nil)
			var partialReads ReadSet
			partialReads.Init(s, obj.Named(), nil)
			defer partialReads.Retire()
			_, _, partial := partialReads.GetEmission(obj.Named())
			defer partial.Finish()
			partial.Complete = false
			s.RecordEmitted(obj.Named(), &partial, nil)
			replacement := &SourceArtifact{Key: "replacement"}
			s.SetArtifact(source, replacement)
			_, _, rebound := s.GetEmission(obj.Named())
			defer rebound.Finish()
			assert.Equal(t, rebound.binding.source, source)
			assert.Equal(t, rebound.binding.artifact, replacement)
			assert.Equal(t, len(rebound.Children), 0)
		})
	}

	for _, tc := range []struct {
		name        string
		replacement string
		equal       bool
	}{
		{"shared wrapper", "wrapper", true},
		{"independent mutable", "independent", false},
		{"metadata only", "metadata", true},
		{"different source ID", "source", false},
		{"absent source", "absent", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := New()
			source := manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindOCIRepository,
				Name:      "source",
				Namespace: "apps",
			}
			owner := &manifest.HelmRelease{
				Name:      "owner",
				Namespace: "apps",
				ChartRef:  &helmv2.CrossNamespaceSourceReference{Kind: source.Kind, Name: source.Name},
			}
			st.AddObject(owner)
			first := &SourceArtifact{FS: fstest.MapFS{}}
			binding := sourceBinding{source: source, artifact: first}
			st.SetArtifact(binding.source, first)
			_, _, initial := st.GetEmission(owner.Named())
			defer initial.Finish()
			initial.Fingerprint, initial.Complete = "render", true
			st.RecordEmitted(owner.Named(), &initial, nil)
			next := first.WithReads(&ReadSet{})
			switch tc.replacement {
			case "independent":
				replacement := *first
				next = &replacement
			case "metadata":
				next.Revision = "next"
				next.Metadata = map[string]string{"org.opencontainers.image.revision": "next"}
			case "source":
				binding.source.Name = "other"
				replacement := owner.Clone()
				replacement.ChartRef.Name = binding.source.Name
				st.AddObject(replacement)
			case "absent":
				next = nil
			}
			st.SetArtifact(binding.source, next)
			_, _, current := st.GetEmission(owner.Named())
			defer current.Finish()
			assert.Equal(t, initial.binding.equal(&current.binding), tc.equal)
			assert.Equal(t, current.binding.source, binding.source)
			assert.Equal(t, current.binding.artifact, next)
		})
	}

	s := New()
	parent := ownerID("parent")
	s.AddObject(&manifest.Kustomization{Name: parent.Name, Namespace: parent.Namespace})
	obj := &manifest.RawObject{
		APIVersion: watcherv1.GroupVersion.String(),
		Kind:       watcherv1.ArtifactGeneratorKind,
		Name:       "generator",
		Namespace:  "apps",
	}
	child := Child{
		Obj: obj,
		Doc: manifesttest.Document(&metav1.PartialObjectMetadata{APIVersion: obj.APIVersion, Kind: obj.Kind}),
	}
	first := sourceBinding{
		source:   manifest.NamedResource{Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Name: "first"},
		artifact: &SourceArtifact{Key: "first"},
	}
	second := sourceBinding{
		source: manifest.NamedResource{
			Group: manifest.SourceDomain,
			Kind:  manifest.KindGitRepository,
			Name:  "second",
		},
		artifact: &SourceArtifact{Key: "second"},
	}
	s.RecordEmitted(parent, &Emission{Children: []Child{child}, Complete: true, binding: first}, nil)
	_, _, attempt := s.GetEmission(obj.Named())
	t.Cleanup(attempt.Finish)
	attempt.Fingerprint, attempt.Complete = "success", true
	s.RecordEmitted(obj.Named(), &attempt, nil)
	accepted := s.GetArtifact(obj.Named(), ArtifactContent)
	assert.FatalIf(t, accepted == nil, "%s", "fresh inventory unavailable")
	s.RecordEmitted(
		parent,
		&Emission{Children: []Child{child}, Complete: true, binding: first, Fingerprint: "changed"},
		nil,
	)
	_, doc, equivalent := s.GetEmission(obj.Named())
	t.Cleanup(equivalent.Finish)
	assert.FatalIf(t, equivalent.inputHead.binding != first || !manifest.ValueEqual(doc, child.Doc) ||
		func() bool { output, ok := equivalent.Replay("success"); return !ok || output.Fingerprint != "success" }() ||
		s.GetArtifact(
			obj.Named(),
			ArtifactContent,
		) != accepted, "%s", "equivalent declaration storage invalidated accepted work")
	s.RecordEmitted(parent, &Emission{Children: []Child{child}, Complete: true, binding: second}, nil)
	_, doc, rebound := s.GetEmission(obj.Named())
	t.Cleanup(rebound.Finish)
	assert.FatalIf(
		t,
		rebound.inputHead.binding != second || !manifest.ValueEqual(doc, child.Doc) || rebound.Fingerprint != "" ||
			s.GetArtifact(
				obj.Named(),
				ArtifactContent,
			) != nil,
		"%s",
		"selected document and binding did not invalidate old replay together",
	)
}

func TestRecordEmitted_AbsentArtifactPublication(t *testing.T) {
	t.Parallel()
	for _, rebound := range []bool{false, true} {
		t.Run(fmt.Sprintf("rebound=%t", rebound), func(t *testing.T) {
			t.Parallel()
			st := New()
			parent := &manifest.Kustomization{Name: "parent", Namespace: "apps"}
			owner := &manifest.RawObject{
				APIVersion: "example.test/v1",
				Kind:       "Producer",
				Name:       "owner",
				Namespace:  "apps",
			}
			st.AddObject(parent)
			binding := sourceBinding{source: manifest.BootstrapSourceID, artifact: &SourceArtifact{Key: "first"}}
			st.RecordEmitted(
				parent.Named(),
				&Emission{Children: []Child{{Obj: owner}}, Complete: true, binding: binding},
				nil,
			)
			publish := func() {
				var reads ReadSet
				reads.Init(st, owner.Named(), nil)
				_, _, next := reads.GetEmission(owner.Named())
				defer next.Finish()
				next.Complete, next.Fingerprint = true, "same"
				st.RecordEmitted(owner.Named(), &next, nil)
			}
			if rebound {
				publish()
				binding.artifact = &SourceArtifact{Key: "second"}
				st.RecordEmitted(
					parent.Named(),
					&Emission{Children: []Child{{Obj: owner}}, Complete: true, binding: binding},
					nil,
				)
			}
			var pending ReadSet
			pending.Init(st, ownerID("consumer"), nil)
			defer pending.Retire()
			captured, published := make(chan struct{}), make(chan struct{})
			tasks := task.NewBounded(2)
			tasks.Go(t.Context(), "read", func(context.Context) {
				assert.Equal(t, pending.GetArtifact(owner.Named(), ArtifactContent), Artifact(nil))
				assert.Equal(t, pending.Valid(), true)
				close(captured)
				tasks.YieldSlot(func() { <-published })
			})
			tasks.Go(t.Context(), "publish", func(context.Context) {
				tasks.YieldSlot(func() { <-captured })
				publish()
				close(published)
			})
			tasks.BlockTillDone()
			assert.Equal(t, tasks.Failures(), int64(0))
			assert.Equal(t, pending.Valid(), false)
			assert.Equal(t, slices.Contains(slices.Collect(st.Sweep()), pending.ID()), true)
			assert.Equal(t, pending.Valid(), false)
			assert.Equal(t, pending.GetArtifact(owner.Named(), ArtifactContent), Artifact(nil))
			var fresh ReadSet
			fresh.Init(st, ownerID("fresh"), nil)
			defer fresh.Retire()
			accepted, ok := fresh.GetArtifact(owner.Named(), ArtifactContent).(*Emission)
			assert.FatalIf(t, !ok, "%s", "fresh execution lacks accepted output")
			assert.Equal(t, accepted.Complete && accepted.OutputReads.Valid() && fresh.Valid(), true)
		})
	}
}

func TestGetEmission_AuthoritativeDocument(t *testing.T) {
	t.Parallel()

	s := New()
	raw := &manifest.RawObject{
		APIVersion: watcherv1.GroupVersion.String(),
		Kind:       watcherv1.ArtifactGeneratorKind,
		Name:       "generator",
		Namespace:  "apps",
		Spec:       map[string]any{"value": "first"},
	}
	doc := map[string]any{"metadata": map[string]any{"uid": "authored"}, "spec": raw.Spec}
	added := 0
	defer s.AddListener(EventObjectAdded, func(id manifest.NamedResource, _ any) {
		if id == raw.Named() {
			added++
		}
	}, false)()
	s.AddObject(raw, doc)
	assert.FatalIf(t, added != 1, "initial admission events = %d, want 1", added)
	equal := *raw
	equal.Spec = manifest.DeepCopyMap(raw.Spec)
	s.AddObject(&equal)
	assert.FatalIf(t, added != 1, "equal object-only admission events = %d, want 1", added)
	_, retained, attempt := s.GetEmission(raw.Named())
	attempt.Finish()
	assert.FatalIf(t, !manifest.ValueEqual(retained, doc), "%s", "equal object-only admission discarded document")
	changed := *raw
	changed.Spec = manifest.DeepCopyMap(raw.Spec)
	changed.Spec["value"] = "second"
	s.AddObject(&changed)
	assert.FatalIf(t, added != 2, "changed object-only admission events = %d, want 2", added)
	_, retained, attempt = s.GetEmission(raw.Named())
	attempt.Finish()
	assert.FatalIf(t, retained != nil, "%s", "changed object-only admission retained stale authority")
	replacement := map[string]any{"metadata": map[string]any{"uid": "replacement"}}
	var captured ReadSet
	captured.Init(s, ownerID("document-reader"), nil)
	captured.GetObject(raw.Named())
	s.AddObject(&changed, replacement)
	assert.FatalIf(
		t,
		captured.Valid(),
		"%s",
		"meaningful document-only replacement kept the captured generator valid",
	)
	captured.Retire()
	assert.FatalIf(t, added != 3, "replacement document admission events = %d, want 3", added)
	_, retained, attempt = s.GetEmission(raw.Named())
	attempt.Finish()
	assert.FatalIf(
		t,
		!manifest.ValueEqual(retained, replacement),
		"%s",
		"explicit document did not replace equal object's authority",
	)
	s.AddObject(&changed, replacement)
	assert.FatalIf(t, added != 3, "equal document admission events = %d, want 3", added)
	_, _, completed := s.GetEmission(raw.Named())
	defer completed.Finish()
	completed.Complete = true
	s.RecordEmitted(raw.Named(), &completed, nil)
	assert.FatalIf(
		t,
		s.GetArtifact(raw.Named(), ArtifactContent) == nil,
		"%s",
		"completed document input is unavailable",
	)
	s.AddObject(&changed, doc)
	assert.FatalIf(
		t,
		s.GetArtifact(raw.Named(), ArtifactContent) != nil,
		"%s",
		"changed document retained completed work for the same object pointer",
	)
}

func TestRecordEmitted_TypedChildLabelChange(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, key string
		changed   bool
		docOnly   bool
	}{
		{name: "ownership", key: manifest.FluxKustomizeDomain + "/name"},
		{name: "ordinary", key: "app", changed: true},
		{name: "ownership document label", key: manifest.FluxKustomizeDomain + "/name", docOnly: true},
		{name: "ordinary document label", key: "app", changed: true, docOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := New()
			owner := &manifest.Kustomization{Name: "producer", Namespace: "apps"}
			child := &manifest.Kustomization{Name: "child", Namespace: "apps"}
			id := child.Named()
			apiVersion := kustomizev1.GroupVersion.String()
			var generator *manifest.RawObject
			if tc.docOnly {
				apiVersion = watcherv1.GroupVersion.String()
				generator = &manifest.RawObject{
					APIVersion: apiVersion, Kind: manifest.KindArtifactGenerator,
					Name: child.Name, Namespace: child.Namespace,
				}
				id = generator.Named()
			}
			s.AddObject(owner)
			publish := func(value string) *Emission {
				metadata := &metav1.PartialObjectMetadata{
					APIVersion: apiVersion,
					Kind:       id.Kind,
					Name:       id.Name,
					Namespace:  id.Namespace,
					Labels:     map[string]string{tc.key: value},
				}
				var object manifest.BaseManifest
				if generator != nil {
					object = generator
					metadata.UID = "generator-uid"
					metadata.Annotations = map[string]string{manifest.SourceExtensionsDomain + "/reconcile": "enabled"}
				} else {
					typed := child.Clone()
					typed.Labels = map[string]string{tc.key: value}
					object = typed
				}
				doc := manifesttest.Document(metadata)
				accept(t, s, owner.Named(), &Emission{Children: []Child{{Obj: object, Doc: doc}}, Complete: true})
				_, accepted, _ := snapshotEmission(s.shardFor(owner.Named()), owner.Named())
				assert.FatalIf(t, accepted == nil, "%s", "missing accepted emission")
				return accepted
			}
			initial := publish("first")
			var reads ReadSet
			reads.Init(s, ownerID("reader"), nil)
			defer reads.Retire()
			assert.FatalIf(t, reads.GetObject(id) == nil, "%s", "missing initial child")
			events := 0
			defer s.AddListener(EventObjectAdded, func(added manifest.NamedResource, _ any) {
				if added == id {
					events++
				}
			}, false)()

			replacement := publish("second")
			if tc.docOnly {
				assert.Equal(t, replacement.entries[0].objectChanged, false)
				assert.Equal(t, replacement.entries[0].changed, tc.changed)
			}
			assert.Equal(t, sameMembership(initial, replacement), !tc.changed)
			assert.Equal(t, reads.Valid(), !tc.changed)
			wantEvents := 0
			if tc.changed {
				wantEvents = 1
			}
			assert.Equal(t, events, wantEvents)
		})
	}
}
