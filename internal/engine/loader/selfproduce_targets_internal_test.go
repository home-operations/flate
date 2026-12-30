package loader

import (
	"cmp"
	"path/filepath"
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/depwait"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestSelfProduceBuilder_GeneratedApplication(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, namespace, path string
		compact, recorded     bool
	}{
		{name: "full object", namespace: "apps", path: "./work", recorded: true},
		{name: "projected sync", path: "./work", compact: true, recorded: true},
		{name: "no sync path", compact: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			testutil.WriteFile(t, root, "work/kustomization.yaml", manifesttest.Resources())
			st := store.New()
			admitForTest(st, root)
			l := New(st)
			l.SourceRoot, l.entryPath = root, filepath.Join(root, "work")
			l.ensureScopes()
			object := &manifest.RawObject{
				APIVersion: manifest.FluxOperatorDomain + "/v1", Kind: fluxopv1.FluxInstanceKind,
				Name: "installer", Namespace: tc.namespace,
				Spec: map[string]any{"sync": map[string]any{
					"kind": manifest.KindGitRepository, "url": "https://fixture.invalid/repo",
					"ref": "refs/heads/main", "path": tc.path,
				}},
			}
			id := object.Named()
			id.Namespace = "apps"
			source := manifest.NamedResource{
				Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "apps", Name: "apps",
			}
			admit, ok := st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
			assert.FatalIf(t, !ok, "missing bootstrap source")
			st.SetArtifact(source, admit)
			owner := testutil.KustomizationID("apps", "owner")
			child := parsedObject{Obj: object}
			if tc.compact {
				fact := new(occurrenceFacts).compactOccurrence(object, manifest.TemplateProjection{})
				child.fact, child.Obj = &fact, nil
			}
			builder := selfProduceBuilder{
				idx:       l.Index,
				store:     st,
				reader:    l.documents,
				locations: map[manifest.NamedResource]authoredOccurrence{},
			}
			recorder := productionRecorder{
				visit: graphVisit{
					file: filepath.Join(root, "installer.yaml"), owner: owner, source: manifest.BootstrapSourceID,
					graphContext: graphContext{namespace: id.Namespace},
				},
				coordinate: "installer.yaml",
			}
			recorder.record(&builder, l, &child, object.APIVersion)
			assert.NoError(t, recorder.projectionErr)
			_, indexed := l.Index.Lookup(id)
			assert.Equal(t, indexed, tc.recorded)
			entry := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "work", manifest.NamedResource{})
			record, _ := l.Index.Lookup(entry.Named())
			if !tc.recorded {
				assert.Equal(t, len(record.Productions), 0)
				return
			}
			assert.FatalIf(
				t,
				len(record.Productions) != 1,
				"got %d application productions, want 1",
				len(record.Productions),
			)
			assert.Equal(t, record.Productions[0].Owner, owner)
			assert.Equal(t, record.Productions[0].Declaration, id)
		})
	}
}

func TestUnownedProductionDeclaration_ProjectTargets(t *testing.T) {
	t.Parallel()
	bundle := manifest.NamedResource{
		Group: manifest.SourceDomain, Kind: manifest.KindExternalArtifact, Namespace: "projected", Name: "bundle",
	}
	dynamic := bundle
	dynamic.Name = "app-web"
	otherNamespace := dynamic
	otherNamespace.Namespace = "authored"
	for _, tc := range []struct {
		name       string
		spec       map[string]any
		candidates []manifest.NamedResource
		want       []manifest.ProducerTarget
	}{
		{name: "empty"},
		{
			name: "fixed",
			spec: map[string]any{"artifacts": []any{map[string]any{"name": "bundle"}}},
			want: []manifest.ProducerTarget{{NamedResource: bundle}},
		},
		{
			name: "candidate-dependent",
			spec: map[string]any{
				"pathPattern": "@repo/{app}",
				"artifacts": []any{
					map[string]any{"name": "bundle"},
					map[string]any{"name": "app-{app}"},
				},
			},
			candidates: []manifest.NamedResource{otherNamespace, dynamic},
			want:       []manifest.ProducerTarget{{NamedResource: dynamic}, {NamedResource: bundle}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			raw := &manifest.RawObject{
				APIVersion: manifest.SourceExtensionsDomain + "/v1beta1", Kind: manifest.KindArtifactGenerator,
				Name: "generator", Namespace: "authored", Spec: tc.spec,
			}
			occurrence := new(occurrenceFacts).compactOccurrence(raw, manifest.TemplateProjection{})
			occurrence.Identity.Namespace = bundle.Namespace
			record := manifest.DiscoveryRecord{Authored: raw.Named(), Path: "generator.yaml", File: "generator.yaml"}
			for _, mode := range []string{"live", "index-only"} {
				t.Run(mode, func(t *testing.T) {
					t.Parallel()
					l := New(store.New())
					l.documents.compact = mode == "index-only"
					if l.documents.compact {
						l.locations = map[manifest.NamedResource]authoredOccurrence{occurrence.Identity: occurrence}
					} else {
						l.Store.AddObject(raw.WithNamespace(occurrence.Identity.Namespace))
					}
					declaration, include := l.unownedProductionDeclaration(occurrence.Identity, &record)
					assert.Equal(t, include, true)
					assert.Equal(t, declaration.identity, occurrence.Identity)
					assert.Equal(t, declaration.authored, raw.Named())
					assert.Equal(t, declaration.needsCandidates, len(tc.candidates) != 0)
					assert.Diff(t, declaration.producerTargets(tc.candidates), tc.want)
					if declaration.needsCandidates {
						assert.Equal(t, declaration.obj.Named(), occurrence.Identity)
					}
					assert.Equal(t, raw.Namespace, "authored")
				})
			}
		})
	}
}

func TestSelfProduceBuilder_SubstitutedTargets(t *testing.T) {
	t.Parallel()
	readableParent := &kustomizev1.PostBuild{Substitute: map[string]string{"SETTINGS": "settings"}}
	unreadableParent := &kustomizev1.PostBuild{SubstituteFrom: []kustomizev1.SubstituteReference{
		{Kind: manifest.KindSecret, Name: "parent-settings"},
	}}
	for _, tc := range []substitutedTargetCase{
		{name: "inline", inline: true, known: true},
		{name: "readable ConfigMap", input: manifest.KindConfigMap, readable: true, known: true},
		{name: "readable Secret", input: manifest.KindSecret, readable: true, known: true},
		{name: "inherited reference", input: manifest.KindConfigMap, readable: true, known: true, parent: readableParent},
		{name: "unknown", input: manifest.KindConfigMap},
		{name: "unknown with default", input: manifest.KindSecret, target: "${BUCKET:-shared}"},
		{name: "inline over unknown", input: manifest.KindSecret, inline: true, known: true},
		{
			name: "inline over unresolved name", input: manifest.KindConfigMap, inline: true, known: true,
			parent: unreadableParent,
		},
		{
			name: "inline over readable input", input: manifest.KindConfigMap, inline: true, readable: true, known: true,
			inputValue: "other",
		},
		{
			name: "partially known target", input: manifest.KindConfigMap, inline: true, parent: unreadableParent,
			target: "${BUCKET}-${SUFFIX}", declaration: "declared", otherTargetSuffix: "-known",
		},
		{name: "literal declaration", inline: true, declaration: "declared", known: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testSubstitutedTargetCase(t, &tc)
		})
	}
}

func TestSelfProduceBuilder_SubstitutionExclusions(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, field, target string
		known               bool
	}{
		{name: "enabled", target: "${BUCKET}", known: true},
		{name: "enabled literal target", target: "shared", known: true},
		{name: "annotation", field: "annotations", target: "${BUCKET}"},
		{name: "label", field: "labels", target: "${BUCKET}"},
		{name: "annotation literal target", field: "annotations", target: "shared", known: true},
		{name: "label literal target", field: "labels", target: "shared", known: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			l := New(st)
			l.Options.Missing = depwait.NewMissingPolicy(nil)
			owner := &manifest.Kustomization{Name: "producer", Namespace: "apps"}
			owner.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"BUCKET": "shared"}}
			st.AddObject(owner)
			l.Index.Records[owner.Named()] = manifest.DiscoveryRecord{Declaration: owner}
			external := manifesttest.ExternalSecret("", "${BUCKET}", tc.target)
			if tc.field != "" {
				assert.NoError(
					t,
					unstructured.SetNestedStringMap(
						external.Object,
						map[string]string{manifest.SubstituteAnnotationKey: kustomizev1.DisabledValue},
						"metadata",
						tc.field,
					),
				)
			}
			occurrence := manifest.DocOccurrence{Document: external.Object}
			reader := documentReader{}
			child := reader.prepareStreamObject(manifest.ParseDocOptions{}, &occurrence)
			assert.NoError(t, child.outcome.Err)
			builder := selfProduceBuilder{idx: l.Index, store: st}
			recorder := productionRecorder{visit: graphVisit{
				owner: owner.Named(), source: manifest.BootstrapSourceID,
				graphContext: graphContext{namespace: "apps"},
			}}
			recorder.record(&builder, l, &child, "v1")
			assert.NoError(t, builder.finalizeTargets(t.Context(), l, nil))
			target := manifest.NamedResource{Kind: manifest.KindSecret, Namespace: "apps", Name: "shared"}
			record, _ := l.Index.Lookup(target)
			assert.Equal(t, len(record.Productions) != 0, tc.known)
			for _, production := range record.Productions {
				assert.Equal(t, production.Owner, owner.Named())
				if tc.field != "" {
					assert.Equal(t, production.Declaration, manifest.NamedResource{})
				} else {
					assert.Equal(t, production.Declaration.Name, "shared")
					assert.Equal(t, production.Declaration.Namespace, "apps")
				}
			}
		})
	}
}

type substitutedTargetCase struct {
	name, input, declaration string
	target, inputValue       string
	otherTargetSuffix        string
	inline, readable, known  bool
	parent                   *kustomizev1.PostBuild
}

func testSubstitutedTargetCase(t *testing.T, tc *substitutedTargetCase) {
	t.Helper()
	st := store.New()
	l := New(st)
	l.Options.Missing = depwait.NewMissingPolicy(nil)
	owner := &manifest.Kustomization{Name: "producer", Namespace: "apps"}
	owner.PostBuild = &kustomizev1.PostBuild{}
	if tc.inline {
		owner.PostBuild.Substitute = map[string]string{"BUCKET": "shared"}
	}
	if tc.input != "" {
		owner.PostBuild.SubstituteFrom = []kustomizev1.SubstituteReference{{Kind: tc.input, Name: "settings"}}
	}
	var parent manifest.NamedResource
	if tc.parent != nil {
		root := &manifest.Kustomization{Name: "root", Namespace: "apps"}
		root.PostBuild = tc.parent
		st.AddObject(root)
		l.Index.Records[root.Named()] = manifest.DiscoveryRecord{Declaration: root}
		parent = root.Named()
		owner.PostBuild.SubstituteFrom[0].Name = "${SETTINGS}"
	}
	if tc.readable {
		id := manifest.NamedResource{Kind: tc.input, Namespace: "apps", Name: "settings"}
		inputValue := cmp.Or(tc.inputValue, "shared")
		if tc.input == manifest.KindSecret {
			st.AddObject(
				&manifest.Secret{
					Name:       id.Name,
					Namespace:  id.Namespace,
					Data:       nil,
					StringData: map[string]any{"BUCKET": inputValue},
				},
			)
		} else {
			st.AddObject(
				&manifest.ConfigMap{Name: id.Name, Namespace: id.Namespace, Data: map[string]any{"BUCKET": inputValue}},
			)
		}
	}
	name := cmp.Or(tc.target, "${BUCKET}")
	declaration := name
	if tc.declaration != "" {
		declaration = tc.declaration
	}
	external := &manifest.RawObject{
		APIVersion: "external-secrets.io/v1", Kind: "ExternalSecret", Name: declaration,
		Spec: map[string]any{"target": map[string]any{"name": name}},
	}
	unused := owner.Clone()
	unused.Name, unused.TargetNamespace = "unused", "apps"
	unused.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"BUCKET": "unused", "SUFFIX": "known"}}
	other := owner.Clone()
	other.Name, other.TargetNamespace = "other-namespace", "other"
	other.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"BUCKET": "shared", "SUFFIX": "known"}}
	owner.TargetNamespace = "apps"
	builder := selfProduceBuilder{idx: l.Index, store: st}
	for _, producer := range []*manifest.Kustomization{owner, unused, other} {
		st.AddObject(producer)
		l.Index.Records[producer.Named()] = manifest.DiscoveryRecord{Declaration: producer}
		if producer == owner {
			record := l.Index.Records[producer.Named()]
			record.Parent = parent
			l.Index.Records[producer.Named()] = record
		}
		occurrence := new(occurrenceFacts).compactOccurrence(external, manifest.TemplateProjection{})
		targets := producerDeclaration{
			fact: &occurrence, authored: external.Named(),
			identity: manifest.Resolve(external.Named(), producer.TargetNamespace, ""),
			visit: graphVisit{
				owner:        producer.Named(),
				source:       manifest.BootstrapSourceID,
				coordinate:   "component/external.yaml",
				graphContext: graphContext{namespace: producer.TargetNamespace},
			},
		}
		targets.project(false)
		builder.recordProducer(&targets, nil)
	}
	assert.NoError(t, builder.finalizeTargets(t.Context(), l, nil))
	if tc.parent != nil {
		assert.Equal(t, owner.PostBuild.SubstituteFrom[0].Name, "${SETTINGS}")
	}
	for id := range l.Index.Records {
		assert.Equal(t, manifest.HasEnvsubstReference(id.Name), false)
		assert.Equal(t, id.Name != "", true)
		productions := l.Index.Records[id].Productions
		for i := range productions {
			production := &productions[i]
			assert.FatalIf(t, id.Kind == manifest.KindSecret && !tc.known && production.Owner == owner.Named(),
				"unexpected producer %s for %s", production.Owner, id)
		}
	}
	target := manifest.NamedResource{Kind: manifest.KindSecret, Namespace: "apps", Name: "shared"}
	record, _ := l.Index.Lookup(target)
	assert.FatalIf(t, slices.ContainsFunc(record.Productions, func(p manifest.Production) bool {
		return p.Owner == owner.Named()
	}) != tc.known, "%s: expected producer %s present=%t, got %+v", target, owner.Named(), tc.known, record.Productions)
	assert.FatalIf(t, len(record.Productions) > 1, "target %s has productions %+v", target, record.Productions)
	for i := range record.Productions {
		production := &record.Productions[i]
		assert.Equal(t, production.Owner, owner.Named())
		assert.Equal(t, production.Source, manifest.BootstrapSourceID)
		assert.Equal(t, production.Declaration.Namespace, "apps")
		assert.Equal(t, manifest.HasEnvsubstReference(production.Declaration.Name), false)
	}
	for _, expected := range []struct{ namespace, name, owner string }{
		{"apps", "unused", "unused"}, {"other", "shared", "other-namespace"},
	} {
		target.Namespace, target.Name = expected.namespace, expected.name+tc.otherTargetSuffix
		record, _ = l.Index.Lookup(target)
		assert.FatalIf(
			t,
			len(record.Productions) != 1,
			"target %s has productions %+v",
			target,
			record.Productions,
		)
		assert.Equal(t, record.Productions[0].Owner.Name, expected.owner)
	}
}
