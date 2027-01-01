package loader

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"testing/fstest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/assert"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"

	"sigs.k8s.io/kustomize/api/resource"
)

func TestDecodeFileObjects_ExpansionCoordinates(t *testing.T) {
	t.Parallel()
	same := &corev1.ConfigMap{
		APIVersion: corev1.SchemeGroupVersion.String(),
		Kind:       manifest.KindConfigMap,
		Name:       "same",
	}
	input := "{}\n---\n" + manifesttest.YAML(
		manifesttest.List(
			same,
			&corev1.ConfigMapList{Items: []corev1.ConfigMap{*same, *same}},
			&corev1.Secret{Name: "last"},
		),
	)
	decoded, err := manifest.DecodeDocs(strings.NewReader(input), manifest.IncidentalDocuments)
	assert.FatalIf(t, err != nil || len(decoded) != 1, "decode = %v, %v", decoded, err)
	root := t.TempDir()
	reader := documentReader{compact: true}
	reader.setSources(
		map[string]*store.SourceArtifact{
			root: {LocalPath: root, FS: fstest.MapFS{"input.yaml": {Data: []byte(input)}}},
		},
	)
	var expanded []parsedObject
	err = reader.decodeFileObjects(t.Context(),
		filepath.Join(root, "input.yaml"),
		manifest.ParseDocOptions{},
		func(child parsedObject) { expanded = append(expanded, child) },
	)
	assert.NoError(t, err)
	data, err := json.Marshal(decoded[0].Document)
	assert.NoError(t, err)
	want, err := resource.NewFactory(nil).RNodesFromBytes(data)
	assert.NoError(t, err)
	assert.FatalIf(
		t,
		len(expanded) != len(want) || len(expanded) != 4,
		"leaf count = %d, want %d",
		len(expanded),
		len(want),
	)
	for i, got := range expanded {
		doc, err := want[i].Map()
		assert.NoError(t, err)
		assert.FatalIf(
			t,
			got.outcome.Ordinal != 1 || got.item != i || !reflect.DeepEqual(got.outcome.Document, doc),
			"leaf %d = %+v, want ordinal 1 and upstream map %v",
			i,
			got,
			doc,
		)
	}
}

func TestExpandDocuments_CollectionPolicy(t *testing.T) {
	t.Parallel()
	malformed := manifesttest.Document(manifesttest.List())
	malformed["items"] = "invalid"
	for _, tt := range []struct {
		name    string
		doc     map[string]any
		count   int
		failure bool
	}{
		{name: "bare", doc: map[string]any{"kind": "ConfigMap", "data": map[string]any{"key": "value"}}, count: 1},
		{name: "absent items", doc: map[string]any{"kind": "FooList"}, count: 1},
		{name: "null", doc: manifesttest.Document(&corev1.List{Items: nil})},
		{name: "empty", doc: manifesttest.Document(manifesttest.List())},
		{name: "malformed", doc: malformed, failure: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, _, err := expandDocuments(manifest.DocOccurrence{Document: tt.doc, Ordinal: 7}, nil)
			if tt.failure {
				assert.FatalIf(t, !errors.Is(err, manifest.ErrInput), "error = %v, want ErrInput", err)
				return
			}
			assert.FatalIf(t, err != nil || len(got) != tt.count, "Expand = %v, %v", got, err)
			if len(got) == 1 && got[0].Ordinal != 7 {
				t.Fatalf("coordinates changed: %+v", got[0])
			}
		})
	}
}

func TestOccurrenceObject_CompleteFileCollectionCoordinate(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	file := filepath.Join(root, "input.yaml")
	reader := documentReader{compact: true, cache: map[string]document{}}
	reader.setSources(map[string]*store.SourceArtifact{
		root: {
			LocalPath: root,
			FS: fstest.MapFS{
				"input.yaml": {
					Data: []byte(
						"{}\n---\n" + manifesttest.Manifests(
							manifesttest.List(
								manifesttest.ConfigMap("apps", "same", map[string]string{"VALUE": "first"}),
								manifesttest.ConfigMap("apps", "same", map[string]string{"VALUE": "second"}),
								&fluxopv1.FluxInstance{Name: "cluster", Namespace: "flux-system"},
							),
							manifesttest.ConfigMap("apps", "last", nil),
						),
					),
				},
			},
		},
	})
	complete, err := reader.fileObjects(t.Context(), file, manifest.ParseDocOptions{})
	assert.NoError(t, err)
	assert.Equal(t, len(complete), 4)
	reader.coordinate = &occurrenceID{Document: 1, item: 1}
	children, err := reader.parseFile(t.Context(), file, manifest.ParseDocOptions{})
	assert.NoError(t, err)
	assert.FatalIf(t, len(children) != 1, "exact children=%d, want 1", len(children))
	assert.Equal(t, children[0].Obj.(*manifest.ConfigMap).Data["VALUE"], "second")
	children[0].Obj = nil
	reader.coordinate = &occurrenceID{Document: 1, item: 2}
	children, err = reader.parseFile(t.Context(), file, manifest.ParseDocOptions{})
	assert.NoError(t, err)
	assert.FatalIf(t, len(children) != 1, "exact children=%d, want 1", len(children))
	assert.Equal(t, children[0].Obj.Named(), manifest.NamedResource{
		Group: fluxopv1.GroupVersion.Group, Kind: fluxopv1.FluxInstanceKind, Namespace: "flux-system", Name: "cluster",
	})
	reader.coordinate = &occurrenceID{Document: 1, item: 3}
	children, err = reader.parseFile(t.Context(), file, manifest.ParseDocOptions{})
	assert.NoError(t, err)
	assert.Equal(t, len(children), 0)
	reader.coordinate = &occurrenceID{Document: 2}
	children, err = reader.parseFile(t.Context(), file, manifest.ParseDocOptions{})
	assert.NoError(t, err)
	assert.FatalIf(t, len(children) != 1, "exact children=%d, want 1", len(children))
	assert.Equal(t, children[0].Obj.Named().Name, "last")
	assert.Equal(t, len(reader.cache[file].objects), 4)
	assert.Equal(t, reader.cache[file].objects[1].Obj.(*manifest.ConfigMap).Data["VALUE"], "second")
}

func TestPrepare_DeclarationContent(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, namespace, defaultNamespace string
		ownership                         bool
	}{
		{name: "no namespace"},
		{name: "default namespace", defaultNamespace: "apps"},
		{name: "explicit namespace", namespace: "explicit"},
		{name: "ownership labels", namespace: "apps", ownership: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			metadata := map[string]any{"name": "settings"}
			if tc.namespace != "" {
				metadata["namespace"] = tc.namespace
			}
			if tc.ownership {
				metadata["labels"] = map[string]any{"kustomize.toolkit.fluxcd.io/name": "sync", "custom": "retained"}
			}
			configMap := manifesttest.Document(&corev1.ConfigMap{Data: map[string]string{"KEY": "value"}})
			configMap["metadata"] = metadata
			doc := configMap
			before := manifest.DeepCopyMap(doc)
			child, outcome, _ := Prepare(
				manifest.DocOccurrence{Document: doc},
				manifest.ParseDocOptions{DefaultNamespace: tc.defaultNamespace},
			)
			assert.NoError(t, outcome.Err)
			exact := manifest.WithoutOwnershipLabels(child.Doc)
			withoutNamespace := manifest.DeepCopyMap(exact)
			delete(withoutNamespace["metadata"].(map[string]any), "namespace")
			assert.Equal(t, new(Loader).DeclarationContents()(child.Doc), store.DeclarationContent{
				Exact:            manifest.Fingerprint(exact),
				WithoutNamespace: manifest.Fingerprint(withoutNamespace),
				Namespace:        manifest.DocMetadata(child.Doc).Namespace,
			})
			assert.Diff(t, doc, before)
			if tc.namespace == "" && tc.defaultNamespace == "" {
				assert.Equal(
					t,
					new(Loader).DeclarationContents()(child.Doc).Exact,
					new(Loader).DeclarationContents()(child.Doc).WithoutNamespace,
				)
			}
		})
	}
	child, _, _ := Prepare(manifest.DocOccurrence{}, manifest.ParseDocOptions{})
	assert.Equal(t, new(Loader).DeclarationContents()(child.Doc), store.DeclarationContent{})
}

func TestPathObjects_SkipsUnrelatedDocuments(t *testing.T) {
	t.Parallel()
	l := New(store.New())
	l.SourceRoot = t.TempDir()
	l.ensureScopes()
	l.scopes.complete = true
	file := filepath.Join(l.SourceRoot, "data.yaml")
	data := &manifest.ConfigMap{Name: "data"}
	l.documents.cache[file] = document{objects: []parsedObject{
		{Obj: data},
		{Obj: &manifest.ConfigMap{Name: "other"}},
	}}
	l.Index.Records[data.Named()] = manifest.DiscoveryRecord{
		Authored: data.Named(), Path: file, File: "data.yaml",
	}
	instance, err := manifest.ParseDoc(manifesttest.Document(&fluxopv1.FluxInstance{
		Name: "cluster", Namespace: "flux-system",
		Spec: fluxopv1.FluxInstanceSpec{Sync: &fluxopv1.Sync{
			Kind: manifest.KindGitRepository, URL: "https://example.invalid/repo", Ref: "main", Path: "./sync",
		}},
	}), manifest.ParseDocOptions{})
	assert.NoError(t, err)
	anonymous := &manifest.Kustomization{Path: "./local"}
	for _, obj := range []manifest.BaseManifest{instance.Object, anonymous} {
		l.Index.Records[obj.Named()] = manifest.DiscoveryRecord{
			Authored:    obj.Named(),
			Path:        filepath.Join(l.SourceRoot, "roots.yaml"),
			File:        "roots.yaml",
			Declaration: obj,
		}
	}
	objects := l.PathObjects(nil)
	assert.FatalIf(t, len(objects) != 2, "got %d path objects, want 2", len(objects))
	assert.Equal(t, objects[0].Identity, instance.Object.Named())
	assert.Equal(t, objects[0].Path, "./sync")
	assert.Equal(t, objects[1].Identity, anonymous.Named())
	assert.Equal(t, objects[1].Path, "./local")
	assert.Equal(t, l.documents.cache[file].lookup == nil, true)
}
