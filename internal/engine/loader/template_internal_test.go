package loader

import (
	"testing"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestProjectTemplates_PreparedOwnerWithLocation(t *testing.T) {
	t.Parallel()
	st := store.New()
	l := New(st)
	factory := &manifest.ResourceSet{Name: "factory", Namespace: "apps"}
	child := &templatePathProbe{Kustomization: &manifest.Kustomization{
		Name: "child", Namespace: "apps", Path: "./payload",
	}}
	prepared := &manifest.Kustomization{Name: "prepared", Namespace: "apps", Path: "./prepared"}
	projected := &manifest.Kustomization{Name: "prepared", Namespace: "apps", Path: "./projected"}
	root := (&manifest.Kustomization{Name: "root", Namespace: "apps"}).Named()
	owner := factory.Named()
	var support store.ReadSet
	support.Init(st, root, nil)
	defer support.Retire()

	batch := &builtBatch{
		input:     &BuiltInput{Root: t.TempDir(), Owner: root, Source: manifest.BootstrapSourceID, Support: &support},
		documents: []store.Child{{Obj: factory}, {Obj: prepared}},
		builder:   "kustomization.yaml",
	}
	l.builtRoots = map[manifest.NamedResource]builtRoot{owner: {batch: batch}}
	l.builtBatches = map[manifest.NamedResource]*builtBatch{root: batch}
	l.locations = map[manifest.NamedResource]authoredOccurrence{owner: {object: factory}}
	l.Index.Records[owner] = manifest.DiscoveryRecord{Builder: batch.builder, BuilderOwner: root, Declaration: factory}
	id := prepared.Named()
	record := manifest.DiscoveryRecord{
		Builder: batch.builder, BuilderOwner: root, Authored: id, File: batch.builder, Declaration: prepared,
	}
	l.builtRoots[id] = builtRoot{batch: batch, index: 1}
	l.Index.Records[id] = record
	l.candidates = map[manifest.NamedResource]store.Child{id: {Obj: prepared}}
	assert.Equal(t, l.registeredRoot(id, &record), batch.input.Root)
	l.producerFacts[producerBucket(factory)].Store(new(map[manifest.BaseManifest]*producerFact{
		factory: {facts: occurrenceFacts{templateObjects: []manifest.BaseManifest{child, projected}}},
	}))

	l.projectTemplates()

	assert.Equal(t, child.visits, 1)
	assert.Equal(t, l.Index.Records[child.Named()].Parent, owner)
	actual := l.Index.Records[id]
	assert.Equal(t, actual.Builder, record.Builder)
	assert.Equal(t, actual.Declaration, record.Declaration)
}

type templatePathProbe struct {
	*manifest.Kustomization

	visits int
}

func (p *templatePathProbe) SourcePath() (manifest.NamedResource, string, bool) {
	p.visits++
	return p.Kustomization.SourcePath()
}
