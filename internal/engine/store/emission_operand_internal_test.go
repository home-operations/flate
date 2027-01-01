package store

import (
	"sync"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRecordEmitted_PackageOperandFollowsProducer(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"public", "private"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			s := New()
			seed := &manifest.Kustomization{Name: "generator", Namespace: "apps", Path: "before"}
			applier := &manifest.Kustomization{Name: "sync", Namespace: "apps"}
			source := manifest.BootstrapSourceID
			s.SetArtifact(source, &SourceArtifact{Content: "before"})
			var reads ReadSet
			reads.Init(s, seed.Named(), nil)
			if mode == "public" {
				reads.Admit(Child{Obj: seed}, source, manifest.NamedResource{})
				s.RetainOperand(seed.Named())
			} else {
				reads.AdmitOperand(&Child{Obj: seed}, source)
			}
			reads.Close()
			s.RecordEmitted(seed.Named(), &Emission{Children: []Child{{Obj: applier}}, Complete: true}, nil)
			changed := seed.Clone()
			changed.Path = "after"
			s.RecordEmitted(applier.Named(), &Emission{Children: []Child{{Obj: changed}}, Complete: true}, nil)
			assert.Equal(t, s.GetObject(seed.Named()), manifest.BaseManifest(changed))
			representative, _ := s.Lookup(seed.Named())
			assert.Equal(t, representative, manifest.BaseManifest(changed))
			s.RecordEmitted(applier.Named(), &Emission{Complete: true}, nil)
			assert.Equal(t, s.GetObject(seed.Named()), nil)
			representative, _ = s.Lookup(seed.Named())
			assert.Equal(t, representative, nil)
			assert.Equal(t, s.GetObject(applier.Named()), nil)
		})
	}
}

func TestRecordEmitted_PackageOperandSourceReplacement(t *testing.T) {
	t.Parallel()
	source := manifest.BootstrapSourceID
	root := &manifest.Kustomization{Name: "root", Namespace: "apps"}
	seed := &manifest.Kustomization{Name: "generator", Namespace: "apps", Path: "before"}
	applier := &manifest.Kustomization{Name: "sync", Namespace: "apps"}
	applier.SourceRef = kustomizev1.CrossNamespaceSourceReference{
		Kind: source.Kind, Name: source.Name, Namespace: source.Namespace,
	}
	child := &manifest.ConfigMap{Name: "app", Namespace: "apps"}
	for _, tc := range []struct {
		name        string
		parent      manifest.BaseManifest // nil adds the applier directly
		declaration bool
		withdraw    manifest.NamedResource // zero deletes the applier
		remains     manifest.BaseManifest
	}{
		{name: "static_applier", withdraw: applier.Named(), remains: applier},
		{name: "self_synced_applier", parent: seed, withdraw: applier.Named()},
		{name: "self_synced_declaration", parent: seed, declaration: true, withdraw: applier.Named()},
		{name: "deleted_applier"},
		{name: "withdrawn_applier", parent: root, withdraw: root.Named()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := New()
			s.SetArtifact(source, &SourceArtifact{Content: "old package"})
			var reads ReadSet
			reads.Init(s, seed.Named(), nil)
			if tc.declaration {
				reads.Admit(Child{Obj: seed, SourceSupport: source}, source, manifest.NamedResource{})
			} else {
				reads.AdmitOperand(&Child{Obj: seed}, source)
			}
			reads.Close()
			children := []Child{{Obj: child}}
			switch tc.parent {
			case nil:
				s.AddObject(applier)
			case seed:
				children = append(children, Child{Obj: applier})
			default:
				s.AddObject(tc.parent)
				s.RecordEmitted(tc.parent.Named(), &Emission{Children: []Child{{Obj: applier}}, Complete: true}, nil)
			}
			s.RecordEmitted(seed.Named(), &Emission{Children: children, Complete: true}, nil)

			s.SetArtifact(source, &SourceArtifact{Content: "new package"})
			changed := seed.Clone()
			changed.Path = "after"
			_, _, next := s.GetEmission(applier.Named())
			defer next.Finish()
			next.Children, next.Complete = []Child{{Obj: changed}}, true
			s.RecordEmitted(applier.Named(), &next, nil)
			cell := s.shardFor(seed.Named()).cells[seed.Named()]
			assert.Equal(t, cell.bound(), false)
			assert.Equal(t, s.EmissionOwner(seed.Named()), applier.Named())
			assert.Equal(t, s.GetObject(seed.Named()), manifest.BaseManifest(changed))
			assert.Equal(t, s.GetObject(applier.Named()), manifest.BaseManifest(applier))
			assert.Equal(t, s.GetObject(child.Named()), manifest.BaseManifest(child))

			if tc.withdraw == (manifest.NamedResource{}) {
				s.DeleteObject(applier.Named())
			} else {
				s.RecordEmitted(tc.withdraw, &Emission{Complete: true}, nil)
			}
			assert.Equal(t, s.GetObject(seed.Named()), nil)
			assert.Equal(t, s.GetObject(child.Named()), nil)
			assert.Equal(t, s.GetObject(applier.Named()), tc.remains)
		})
	}
}

func TestRecordEmitted_RetainedSeedSourceReplacement(t *testing.T) {
	t.Parallel()
	s := New()
	source := manifest.BootstrapSourceID
	seed := &manifest.Kustomization{Name: "generator", Namespace: "apps"}
	applier := &manifest.Kustomization{Name: "sync", Namespace: "apps"}
	applier.SourceRef = kustomizev1.CrossNamespaceSourceReference{
		Kind: source.Kind, Name: source.Name, Namespace: source.Namespace,
	}
	s.SetArtifact(source, &SourceArtifact{Content: "old package"})
	var reads ReadSet
	reads.Init(s, seed.Named(), nil)
	reads.Admit(Child{Obj: seed, SourceSupport: source}, source, manifest.NamedResource{})
	reads.Close()
	s.RecordEmitted(seed.Named(), &Emission{Children: []Child{{Obj: applier}}, Complete: true}, nil)

	published, resume := make(chan struct{}), make(chan struct{})
	stop := s.AddListener(EventArtifactUpdated, func(id manifest.NamedResource, _ any) {
		if id == applier.Named() {
			close(published)
			<-resume
		}
	}, false)
	_, _, next := s.GetEmission(applier.Named())
	defer next.Finish()
	supplied := seed.Clone()
	next.Children, next.Complete = []Child{{Obj: supplied}}, true
	var wg sync.WaitGroup
	wg.Go(func() { s.RecordEmitted(applier.Named(), &next, nil) })
	<-published
	assert.Equal(t, s.EmissionOwner(seed.Named()), manifest.NamedResource{})
	s.SetArtifact(source, &SourceArtifact{Content: "new package"})
	close(resume)
	wg.Wait()
	stop()

	child := &manifest.ConfigMap{Name: "demo", Namespace: "apps"}
	s.RecordEmitted(seed.Named(), &Emission{Children: []Child{{Obj: applier}, {Obj: child}}, Complete: true}, nil)
	assert.Equal(t, s.EmissionOwner(seed.Named()), applier.Named())
	assert.Equal(t, s.GetObject(seed.Named()), manifest.BaseManifest(supplied))
	assert.Equal(t, s.GetObject(applier.Named()), manifest.BaseManifest(applier))
	assert.Equal(t, s.GetObject(child.Named()), manifest.BaseManifest(child))
	s.RecordEmitted(applier.Named(), &Emission{Complete: true}, nil)
	assert.Equal(t, s.GetObject(seed.Named()), nil)
	assert.Equal(t, s.GetObject(applier.Named()), nil)
	assert.Equal(t, s.GetObject(child.Named()), nil)
}
