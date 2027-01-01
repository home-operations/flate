package selection

import (
	"errors"
	"fmt"
	"iter"
	"slices"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

func validateProjectionBatches(sides []selectionSide, complete bool) error {
	var inputErr error
	for i := range sides {
		if !complete || sides[i].run.Absent {
			continue
		}
		for j, batch := range sides[i].run.Manifests {
			if err := batch.Validate(); err != nil {
				inputErr = errors.Join(inputErr, fmt.Errorf("run %d batch %d: %w", i, j, err))
			}
		}
	}
	return inputErr
}

func prepareCollections(
	sides []selectionSide,
	request Request,
	complete bool,
	collections *[comparisonSides]selectionCollection,
) {
	roots := request.Roots
	structural := slices.ContainsFunc(roots, func(root manifest.NamedResource) bool {
		return root.KindInfo().Structural
	})
	paired := len(sides) == comparisonSides && sides[0].run.pairsOutput(&sides[1].run)
	var canPairDocuments [comparisonSides]bool
	for i := range sides {
		run := &sides[i].run
		var other *selectionSide
		if len(sides) == comparisonSides {
			other = &sides[1-i]
		}
		if !complete || run.Absent {
			sides[i].result = &Result{LookupFailed: len(run.LookupFailures) != 0}
		} else {
			collections[i] = sides[i].collect(request, other, paired, structural)
			canPairDocuments[i] = len(run.Manifests) != 0 && len(sides[i].lookupFailures) == 0
		}
	}
	if paired && canPairDocuments[0] && canPairDocuments[1] {
		collections[0].peer = &collections[1]
		collections[1].peer = &collections[0]
	}
}

func (s *selectionSide) collect(
	request Request,
	other *selectionSide,
	paired, structural bool,
) selectionCollection {
	roots := request.Roots
	s.result = &Result{Counts: make(map[string]int, len(roots)), Bindings: store.Bindings(s.run.Index)}
	c := selectionCollection{
		batchIndex: s.batches,
		side:       s,
		intent:     Request{Roots: roots},
		labels:     request.Labels,
		other:      other,
		paired:     paired,
		structural: structural,
	}
	if s.run.Emissions == nil {
		c.scope = s.run.entryScope()
	}
	if batches := s.run.Manifests; c.positions == nil && len(batches) != 0 {
		size := len(batches)
		named := roots[0].Name != ""
		if named {
			size = len(roots)
		}
		c.positions = make(map[manifest.NamedResource]int, size)
		for i, batch := range batches {
			if batch.Parent == nil {
				continue
			}
			id := batch.Parent.Named()
			if !named || c.intent.Matches(id) {
				c.positions[id] = i
			}
		}
	}
	c.collectObjects()
	if roots[0].Name != "" && !s.result.LookupMatched {
		s.lookupFailures = s.run.LookupEvidence
	}
	s.result.LookupFailed = len(s.run.LookupFailures) != 0 || len(s.lookupFailures) != 0
	return c
}

type selectionCollection struct {
	batchIndex

	side       *selectionSide
	intent     Request
	labels     map[string]string
	other      *selectionSide
	emitters   []manifest.BaseManifest
	peer       *selectionCollection
	local      map[manifest.NamedResource]struct{}
	indexed    bool
	paired     bool
	structural bool
}

func (c *selectionCollection) collectObjects() {
	for _, root := range c.intent.Roots {
		for _, obj := range c.rootObjects(root) {
			c.collectObject(root, obj)
		}
		c.countCapturedAssessments(root)
	}
}

func (c *selectionCollection) rootObjects(root manifest.NamedResource) []manifest.BaseManifest {
	s := c.side
	if root.Name != "" && root.Namespace != "" && root.KindInfo().Namespaced() {
		obj := s.run.Store.GetObject(root)
		if obj == nil {
			if record, ok := s.run.Index.Lookup(root); ok && record.File != "" {
				obj = s.unchangedDeclaration(root, &record)
			}
		}
		if obj == nil {
			return nil
		}
		return []manifest.BaseManifest{obj}
	}
	objects, _ := s.run.Store.KindObjects(root.Group, root.Kind, root.Name)
	objects = slices.AppendSeq(objects, s.unchangedFiles(func(id manifest.NamedResource) bool {
		return id.Group == root.Group && id.Kind == root.Kind && (root.Name == "" || id.Name == root.Name)
	}))
	if root.Namespace != "" && !c.paired {
		// Hidden roots and reconciled parents can emit into another namespace.
		objects = slices.DeleteFunc(objects, func(obj manifest.BaseManifest) bool {
			id := obj.Named()
			return id.Namespace != "" && id.Namespace != root.Namespace && !id.ReportHidden() && !c.retainsEmitter(obj)
		})
	}
	slices.SortFunc(objects, func(a, b manifest.BaseManifest) int { return a.Named().Compare(b.Named()) })
	return objects
}

func (c *selectionCollection) collectObject(root manifest.NamedResource, obj manifest.BaseManifest) {
	s := c.side
	id := obj.Named()
	if !s.lookupAllowsObject(id) {
		return
	}
	if !s.run.Store.Policy(id).Report && !id.ReportHidden() {
		return
	}
	if c.scope != nil && !c.scope[id] {
		if s.run.Emissions != nil && (root.Name == "" || c.intent.Matches(id)) && c.canPair(obj) {
			c.emitters = append(c.emitters, obj)
		}
		return
	}
	if c.other != nil {
		s.prepareExternal(root, obj)
	}
	if !c.selectRoot(root, obj) {
		return
	}
	s.result.Counts[root.Kind]++
	if !matchesLabels(obj, c.labels) {
		s.hiddenRoots = append(s.hiddenRoots, id)
		return
	}
	s.result.Objects = append(s.result.Objects, obj)
	if version := s.chartVersion(obj); version != "" {
		if s.result.ChartVersions == nil {
			s.result.ChartVersions = make(map[manifest.NamedResource]string)
		}
		s.result.ChartVersions[id] = version
	}
}

func (c *selectionCollection) selectRoot(root manifest.NamedResource, obj manifest.BaseManifest) bool {
	s := c.side
	id := obj.Named()
	if id.ReportHidden() && manifest.KindOf(obj).Render {
		if root.Name == "" {
			s.hiddenRoots = append(s.hiddenRoots, id)
			c.emitters = append(c.emitters, obj)
		}
		return false
	}
	if !c.intent.Matches(id) || !s.includes(id.Namespace) {
		if root.Name == "" && c.retainsEmitter(obj) {
			c.emitters = append(c.emitters, obj)
		}
		return false
	}
	if root.Name != "" {
		s.result.LookupMatched = true
	}
	if !s.selectedObject(obj, c.counterpart()) {
		s.countNamedAssessment(root, id)
		if c.canPair(obj) {
			c.emitters = append(c.emitters, obj)
		}
		return false
	}
	return true
}

func (c *selectionCollection) retainsEmitter(obj manifest.BaseManifest) bool {
	decision := c.side.run.Decision
	return decision.restricted() && (decision.Reconcile(obj.Named()) || c.canPair(obj))
}

func (c *selectionCollection) canPair(obj manifest.BaseManifest) bool {
	if !c.paired {
		return false
	}
	_, completed := c.positions[obj.Named()]
	return completed && matchesLabels(obj, c.labels)
}

func (c *selectionCollection) counterpart() *Snapshot {
	if c.other == nil {
		return nil
	}
	return &c.other.run
}

func (s *selectionSide) selectedObject(obj manifest.BaseManifest, other *Snapshot) bool {
	id := obj.Named()
	if !s.run.Decision.restricted() || manifest.KindOf(obj).Discovery {
		return true
	}
	if s.run.producerOutput(id, other, false).output || s.run.Store.GetObject(id) == nil {
		return true
	}
	if s.run.Decision.changedOnly {
		return false
	}
	parent, owned := s.run.Store.Parent(id, s.run.Index)
	parentSelected := s.run.Decision.Output(parent)
	return owned && parentSelected
}

func (c *selectionCollection) batches() iter.Seq[batchSelection] {
	return func(yield func(batchSelection) bool) {
		s := c.side
		for _, objects := range [2][]manifest.BaseManifest{s.result.Objects, c.emitters} {
			for _, obj := range objects {
				i, ok := c.positions[obj.Named()]
				if ok && !yield(batchSelection{
					collection: c, object: obj, batch: s.run.Manifests[i], owners: s.run.owners[obj.Named()],
				}) {
					return
				}
			}
		}
	}
}

func (c *selectionCollection) localDocuments() map[manifest.NamedResource]struct{} {
	var selected map[manifest.NamedResource]struct{}
	for batch := range c.batches() {
		batch.prepare(true)
		labelsMatch := matchesLabels(batch.object, c.labels)
		identity, _ := batch.batch.IdentityAccessor()
		for i, doc := range batch.batch.Documents {
			id := identity(i)
			if id.Name == "" || id.Kind == "" || !c.side.includes(id.Namespace) {
				continue
			}
			owner := batch.owners[i]
			if !labelsMatch && !batch.scopesDocument(&owner) || !batch.includesDocument(doc, id, &owner) {
				continue
			}
			if selected == nil {
				selected = make(map[manifest.NamedResource]struct{})
			}
			selected[id] = struct{}{}
		}
	}
	return selected
}

func (c *selectionCollection) hasPeerDocument(id manifest.NamedResource) bool {
	if c.peer == nil {
		return false
	}
	if !c.indexed {
		c.local, c.peer.local = c.localDocuments(), c.peer.localDocuments()
		c.indexed, c.peer.indexed = true, true
	}
	_, found := c.peer.local[id]
	return found
}

func (c *selectionCollection) collectBatches() {
	s := c.side
	if len(s.run.Manifests) == 0 {
		return
	}
	s.result.Manifests = make([]manifest.DocumentBatch, 0, len(s.result.Objects)+1)
	var selectedOwners batchOwners
	for batch := range c.batches() {
		batch.prepare(false)
		batch.selectDocuments()
		if len(batch.batch.Documents) != 0 {
			s.result.Manifests = append(s.result.Manifests, batch.batch)
			selectedOwners.set(batch.object.Named(), batch.owners)
		}
	}
	s.result.Manifests = collapseOverlaps(s.result.Manifests, selectedOwners)
	s.result.DocumentMetadata = selectedOwners.documentMetadata(s.result.Manifests)
}

type batchSelection struct {
	collection *selectionCollection
	object     manifest.BaseManifest
	batch      manifest.DocumentBatch
	owners     documentOwners
	namespaced bool
	local      bool
}

func (b *batchSelection) prepare(local bool) {
	b.local = local
	s, other := b.collection.side, b.collection.other
	b.namespaced = s.namespaces != nil && (other == nil || other.run.Absent || other.namespaces != nil)
}

func (b *batchSelection) scopesDocument(owner *documentOwner) bool {
	return owner.projection&documentScopedProjection != 0 && (owner.producer == nil || b.collection.structural)
}

func (b *batchSelection) includesDocument(
	doc map[string]any,
	id manifest.NamedResource,
	owner *documentOwner,
) bool {
	c := b.collection
	s := c.side
	projection := owner.projection
	namedEntry := c.intent.Roots[0].Name != "" && b.object.Named() == s.run.Entry.Producer &&
		c.intent.Matches(b.object.Named())
	scoped := !namedEntry && b.scopesDocument(owner)
	if scoped && (!c.structural || c.intent.Roots[0].Name != "" || projection&documentRootExcluded != 0) {
		return false
	}

	member := s.run.Decision.Output(id)
	accepted := member || !owner.peerOnly && b.includesNonMember(id, owner, scoped)
	if !accepted {
		peerEligible := !b.local && c.peer != nil && (c.intent.Roots[0].Namespace == "" || s.includes(id.Namespace))
		if !peerEligible {
			return false
		}
	}
	if scoped && !b.selectOutput(doc, id.Namespace) {
		return false
	}
	return accepted || c.hasPeerDocument(id)
}

func (b *batchSelection) includesNonMember(id manifest.NamedResource, owner *documentOwner, scoped bool) bool {
	c := b.collection
	projection := owner.projection
	if scoped {
		if !b.scopeIncludes(id) {
			return false
		}
		return b.namespaced || !c.side.run.Decision.restricted() ||
			projection&documentDeclarationUnpaired == 0 && b.comparesDeclaration(id)
	}

	localOutput := projection&documentLocallyExcluded == 0
	if c.paired && owner.producer != nil {
		return !b.local && projection&documentParentSelected != 0 || localOutput && c.side.includes(id.Namespace)
	}
	return b.local && localOutput || !b.local && projection&documentPeerExcluded == 0
}

func (b *batchSelection) selectDocuments() {
	if len(b.owners) == 0 {
		return
	}
	if len(b.batch.Identities) == 0 && len(b.batch.Documents) != 0 {
		identity, _ := b.batch.IdentityAccessor()
		identities := make([]manifest.NamedResource, len(b.batch.Documents))
		for i := range identities {
			identities[i] = identity(i)
		}
		b.batch.Identities = identities
	}
	b.owners = filterDocuments(&b.batch, b.owners, func(i int) bool {
		owner := b.owners[i]
		return b.includesDocument(b.batch.Documents[i], b.batch.Identities[i], &owner)
	})
}

func (b *batchSelection) comparesDeclaration(id manifest.NamedResource) bool {
	return slices.ContainsFunc(b.collection.intent.Roots, func(root manifest.NamedResource) bool {
		return root.Group == id.Group && root.Kind == id.Kind
	})
}

func (s *selectionSide) lookupAllowsObject(id manifest.NamedResource) bool {
	scopes := s.run.EntryScopes
	if scopes == nil {
		return true
	}
	if owner := s.run.Store.EmissionOwner(id); owner != (manifest.NamedResource{}) && owner != id {
		return scopes.Scope(owner).Allows(id)
	}
	record, _ := s.run.Index.Lookup(id)
	owner := record.BuilderOwner
	if owner == (manifest.NamedResource{}) {
		owner, _ = s.run.Store.Parent(id, s.run.Index)
	}
	return scopes.lookupAllowsCandidate(id, owner, func() bool {
		return owner == (manifest.NamedResource{}) ||
			s.run.Facts != nil && Root(s.run.Facts.RootEvidence(id, nil)).InitialIndependent
	}, func() []manifest.Production {
		return s.run.Store.Productions(id, s.run.Index)
	})
}
