package harness

import (
	"cmp"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

var suppressionWarning = regexp.MustCompile(
	`\[DiffSuppressed\] (?:(\S+): )?(entry path "[^"]+"|\w+ (?:\S+: )?[^:]+): (\d+) objects? (?:withheld|not rendered on the (orig|current) side); diff suppressed`,
)

type suppressionClaim struct {
	key   suppressionID
	count int
}

func suppressionClaims(t *testing.T, stderr string) []suppressionClaim {
	t.Helper()
	var claims []suppressionClaim
	for line := range strings.Lines(stderr) {
		match := suppressionWarning.FindStringSubmatch(line)
		if match == nil {
			continue
		}
		key := suppressionID{cluster: match[1], side: cmp.Or(match[4], "both")}
		count, err := strconv.Atoi(match[3])
		assert.NoError(t, err)
		if path, ok := strings.CutPrefix(match[2], "entry path "); ok {
			key.path, err = strconv.Unquote(path)
			assert.NoError(t, err)
		} else {
			kind, name, _ := strings.Cut(match[2], " ")
			if cluster, local, qualified := strings.Cut(name, ": "); qualified {
				key.cluster, name = cluster, local
			}
			namespace, name, hasNamespace := strings.Cut(name, "/")
			if !hasNamespace {
				namespace, name = "", namespace
			}
			key.producer = manifest.NamedResource{
				Group:     manifest.GroupForKind(kind),
				Kind:      kind,
				Namespace: namespace,
				Name:      name,
			}
		}
		claims = append(claims, suppressionClaim{key: key, count: count})
	}
	return claims
}

func (d *diffInvocation) suppressionEvidence(
	t *testing.T, stderr string, renders [2][]renderGroup[document],
) (map[suppressionID]suppressedDocuments, error) {
	t.Helper()
	notes := map[suppressionID]suppressedDocuments{}
	for _, claim := range suppressionClaims(t, stderr) {
		note := suppressedDocuments{count: claim.count}
		if claim.key.side != "both" && claim.count > 0 {
			healthy := 0
			if claim.key.side == "orig" {
				healthy = 1
			}
			docs := renders[healthy]
			producer := correspondingProducer(
				d.fixture.Plan.ProducerMoves, healthy, claim.key.cluster, claim.key.producer,
			)
			if producer != (manifest.NamedResource{}) {
				docs, _ = d.renderProducer(t, healthy, claim.key.cluster, producer)
			}
			note.sides[healthy] = d.suppressedOccurrences(docs, claim.key.cluster, producer.Namespace)
			if observed := len(note.sides[healthy]); observed != claim.count {
				return nil, fmt.Errorf("independent suppression evidence for %s %s on %s: %d documents, want %d",
					claim.key.producer, claim.key.path, claim.key.side, observed, claim.count)
			}
		}
		notes[claim.key] = note
	}
	return notes, nil
}

func (d *diffInvocation) suppressedOccurrences(groups []renderGroup[document], cluster, ownerNS string) []occurrence {
	// A named owner probe overrides the diff namespace to locate its producer.
	crossNamespace := d.namespace != "" && ownerNS != "" && ownerNS != d.namespace
	var occurrences []occurrence
	for _, group := range groups {
		if group.Cluster != "" && group.Cluster != cluster {
			continue
		}
		for _, doc := range group.Payload {
			id := objectIdentity(cluster, doc)
			if crossNamespace && id.Namespace != "" && id.Namespace != d.namespace {
				continue
			}
			occurrences = append(occurrences, occurrence{id: id, doc: normalized(doc, d)})
		}
	}
	return occurrences
}

func correspondingProducer(
	moves []testfixture.ProducerMove,
	healthy int,
	cluster string,
	producer manifest.NamedResource,
) manifest.NamedResource {
	for i := range moves {
		move := &moves[i]
		sides := [2]testfixture.Producer{move.From, move.To}
		unavailable := sides[1-healthy].NamedResource
		unavailable.Group = manifest.GroupForKind(unavailable.Kind)
		if move.Cluster == cluster && unavailable == producer {
			owner := sides[healthy].NamedResource
			owner.Group = manifest.GroupForKind(owner.Kind)
			return owner
		}
	}
	return producer
}

func (d *diffInvocation) renderProducer(
	t *testing.T, side int, cluster string, id manifest.NamedResource,
) ([]renderGroup[document], Result) {
	t.Helper()
	var kind string
	switch id.Kind {
	case manifest.KindKustomization:
		kind = "ks"
	case manifest.KindHelmRelease:
		kind = "hr"
	default:
		t.Fatal(fmt.Errorf("no named build for %s", id))
	}
	command := append([]string{buildVerb, kind, id.Name}, d.renderFlags...)
	command = append(command, "--namespace="+id.Namespace)
	path := d.paths[side]
	if cluster != "" {
		path = filepath.Join(path, filepath.FromSlash(cluster))
	}
	result := d.render(t, command, path, d.inputs[side])
	groups, err := renderedDocuments(result.Stdout)
	if cluster != "" && len(groups) == 1 && groups[0].Cluster == "" {
		groups[0].Cluster = cluster
	}
	if err != nil && !missingNamedProducer(result, id.Kind, id.Name) {
		t.Errorf(
			"full producer render for %s (snapshot %d, exit %d): %v\n%s",
			id,
			side,
			result.Code,
			err,
			result.Stderr,
		)
	}
	return groups, result
}

func transfer(move *testfixture.ProducerMove) (objectID, [2]diff.Parent) {
	id := objectID{move.Cluster, move.APIVersion, move.Kind, move.Namespace, move.Name}
	var endpoints [2]diff.Parent
	for side, declared := range [2]*testfixture.Producer{&move.From, &move.To} {
		owner := declared.NamedResource
		owner.Group = manifest.GroupForKind(owner.Kind)
		endpoints[side].NamedResource = owner
		if owner.Kind == "" {
			endpoints[side].Path = declared.Path
		}
	}
	return id, endpoints
}

func (d *diffInvocation) producerEvidence(
	t *testing.T, renders [2][]renderGroup[document],
) map[objectID][2]diff.Parent {
	t.Helper()
	producers := map[objectID][2]diff.Parent{}
	selected := [2]map[producerScope][]renderGroup[document]{{}, {}}
	moves := d.fixture.Plan.ProducerMoves
	for i := range moves {
		move := &moves[i]
		if move.Suppressed || (len(move.Steps) != 0 && !slices.Contains(move.Steps, d.step.ID)) {
			continue
		}
		id, endpoints := transfer(move)
		for side, declared := range [2]*testfixture.Producer{&move.From, &move.To} {
			if group := slices.IndexFunc(renders[side], func(group renderGroup[document]) bool {
				return group.Cluster == id.Cluster
			}); group >= 0 {
				g := &renders[side][group]
				evidence := d.ownerDocuments(t, side, declared, &ownerSelection{
					group: g, named: selected[side],
				})
				g.Payload = d.selectOwnedDocument(t, g.Payload, evidence, &id)
			}
		}
		if endpoints[0] != endpoints[1] {
			producers[id] = endpoints
		}
	}
	return producers
}

type producerScope struct {
	cluster string
	owner   manifest.NamedResource
}

type ownerSelection struct {
	group *renderGroup[document]
	named map[producerScope][]renderGroup[document]
}

func (d *diffInvocation) ownerDocuments(
	t *testing.T, side int, producer *testfixture.Producer, selection *ownerSelection,
) []document {
	t.Helper()
	owner := producer.NamedResource
	owner.Group = manifest.GroupForKind(owner.Kind)
	switch owner.Kind {
	case manifest.KindKustomization, manifest.KindHelmRelease:
		key := producerScope{selection.group.Cluster, owner}
		groups, cached := selection.named[key]
		if !cached {
			groups, _ = d.renderProducer(t, side, selection.group.Cluster, owner)
			selection.named[key] = groups
		}
		var docs []document
		for _, group := range groups {
			if group.Cluster == "" || group.Cluster == selection.group.Cluster {
				docs = append(docs, group.Payload...)
			}
		}
		return docs
	case manifest.KindResourceSet:
		return declaredResourceSet(t, d.paths[side], producer)
	case "":
		dir := d.paths[side]
		if filepath.Base(dir) != filepath.Base(producer.Path) {
			t.Errorf("entry producer %q does not match selected directory %q", producer.Path, dir)
		}
		return selection.group.Payload
	default:
		t.Fatalf("unsupported producer declaration: %s", owner)
		return nil
	}
}

func declaredResourceSet(t *testing.T, path string, producer *testfixture.Producer) []document {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(path, producer.Path))
	assert.NoError(t, err)
	var declaration struct {
		Kind     string
		Metadata manifest.Metadata
		Spec     struct{ Resources []document }
	}
	assert.NoError(t, yaml.Unmarshal(data, &declaration))
	if declaration.Kind != producer.Kind || declaration.Metadata.Name != producer.Name ||
		declaration.Metadata.Namespace != producer.Namespace {
		t.Fatalf("declared file %q does not define %s", producer.Path, producer.NamedResource)
	}
	return declaration.Spec.Resources
}

func (d *diffInvocation) selectOwnedDocument(t *testing.T, full, selected []document, id *objectID) []document {
	t.Helper()
	witness := slices.IndexFunc(selected, func(doc document) bool { return objectIdentity(id.Cluster, doc) == *id })
	if witness < 0 {
		t.Errorf("producer does not independently render %s", id)
		return full
	}
	canonical := func(doc document) document {
		return diff.WithoutOwnerLabels(normalized(doc, d))
	}
	reference := canonical(selected[witness])
	retained := make([]document, 0, len(full))
	found := false
	for _, doc := range full {
		if objectIdentity(id.Cluster, doc) != *id {
			retained = append(retained, doc)
		} else if !found && reflect.DeepEqual(canonical(doc), reference) {
			retained = append(retained, doc)
			found = true
		}
	}
	if !found {
		t.Errorf("owner does not match the full render of %s", id)
		return full
	}
	return retained
}

func excludeOutOfScope(t *testing.T, renders [2][]renderGroup[document], exclusions []testfixture.OutOfScopeDocument) {
	t.Helper()
	for _, excluded := range exclusions {
		side := 0
		if excluded.Side == headSide {
			side = 1
		}
		id := objectID{excluded.Cluster, excluded.APIVersion, excluded.Kind, excluded.Namespace, excluded.Name}
		matched := 0
		for i := range renders[side] {
			group := &renders[side][i]
			group.Payload = slices.DeleteFunc(group.Payload, func(doc document) bool {
				if objectIdentity(group.Cluster, doc) != id ||
					(excluded.Ownerless && renderedOwner(doc) != (manifest.NamedResource{})) {
					return false
				}
				matched++
				return true
			})
		}
		if matched != 1 {
			t.Errorf("out-of-scope %s %s: found %d occurrences, want 1", excluded.Side, id, matched)
		}
	}
}

var requiredBy = regexp.MustCompile(`(?m)(orig|current) snapshot: required by ([^/\s]+)/([^\s,]+)`)

type blockedSelection struct {
	stderr  string
	full    *[2]Result
	renders [2][]renderGroup[document]
	notes   map[suppressionID]suppressedDocuments
}

func (d *diffInvocation) excludeBlockedProducers(t *testing.T, p *blockedSelection) {
	t.Helper()
	for _, match := range requiredBy.FindAllStringSubmatch(p.stderr, -1) {
		blocked := 1
		if match[1] == "orig" {
			blocked = 0
		}
		if p.full[blocked].Code != 1 ||
			!strings.Contains(p.full[blocked].Stderr, "required by "+match[2]+"/"+match[3]) {
			continue
		}
		healthy := 1 - blocked
		if explainedSuppression(p.notes, match[1], match[2], match[3]) {
			continue
		}
		for _, kind := range []string{manifest.KindKustomization, manifest.KindHelmRelease} {
			owner := manifest.NamedResource{
				Group:     manifest.GroupForKind(kind),
				Kind:      kind,
				Namespace: match[2],
				Name:      match[3],
			}
			docs, result := d.renderProducer(t, healthy, "", owner)
			if result.Code != 0 {
				continue
			}
			removeOwnedDocuments(p.renders[healthy], docs)
		}
	}
}

func explainedSuppression(notes map[suppressionID]suppressedDocuments, side, namespace, name string) bool {
	for key := range notes {
		if key.producer.Namespace == namespace && key.producer.Name == name &&
			(key.side == side || key.side == "both") {
			return true
		}
	}
	return false
}

func removeOwnedDocuments(groups, selected []renderGroup[document]) {
	for _, group := range selected {
		for _, doc := range group.Payload {
			removeOwnedDocument(groups, group.Cluster, doc)
		}
	}
}

func removeOwnedDocument(groups []renderGroup[document], cluster string, doc document) {
	for i := range groups {
		group := &groups[i]
		if cluster != group.Cluster {
			continue
		}
		if j := slices.IndexFunc(
			group.Payload,
			func(candidate document) bool { return reflect.DeepEqual(candidate, doc) },
		); j >= 0 {
			group.Payload = slices.Delete(group.Payload, j, j+1)
			return
		}
	}
}

var duplicateWarning = regexp.MustCompile(
	`\[DuplicateDocument\] (\S+) ([^:]+):[^\n]*\n\s+side: (orig|current),[^\n]*apiVersion: (\S+)`,
)

func retainLastShadowedDocument(stderr string, renders [2][]renderGroup[document]) {
	for _, match := range duplicateWarning.FindAllStringSubmatch(stderr, -1) {
		side := 0
		if match[3] == "current" {
			side = 1
		}
		namespace, name, namespaced := strings.Cut(match[2], "/")
		if !namespaced {
			namespace, name = "", namespace
		}
		for i := range renders[side] {
			group := &renders[side][i]
			id := objectID{group.Cluster, match[4], match[1], namespace, name}
			var keep int
			for j, doc := range group.Payload {
				if objectIdentity(group.Cluster, doc) == id {
					keep = j
				}
			}
			index := -1
			group.Payload = slices.DeleteFunc(group.Payload, func(doc document) bool {
				index++
				return index < keep && objectIdentity(group.Cluster, doc) == id
			})
		}
	}
}
