package harness

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"slices"
	"strings"

	"github.com/home-operations/flate/internal/cli/output"
	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

type document = map[string]any

type objectID struct {
	Cluster, Version, Kind, Namespace, Name string
}

func (id objectID) String() string {
	return fmt.Sprintf("%s %s %s %s/%s", id.Cluster, id.Version, id.Kind, id.Namespace, id.Name)
}

func objectIdentity(cluster string, doc document) objectID {
	id := manifest.DocIdentity(doc)
	return objectID{cluster, manifest.DocAPIVersion(doc), id.Kind, id.Namespace, id.Name}
}

type renderGroup[T any] struct {
	Cluster string
	Payload []T
}

type changeGroup struct {
	Cluster    string             `json:"cluster"`
	Added      bool               `json:"added"`
	Removed    bool               `json:"removed"`
	Changes    []reportedChange   `json:"changes"`
	Suppressed []diff.Suppression `json:"suppressed"`
}

type reportedChange struct {
	APIVersion     string            `json:"apiVersion"`
	Kind           string            `json:"kind"`
	Namespace      string            `json:"namespace"`
	Name           string            `json:"name"`
	Status         diff.ChangeStatus `json:"status"`
	Parent         diff.Parent       `json:"parent"`
	Old            document          `json:"old"`
	New            document          `json:"new"`
	ProducerChange *struct {
		From *diff.Parent `json:"from"`
		To   *diff.Parent `json:"to"`
	} `json:"producerChange"`
}

func decodeJSON(input string, value any) error {
	decoder := json.NewDecoder(strings.NewReader(input))
	decoder.UseNumber()
	if err := decoder.Decode(value); err != nil {
		return fmt.Errorf("decode CLI output: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("trailing data in CLI output")
	}
	return nil
}

func renderedDocuments(input string) ([]renderGroup[document], error) {
	var items []document
	if err := decodeArray(input, &items); err != nil || len(items) == 0 {
		return nil, err
	}
	if isManifest(items[0]) {
		if slices.ContainsFunc(items, invalidManifest) {
			return nil, errors.New("mixed document and cluster output")
		}
		return []renderGroup[document]{{Payload: items}}, nil
	}
	var groups []output.DocumentGroup
	if err := decodeJSON(input, &groups); err != nil {
		return nil, err
	}
	out := make([]renderGroup[document], len(groups))
	for i, group := range groups {
		if isManifest(items[i]) || group.Cluster == "" || group.Documents == nil {
			return nil, errors.New("invalid document group")
		}
		if slices.ContainsFunc(group.Documents, invalidManifest) {
			return nil, errors.New("invalid document in cluster group")
		}
		out[i] = renderGroup[document]{Cluster: group.Cluster, Payload: group.Documents}
	}
	return out, nil
}

func isManifest(doc document) bool {
	_, metadata := doc["metadata"].(document)
	return metadata || (manifest.DocAPIVersion(doc) != "" && manifest.DocKind(doc) != "")
}

func invalidManifest(doc document) bool {
	return !isManifest(doc)
}

func renderedImages(input string, full bool) ([]renderGroup[string], error) {
	if full && strings.TrimSpace(input) == "null" {
		return nil, nil
	}
	var items []string
	if err := decodeArray(input, &items); err == nil {
		if len(items) == 0 {
			return nil, nil
		}
		if slices.Contains(items, "") {
			return nil, errors.New("empty image reference")
		}
		return []renderGroup[string]{{Payload: items}}, nil
	}
	var groups []output.ImageGroup
	if err := decodeArray(input, &groups); err != nil {
		return nil, err
	}
	out := make([]renderGroup[string], len(groups))
	for i, group := range groups {
		if group.Cluster == "" || (!full && group.Images == nil) || slices.Contains(group.Images, "") {
			return nil, errors.New("invalid image group")
		}
		out[i] = renderGroup[string]{Cluster: group.Cluster, Payload: group.Images}
	}
	return out, nil
}

func decodeArray(input string, value any) error {
	if !strings.HasPrefix(strings.TrimSpace(input), "[") {
		return errors.New("CLI output is not a JSON array")
	}
	return decodeJSON(input, value)
}

func reportedGroups(input string) ([]changeGroup, error) {
	var groups []changeGroup
	grouped := strings.HasPrefix(strings.TrimSpace(input), "[")
	if grouped {
		if err := decodeJSON(input, &groups); err != nil {
			return nil, err
		}
	} else {
		groups = make([]changeGroup, 1)
		if err := decodeJSON(input, &groups[0]); err != nil {
			return nil, err
		}
	}
	for _, group := range groups {
		if group.Changes == nil || group.Suppressed == nil || grouped != (group.Cluster != "") {
			return nil, errors.New("invalid diff report envelope")
		}
		if (group.Added || group.Removed) && !grouped || group.Added && group.Removed {
			return nil, errors.New("invalid diff cluster status")
		}
	}
	return groups, nil
}

type occurrence struct {
	id  objectID
	doc document
}

type diffEvidence struct {
	suppressed map[suppressionID]suppressedDocuments
	moves      map[objectID][2]diff.Parent
	generators [2]map[objectID]string
}

type suppressedDocuments struct {
	count int
	sides [2][]occurrence
}

type suppressionID struct {
	cluster, side, path string
	producer            manifest.NamedResource
}

func normalized(doc document, invocation *diffInvocation) document {
	doc = manifest.DeepCopyMap(doc)
	manifest.StripResourceAttributes(doc, invocation.attrs)
	manifest.StripResourceFields(doc, invocation.fields)
	return doc
}

func inventory(groups []renderGroup[document], invocation *diffInvocation) map[objectID][]document {
	objects := map[objectID][]document{}
	for _, group := range groups {
		for _, doc := range group.Payload {
			id := objectIdentity(group.Cluster, doc)
			objects[id] = append(objects[id], normalized(doc, invocation))
		}
	}
	return objects
}

func consume(objects map[objectID][]document, id *objectID, endpoint document) bool {
	docs := objects[*id]
	i := slices.IndexFunc(docs, func(doc document) bool {
		return reflect.DeepEqual(doc, endpoint)
	})
	if i < 0 {
		return false
	}
	removeOccurrence(objects, id, i)
	return true
}

func removeOccurrence(objects map[objectID][]document, id *objectID, i int) {
	docs := objects[*id]
	if len(docs) == 1 {
		delete(objects, *id)
	} else {
		objects[*id] = slices.Delete(docs, i, i+1)
	}
}

func compareInventories(
	renders [2][]renderGroup[document], reports []changeGroup, invocation *diffInvocation, evidence diffEvidence,
) error {
	changes := [2]map[objectID][]document{inventory(renders[0], invocation), inventory(renders[1], invocation)}
	problems := compareSuppressions(changes, reports, evidence.suppressed)

	for _, objects := range changes {
		for id, docs := range objects {
			objects[id] = preferRenderedOwner(docs)
		}
	}
	for id := range evidence.moves {
		for _, objects := range changes {
			for i, doc := range objects[id] {
				objects[id][i] = diff.WithoutOwnerLabels(doc)
			}
		}
	}

	cancelEqualDocuments(changes, evidence.moves)
	expected := expectedRows(changes)
	matchGeneratorRows(expected, changes, renders, evidence.generators)
	for id := range evidence.moves {
		owners := evidence.moves[id]
		if row, ok := expected[id]; ok {
			row.owners = &owners
			expected[id] = row
		}
	}

	for _, group := range reports {
		for i := range group.Changes {
			row := &group.Changes[i]
			problems = append(problems, compareRow(group.Cluster, row, changes, expected)...)
		}
	}
	return comparisonError(append(problems, missingEndpoints(changes)...))
}

func compareSuppressions(
	changes [2]map[objectID][]document, reports []changeGroup, expected map[suppressionID]suppressedDocuments,
) []string {
	notes := maps.Clone(expected)
	var problems []string
	for _, group := range reports {
		for i := range group.Suppressed {
			note := &group.Suppressed[i]
			key := suppressionID{cluster: group.Cluster, side: string(note.Side), producer: note.Parent.NamedResource}
			if key.producer == (manifest.NamedResource{}) {
				key.path = note.Parent.Path
			}
			ends, ok := notes[key]
			if !ok || note.Count != ends.count {
				problems = append(
					problems,
					fmt.Sprintf(
						"unexplained suppression %s %v on %s (%d)",
						group.Cluster,
						key.producer,
						key.side,
						note.Count,
					),
				)
				continue
			}
			delete(notes, key)
			problems = append(problems, consumeSuppressed(changes, &ends)...)
		}
	}
	for key := range notes {
		problems = append(problems, fmt.Sprintf("missing suppression %s %v on %s", key.cluster, key.producer, key.side))
	}

	return problems
}

func consumeSuppressed(changes [2]map[objectID][]document, suppression *suppressedDocuments) []string {
	var problems []string
	for side, occurrences := range suppression.sides {
		for _, item := range occurrences {
			if !consume(changes[side], &item.id, item.doc) {
				problems = append(problems, fmt.Sprintf("suppression references missing %s", item.id))
			}
		}
	}
	return problems
}

func cancelEqualDocuments(changes [2]map[objectID][]document, moves map[objectID][2]diff.Parent) {
	for id, left := range changes[0] {
		if _, moved := moves[id]; moved {
			continue
		}
		remaining := left[:0]
		for _, doc := range left {
			if !consume(changes[1], &id, doc) {
				remaining = append(remaining, doc)
			}
		}
		if len(remaining) == 0 {
			delete(changes[0], id)
		} else {
			changes[0][id] = remaining
		}
	}
}

func missingEndpoints(changes [2]map[objectID][]document) []string {
	var problems []string
	for side, missing := range changes {
		for id, docs := range missing {
			for range docs {
				problems = append(problems, fmt.Sprintf("missing %s %s", [2]string{baseSide, headSide}[side], id))
			}
		}
	}
	return problems
}

type expectedRow struct {
	ends    [2]objectID
	present [2]bool
	owners  *[2]diff.Parent
}

func expectedRows(changes [2]map[objectID][]document) map[objectID]expectedRow {
	rows := map[objectID]expectedRow{}
	for side, objects := range changes {
		for id := range objects {
			row := rows[id]
			row.ends[side], row.present[side] = id, true
			rows[id] = row
		}
	}
	// An API version change pairs the only unmatched occurrences of one resource.
	type candidates struct {
		ids   [2]objectID
		count [2]int
	}
	versions := map[rowIdentity]candidates{}
	for id := range rows {
		row := rows[id]
		if row.present == [2]bool{true, true} {
			continue
		}
		side := 0
		if row.present[1] {
			side = 1
		}
		key := resourceIdentity(&id)
		pair := versions[key]
		pair.ids[side] = id
		pair.count[side]++
		versions[key] = pair
	}
	for key := range versions {
		pair := versions[key]
		if pair.count == [2]int{1, 1} {
			delete(rows, pair.ids[0])
			rows[pair.ids[1]] = expectedRow{ends: pair.ids, present: [2]bool{true, true}}
		}
	}
	return rows
}

type rowIdentity struct {
	cluster  string
	resource manifest.NamedResource
}

func resourceIdentity(id *objectID) rowIdentity {
	group, _, grouped := strings.Cut(id.Version, "/")
	if !grouped {
		group = ""
	}
	return rowIdentity{id.Cluster, manifest.NamedResource{
		Group: group, Kind: id.Kind, Namespace: id.Namespace, Name: id.Name,
	}}
}

func compareRow(
	cluster string,
	row *reportedChange,
	changes [2]map[objectID][]document,
	expected map[objectID]expectedRow,
) []string {
	id := objectID{cluster, row.APIVersion, row.Kind, row.Namespace, row.Name}
	want, ok := expected[id]
	if !ok {
		side := headSide
		if row.New == nil {
			side = baseSide
		}
		return []string{fmt.Sprintf("extra %s %s", side, id)}
	}
	if err := verifyRow(row, &id, &want); err != nil {
		return []string{err.Error()}
	}

	var problems []string
	var indices [2]int
	for side, doc := range [2]document{row.Old, row.New} {
		if doc == nil {
			continue
		}
		endpoint := want.ends[side]
		indices[side] = slices.IndexFunc(changes[side][endpoint], func(full document) bool {
			reported := full
			if _, binary := full["binaryData"]; binary {
				reported = manifest.DeepCopyMap(full)
				diff.RedactBinaryData(reported)
			}
			return reflect.DeepEqual(reported, doc)
		})
		if indices[side] < 0 {
			problems = append(problems, fmt.Sprintf("extra %s %s", [2]string{baseSide, headSide}[side], endpoint))
		}
	}
	if len(problems) == 0 {
		for side, present := range want.present {
			if present {
				removeOccurrence(changes[side], &want.ends[side], indices[side])
			}
		}
	}
	return problems
}

func verifyRow(row *reportedChange, id *objectID, want *expectedRow) error {
	status := "changed"
	switch {
	case !want.present[0]:
		status = "added"
	case !want.present[1]:
		status = "removed"
	}
	present := [2]bool{row.Old != nil, row.New != nil}
	if row.Status != diff.ChangeStatus(status) || present != want.present {
		return fmt.Errorf("invalid %s row for %s, want %s", row.Status, id, status)
	}
	if owners := want.owners; owners != nil {
		move := row.ProducerChange
		if move == nil || move.From == nil || move.To == nil {
			return fmt.Errorf("missing producer move for %s", id)
		}
		if *move.From != owners[0] || *move.To != owners[1] {
			return fmt.Errorf("incorrect producer move for %s", id)
		}
	} else if row.ProducerChange != nil {
		return fmt.Errorf("unverified producer move for %s", id)
	}
	return nil
}

func preferRenderedOwner(docs []document) []document {
	if len(docs) <= 1 {
		return docs
	}
	winners := map[string]manifest.NamedResource{}
	for _, doc := range docs {
		owner := ownershipOf(doc)
		if store.PreferProducer(owner.id, winners[owner.namespace]) {
			winners[owner.namespace] = owner.id
		}
	}
	return slices.DeleteFunc(docs, func(doc document) bool {
		owner := ownershipOf(doc)
		return owner.id != winners[owner.namespace]
	})
}

type renderedOwnership struct {
	id        manifest.NamedResource
	namespace string
}

func renderedOwner(doc document) manifest.NamedResource {
	return ownershipOf(doc).id
}

func ownershipOf(doc document) renderedOwnership {
	metadata, _ := doc["metadata"].(document)
	labels, _ := metadata["labels"].(document)
	namespace, _ := metadata["namespace"].(string)
	if len(labels) == 0 {
		return renderedOwnership{namespace: namespace}
	}
	for _, owner := range []manifest.BaseManifest{&manifest.Kustomization{}, &manifest.HelmRelease{}, &manifest.ResourceSet{}} {
		policy := owner.EmissionPolicy()
		if name, ok := labels[policy.OwnerKeys[0]].(string); ok && name != "" {
			id := owner.Named()
			id.Name = name
			id.Namespace, _ = labels[policy.OwnerKeys[1]].(string)
			if policy.InternalNamespace {
				policy.Namespace = id.Namespace
				namespace = policy.EmittedIdentity(doc).Namespace
			}
			return renderedOwnership{id: id, namespace: namespace}
		}
	}
	return renderedOwnership{namespace: namespace}
}

func comparisonError(problems []string) error {
	if len(problems) == 0 {
		return nil
	}
	slices.Sort(problems)
	return errors.New(strings.Join(problems, "\n"))
}

func manifestSnapshots(
	full *[2]Result, report Result, expected [2]int,
) ([2][]renderGroup[document], []changeGroup, error) {
	reports, err := reportedGroups(report.Stdout)
	if err != nil {
		return [2][]renderGroup[document]{}, nil, fmt.Errorf(
			"diff report (exit %d): %w\n%s",
			report.Code,
			err,
			report.Stderr,
		)
	}
	var renders [2][]renderGroup[document]
	for i, result := range full {
		if exitErr := requireProbeExit(result, i, expected[i]); exitErr != nil {
			return renders, nil, exitErr
		}
		renders[i], err = renderedDocuments(result.Stdout)
		if err != nil {
			return renders, nil, fmt.Errorf(
				"full render (snapshot %d, exit %d): %w\n%s",
				i,
				result.Code,
				err,
				result.Stderr,
			)
		}
	}
	return renders, reports, nil
}

func requireProbeExit(result Result, side, expected int) error {
	if result.Code == expected {
		return nil
	}
	return fmt.Errorf("full render (snapshot %d) exited %d, want %d:\n%s", side, result.Code, expected, result.Stderr)
}

func labelSingletons[T any](snapshots [][]renderGroup[T], clusters [2]string) error {
	for side, groups := range snapshots {
		if len(groups) != 1 || groups[0].Cluster != "" {
			continue
		}
		if clusters[side] == "" {
			return fmt.Errorf("singleton snapshot %d requires a fixture cluster declaration", side)
		}
		groups[0].Cluster = clusters[side]
	}
	return nil
}
