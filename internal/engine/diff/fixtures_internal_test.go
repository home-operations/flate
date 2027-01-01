package diff

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

type documentProducer struct {
	manifest.RawObject

	path string
}

func (p *documentProducer) SourcePath() (manifest.NamedResource, string, bool) {
	return manifest.NamedResource{}, "./" + p.path, true
}

func documentSnapshots(left, right []Doc, opts *Options) [2]Snapshot {
	var snapshots [2]Snapshot
	for i, docs := range [2][]Doc{left, right} {
		snapshots[i].Subjects = opts.subjects[i]
		snapshots[i].DocumentMetadata = make(map[int]map[int]selection.DocumentMetadata)
		for j := range docs {
			doc := &docs[j]
			metadata := selection.DocumentMetadata{Original: doc.Original}
			if doc.Producer.ID != (manifest.NamedResource{}) {
				metadata.Producer = &doc.Producer
			}
			if metadata.Producer != nil || metadata.Original != nil {
				snapshots[i].DocumentMetadata[j] = map[int]selection.DocumentMetadata{0: metadata}
			}
			var parent manifest.BaseManifest
			if doc.Parent.NamedResource != (manifest.NamedResource{}) {
				apiVersion := "v1"
				if doc.Parent.Group != "" {
					apiVersion = doc.Parent.Group + "/v1"
				}
				parent = &documentProducer{
					Kind: doc.Parent.Kind, APIVersion: apiVersion,
					Name: doc.Parent.Name, Namespace: doc.Parent.Namespace,
					path: doc.Parent.Path,
				}
			}
			snapshots[i].Manifests = append(snapshots[i].Manifests, manifest.DocumentBatch{
				Parent: parent, Documents: []map[string]any{doc.Manifest},
			})
		}
	}
	return snapshots
}

func renderDocuments(left, right []Doc, opts *Options) ([]byte, []manifest.Warning, error) {
	snapshots := documentSnapshots(left, right, opts)
	comparison, err := Compare([]Group{{Orig: snapshots[0], Current: snapshots[1]}}, *opts)
	warnings := comparison.Groups[0].Warnings
	if err != nil {
		return nil, warnings, err
	}
	var buf bytes.Buffer
	if err := comparison.Write(&buf, nil); err != nil {
		return nil, warnings, err
	}
	return buf.Bytes(), warnings, nil
}

// Fixture documents carry the producer facts that comparison normally collects from snapshots.
func prepareFixtureDocs(left, right []Doc, options *Options) *prepared {
	for _, docs := range []*[]Doc{&left, &right} {
		*docs = slices.Clone(*docs)
		for i := range *docs {
			doc := &(*docs)[i]
			if doc.Producer.ID == (manifest.NamedResource{}) {
				doc.Producer = manifest.DiagnosticFor(doc.Parent.NamedResource, nil)
			}
		}
	}
	result := prepare(left, right, options)
	_, _ = result.classify(options.Format == FormatJSON)
	return &result
}

type fixtureChange struct {
	Change

	Old map[string]any `json:"old"`
	New map[string]any `json:"new"`
}

func publicChanges(p *prepared) []fixtureChange {
	out := make([]fixtureChange, 0, len(p.Pairs))
	for pair := range p.changes() {
		change := pair.jsonChange(p.Subjects)
		change.Old, change.New = nil, nil
		out = append(out, fixtureChange{
			Change: change, Old: manifest.DeepCopyMap(pair.Old), New: manifest.DeepCopyMap(pair.New),
		})
	}
	return out
}

func fixtureJSON(t *testing.T, doc map[string]any) json.RawMessage {
	t.Helper()
	data, err := json.Marshal(doc)
	assert.NoError(t, err)
	return data
}
