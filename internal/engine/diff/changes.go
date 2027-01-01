package diff

import (
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"
	"io"

	"github.com/home-operations/flate/pkg/manifest"
)

// ChangeStatus classifies how a resource differs between two doc sets.
type ChangeStatus string

// StatusRemoved identifies a resource present only in the original snapshot.
const StatusRemoved ChangeStatus = "removed"

const statusAdded ChangeStatus = "added"

// Change describes one resource comparison.
type Change struct {
	Parent         Parent          `json:"parent"`
	ProducerChange *producerChange `json:"producerChange,omitempty"`
	// APIVersion is the authored current version, or the original version for removals.
	APIVersion string       `json:"apiVersion"`
	Kind       string       `json:"kind"`
	Namespace  string       `json:"namespace"`
	Name       string       `json:"name"`
	Status     ChangeStatus `json:"status"`
	// Old / New are the NORMALIZED manifests (Options strip + binaryData
	// redaction + the optional Normalize hook applied). Old is nil for an
	// add; New is nil for a remove.
	Old json.RawMessage `json:"old"`
	New json.RawMessage `json:"new"`
	// OldChart / NewChart are the resource's "helm.sh/chart" label
	// ("<name>-<version>") captured BEFORE normalization stripped it —
	// "" when absent. Surfaces a chart-version bump the stripped Old/New
	// no longer carry.
	OldChart string `json:"oldChart"`
	NewChart string `json:"newChart"`
}

type producerChange struct {
	From *Parent `json:"from"`
	To   *Parent `json:"to"`
}

func producerEndpoint(endpoint *manifest.DiagnosticIdentity) *Parent {
	if endpoint.ID == (manifest.NamedResource{}) {
		return nil
	}
	return &Parent{NamedResource: endpoint.Resource, Path: endpoint.Path}
}

func (c *Comparison) writeJSON(w io.Writer) error {
	type diffGroup struct {
		Added      bool          `json:"added,omitempty"`
		Changes    []Change      `json:"changes"`
		Cluster    *string       `json:"cluster,omitempty"`
		Removed    bool          `json:"removed,omitempty"`
		Suppressed []Suppression `json:"suppressed"`
	}
	groups := make([]diffGroup, len(c.output))
	for i := range groups {
		out := &c.output[i]
		notes := append([]Suppression{}, c.Groups[i].Suppressed...)
		for j := range notes {
			if subject := notes[j].Subject; subject.ID != (manifest.NamedResource{}) {
				notes[j].Parent = Parent{NamedResource: subject.Resource, Path: subject.Path}
			}
		}
		groups[i] = diffGroup{
			Cluster: &out.cluster, Added: out.added, Removed: out.removed,
			Changes: out.changes, Suppressed: notes,
		}
	}
	single := len(groups) == 1 && !groups[0].Added && !groups[0].Removed
	var value any
	if single {
		groups[0].Cluster = nil
		value = &groups[0]
	} else {
		value = groups
	}
	body, err := jsonv2.Marshal(value, json.DefaultOptionsV1(), jsontext.WithIndent("  "))
	if err != nil {
		return fmt.Errorf("encode output: %w", err)
	}
	if single {
		if _, err := w.Write(append(body, '\n')); err != nil {
			return fmt.Errorf("write cluster diff: %w", err)
		}
		return nil
	}
	if _, err := w.Write(body); err != nil {
		return fmt.Errorf("write output: %w", err)
	}
	if _, err := io.WriteString(w, "\n"); err != nil {
		return fmt.Errorf("write output: %w", err)
	}
	return nil
}

func (p *pair) jsonChange(subjects [2]map[manifest.NamedResource]manifest.DiagnosticIdentity) Change {
	parent := p.Parent
	selected := subjects[1]
	if p.Status == StatusRemoved {
		selected = subjects[0]
	}
	if subject, ok := selected[parent.NamedResource]; ok {
		parent = Parent{NamedResource: subject.Resource, Path: subject.Path}
	}
	var move *producerChange
	if p.ProducerChange != nil {
		move = &producerChange{
			From: producerEndpoint(&p.ProducerChange.From),
			To:   producerEndpoint(&p.ProducerChange.To),
		}
	}
	return Change{
		Parent: parent, ProducerChange: move, APIVersion: p.APIVersion,
		Kind: p.Resource.Kind, Namespace: p.Resource.Namespace, Name: p.Resource.Name,
		Status: p.Status, Old: p.Serialized[0], New: p.Serialized[1],
		OldChart: p.OldChart, NewChart: p.NewChart,
	}
}
