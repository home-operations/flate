package kustomize

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	sigsyaml "sigs.k8s.io/yaml"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/pkg/manifest"
)

// Shaping owns private documents and borrows immutable substitution inputs.
type Shaping struct {
	preparation *Preparation
	spec        *manifest.Kustomization
	docs        []manifest.DocOccurrence
	inputs      []substitutionDocument
	content     renderContent
	unreadable  map[string]manifest.Reference
}

type substitutionDocument struct {
	data  []byte
	err   error
	names map[string]struct{}
}

type preparedShaping struct {
	output string
	active bool
	inputs []substitutionDocument
	names  map[string]struct{}
}

// PrepareShape MUST retain raw identity separately from sanitized application content.
// The caller applies producer metadata before preparing the shape.
func PrepareShape(request *RenderRequest, docs []manifest.DocOccurrence) *Shaping {
	ks := request.Spec
	var vars map[string]string
	if ks.PostBuild != nil {
		vars = ks.PostBuild.Substitute
	}
	p := &Shaping{
		spec: ks, docs: docs, preparation: request.Preparation,
		unreadable: request.UnreadableSubstitutions,
	}
	active := values.SubstitutionActive(ks, request.UncertainSubstitutionInputs)
	output := manifest.Fingerprint(docs)
	var prepared *preparedShaping
	if request.Preparation != nil {
		prepared = request.Preparation.shaping
	}
	var names map[string]struct{}
	if prepared != nil && output != "" && prepared.output == output && prepared.active == active {
		p.inputs, names = prepared.inputs, prepared.names
	} else {
		names = p.prepareInputs(active)
		if request.Preparation != nil && output != "" {
			request.Preparation.shaping = &preparedShaping{
				output: output,
				active: active,
				inputs: p.inputs,
				names:  names,
			}
		}
	}
	if names == nil {
		names = make(map[string]struct{}, len(vars))
		for name := range vars {
			names[name] = struct{}{}
		}
	}
	source := struct {
		Input  store.ArtifactInput `json:"Input"`
		Output string              `json:"Output"`
		Strict bool                `json:"Strict"`
		Skip   []string            `json:"Skip"`
	}{
		request.Source.Input(store.ArtifactContent), output,
		request.StrictSubstitutions, request.SkipKinds,
	}
	p.content = renderContent{Manifest: ks.Content(source, names, active)}
	return p
}

func (p *Shaping) prepareInputs(active bool) map[string]struct{} {
	names := map[string]struct{}{}
	if !active {
		return names
	}
	for i := range p.docs {
		data, err := values.SubstitutionDocument(p.docs[i], true)
		if data == nil && err == nil {
			continue
		}
		if p.inputs == nil {
			p.inputs = make([]substitutionDocument, len(p.docs))
		}
		input := &p.inputs[i]
		input.data, input.err = data, err
		if names == nil {
			continue
		}
		input.names = values.SubstitutionNames(data)
		if err != nil || input.names == nil {
			names = nil
		} else {
			maps.Copy(names, input.names)
		}
	}
	return names
}

// Content preserves the raw identity after Apply mutates the private documents.
func (p *Shaping) Content() any { return p.content }

// Retire releases prepared YAML after application or a deduplicated attempt.
func (p *Shaping) Retire() {
	if p.preparation != nil {
		p.preparation.shaping = nil
	}
	p.inputs, p.docs, p.spec, p.preparation = nil, nil, nil, nil
}

// Apply MUST retain every document failure while returning the first substitution error.
func (p *Shaping) Apply(_ context.Context, options ShapeOptions) error {
	defer p.Retire()
	var vars map[string]string
	if p.inputs != nil && p.spec.PostBuild != nil {
		vars = manifest.VarsMap(p.spec.PostBuild.Substitute)
	}
	var firstErr error
	for i := range p.docs {
		var changed bool
		p.docs[i], changed = manifest.SanitizeDocument(p.docs[i])
		// Removing SOPS metadata can discard expressions but cannot introduce any.
		if p.inputs == nil {
			continue
		}
		input := p.inputs[i]
		if changed {
			input.data, input.err = values.SubstitutionDocument(p.docs[i], true)
			if len(p.unreadable) != 0 {
				input.names = values.SubstitutionNames(input.data)
			}
		}
		substituted, err := input.apply(&p.docs[i], vars, options, p.unreadable)
		if err != nil {
			p.docs[i].Err = manifest.NewError(manifest.ErrInvalidSubstituteReference, err, "")
			if firstErr == nil {
				firstErr = p.docs[i].Err
			}
			continue
		}
		p.docs[i].Document = substituted
	}
	return firstErr
}

func (p *substitutionDocument) apply(
	doc *manifest.DocOccurrence,
	vars map[string]string,
	options ShapeOptions,
	unreadable map[string]manifest.Reference,
) (map[string]any, error) {
	if p.data == nil && p.err == nil {
		return doc.Document, nil
	}
	work := options.Work
	work.Add(&manifest.WorkCounts{Attempts: 1})
	if p.err != nil {
		work.Finish(p.err)
		return nil, fmt.Errorf("substitute: marshal doc: %w", p.err)
	}
	out, err := Substitute(p.data, vars, options.Strict)
	if err != nil {
		work.Finish(err)
		return nil, err
	}
	if len(unreadable) != 0 {
		for name := range unreadable {
			if _, consumed := p.names[name]; consumed {
				doc.ConsumedUnreadable = append(doc.ConsumedUnreadable, unreadable[name])
			}
		}
		slices.SortFunc(doc.ConsumedUnreadable, func(a, b manifest.Reference) int {
			return cmp.Or(a.Compare(b.NamedResource), strings.Compare(a.Key, b.Key))
		})
	}
	// Flux kustomize.SubstituteVariables uses varSubstitution to preserve YAML-to-JSON scalar semantics.
	data, err := sigsyaml.YAMLToJSON(out)
	if err != nil {
		work.Finish(err)
		return nil, fmt.Errorf("substitute: convert doc to JSON: %w", err)
	}
	var next map[string]any
	if err := json.Unmarshal(data, &next); err != nil {
		work.Finish(err)
		return nil, fmt.Errorf("substitute: unmarshal doc: %w", err)
	}
	if options.Originals != nil {
		id := manifest.DocIdentity(doc.Document)
		if GeneratorHashSeparator(id.Name) >= 0 && id.KindInfo().Data {
			if *options.Originals == nil {
				*options.Originals = make(map[int]map[string]any)
			}
			(*options.Originals)[doc.Ordinal] = doc.Document
		}
	}
	work.Finish(nil)
	return next, nil
}

type renderContent struct {
	Manifest any `json:"Manifest"`
}

// ShapeOptions supplies substitution policy and its physical work counter.
type ShapeOptions struct {
	Strict bool
	Work   *manifest.WorkRecord
	// Originals receives the immutable hash inputs keyed by render stream ordinal.
	Originals *map[int]map[string]any
}
