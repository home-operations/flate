// Package artifactgenerator evaluates ArtifactGenerators and publishes their outputs.
package artifactgenerator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io/fs"

	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/depwait"
	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/pkg/manifest"
)

const generatedLabelCount = 2

// Controller evaluates generated sources through the shared publication lifecycle.
type Controller struct {
	*base.Controller

	cache *cache.Cache
}

// New constructs an ArtifactGenerator controller.
func New(s *store.Store, tasks *task.Service, owner *cache.Cache) *Controller {
	return &Controller{Controller: base.New(s, tasks), cache: owner}
}

type execution struct {
	*Controller

	run base.Execution
}

// Owns reports whether id belongs to the ArtifactGenerator controller.
func (*Controller) Owns(id manifest.NamedResource) bool {
	return id.IsArtifactGenerator()
}

// ReconcileNode returns the captured assessment of ArtifactGenerator evaluation.
func (c *Controller) ReconcileNode(
	ctx context.Context,
	id manifest.NamedResource,
	level manifest.DrainLevel,
	previous schedule.Result,
) *base.Execution {
	ex := &execution{Controller: c}
	ex.run.Init(c.Controller, id)
	ex.run.Take(previous)
	ex.run.Dispatch(ctx, level, ex, (*execution).reconcile)
	return &ex.run
}

type inputIdentity struct {
	Alias      string                 `json:"Alias"`
	Source     manifest.NamedResource `json:"Source"`
	Input      store.ArtifactInput    `json:"Input"`
	Generation uint64                 `json:"Generation,omitempty"`
}

type evaluation struct {
	inputs     map[string]fs.FS
	identity   []inputIdentity
	replayable bool
	selectors  *selectorResults
	copyModes  map[string]cache.CopyMode
	// Projections are borrowed only until Compose returns; outputs reconcile serially.
	projectedInputs []cache.CompositionInput
	projectedCopies []cache.Copy
	repeated        map[[2]string]*cache.StagedCopy
}

func (c *execution) reconcile(ctx context.Context, obj *manifest.RawObject, level manifest.DrainLevel) error {
	var err error
	obj, err = c.run.RequireRefresh(ctx, obj, manifest.GateParents, level)
	if err != nil {
		return err
	}
	id := obj.Named()
	selected, doc, attempt := c.run.Reads.GetEmission(id)
	defer attempt.Finish()
	if selected == nil {
		return nil
	}
	raw, err := validateGenerator(id, selected, doc)
	if err != nil {
		return err
	}
	reconciliation := raw.ReconcileInput(doc)
	uid, disabled, consumes := reconciliation.UID, reconciliation.Disabled, reconciliation.Consumes
	if !consumes {
		return manifest.NewError(manifest.ErrInput, nil, "expected ArtifactGenerator document")
	}
	if disabled {
		return nil
	}
	spec, err := raw.ArtifactGeneratorSpec()
	if err != nil {
		return manifest.NewError(manifest.ErrInput, fmt.Errorf("generator spec: %w", err), "")
	}
	policies, err := compileNamespacePolicies(spec.ManagedNamespaces)
	if err != nil {
		return manifest.NewError(manifest.ErrInput, err, "")
	}
	prepared, err := validateSpec(&spec, id.Namespace)
	if err != nil {
		return manifest.NewError(manifest.ErrInput, fmt.Errorf("generator spec: %w", err), "")
	}
	raw, err = c.run.RequireRefresh(ctx, raw, manifest.GateArtifacts, level)
	if err != nil {
		return err
	}
	localEvaluation, err := c.generatorInputs(raw, &prepared)
	if err != nil {
		return err
	}
	var content any
	if localEvaluation.replayable {
		content = struct {
			Generator manifest.NamedResource
			Spec      manifest.ArtifactGeneratorSpec
			UID       string
			Disabled  bool
			Inputs    []inputIdentity
		}{id, spec, uid, disabled, localEvaluation.identity}
	}
	dedup, err := c.run.FingerprintDedup(ctx, id, content, &store.Emission{})
	if dedup.Reused || err != nil {
		return err
	}
	requests, err := prepared.expand(ctx, id.Namespace, localEvaluation.inputs)
	if err != nil {
		return manifest.NewError(manifest.ErrInput, fmt.Errorf("expand outputs: %w", err), "")
	}
	if localEvaluation.replayable && len(requests) > len(spec.OutputArtifacts) {
		localEvaluation.repeated = make(map[[2]string]*cache.StagedCopy)
	}
	publication := generatorPublication{
		execution:   c,
		id:          id,
		raw:         raw,
		spec:        &prepared,
		policies:    policies,
		uid:         uid,
		fingerprint: dedup.Fingerprint,
		evaluation:  &localEvaluation,
		attempt:     &attempt,
	}
	return publication.render(ctx, requests)
}

func validateGenerator(
	id manifest.NamedResource,
	selected manifest.BaseManifest,
	doc map[string]any,
) (*manifest.RawObject, error) {
	raw, ok := selected.(*manifest.RawObject)
	if !ok {
		return nil, manifest.NewError(manifest.ErrInput, nil, "expected ArtifactGenerator document")
	}
	if doc == nil {
		return nil, manifest.NewError(manifest.ErrInput, nil, "missing authoritative document")
	}
	parsed2, err := manifest.ParseDoc(doc, manifest.ParseDocOptions{})
	parsed := parsed2.Object
	if err != nil {
		return nil, fmt.Errorf("parse generator: %w", err)
	}
	authored, ok := parsed.(*manifest.RawObject)
	if !ok || authored.Named().Group != id.Group || authored.Kind != raw.Kind || authored.Name != raw.Name {
		return nil, manifest.NewError(manifest.ErrInput, nil, "mismatched authoritative document")
	}
	actual, err := json.Marshal(raw.Spec)
	if err != nil {
		return nil, manifest.NewError(manifest.ErrInput, fmt.Errorf("marshal generator spec: %w", err), "")
	}
	expected, err := json.Marshal(authored.Spec)
	if err != nil || !bytes.Equal(actual, expected) {
		return nil, manifest.NewError(manifest.ErrInput, nil, "mismatched generator spec")
	}
	return raw, nil
}

func (c *execution) generatorInputs(raw *manifest.RawObject, prepared *generatorSpec) (evaluation, error) {
	spec := &prepared.declaration
	localEvaluation := evaluation{
		inputs:     make(map[string]fs.FS, len(spec.Sources)),
		replayable: true,
		selectors:  &prepared.selectors,
		copyModes:  prepared.copyModes,
	}
	selections := prepared.readSelections()
	for ref := range manifest.References(raw, manifest.ReferenceRelations) {
		alias := spec.Sources[ref.Position].Alias
		read := store.ArtifactContent | selections[alias]
		artifact, readable := c.run.Reads.ReadableSourceArtifact(ref.NamedResource, read)
		if !readable {
			return evaluation{}, &depwait.BlockedError{Deps: []manifest.NamedResource{ref.NamedResource}}
		}
		if read&store.ArtifactOrigin != 0 && artifact.Metadata["org.opencontainers.image.revision"] == "" {
			read |= store.ArtifactRevision
			c.run.Reads.GetArtifact(ref.NamedResource, read)
		}
		localEvaluation.inputs[alias] = artifact.FS
		identity := inputIdentity{Alias: alias, Source: ref.NamedResource, Input: artifact.Input(read)}
		if artifact.Content == "" {
			// An admitted checkout is stable only within its source view. A new
			// projection of the same checkout must have its own generation.
			if artifact.CheckoutView() && gittree.AdmittedCheckout(inputprojection.Authored(artifact).FS) {
				identity.Generation = c.run.Reads.ContentGeneration(ref.NamedResource)
			}
			localEvaluation.replayable = localEvaluation.replayable && identity.Generation != 0
		}
		localEvaluation.identity = append(localEvaluation.identity, identity)
	}
	return localEvaluation, nil
}

func (s *generatorSpec) readSelections() map[string]store.ArtifactRead {
	if !s.selectors.first[revisionSelector].selector.Marked {
		return nil
	}
	selections := make(map[string]store.ArtifactRead, len(s.declaration.Sources))
	for i := range s.declaration.OutputArtifacts {
		output := &s.declaration.OutputArtifacts[i]
		if alias := s.selectors.revision(output.Revision); alias != "" {
			selections[alias] |= store.ArtifactRevision
		}
		if alias := s.selectors.revision(output.OriginRevision); alias != "" {
			selections[alias] |= store.ArtifactOrigin
		}
	}
	return selections
}
