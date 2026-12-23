// Package resourceset reconciles flux-operator ResourceSets as
// first-class DAG nodes: wait on dependsOn / inputsFrom RSIPs / the
// structural parent KS, render the RS via the resourceset package, and
// emit every child through the shared emission transaction.
package resourceset

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"strings"

	"github.com/home-operations/flate/internal/core/resourcesetinput"
	"github.com/home-operations/flate/internal/engine/schedule"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/resourceset"
	"github.com/home-operations/flate/internal/engine/source"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/oci"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/pkg/manifest"
)

// Controller orchestrates ResourceSet reconciliation. Reconcile-shaping
// state (Filter, Index, Existence) flows in via Configure exactly once before
// StartLifecycle — the same "config is read-only after StartLifecycle" invariant the KS
// and HR controllers carry, encoded in the embedded *base.Controller.
type Controller struct {
	*base.Controller

	// Inputs fetches registry-backed provider content through the shared OCI owner.
	Inputs *oci.Fetcher
	// Retry controls transient failures during provider acquisition.
	Retry cache.RetryConfig
	cache *cache.Cache
}

type execution struct {
	*Controller

	run    base.Execution
	inputs []resourceset.ProviderInputs
	next   int
}

// New constructs a ResourceSet controller.
func New(s *store.Store, t *task.Service, owner *cache.Cache) *Controller {
	return &Controller{
		Controller: base.New(s, t),
		cache:      owner,
	}
}

func (c *Controller) newExecution(id manifest.NamedResource) *execution {
	execution := &execution{Controller: c}
	execution.run.Init(c.Controller, id)
	return execution
}

// Owns reports whether id belongs to the ResourceSet controller.
func (*Controller) Owns(id manifest.NamedResource) bool {
	return id.Group == manifest.FluxOperatorDomain && id.Kind == manifest.KindResourceSet
}

// ReconcileNode captures one ResourceSet execution for the scheduler.
func (c *Controller) ReconcileNode(
	ctx context.Context,
	id manifest.NamedResource,
	level manifest.DrainLevel,
	previous schedule.Result,
) *base.Execution {
	ex := c.newExecution(id)
	ex.run.Take(previous)
	ex.run.Dispatch(ctx, level, ex, (*execution).reconcile)
	return &ex.run
}

func (c *execution) reconcile(ctx context.Context, rs *manifest.ResourceSet, level manifest.DrainLevel) error {
	var err error
	rs, err = c.run.RequireRefresh(ctx, rs, manifest.GateInputs, level)
	if err != nil {
		return err
	}

	c.inputs, err = resourceset.CollectProviders(rs, resourceset.StoreResolver(&c.run.Reads))
	if err != nil {
		return err
	}
	return c.collect(ctx, rs, level)
}

func (c *execution) collect(ctx context.Context, rs *manifest.ResourceSet, level manifest.DrainLevel) error {
	for c.next < len(c.inputs) {
		input := &c.inputs[c.next]
		provider := input.Declaration
		plan, err := provider.InputPlan()
		if err == nil {
			switch plan.Kind {
			case manifest.ProviderInputLiteral:
				input.Inputs = plan.Inputs
			case manifest.ProviderInputArtifacts:
				input.Inputs, err = resourceset.ArtifactInputs(provider, &c.run.Reads)
			case manifest.ProviderInputUnsupported:
				input.State = resourceset.ProviderInputUnsupported
			case manifest.ProviderInputRegistry:
				return c.acquireProvider(ctx, rs, input, level)
			}
		}
		if err != nil {
			return manifest.NewError(
				manifest.ErrInput,
				fmt.Errorf("ResourceSetInputProvider %s: %w", provider.Named().NamespacedName(), err),
				"",
			)
		}
		c.next++
	}
	return c.render(ctx, rs, level)
}

func (c *execution) acquireProvider(
	ctx context.Context,
	rs *manifest.ResourceSet,
	input *resourceset.ProviderInputs,
	level manifest.DrainLevel,
) error {
	provider := input.Declaration
	if c.Inputs == nil {
		return manifest.NewError(manifest.ErrInput, nil, "registry input fetcher is not configured")
	}
	return c.run.Acquire(
		ctx,
		provider,
		base.Acquisition{
			ProviderOnly: true,
			Fetch: func(ctx context.Context) (source.PreparedFetch, error) {
				return c.Inputs.FetchInputs(ctx, provider, &c.run.Reads, &cache.Policy{Retry: c.Retry})
			},
			Complete: func(ctx context.Context, artifact *store.SourceArtifact, unavailable error, level manifest.DrainLevel) error {
				if !c.run.Reads.Valid() {
					return nil
				}
				if unavailable != nil {
					input.State = resourceset.ProviderInputUnavailable
				} else {
					body, err := fs.ReadFile(artifact.FS, "inputs.json")
					if err != nil {
						return manifest.NewError(manifest.ErrFlux, fmt.Errorf("read provider inputs: %w", err), "")
					}
					if err := json.Unmarshal(body, &input.Inputs); err != nil {
						return manifest.NewError(
							manifest.ErrFlux,
							fmt.Errorf("decode provider inputs: %w", err),
							"",
						)
					}
				}
				c.next++
				return c.collect(ctx, rs, level)
			},
		},
		level)
}

func (c *execution) render(ctx context.Context, rs *manifest.ResourceSet, level manifest.DrainLevel) error {
	id := rs.Named()
	var content any
	var early store.Emission
	defer early.Finish()
	var fingerprint string
	var handled, deduped bool
	docs, warnings, err := resourceset.Render(rs, c.inputs, func(admissionContent any) (bool, error) {
		if c.run.AdmitQualification(func() bool { return c.entryPrecondition(rs) }) {
			return true, nil
		}
		content = admissionContent
		var known bool
		fingerprint, known = c.run.KnownRender(id, admissionContent, &early)
		empty := len(c.inputs) == 0 && len(rs.InputsFrom) != 0 && len(rs.Inputs) == 0
		if !known && !empty {
			return false, c.run.Checkpoint()
		}
		dedup, err := c.run.FingerprintDedupPrepared(ctx, fingerprint, admissionContent, &early)
		fingerprint, handled, deduped = dedup.Fingerprint, dedup.Reused, true
		return handled, err
	}, c.run.Reads.Work().Scope().Record(manifest.WorkEvaluation, ""))
	if c.run.Disposition == store.AssessmentQualificationSettled && err == nil {
		return nil
	}
	for i := range warnings {
		c.run.Reads.AddWarning(warnings[i])
	}
	if err != nil {
		return err
	}
	if handled {
		return c.recordInventory(ctx, id, &early)
	}
	base.PrepareDocuments(rs, docs)
	operations, err := resourcesetinput.CollectDataOperations(len(docs), func(i int) map[string]any {
		return docs[i].Document
	}, false)
	if err != nil {
		return manifest.NewError(manifest.ErrInput, err, "")
	}
	if len(operations.Copies) == 0 && len(operations.Checksums) == 0 {
		return c.emit(ctx, &renderAdmission{
			declaration: rs,
			docs:        docs,
			content:     content,
			fingerprint: fingerprint,
			deduped:     deduped,
		}, &early)
	}
	return c.awaitData(
		ctx,
		&pendingDataRender{declaration: rs, docs: docs, operations: operations, content: content},
		level,
	)
}

type pendingDataRender struct {
	declaration *manifest.ResourceSet
	docs        []manifest.DocOccurrence
	operations  resourcesetinput.DataOperations
	content     any
}

func (c *execution) awaitData(
	ctx context.Context, render *pendingDataRender, level manifest.DrainLevel,
) error {
	var references []manifest.Reference
	for key := range render.operations.External() {
		references = append(references, dataReference(key))
	}
	resume := func(ctx context.Context, _ manifest.DrainLevel, inputs []values.Result) error {
		if err := c.run.Checkpoint(); err != nil {
			return err
		}
		return c.applyData(ctx, render, inputs)
	}
	if len(references) == 0 {
		return resume(ctx, level, nil)
	}
	inputs, err := c.run.DataInputs(ctx, render.declaration, c.run.Data(), references...)
	if err != nil {
		return err
	}
	return c.run.AwaitData(ctx, base.DataWait{Inputs: inputs, Resume: resume}, level)
}

type dataFingerprint struct {
	ID     manifest.NamedResource
	Effect values.Effect
	Fields *values.SourceData
}

func (c *execution) applyData(
	ctx context.Context, render *pendingDataRender, inputs []values.Result,
) error {
	var fields []dataFingerprint
	var external map[resourcesetinput.ResourceKey]*values.SourceData
	if len(inputs) != 0 {
		fields = make([]dataFingerprint, 0, len(inputs))
		external = make(map[resourcesetinput.ResourceKey]*values.SourceData, len(inputs))
	}
	for i := range inputs {
		input := &inputs[i]
		id, material := input.ID(), input.WholeData()
		fields = append(fields, dataFingerprint{ID: id, Effect: input.Effect(), Fields: material})
		external[resourcesetinput.ResourceKey{Kind: id.Kind, Namespace: id.Namespace, Name: id.Name}] = material
	}
	content := struct {
		Declaration any
		Data        []dataFingerprint
	}{Declaration: render.content, Data: fields}
	documents := make([]map[string]any, len(render.docs))
	for i := range render.docs {
		documents[i] = render.docs[i].Document
	}
	omitted, err := resourceset.ApplyDataOperations(documents, &render.operations, external)
	if err != nil {
		return err
	}
	for _, id := range omitted {
		if material, external := external[id]; external && material == nil {
			continue
		}
		result := values.Resolve(&values.ResolveRequest{Reference: dataReference(id), Permission: c.Missing})
		if err := result.Err(); err != nil {
			return err
		}
		result.ReportWarnings(&c.run.Reads)
	}
	var attempt store.Emission
	defer attempt.Finish()
	return c.emit(ctx, &renderAdmission{declaration: render.declaration, docs: render.docs, content: content}, &attempt)
}

func dataReference(key resourcesetinput.ResourceKey) manifest.Reference {
	return manifest.Reference{
		Kind: key.Kind, Namespace: key.Namespace, Name: key.Name,
		Use: resourcesetinput.DataUse, Content: true,
	}
}

type renderAdmission struct {
	declaration *manifest.ResourceSet
	docs        []manifest.DocOccurrence
	content     any
	fingerprint string
	deduped     bool
}

func (c *execution) emit(ctx context.Context, admission *renderAdmission, attempt *store.Emission) error {
	rs, docs := admission.declaration, admission.docs
	id := rs.Named()
	fingerprint := admission.fingerprint
	if !admission.deduped {
		dedup, err := c.run.FingerprintDedupPrepared(ctx, fingerprint, admission.content, attempt)
		if err != nil {
			// Invalid reads can retire admission while the finalized documents remain reusable.
			if fingerprint != "" && !c.run.Reads.Valid() {
				c.prepareOutput(rs, docs, attempt, fingerprint)
			}
			return err
		}
		if dedup.Reused {
			return c.recordInventory(ctx, id, attempt)
		}
		fingerprint = dedup.Fingerprint
	}
	_, _, *attempt = c.run.Reads.GetEmission(id)
	c.prepareOutput(rs, docs, attempt, fingerprint)
	if err := c.run.Emit(ctx, id, attempt, nil); err != nil {
		return err
	}
	return c.recordInventory(ctx, id, attempt)
}

func (c *execution) prepareOutput(
	rs *manifest.ResourceSet, docs []manifest.DocOccurrence, attempt *store.Emission, fingerprint string,
) {
	children := c.run.ParseChildren(rs, docs, manifest.ParseDocOptions{})
	attempt.Fingerprint = fingerprint
	attempt.Children, attempt.Manifests, attempt.Failures = children.Children, children.Visible, children.Failures
	attempt.Complete = true
}

func (c *execution) recordInventory(ctx context.Context, id manifest.NamedResource, attempt *store.Emission) error {
	if c.cache == nil || !c.cache.CanPersistRenders() {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("context: %w", err)
		}
		return nil
	}
	sources := attempt.SourcePaths()
	if sources == nil {
		return nil
	}
	return cache.RecordInventory(

		ctx,

		c.cache,

		cache.AcceptedInventory[*strings.Reader]{
			Key:        attempt.Fingerprint,
			Work:       c.run.Reads.Work().Scope().RenderWork().History(),
			Acceptance: attempt.Fingerprint,
			History: cache.RenderHistory{
				Owner:   id,
				Sources: sources,
			},
			Content: strings.NewReader(
				attempt.Fingerprint,
			),
		},
	)
}

func (c *execution) entryPrecondition(rs *manifest.ResourceSet) bool {
	complete := true
	inputs := func(yield func([]byte) bool) {
		for _, provider := range c.inputs {
			if provider.State != resourceset.ProviderInputEvaluated {
				complete = false
				continue
			}
			data, err := json.Marshal(provider.Inputs)
			if err != nil {
				complete = false
				return
			}
			if !yield(data) {
				return
			}
		}
	}
	_, possible := manifest.ProjectProducer(rs, inputs)
	return possible || !complete
}
