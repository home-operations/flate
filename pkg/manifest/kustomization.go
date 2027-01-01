package manifest

import (
	"bytes"
	"cmp"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"
	"maps"
	"reflect"
	"sync"
	"sync/atomic"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	kjson "k8s.io/apimachinery/pkg/util/json"
)

// Kustomization is the Flux Kustomization CR. It bundles the path of a
// local kustomize tree together with the in-cluster materials it produces
// (HelmReleases, HelmRepositories, ConfigMaps, ...).
type Kustomization struct {
	Name      string `json:"name"                yaml:"name"`
	Namespace string `json:"namespace,omitempty" yaml:"namespace,omitempty"`

	kustomizev1.KustomizationSpec `json:",inline" yaml:",inline"`

	projection      *atomic.Pointer[kustomizationProjection]
	diagnosticOwner NamedResource
	diagnosticPath  string
	hasDiagnostic   bool

	Labels      map[string]string `json:"-" yaml:"-"`
	Annotations map[string]string `json:"-" yaml:"-"`
}

// EntryKustomizationID identifies a literal entry by its source and normalized path.
func EntryKustomizationID(source NamedResource, path string) NamedResource {
	name := cmp.Or(NormalizeClaimBase(path), ".")
	if source != BootstrapSourceID {
		name = source.Group + "/" + source.Kind + "/" + source.Namespace + "/" + source.Name + "/" + name
	}
	return NamedResource{
		Group:     kindTable[kindKustomization].Group,
		Kind:      KindKustomization,
		Namespace: internalKustomizationNamespace,
		Name:      name,
	}
}

// NewEntryKustomization constructs an internal producer for an admitted literal entry.
func NewEntryKustomization(source NamedResource, path string, applier NamedResource) *Kustomization {
	id := EntryKustomizationID(source, path)
	return &Kustomization{
		Name:            id.Name,
		Namespace:       id.Namespace,
		Path:            path,
		diagnosticOwner: applier,
		diagnosticPath:  path,
		hasDiagnostic:   true,
		SourceRef: kustomizev1.CrossNamespaceSourceReference{
			Kind:      source.Kind,
			Name:      source.Name,
			Namespace: source.Namespace,
		},
		projection: new(atomic.Pointer[kustomizationProjection]),
	}
}

// GetLabels returns the Kustomization's metadata.labels.
func (k *Kustomization) GetLabels() map[string]string { return k.Labels }

// GetAnnotations returns the Kustomization's metadata.annotations.
func (k *Kustomization) GetAnnotations() map[string]string { return k.Annotations }

// Suspended reports whether reconciliation is paused.
func (k *Kustomization) Suspended() bool { return k.Suspend }

// Named identifies the Kustomization.
func (k *Kustomization) Named() NamedResource {
	return NamedResource{
		Group:     kindTable[kindKustomization].Group,
		Kind:      KindKustomization,
		Namespace: k.Namespace,
		Name:      k.Name,
	}
}

// WithNamespace returns a shallow namespace copy; borrowed payloads MUST remain immutable.
func (k *Kustomization) WithNamespace(namespace string) BaseManifest {
	out := *k
	out.Namespace = namespace
	return &out
}

// ProjectionCompatible reports whether an eligible previous projection can be reused.
func (k *Kustomization) ProjectionCompatible(previous BaseManifest) bool {
	//nolint:errcheck // BaseManifest.ProjectionCompatible requires the same concrete type for both operands.
	p := previous.(*Kustomization)
	return k.TargetNamespace == p.TargetNamespace && k.diagnosticOwner == p.diagnosticOwner &&
		k.diagnosticPath == p.diagnosticPath &&
		k.hasDiagnostic == p.hasDiagnostic
}

// Clone deep-copies mutable fields; store-owned specs MUST remain immutable.
func (k *Kustomization) Clone() *Kustomization {
	out := *k
	k.DeepCopyInto(&out.KustomizationSpec)
	out.Labels = maps.Clone(k.Labels)
	out.Annotations = maps.Clone(k.Annotations)
	return &out
}

func (k *Kustomization) equal(other *Kustomization) bool {
	return k == other || k != nil && other != nil &&
		(k.Labels == nil) == (other.Labels == nil) && maps.Equal(k.Labels, other.Labels) &&
		k.equalExceptLabels(other)
}

func (k *Kustomization) equalExceptLabels(other *Kustomization) bool {
	return k.Name == other.Name && k.Namespace == other.Namespace &&
		k.diagnosticOwner == other.diagnosticOwner &&
		k.diagnosticPath == other.diagnosticPath &&
		k.hasDiagnostic == other.hasDiagnostic &&
		(k.Annotations == nil) == (other.Annotations == nil) && maps.Equal(k.Annotations, other.Annotations) &&
		reflect.DeepEqual(&k.KustomizationSpec, &other.KustomizationSpec)
}

func parseKustomization(doc map[string]any) (*Kustomization, error) {
	var cr kustomizev1.Kustomization
	if err := decodeCR(doc, &cr, "Kustomization", FluxKustomizeDomain); err != nil {
		return nil, err
	}
	// sourceRef validation catches the truncated-YAML case where
	// `name:` (no value, e.g. file ends mid-mapping) decodes silently
	// as empty string. Without this, the failure surfaces as a
	// misleading "kustomization path does not exist" 30 lines later
	// in the reconcile flow.
	if cr.Spec.SourceRef.Kind != "" && cr.Spec.SourceRef.Name == "" {
		return nil, inputf(
			"Kustomization %s/%s: spec.sourceRef.kind=%q but spec.sourceRef.name is empty (check for truncated YAML)",
			cr.Namespace,
			cr.Name,
			cr.Spec.SourceRef.Kind,
		)
	}

	for _, dep := range cr.Spec.DependsOn {
		if dep.Name == "" {
			return nil, inputf("Kustomization missing dependsOn.name")
		}
	}

	return &Kustomization{
		Name:              cr.Name,
		Namespace:         cr.Namespace,
		KustomizationSpec: cr.Spec,
		Labels:            cr.Labels,
		Annotations:       cr.Annotations,
		projection:        new(atomic.Pointer[kustomizationProjection]),
	}, nil
}

// SourceID resolves the authored source against the effective namespace.
func (k *Kustomization) SourceID() NamedResource {
	return Resolve(
		NamedResource{
			Group:     referenceGroup(k.SourceRef.Kind, k.SourceRef.APIVersion),
			Kind:      k.SourceRef.Kind,
			Namespace: k.SourceRef.Namespace,
			Name:      k.SourceRef.Name,
		},
		"",
		k.Namespace,
	)
}

// EffectiveSourceID defaults incomplete execution coordinates without changing authored facts.
func (k *Kustomization) EffectiveSourceID() NamedResource {
	if !k.hasCompleteSource() {
		return BootstrapSourceID
	}
	return k.SourceID()
}

func (k *Kustomization) hasCompleteSource() bool {
	return k.SourceRef.Kind != "" && k.SourceRef.Name != ""
}

// IsFragment identifies patch fragments without a render path or source name.
func (k *Kustomization) IsFragment() bool { return k.Path == "" && k.SourceRef.Name == "" }

// SubstituteStrategy returns the upstream post-build substitution policy.
func (k *Kustomization) SubstituteStrategy() kustomizev1.SubstituteStrategy {
	return (kustomizev1.Kustomization{Spec: k.KustomizationSpec}).GetSubstituteStrategy()
}

type kustomizationSourceField uint8

const (
	noKustomizationSource kustomizationSourceField = iota
	kustomizationSource
	kustomizationContentSource
	kustomizationBootstrapSource
)

type kustomizationReferenceFields struct {
	source          kustomizationSourceField
	targetNamespace bool
	dependencies    int
	substitutions   int
}

func (k *Kustomization) referenceFields(view ReferenceView) kustomizationReferenceFields {
	fields := kustomizationReferenceFields{
		targetNamespace: k.TargetNamespace != "",
		dependencies:    len(k.DependsOn),
	}
	if k.PostBuild != nil {
		fields.substitutions = len(k.PostBuild.SubstituteFrom)
	}
	switch {
	case k.hasCompleteSource():
		fields.source = kustomizationContentSource
	case k.Path != "":
		if view == ReferenceAll {
			fields.source = kustomizationBootstrapSource
		}
	case k.SourceRef.Kind != "" || k.SourceRef.Name != "":
		fields.source = kustomizationSource
	}
	return fields
}

func (k *Kustomization) references(yield func(Reference) bool, view ReferenceView) {
	fields := k.referenceFields(view)
	if fields.source != noKustomizationSource && !k.sourceReference(yield, fields.source) {
		return
	}
	if fields.targetNamespace && !yield(Reference{
		Kind: namespaceKind, Name: k.TargetNamespace, Use: "targetNamespace", Optional: true,
	}) {
		return
	}
	for i := range k.DependsOn[:fields.dependencies] {
		dep := &k.DependsOn[i]
		if !yield(Reference{
			NamedResource: Resolve(NamedResource{
				Group:     kindTable[kindKustomization].Group,
				Kind:      KindKustomization,
				Namespace: dep.Namespace,
				Name:      dep.Name,
			}, "", k.Namespace),
			Use:              dependsOnKey,
			Position:         i,
			ReadyExpr:        referenceExpression(&dep.ReadyExpr),
			Gate:             GateInputs,
			Ordering:         true,
			NamespaceDefault: dep.Namespace == "",
		}) {
			return
		}
	}
	if fields.substitutions == 0 {
		return
	}
	for i, ref := range k.PostBuild.SubstituteFrom[:fields.substitutions] {
		if ref.Kind != KindConfigMap && ref.Kind != KindSecret {
			continue
		}
		if !yield(Reference{
			NamedResource:    Resolve(NamedResource{Kind: ref.Kind, Name: ref.Name}, "", k.Namespace),
			Use:              substituteFromKey,
			Position:         i,
			Optional:         ref.Optional,
			Content:          !ref.Optional && ref.Name != "",
			NamespaceDefault: true,
		}) {
			return
		}
	}
}

func (k *Kustomization) kind() KindInfo { return kindTable[kindKustomization].KindInfo }

// Content returns raw inputs for nil names, or final inputs projected to effective substitutions.
func (k *Kustomization) Content(source any, names map[string]struct{}, active bool) any {
	spec := k.KustomizationSpec
	spec.PostBuild, spec.DependsOn = nil, nil
	var substitution any
	if names != nil {
		type entry struct {
			Present bool
			Value   string
		}
		entries := make(map[string]entry, len(names))
		for name := range names {
			var value string
			var present bool
			if k.PostBuild != nil {
				value, present = k.PostBuild.Substitute[name]
			}
			entries[name] = entry{present, value}
		}
		substitution = struct {
			Active    bool
			Strategy  kustomizev1.SubstituteStrategy
			Variables map[string]entry
		}{active, k.SubstituteStrategy(), entries}
	}
	return struct {
		Source          any
		Name, Namespace string
		Spec            kustomizev1.KustomizationSpec
		Substitution    any
	}{source, k.Name, k.Namespace, spec, substitution}
}

type kustomizationProjection struct {
	raw      []byte
	document map[string]any
}

type kustomizationEncoder struct {
	buffer  bytes.Buffer
	encoder *jsontext.Encoder
	object  kustomizev1.Kustomization
}

var kustomizationEncoders = sync.Pool{New: func() any {
	state := new(kustomizationEncoder)
	state.encoder = jsontext.NewEncoder(&state.buffer)
	return state
}}

// RenderDocument derives a Flux desired document; callers MUST keep it immutable.
func (k *Kustomization) RenderDocument() (map[string]any, error) {
	//nolint:errcheck // kustomizationEncoders.New and RenderDocument publish only *kustomizationEncoder values.
	state := kustomizationEncoders.Get().(*kustomizationEncoder)
	state.buffer.Reset()
	state.encoder.Reset(&state.buffer)
	state.object = kustomizev1.Kustomization{
		APIVersion: FluxKustomizeDomain + "/v1", Kind: KindKustomization,
		Name: k.Name, Namespace: k.Namespace, Labels: k.Labels, Annotations: k.Annotations,
		Spec: k.KustomizationSpec,
	}
	defer func() {
		state.object = kustomizev1.Kustomization{}
		kustomizationEncoders.Put(state)
	}()
	err := jsonv2.MarshalEncode(state.encoder, &state.object, json.DefaultOptionsV1())
	raw := state.buffer.Bytes()
	if err != nil {
		return nil, NewError(ErrInput, fmt.Errorf("project Kustomization spec: %w", err), "")
	}
	if k.projection != nil {
		if cached := k.projection.Load(); cached != nil && bytes.Equal(raw, cached.raw) {
			return cached.document, nil
		}
	}
	var doc map[string]any
	if err := kjson.Unmarshal(raw, &doc); err != nil {
		return nil, NewError(ErrInput, fmt.Errorf("project Kustomization spec: %w", err), "")
	}
	if k.projection != nil {
		k.projection.Store(&kustomizationProjection{raw: bytes.Clone(raw), document: doc})
	}
	return doc, nil
}

func (*Kustomization) outputFields() string {
	return "spec.interval spec.retryInterval spec.timeout spec.wait spec.prune spec.deletionPolicy spec.force\n" +
		"spec.healthChecks.apiVersion spec.healthChecks.kind spec.healthChecks.name spec.healthChecks.namespace\n" +
		"spec.healthCheckExprs.apiVersion spec.healthCheckExprs.kind spec.healthCheckExprs.current " +
		"spec.healthCheckExprs.failed spec.healthCheckExprs.inProgress\n" +
		" spec.dependsOn.name spec.dependsOn.namespace spec.dependsOn.readyExpr"
}

func (k *Kustomization) sourceReference(yield func(Reference) bool, field kustomizationSourceField) bool {
	id, use := BootstrapSourceID, ""
	if field != kustomizationBootstrapSource {
		id, use = k.SourceID(), sourceKey
	}
	return yield(Reference{
		NamedResource:    id,
		sourceRoles:      bindsSource | readsSourceTree,
		Use:              use,
		Content:          field == kustomizationContentSource,
		Gate:             GateInputs | GateArtifacts,
		Artifact:         true,
		ArtifactStages:   GateInputs | GateArtifacts,
		NamespaceDefault: use != "" && k.SourceRef.Namespace == "",
	})
}
