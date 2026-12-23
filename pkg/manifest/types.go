package manifest

import (
	"cmp"
	"iter"
	"maps"
	"slices"
	"strings"

	meta "github.com/fluxcd/pkg/apis/meta"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/home-operations/flate/internal/core/referencerole"
)

// LocalObjectReference is a name-only reference to a same-namespace
// resource (Secret, ConfigMap, ...). Aliased to fluxcd/pkg/apis/meta
// so flate's structs unmarshal Flux CRs without a field-by-field copy.
type LocalObjectReference = meta.LocalObjectReference

// ValuesReference is a reference to a values-bearing ConfigMap or
// Secret on a HelmRelease.spec.valuesFrom. Aliased to upstream meta
// for the same reason — and to inherit GetValuesKey().
type ValuesReference = meta.ValuesReference

// NamedResource uniquely identifies a Kubernetes resource by group, kind,
// namespace and name. Empty Group means core; version is not identity.
// Values are comparable and safe to use as map keys.
type NamedResource struct {
	Group     string `json:"group,omitempty"     yaml:"group,omitempty"`
	Kind      string `json:"kind"                yaml:"kind"`
	Namespace string `json:"namespace,omitempty" yaml:"namespace,omitempty"`
	Name      string `json:"name"                yaml:"name"`
}

// IsCRD reports whether the identity is a Kubernetes CustomResourceDefinition.
func (n NamedResource) IsCRD() bool {
	return n.Group == apix.GroupName && n.Kind == KindCustomResourceDefinition
}

// IsArtifactGenerator matches the registered group and kind.
func (n NamedResource) IsArtifactGenerator() bool {
	return n.KindInfo().isArtifactGenerator()
}

// ReportHidden reports whether the identity is internal to reconciliation reports.
func (n NamedResource) ReportHidden() bool {
	return n.internalKustomization() || n == BootstrapSourceID
}

func (n NamedResource) internalKustomization() bool {
	return n.Group == FluxKustomizeDomain && n.Kind == KindKustomization &&
		n.Namespace == internalKustomizationNamespace
}

// Resolve applies forced, authored and fallback namespace precedence without changing other fields.
func Resolve(id NamedResource, forced, fallback string) NamedResource {
	id.Namespace = cmp.Or(forced, id.Namespace, fallback)
	return id
}

// NamespacedName returns "namespace/name", or just "name" when
// cluster-scoped.
func (n NamedResource) NamespacedName() string {
	if n.Namespace == "" || n.internalKustomization() {
		return n.Name
	}
	return n.Namespace + "/" + n.Name
}

// KindLabel returns "kind.group", omitting an empty group.
func (n NamedResource) KindLabel() string {
	kind := n.Kind
	if n.Group != "" {
		kind += "." + n.Group
	}
	return kind
}

// String displays "kind.group/namespace/name", omitting empty group and namespace.
func (n NamedResource) String() string {
	return n.KindLabel() + "/" + n.NamespacedName()
}

// Compare orders NamedResources by (kind, group, namespace, name), returning
// -1, 0, or +1 per [cmp.Compare] semantics.
func (n NamedResource) Compare(other NamedResource) int {
	return cmp.Or(
		cmp.Compare(n.Kind, other.Kind),
		cmp.Compare(n.Group, other.Group),
		cmp.Compare(n.Namespace, other.Namespace),
		cmp.Compare(n.Name, other.Name),
	)
}

// BaseManifest is the sealed interface for parsed domain objects.
// Implementations own their dependency walk and MUST keep embedded specs immutable.
type BaseManifest interface {
	// WithNamespace changes only the internal namespace, retaining immutable borrowed payloads.
	WithNamespace(string) BaseManifest
	// ProjectionCompatible reports whether the desired receiver can reuse the previous projection.
	// Both MUST be non-nil, the same concrete type and eligible under the caller's
	// source-state and projected-identity lifecycle; metadata namespaces may differ.
	ProjectionCompatible(previous BaseManifest) bool
	Named() NamedResource
	// GetLabels returns borrowed typed labels. KindOf identifies objects with typed label storage.
	GetLabels() map[string]string
	// Composition returns source exclusions and include inputs in authored order.
	Composition() ArtifactComposition
	// SourcePath returns the source identity and authored path, or zero values when absent.
	SourcePath() (NamedResource, string, bool)
	// ChartDisplaySource returns the source for chart version inference, or zero values when inapplicable.
	ChartDisplaySource() (NamedResource, bool)
	Suspended() bool
	ReferenceCapacity() ReferenceLimits
	EmissionPolicy() EmissionPolicy
	kind() KindInfo
	catalog(NamedResource) BaseManifest
	producerTargets([]NamedResource) []ProducerTarget
}

// DependencyRef is a compact prerequisite identity and optional CEL gate.
type DependencyRef struct {
	NamedResource

	// ReadyExpr borrows an immutable authored expression and replaces built-in readiness when non-empty.
	ReadyExpr *string
	// Artifact requires acquired filesystem content after readiness.
	Artifact bool
	// ArtifactOnly accepts readable content before readiness and rejects ready sources without it.
	ArtifactOnly bool
	// RequiresDeclaration prevents readable stale content from replacing an absent declaration.
	RequiresDeclaration bool
	// ChartSource retains chart-source context on acquisition failures and skips.
	ChartSource bool
}

// GateStage selects the prerequisites needed at a reconciliation checkpoint.
type GateStage uint8

// GateParents checks structural owners before any input preparation.
const GateParents GateStage = 0

const (
	// GateInputs waits for ordering and synchronous preparation inputs.
	GateInputs GateStage = 1 << iota
	// GateArtifacts waits for effective rendering source content.
	GateArtifacts
)

// ReferenceView selects relationships or all reconciliation prerequisites.
type ReferenceView uint8

const (
	// ReferenceRelations selects authored dependencies and resolved source relationships.
	ReferenceRelations ReferenceView = iota
	// ReferenceAll also includes implicit reconciliation prerequisites.
	ReferenceAll
)

type sourceRoles = referencerole.Roles

const (
	bindsSource     = referencerole.BindSource
	readsSourceTree = referencerole.ReadSourceTree
)

// Reference contains transient facts for one authored dependency or resolved source.
// Retained references MUST be cloned; iteration borrows immutable manifest fields.
type Reference struct {
	DependencyRef

	// Use is source, chart, dependsOn, valuesFrom, substituteFrom, secretRef,
	// certSecretRef, proxySecretRef, inputsFrom, selectors, namespaceSelector, artifact,
	// include, materializer or targetNamespace.
	// Empty selects an implicit gate only.
	Use string
	// Position indexes the authored field; credentials use secret=0, cert=1, proxy=2.
	Position int
	// Optional permits an absent target under the reference's data policy.
	Optional bool
	// Content selects changed-only content dependents; ordering edges are false.
	Content bool
	// Gate selects reconciliation checkpoints without changing Content edges.
	Gate GateStage
	// ArtifactStages selects checkpoints requiring filesystem content.
	ArtifactStages GateStage
	// Ordering permits changed-only pruning of an ordering prerequisite.
	Ordering bool
	// Subtree makes each file declaration cover its descendant paths.
	Subtree bool
	// Files borrows immutable source-relative input declarations.
	Files []string
	// ChartPath declares a source-relative chart directory or archive; dot selects the root.
	ChartPath string
	// Selector borrows provider membership criteria.
	Selector *metav1.LabelSelector
	// Key selects the consumed data entry; empty means all entries.
	Key string
	// NamespaceDefault records a namespace inherited from the consumer.
	NamespaceDefault bool
	// Acquisition leaves unknown input proof to the source acquisition policy.
	Acquisition bool
	sourceRoles //nolint:embeddedstructfieldcheck // Share the trailing boolean padding to keep references compact.
}

// Clone owns the mutable containers borrowed by a reference.
func (r Reference) Clone() Reference {
	r.Files = slices.Clone(r.Files)
	r.Selector = r.Selector.DeepCopy()
	if r.ReadyExpr != nil {
		expression := *r.ReadyExpr
		r.ReadyExpr = &expression
	}
	return r
}

// DataInput reports whether the reference selects a key and whether it consumes data.
func (r Reference) DataInput() (keyed, ok bool) { //nolint:nonamedreturns // The names distinguish the two boolean results.
	switch r.Use {
	case valuesFromKey:
		return true, true
	case substituteFromKey:
		return false, true
	default:
		return false, false
	}
}

// ContentInput reports whether a reference carries affected or required input content.
func (r Reference) ContentInput() bool {
	if r.Content || r.Name == "" {
		return r.Content
	}
	keyed, data := r.DataInput()
	return data && !keyed
}

// IsSource classifies relation use without implying a publication binding.
func (r Reference) IsSource() bool {
	return r.Use == sourceKey || r.Use == chartKey || r.Use == artifactKey
}

// BindsSource excludes a producer's generated chart from its backing inputs.
func (r Reference) BindsSource() bool {
	return r.sourceRoles&bindsSource != 0 || r.artifactTreeInput()
}

// ReadsSourceTree permits bootstrap aliases for references that read files inside a source tree.
func (r Reference) ReadsSourceTree() bool {
	return r.sourceRoles&readsSourceTree != 0 || r.artifactTreeInput()
}

func (r Reference) artifactTreeInput() bool {
	return r.Use == artifactKey && r.ArtifactOnly
}

// AffectedInput includes source relations even when they carry no content edge.
func (r Reference) AffectedInput() bool {
	if r.Content || r.IsSource() || r.Use == "inputsFrom" {
		return true
	}
	keyed, data := r.DataInput()
	return data && (keyed || r.Name != "")
}

// References yields dependencies in source-field order for the selected view without deduplication.
// The object and its embedded spec MUST remain immutable during iteration.
// Direct SDK objects MUST satisfy their reference schemas, including valid explicit API versions.
// Before walking a directly constructed ResourceSet, prepare each dependsOn GVK with
// KindOf on a RawObject carrying its APIVersion and Kind, then Namespaced. ParseDoc does this at admission.
// Concrete dispatch keeps yield out of interface calls so iteration closures stay on the stack.
func References(obj BaseManifest, view ReferenceView) iter.Seq[Reference] {
	return func(yield func(Reference) bool) {
		if obj == nil {
			return
		}
		composition := obj.Composition()
		active := true
		ordinary := yield
		if composition.Composed() {
			ordinary = func(ref Reference) bool {
				active = yield(ref)
				return active
			}
		}
		switch obj := obj.(type) {
		case *Kustomization:
			obj.references(ordinary, view)
		case *HelmRelease:
			obj.references(ordinary)
		case *ResourceSet:
			obj.references(ordinary)
		case *ResourceSetInputProvider:
			obj.references(ordinary)
		case *HelmChartSource:
			obj.references(ordinary)
		case *GitRepository:
			obj.references(ordinary)
		case *OCIRepository:
			obj.references(ordinary)
		case *HelmRepository:
			obj.references(ordinary)
		case *Bucket:
			obj.references(ordinary)
		case *ExternalArtifact:
			obj.references(ordinary)
		case *RawObject:
			obj.references(ordinary)
		}
		if !active {
			return
		}
		for i := range composition.Includes {
			if !yield(composition.Includes[i].Reference) {
				return
			}
		}
	}
}

func credentialReferences(yield func(Reference) bool, namespace string, refs ...*LocalObjectReference) bool {
	uses := [...]string{secretRefKey, "certSecretRef", "proxySecretRef"}
	for i, ref := range refs {
		if ref != nil && !yield(Reference{
			NamedResource: Resolve(NamedResource{Kind: KindSecret, Name: ref.Name}, "", namespace),
			Use:           uses[i], Position: i, Content: true, NamespaceDefault: true, Acquisition: true,
		}) {
			return false
		}
	}
	return true
}

// DrainLevel controls dependency failure classification at the DAG fixpoint.
type DrainLevel uint8

const (
	// DrainNone parks unsatisfied dependencies during normal operation.
	DrainNone DrainLevel = iota
	// DrainCascade fails absent dependencies and unsatisfied ready expressions.
	DrainCascade
	// DrainForce also fails present dependencies that remain pending.
	DrainForce
)

// RawObject is the fallback for any Kubernetes document that doesn't
// match a more specific type.
type RawObject struct {
	Kind       string         `json:"kind"                yaml:"kind"`
	APIVersion string         `json:"apiVersion"          yaml:"apiVersion"`
	Name       string         `json:"name"                yaml:"name"`
	Namespace  string         `json:"namespace,omitempty" yaml:"namespace,omitempty"`
	Spec       map[string]any `json:"spec,omitempty"      yaml:"spec,omitempty"`

	labels    map[string]string
	generator *artifactGeneratorDecode
}

func (r *RawObject) equal(other *RawObject) bool {
	return r != nil && other != nil && r.Kind == other.Kind && r.APIVersion == other.APIVersion &&
		r.Name == other.Name && r.Namespace == other.Namespace && maps.Equal(r.labels, other.labels) && ValueEqual(r.Spec, other.Spec)
}

func (r *RawObject) labelInput() map[string]any { return r.Spec }

// Named identifies the resource.
func (r *RawObject) Named() NamedResource {
	return NamedResource{Group: apiGroup(r.APIVersion), Kind: r.Kind, Namespace: r.Namespace, Name: r.Name}
}

// Suspended reports whether reconciliation is paused on this resource.
func (r *RawObject) Suspended() bool { return false }

// GetLabels must preserve Namespace selector inputs across both sides of a comparison.
func (r *RawObject) GetLabels() map[string]string { return r.labels }

// ReconcileMetadata retains document inputs that affect artifact generation.
type ReconcileMetadata struct {
	UID      string
	Disabled bool
	Consumes bool
}

// ReconcileInput preserves consumed metadata separately from unrelated document fields.
func (r *RawObject) ReconcileInput(doc map[string]any) ReconcileMetadata {
	if !r.isArtifactGenerator() {
		return ReconcileMetadata{}
	}
	metadata, _ := doc[metadataKey].(map[string]any)
	uid, _ := metadata["uid"].(string)
	annotations, _ := metadata[annotationsKey].(map[string]any)
	disabled, _ := annotations["source.extensions.fluxcd.io/reconcile"].(string)
	return ReconcileMetadata{UID: uid, Disabled: strings.EqualFold(disabled, "disabled"), Consumes: true}
}

// WithNamespace returns a shallow namespace copy; borrowed payloads MUST remain immutable.
func (r *RawObject) WithNamespace(namespace string) BaseManifest {
	out := *r
	out.Namespace = namespace
	return &out
}

// ProjectionCompatible reports whether an eligible previous projection can be reused.
func (r *RawObject) ProjectionCompatible(BaseManifest) bool { return true }

func parseRawObject(doc map[string]any) (*RawObject, error) {
	apiVersion := DocAPIVersion(doc)
	if err := checkAPIVersion(doc, apiGroup(apiVersion)); err != nil {
		return nil, err
	}
	kind := DocKind(doc)
	if kind == "" {
		return nil, inputf("missing kind")
	}
	metadata := requireMetadata(doc)
	if metadata.missing != "" {
		return nil, inputf("missing %s for %s", metadata.missing, kind)
	}
	spec, _ := doc[specKey].(map[string]any)
	spec = DeepCopyMap(spec)
	raw := &RawObject{
		Kind:       kind,
		APIVersion: apiVersion,
		Name:       metadata.Name,
		Namespace:  metadata.Namespace,
		Spec:       spec,
	}
	if raw.Named().isNamespace() {
		raw.labels = (&unstructured.Unstructured{Object: doc}).GetLabels()
	}
	return raw.initArtifactGeneratorSpec(), nil
}

func (r *RawObject) kind() KindInfo {
	id := r.Named()
	if id.Kind == KindArtifactGenerator {
		info := id.KindInfo()
		info.apiVersion = r.APIVersion
		return info
	}
	return KindInfo{Group: id.Group, Kind: id.Kind, apiVersion: r.APIVersion, TypedLabels: id.isNamespace()}
}

func (r *RawObject) isArtifactGenerator() bool {
	return r.generator != nil && r.generator.kind == r.Kind && r.generator.apiVersion == r.APIVersion ||
		r.Named().IsArtifactGenerator()
}

func referenceExpression(expr *string) *string {
	if *expr == "" {
		return nil
	}
	return expr
}

// ContentInputs yields affected inputs in reverse mode or required execution inputs otherwise.
func ContentInputs(obj BaseManifest, reverse bool) iter.Seq[NamedResource] {
	return func(yield func(NamedResource) bool) {
		for ref := range References(obj, ReferenceRelations) {
			var include bool
			if reverse {
				include = ref.AffectedInput()
			} else {
				include = ref.ContentInput()
			}
			if include && !yield(ref.NamedResource) {
				return
			}
		}
	}
}
