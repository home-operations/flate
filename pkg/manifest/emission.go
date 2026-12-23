package manifest

import (
	"maps"
	"slices"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/home-operations/flate/internal/core/resourcesetinput"
)

//nolint:gochecknoglobals // Ownership keys form an immutable shared inventory.
var ownershipKeys = [...][2]string{
	{FluxKustomizeDomain + "/name", FluxKustomizeDomain + "/namespace"},
	{HelmReleaseDomain + "/name", HelmReleaseDomain + "/namespace"},
	{fluxopv1.OwnerLabelResourceSetName, fluxopv1.OwnerLabelResourceSetNamespace},
}

// EmissionPolicy contains borrowed metadata and decoded-document admission facts.
type EmissionPolicy struct {
	Labels, Annotations         map[string]string
	OwnerKeys, OwnerValues      [2]string
	Owner                       bool
	CommonFirst                 bool
	HookAnnotation              string
	CommonExcludedKind          string
	PreserveEmptyOwnerNamespace bool
	Namespace                   string
	InternalNamespace           bool
	ExcludeChildren             bool
	StringLabels                bool
	DocumentScope               bool
	// Remote output is visible but MUST NOT supply declarations to the local cluster.
	Remote bool
}

// SelectDocument reports output and child admission for a document.
//
//nolint:gocritic // The SDK preserves value method sets and immutable value snapshots.
func (p EmissionPolicy) SelectDocument(doc map[string]any, skipKinds []string) (bool, bool) {
	visible := len(skipKinds) == 0 || !slices.Contains(skipKinds, DocKind(doc))
	return visible, !p.Remote && (visible || !p.ExcludeChildren)
}

// EmittedIdentity preserves internal namespaces without changing output documents.
// The SDK scope resolver MUST be registered before namespace defaulting.
func (p EmissionPolicy) EmittedIdentity(doc map[string]any) NamedResource {
	id := DocIdentity(doc)
	kind := KindInfo{Kind: id.Kind, apiVersion: DocAPIVersion(doc)}
	if p.Namespace != "" && id.Namespace == "" && kind.Namespaced() {
		id.Namespace = p.Namespace
	}
	return id
}

// IsOwnershipLabel reports whether semantic comparison ignores an owner stamp.
func IsOwnershipLabel(key string) bool {
	for _, keys := range ownershipKeys {
		if key == keys[0] || key == keys[1] {
			return true
		}
	}
	return false
}

// WithoutOwnershipLabels removes reconciliation stamps from a borrowed declaration document.
// The returned document MUST remain immutable and can share unchanged containers.
func WithoutOwnershipLabels(document map[string]any) map[string]any {
	metadata, _ := document[metadataKey].(map[string]any)
	labels, present := metadata["labels"].(map[string]any)
	if !present {
		return document
	}
	var retained map[string]any
	for key := range labels {
		if IsOwnershipLabel(key) {
			if retained == nil {
				retained = maps.Clone(labels)
			}
			delete(retained, key)
		}
	}
	if len(labels) != 0 && retained == nil {
		return document
	}
	metadata = maps.Clone(metadata)
	if len(retained) == 0 {
		delete(metadata, "labels")
	} else {
		metadata["labels"] = retained
	}
	out := maps.Clone(document)
	out[metadataKey] = metadata
	return out
}

// EmissionPolicy returns Kustomization overlays and target-namespace admission.
func (k *Kustomization) EmissionPolicy() EmissionPolicy {
	p := EmissionPolicy{
		OwnerKeys:   ownershipKeys[0],
		OwnerValues: [2]string{k.Name, k.Namespace},
		Owner:       k.Name != "" && !k.hasDiagnostic,
		Namespace:   k.TargetNamespace,
		Remote:      k.KubeConfig != nil,
	}
	p.DocumentScope = k.hasDiagnostic
	if k.CommonMetadata != nil {
		p.Labels, p.Annotations = k.CommonMetadata.Labels, k.CommonMetadata.Annotations
	}
	p.StringLabels = p.Owner || len(p.Labels) > 0
	return p
}

// EmissionPolicy returns HelmRelease overlays, hook exclusions and child admission.
func (h *HelmRelease) EmissionPolicy() EmissionPolicy {
	p := EmissionPolicy{
		OwnerKeys: ownershipKeys[1], OwnerValues: [2]string{h.Name, h.Namespace}, Owner: true,
		CommonFirst: true, HookAnnotation: "helm.sh/hook", CommonExcludedKind: KindCustomResourceDefinition,
		PreserveEmptyOwnerNamespace: true, Namespace: h.ReleaseNamespace(), ExcludeChildren: true,
		Remote: h.KubeConfig != nil,
	}
	if h.CommonMetadata != nil {
		p.Labels, p.Annotations = h.CommonMetadata.Labels, h.CommonMetadata.Annotations
	}
	return p
}

// EmissionPolicy returns ResourceSet overlays and internal-only namespace admission.
func (r *ResourceSet) EmissionPolicy() EmissionPolicy {
	p := EmissionPolicy{
		OwnerKeys: ownershipKeys[2], OwnerValues: [2]string{r.Name, r.Namespace}, Owner: true,
		PreserveEmptyOwnerNamespace: true, Namespace: r.Namespace, InternalNamespace: true,
	}
	if r.CommonMetadata != nil {
		p.Labels, p.Annotations = r.CommonMetadata.Labels, r.CommonMetadata.Annotations
	}
	return p
}

// EmissionPolicy must not apply child overlays to fetched repository content.
func (*GitRepository) EmissionPolicy() EmissionPolicy { return EmissionPolicy{} }

// EmissionPolicy must not apply child overlays to fetched OCI content.
func (*OCIRepository) EmissionPolicy() EmissionPolicy { return EmissionPolicy{} }

// EmissionPolicy must not apply child overlays to a chart index.
func (*HelmRepository) EmissionPolicy() EmissionPolicy { return EmissionPolicy{} }

// EmissionPolicy must not apply child overlays to a fetched chart.
func (*HelmChartSource) EmissionPolicy() EmissionPolicy { return EmissionPolicy{} }

// EmissionPolicy must not apply child overlays to external artifact content.
func (*ExternalArtifact) EmissionPolicy() EmissionPolicy { return EmissionPolicy{} }

// EmissionPolicy must not apply child overlays to fetched bucket content.
func (*Bucket) EmissionPolicy() EmissionPolicy { return EmissionPolicy{} }

// EmissionPolicy must not grant child admission to input providers.
func (*ResourceSetInputProvider) EmissionPolicy() EmissionPolicy { return EmissionPolicy{} }

// EmissionPolicy must not grant child admission to data objects.
func (*ConfigMap) EmissionPolicy() EmissionPolicy { return EmissionPolicy{} }

// EmissionPolicy must not grant child admission to data objects.
func (*Secret) EmissionPolicy() EmissionPolicy { return EmissionPolicy{} }

// EmissionPolicy must not grant typed producer overlays to raw declarations.
func (*RawObject) EmissionPolicy() EmissionPolicy { return EmissionPolicy{} }

// MatchesNamespace reports whether the target can belong to the producer's namespace projection.
func (p EmissionPolicy) MatchesNamespace(target NamedResource) bool {
	if p.Remote {
		return false
	}
	return p.InternalNamespace || p.ExcludeChildren || p.Namespace == "" || HasEnvsubstReference(p.Namespace) ||
		target.Namespace == "" || !target.KindInfo().Namespaced() || target.Namespace == p.Namespace
}

// Stamp applies producer overlays to caller-owned decoded documents before substitution.
func (p EmissionPolicy) Stamp(docs []DocOccurrence) {
	if !p.Owner && len(p.Labels) == 0 && len(p.Annotations) == 0 {
		return
	}
	for _, occurrence := range docs {
		if occurrence.Err != nil || occurrence.Document == nil {
			continue
		}
		stampDocument(&p, occurrence.Document)
	}
}

const (
	ownerLabelCount = 2
)

func stampDocument(p *EmissionPolicy, doc map[string]any) {
	resourceSet := p.OwnerKeys == ownershipKeys[2]
	if resourceSet && resourcesetinput.DelegatedNamespace(doc) {
		return
	}
	md := ensureMetadata(doc)
	hook := func() bool {
		if p.HookAnnotation == "" {
			return false
		}
		annotations, _ := md[annotationsKey].(map[string]any)
		_, found := annotations[p.HookAnnotation]
		return found
	}
	owner := func() {
		if !p.Owner || hook() {
			return
		}
		labels, _ := md["labels"].(map[string]any)
		if labels == nil {
			labels = make(map[string]any, ownerLabelCount)
			md["labels"] = labels
		}
		labels[p.OwnerKeys[0]] = p.OwnerValues[0]
		if p.OwnerValues[1] != "" || p.PreserveEmptyOwnerNamespace {
			labels[p.OwnerKeys[1]] = p.OwnerValues[1]
		}
	}
	if !p.CommonFirst {
		owner()
	}
	if !hook() && (p.CommonExcludedKind == "" || DocKind(doc) != p.CommonExcludedKind) {
		if resourceSet {
			stampResourceSetCommon(p, doc)
		} else {
			mergeStringMap(md, "labels", p.Labels)
			mergeStringMap(md, annotationsKey, p.Annotations)
		}
	}
	if p.CommonFirst {
		owner()
	}
}

func stampResourceSetCommon(p *EmissionPolicy, doc map[string]any) {
	object := unstructured.Unstructured{Object: doc}
	if len(p.Labels) != 0 {
		labels := object.GetLabels()
		if labels == nil {
			labels = make(map[string]string, len(p.Labels))
		}
		maps.Copy(labels, p.Labels)
		object.SetLabels(labels)
	}
	if len(p.Annotations) != 0 {
		annotations := object.GetAnnotations()
		if annotations == nil {
			annotations = make(map[string]string, len(p.Annotations))
		}
		maps.Copy(annotations, p.Annotations)
		object.SetAnnotations(annotations)
	}
}
