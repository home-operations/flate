package manifest

import (
	"iter"
	"strings"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// KindInfo contains group-aware admission and reconciliation facts.
type KindInfo struct {
	Group, Kind     string
	Tracked         bool
	Runnable        bool
	Status          bool
	Discovery       bool
	Test            bool
	Parent          bool
	Data            bool
	Structural      bool
	SourceOnly      bool
	TransientOutput bool
	Render          bool
	SourceArtifact  bool
	// TypedLabels reports label storage even when GetLabels returns nil.
	TypedLabels bool
	apiVersion  string
}

var (
	//nolint:gochecknoglobals // API versions are derived once from upstream schemes.
	kustomizeAPIVersion = kustomizev1.GroupVersion.String()
	//nolint:gochecknoglobals // API versions are derived once from upstream schemes.
	helmAPIVersion = helmv2.GroupVersion.String()
	//nolint:gochecknoglobals // API versions are derived once from upstream schemes.
	sourceAPIVersion = sourcev1.GroupVersion.String()
)

// APIVersion returns the Flux API version used by readiness projections.
// Other API groups have no readiness projection.
func (k KindInfo) APIVersion() string {
	switch k.Group {
	case FluxKustomizeDomain:
		return kustomizeAPIVersion
	case HelmReleaseDomain:
		return helmAPIVersion
	case SourceDomain:
		return sourceAPIVersion
	}
	return ""
}

// IsSource preserves source-group membership for unknown identities.
func (k KindInfo) IsSource() bool { return k.Group == SourceDomain }

func (k KindInfo) isArtifactGenerator() bool { return k.Tracked && k.Kind == KindArtifactGenerator }

type kindEntry struct {
	KindInfo

	decode    func(map[string]any) (BaseManifest, error)
	bindLocal func(NamedResource, string) BaseManifest
}

const (
	kindKustomization = iota
	kindHelmRelease
	kindGitRepository
	kindOCIRepository
	kindHelmRepository
	kindHelmChartSource
	kindExternalArtifact
	kindBucket
	kindResourceSet
	kindResourceSetInputProvider
	kindConfigMap
	kindSecret
	kindArtifactGenerator
)

var (
	//nolint:gochecknoglobals // Kind metadata forms an immutable shared inventory.
	kindTable [kindArtifactGenerator + 1]kindEntry
	//nolint:gochecknoglobals // The immutable index shares the kind inventory.
	kindIndex map[string]int
)

// Decoders initialize after package variables because parsing reads this registry.
//
//nolint:gochecknoinits // Decoder registration depends on initialized manifest metadata.
func init() {
	initializeRenderKinds()
	initializeSourceKinds()
	initializeInputKinds()

	kindTable[kindGitRepository].bindLocal = func(id NamedResource, root string) BaseManifest {
		return NewGitRepository(
			sourcev1.GitRepository{
				Name:      id.Name,
				Namespace: id.Namespace,
				Spec:      sourcev1.GitRepositorySpec{URL: "file://" + root},
			},
		)
	}
	kindTable[kindOCIRepository].bindLocal = func(id NamedResource, root string) BaseManifest {
		return newOCIRepository(
			sourcev1.OCIRepository{
				Name:      id.Name,
				Namespace: id.Namespace,
				Spec:      sourcev1.OCIRepositorySpec{URL: "file://" + root},
			},
		)
	}
	kindTable[kindBucket].bindLocal = func(id NamedResource, root string) BaseManifest {
		return newBucket(
			sourcev1.Bucket{
				Name:      id.Name,
				Namespace: id.Namespace,
				Spec:      sourcev1.BucketSpec{Endpoint: "file://" + root, BucketName: id.Name},
			},
		)
	}

	kindIndex = make(map[string]int, len(kindTable))
	for i := range kindTable {
		entry := &kindTable[i]
		kindIndex[entry.Kind] = i
	}
}

// Kinds yields immutable registry values in a stable order.
func Kinds() iter.Seq[KindInfo] {
	return func(yield func(KindInfo) bool) {
		for i := range kindTable {
			if !yield(kindTable[i].KindInfo) {
				return
			}
		}
	}
}

// KindOf returns the actual object's facts. Unknown kinds are untracked and
// preserve their authored namespace.
func KindOf(obj BaseManifest) KindInfo {
	if obj == nil {
		return KindInfo{}
	}
	return obj.kind()
}

// KindInfo returns canonical registry facts for an identity, including absent objects.
func (n NamedResource) KindInfo() KindInfo {
	if i, ok := kindIndex[n.Kind]; ok && kindTable[i].Group == n.Group {
		return kindTable[i].KindInfo
	}
	return KindInfo{Group: n.Group, Kind: n.Kind, TypedLabels: n.isNamespace()}
}

func (n NamedResource) isNamespace() bool { return n.Kind == namespaceKind && n.Group == "" }

// CanBindLocal reports whether the registered source kind can bind this identity locally.
func (n NamedResource) CanBindLocal() bool {
	i, ok := kindIndex[n.Kind]
	return ok && kindTable[i].Group == n.Group && kindTable[i].bindLocal != nil && n.Name != "" && n.Namespace != ""
}

// BindLocal constructs this source's actual local artifact binding.
func (n NamedResource) BindLocal(root string) (BaseManifest, error) {
	if !n.CanBindLocal() {
		return nil, inputf("invalid local source identity %s", n)
	}
	return kindTable[kindIndex[n.Kind]].bindLocal(n, root), nil
}

// Projection stays allocation-free; document admission validates API versions.
func apiGroup(apiVersion string) string {
	before, _, ok := strings.Cut(apiVersion, "/")
	if !ok {
		return ""
	}
	return before
}

func referenceGroup(kind, apiVersion string) string {
	if apiVersion != "" {
		gv, _ := schema.ParseGroupVersion(apiVersion)
		return gv.Group
	}
	return GroupForKind(kind)
}

// GroupForKind uses the canonical registry group when no API version supplies one.
func GroupForKind(kind string) string {
	if i, ok := kindIndex[kind]; ok {
		return kindTable[i].Group
	}
	return ""
}

func initializeRenderKinds() {
	kindTable[kindKustomization] = kindEntry{
		Group:       FluxKustomizeDomain,
		Kind:        KindKustomization,
		TypedLabels: true,
		Tracked:     true,
		Runnable:    true,
		Status:      true,
		Discovery:   true,
		Test:        true,
		Parent:      true,
		Structural:  true,
		Render:      true,
		decode:      func(d map[string]any) (BaseManifest, error) { return parseKustomization(d) },
	}
	kindTable[kindHelmRelease] = kindEntry{
		Group:           HelmReleaseDomain,
		Kind:            KindHelmRelease,
		TypedLabels:     true,
		Tracked:         true,
		Runnable:        true,
		Status:          true,
		Test:            true,
		Parent:          true,
		SourceOnly:      true,
		TransientOutput: true,
		Render:          true,
		decode:          func(d map[string]any) (BaseManifest, error) { return parseHelmRelease(d) },
	}
}

func initializeSourceKinds() {
	kindTable[kindGitRepository] = kindEntry{
		Group:          SourceDomain,
		Kind:           KindGitRepository,
		TypedLabels:    true,
		Tracked:        true,
		Runnable:       true,
		Status:         true,
		Discovery:      true,
		Test:           true,
		SourceArtifact: true,
		decode:         func(d map[string]any) (BaseManifest, error) { return parseGitRepository(d) },
	}
	kindTable[kindOCIRepository] = kindEntry{
		Group:          SourceDomain,
		Kind:           KindOCIRepository,
		TypedLabels:    true,
		Tracked:        true,
		Runnable:       true,
		Status:         true,
		Discovery:      true,
		Test:           true,
		SourceArtifact: true,
		decode:         func(d map[string]any) (BaseManifest, error) { return parseOCIRepository(d) },
	}
	kindTable[kindHelmRepository] = kindEntry{
		Group:     SourceDomain,
		Kind:      KindHelmRepository,
		Tracked:   true,
		Runnable:  true,
		Status:    true,
		Discovery: true,
		Test:      true,
		decode:    func(d map[string]any) (BaseManifest, error) { return parseHelmRepository(d) },
	}
	kindTable[kindHelmChartSource] = kindEntry{
		Group:       SourceDomain,
		Kind:        KindHelmChart,
		TypedLabels: true,
		Tracked:     true,
		Runnable:    true,
		Status:      true,
		Discovery:   true,
		decode:      func(d map[string]any) (BaseManifest, error) { return parseHelmChartSource(d) },
	}
	kindTable[kindExternalArtifact] = kindEntry{
		Group:          SourceDomain,
		Kind:           KindExternalArtifact,
		TypedLabels:    true,
		Tracked:        true,
		Runnable:       true,
		Status:         true,
		Discovery:      true,
		SourceArtifact: true,
		decode:         func(d map[string]any) (BaseManifest, error) { return parseExternalArtifact(d) },
	}
	kindTable[kindBucket] = kindEntry{
		Group:          SourceDomain,
		Kind:           KindBucket,
		TypedLabels:    true,
		Tracked:        true,
		Runnable:       true,
		Status:         true,
		Discovery:      true,
		Test:           true,
		SourceArtifact: true,
		decode:         func(d map[string]any) (BaseManifest, error) { return parseBucket(d) },
	}
}

func initializeInputKinds() {
	kindTable[kindResourceSet] = kindEntry{
		Group:       FluxOperatorDomain,
		Kind:        KindResourceSet,
		TypedLabels: true,
		Tracked:     true,
		Runnable:    true,
		Status:      false,
		Discovery:   true,
		Parent:      true,
		decode:      func(d map[string]any) (BaseManifest, error) { return parseResourceSet(d) },
	}
	kindTable[kindResourceSetInputProvider] = kindEntry{
		Group:       FluxOperatorDomain,
		Kind:        KindResourceSetInputProvider,
		TypedLabels: true,
		Tracked:     true,
		Runnable:    false,
		Status:      false,
		Discovery:   true,
		decode: func(d map[string]any) (BaseManifest, error) {
			return parseResourceSetInputProvider(d)
		},
	}
	kindTable[kindConfigMap] = kindEntry{
		Group:    "",
		Kind:     KindConfigMap,
		Tracked:  true,
		Runnable: false,
		Status:   false,
		Data:     true,
		decode: func(d map[string]any) (BaseManifest, error) {
			return parseConfigMap(d)
		},
	}
	kindTable[kindArtifactGenerator] = kindEntry{
		Group:     SourceExtensionsDomain,
		Kind:      KindArtifactGenerator,
		Tracked:   true,
		Runnable:  true,
		Status:    true,
		Discovery: true,
		decode:    func(d map[string]any) (BaseManifest, error) { return parseRawObject(d) },
	}
	kindTable[kindSecret] = kindEntry{
		Group: "", Kind: KindSecret, Tracked: true, Runnable: false, Status: false, Data: true,
		decode: func(d map[string]any) (BaseManifest, error) { return parseSecret(d) },
	}
}
