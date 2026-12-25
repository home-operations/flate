// Package manifesttest serializes upstream objects for test inputs and assertions.
package manifesttest

import (
	"encoding/json"
	urlpath "path"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing/fstest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	sourcev1beta2 "github.com/fluxcd/source-controller/api/v1beta2"
	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	chartv2 "helm.sh/helm/v4/pkg/chart/v2"
	appsv1 "k8s.io/api/apps/v1"
	appsv1beta2 "k8s.io/api/apps/v1beta2"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	"sigs.k8s.io/kustomize/api/resmap"
	"sigs.k8s.io/kustomize/api/types"
	kyaml "sigs.k8s.io/kustomize/kyaml/yaml"
	"sigs.k8s.io/yaml"
)

var objectScheme = sync.OnceValue(func() *runtime.Scheme {
	scheme := runtime.NewScheme()
	register := runtime.NewSchemeBuilder(
		corev1.AddToScheme,
		appsv1.AddToScheme,
		appsv1beta2.AddToScheme,
		batchv1.AddToScheme,
		rbacv1.AddToScheme,
		apix.AddToScheme,
		sourcev1.AddToScheme,
		sourcev1beta2.AddToScheme,
		kustomizev1.AddToScheme,
		helmv2.AddToScheme,
		fluxopv1.AddToScheme,
		watcherv1.AddToScheme,
	)
	if err := register.AddToScheme(scheme); err != nil {
		panic(err)
	}
	return scheme
})

// ConfigMap leaves the API version and kind to the scheme used by Manifests.
func ConfigMap(namespace, name string, data map[string]string) *corev1.ConfigMap {
	return &corev1.ConfigMap{Name: name, Namespace: namespace, Data: data}
}

// Manifests preserves document boundaries for tests that exercise a stream parser.
func Manifests(objects ...runtime.Object) string {
	var stream strings.Builder
	for i, object := range objects {
		if i > 0 {
			stream.WriteString("---\n")
		}
		stream.WriteString(YAML(object))
	}
	return stream.String()
}

// List keeps each item's own GVK, including collections with unrelated kinds.
func List(objects ...runtime.Object) *corev1.List {
	items := make([]runtime.RawExtension, len(objects))
	for i, object := range objects {
		items[i].Raw = JSON(object).Raw
	}
	return &corev1.List{Items: items}
}

// Document converts a typed object to the unstructured form borrowed by the store.
func Document(object runtime.Object) map[string]any {
	doc, err := runtime.DefaultUnstructuredConverter.ToUnstructured(typedInput(object))
	if err != nil {
		panic(err)
	}
	return doc
}

// WithSOPS adds encrypted-file metadata outside the Kubernetes API schema.
func WithSOPS(object runtime.Object, metadata map[string]any) *unstructured.Unstructured {
	doc := Document(object)
	doc["sops"] = metadata
	return &unstructured.Unstructured{Object: doc}
}

// ExternalSecret is a third-party CRD without a linked Go API. An omitted target defaults to the producer's name.
func ExternalSecret(namespace, name, target string) *unstructured.Unstructured {
	object := &unstructured.Unstructured{Object: Document(&metav1.PartialObjectMetadata{
		APIVersion: "external-secrets.io/v1", Kind: "ExternalSecret", Namespace: namespace, Name: name,
	})}
	if target != "" {
		if err := unstructured.SetNestedField(object.Object, target, "spec", "target", "name"); err != nil {
			panic(err)
		}
	}
	return object
}

// Builtin attaches the plugin envelope omitted by Kustomize's configuration types.
func Builtin(name string, plugin resmap.Configurable) *unstructured.Unstructured {
	var object unstructured.Unstructured
	if err := json.Unmarshal(JSON(plugin).Raw, &object.Object); err != nil {
		panic(err)
	}
	object.SetAPIVersion("builtin")
	object.SetKind(strings.TrimSuffix(reflect.TypeOf(plugin).Elem().Name(), "Plugin"))
	object.SetName(name)
	return &object
}

// MergePatch omits zero-value fields which would otherwise overwrite the target's required spec.
func MergePatch[T any](object *T) string {
	empty, err := json.Marshal(new(T))
	if err != nil {
		panic(err)
	}
	body, err := strategicpatch.CreateTwoWayMergePatch(empty, JSON(object).Raw, object)
	if err != nil {
		panic(err)
	}
	return string(body)
}

// JSONPatch supplies the operation array accepted by both Flux and native Kustomize.
func JSONPatch(op, path string, value any) string {
	patch := fluxpatch.JSON6902{Op: op, Path: path}
	if value != nil {
		patch.Value = JSON(value)
	}
	return string(JSON([]fluxpatch.JSON6902{patch}).Raw)
}

// JSON encodes embedded resources and values for Flux API fields.
func JSON(value any) *apix.JSON {
	body, err := json.Marshal(typedInput(value))
	if err != nil {
		panic(err)
	}
	return &apix.JSON{Raw: body}
}

// YAML encodes typed inputs for disk and parser boundaries.
func YAML(value any) string {
	body, err := yaml.Marshal(typedInput(value))
	if err != nil {
		panic(err)
	}
	return string(body)
}

func typedInput(value any) any {
	object, ok := value.(runtime.Object)
	if !ok || !object.GetObjectKind().GroupVersionKind().Empty() {
		return value
	}
	kinds, _, err := objectScheme().ObjectKinds(object)
	if err != nil {
		panic(err)
	}
	object = object.DeepCopyObject()
	object.GetObjectKind().SetGroupVersionKind(kinds[0])
	return object
}

// Resources preserves the declaration order of a native package's input files.
func Resources(files ...string) string {
	if len(files) == 0 {
		// Kustomize omits empty slices. Admission distinguishes an explicit empty resource list from a missing field.
		return YAML(map[string][]string{"resources": {}})
	}
	return YAML(types.Kustomization{Resources: files})
}

// ChartMetadata supplies the chart format required by Helm's loader.
func ChartMetadata(name, version string) string {
	return YAML(chartv2.Metadata{APIVersion: chartv2.APIVersionV2, Name: name, Version: version})
}

// ManifestFile stores the same API stream in an in-memory filesystem.
func ManifestFile(objects ...runtime.Object) *fstest.MapFile {
	return &fstest.MapFile{Data: []byte(Manifests(objects...))}
}

// Truncated leaves one unmatched brace in an otherwise valid JSON document.
func Truncated(object runtime.Object) string {
	body := JSON(object).Raw
	return string(body[:len(body)-1])
}

// Kustomization creates an owner whose input comes from the bootstrap tree.
func Kustomization(namespace, name, path string) *kustomizev1.Kustomization {
	return &kustomizev1.Kustomization{Name: name, Namespace: namespace, Spec: kustomizev1.KustomizationSpec{Path: path}}
}

// GitSource references a GitRepository from a Flux Kustomization.
func GitSource(namespace, name string) kustomizev1.CrossNamespaceSourceReference {
	return kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.GitRepositoryKind, Name: name, Namespace: namespace}
}

// KustomizationFrom binds a Flux owner to an explicit source.
func KustomizationFrom(
	namespace, name, path string,
	source kustomizev1.CrossNamespaceSourceReference,
) *kustomizev1.Kustomization {
	owner := Kustomization(namespace, name, path)
	owner.Spec.SourceRef = source
	return owner
}

// GitRepository constructs a source for a local test repository.
func GitRepository(namespace, name, url string) *sourcev1.GitRepository {
	return &sourcev1.GitRepository{Name: name, Namespace: namespace, Spec: sourcev1.GitRepositorySpec{URL: url}}
}

// SubstituteFrom imports the keys of a required ConfigMap or Secret.
func SubstituteFrom(kind, name string) *kustomizev1.PostBuild {
	return &kustomizev1.PostBuild{SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: kind, Name: name}}}
}

// SetInput serializes a provider input through the Flux operator API.
func SetInput(values map[string]any) fluxopv1.ResourceSetInput {
	in, err := fluxopv1.NewResourceSetInput(nil, values)
	if err != nil {
		panic(err)
	}
	return in
}

// SyncSourcePatch matches the GVK generated by the chosen Flux distribution.
func SyncSourcePatch(kind, version string, meta *metav1.ObjectMeta, address string) fluxpatch.Patch {
	api := metav1.TypeMeta{APIVersion: sourcev1.GroupVersion.Group + "/" + version, Kind: kind}
	if kind == sourcev1.BucketKind {
		patch := &sourcev1.Bucket{TypeMeta: api, ObjectMeta: *meta, Spec: sourcev1.BucketSpec{Endpoint: address}}
		return fluxpatch.Patch{Patch: MergePatch(patch)}
	}
	patch := &sourcev1.OCIRepository{TypeMeta: api, ObjectMeta: *meta, Spec: sourcev1.OCIRepositorySpec{URL: address}}
	return fluxpatch.Patch{Patch: MergePatch(patch)}
}

// HelmSpec keeps the single unquoted values action recognized by the Helm entry projection.
func HelmSpec(object runtime.Object, key string) string {
	doc := Document(object)
	delete(doc, "spec")
	return YAML(doc) + "spec: {{ toYaml .Values." + key + " | nindent 2 }}\n"
}

// MergeDefaults preserves YAML anchors, which the typed decoder resolves away.
func MergeDefaults(explicit *kyaml.RNode, defaults ...types.Kustomization) string {
	doc := kyaml.NewMapRNode(nil)
	aliases := kyaml.NewListRNode()
	for i := range defaults {
		value := kyaml.MustParse(YAML(&defaults[i])).YNode()
		value.Anchor = "defaults" + strconv.Itoa(i)
		doc.YNode().Content = append(doc.YNode().Content, kyaml.NewScalarRNode(value.Anchor).YNode(), value)
		aliases.YNode().Content = append(
			aliases.YNode().Content,
			&kyaml.Node{Kind: kyaml.AliasNode, Alias: value, Value: value.Anchor},
		)
	}
	merge := aliases.YNode()
	if len(defaults) == 1 {
		merge = merge.Content[0]
	}
	doc.YNode().Content = append(
		doc.YNode().Content,
		&kyaml.Node{Kind: kyaml.ScalarNode, Tag: kyaml.MergeTag, Value: "<<"},
		merge,
	)
	if explicit != nil {
		doc.YNode().Content = append(doc.YNode().Content, explicit.YNode().Content...)
	}
	return doc.MustString()
}

// ClusterScopeSchema declares the collection endpoint Kustomize uses to infer cluster scope.
func ClusterScopeSchema(gvk metav1.GroupVersionKind) []byte {
	resource, _ := apimeta.UnsafeGuessKindToResource(schema.GroupVersionKind(gvk))
	endpoint := urlpath.Join("/apis", gvk.Group, gvk.Version, resource.Resource)
	get := map[string]any{"x-kubernetes-action": "get", "x-kubernetes-group-version-kind": gvk}
	return JSON(
		map[string]any{
			"definitions": map[string]apix.JSONSchemaProps{},
			"paths":       map[string]any{endpoint: map[string]any{"get": get}},
		},
	).Raw
}

// RegistryTags encodes the tags/list payload. ORAS keeps its wire type private.
func RegistryTags(name string, tags ...string) string {
	return string(JSON(struct {
		Name string   `json:"name"`
		Tags []string `json:"tags"`
	}{name, tags}).Raw)
}
