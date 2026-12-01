package resourcesetinput

import (
	"fmt"
	"iter"
	"maps"
	"slices"
	"strings"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	configMapKind = "ConfigMap"
	secretKind    = "Secret"
)

// DataUse requests the whole object so transforms retain binary data and type.
const DataUse = "resourceSetData"

// DelegatedNamespace identifies the Namespace whose common metadata belongs to ArtifactGenerator.
func DelegatedNamespace(doc map[string]any) bool {
	if doc["apiVersion"] != "v1" || doc["kind"] != "Namespace" {
		return false
	}
	obj := unstructured.Unstructured{Object: doc}
	_, found := obj.GetAnnotations()[fluxopv1.ArtifactGeneratorExternalFinalizerAnnotation]
	return found
}

// Copy reads its source from the store even when a pending document has the same identity.
type Copy struct {
	Source   ResourceKey
	Document int
}

// Checksum retains reference order and repeated operands for the digest.
type Checksum struct {
	Annotations map[string]any
	Sources     []ResourceKey
}

// DataOperations separates pending checksum inputs from external reads.
type DataOperations struct {
	Copies     []Copy
	Checksums  []Checksum
	Pending    map[ResourceKey]int
	Unresolved bool
}

// CollectDataOperations borrows documents until the caller applies the operations.
func CollectDataOperations(count int, document func(int) map[string]any, partial bool) (DataOperations, error) {
	var operations DataOperations
	for index := range count {
		doc := document(index)
		if err := operations.collectCopy(doc, index, partial); err != nil && !partial {
			return DataOperations{}, err
		}
		if hasChecksum(doc, partial) {
			if err := operations.collectChecksums(doc, partial); err != nil {
				return DataOperations{}, err
			}
		}
	}
	if len(operations.Checksums) != 0 {
		operations.Pending = make(map[ResourceKey]int)
		for index := range count {
			key := Key(document(index))
			if key.Kind == configMapKind || key.Kind == secretKind {
				// Upstream indexes pending objects by kind and authored identity.
				key.Group = ""
				operations.Pending[key] = index
			}
		}
	}
	return operations, nil
}

// External preserves first mention order so input identity and diagnostics stay deterministic.
func (o *DataOperations) External() iter.Seq[ResourceKey] {
	return func(yield func(ResourceKey) bool) {
		seen := map[ResourceKey]struct{}{}
		next := func(key ResourceKey) bool {
			if _, found := seen[key]; found {
				return true
			}
			seen[key] = struct{}{}
			return yield(key)
		}
		for _, operation := range o.Copies {
			if !next(operation.Source) {
				return
			}
		}
		for _, checksum := range o.Checksums {
			for _, key := range checksum.Sources {
				if _, pending := o.Pending[key]; !pending && !next(key) {
					return
				}
			}
		}
	}
}

func (o *DataOperations) collectCopy(doc map[string]any, index int, partial bool) error {
	metadata, _ := doc["metadata"].(map[string]any)
	annotations, _ := metadata["annotations"].(map[string]any)
	if _, hasCopy := annotations[fluxopv1.CopyFromAnnotation]; !hasCopy {
		return nil
	}
	obj := unstructured.Unstructured{Object: doc}
	if version := obj.GetAPIVersion(); version != "v1" {
		o.Unresolved = o.Unresolved || partial && strings.Contains(version, draftValue)
		return nil
	}
	source, found := obj.GetAnnotations()[fluxopv1.CopyFromAnnotation]
	if !found {
		return nil
	}
	kind := obj.GetKind()
	namespace, name, found := strings.Cut(source, "/")
	if partial && strings.Contains(source, draftValue) {
		if !found {
			namespace, name, found = draftValue, draftValue, true
		}
	}
	if !found || strings.Contains(name, "/") {
		return fmt.Errorf("invalid %s annotation value '%s' must be in the format 'namespace/name'",
			fluxopv1.CopyFromAnnotation, source)
	}
	if kind == configMapKind || kind == secretKind {
		o.Copies = append(o.Copies, Copy{
			Document: index,
			Source:   ResourceKey{Kind: kind, Namespace: namespace, Name: name},
		})
	} else if partial && strings.Contains(kind, draftValue) {
		o.Unresolved = true
	}
	return nil
}

func hasChecksum(node any, partial bool) bool {
	switch node := node.(type) {
	case map[string]any:
		metadata, _ := node["metadata"].(map[string]any)
		annotations, _ := metadata["annotations"].(map[string]any)
		if value, _ := annotations[fluxopv1.ChecksumFromAnnotation].(string); value != "" ||
			partial && hasDraftAnnotation(annotations) {
			return true
		}
		for _, child := range node {
			if hasChecksum(child, partial) {
				return true
			}
		}
	case []any:
		for _, child := range node {
			if hasChecksum(child, partial) {
				return true
			}
		}
	}
	return false
}

func hasDraftAnnotation(annotations map[string]any) bool {
	for key := range annotations {
		if strings.Contains(key, draftValue) {
			return true
		}
	}
	return false
}

func (o *DataOperations) collectChecksums(node any, partial bool) error {
	switch node := node.(type) {
	case map[string]any:
		metadata, _ := node["metadata"].(map[string]any)
		annotations, _ := metadata["annotations"].(map[string]any)
		o.Unresolved = o.Unresolved || partial && hasDraftAnnotation(annotations)
		if raw, _ := annotations[fluxopv1.ChecksumFromAnnotation].(string); raw != "" {
			sources, err := o.checksumSources(raw, partial)
			if err != nil && !partial {
				return err
			}
			o.Checksums = append(o.Checksums, Checksum{Annotations: annotations, Sources: sources})
		}
		for _, key := range slices.Sorted(maps.Keys(node)) {
			if err := o.collectChecksums(node[key], partial); err != nil {
				return err
			}
		}
	case []any:
		for _, child := range node {
			if err := o.collectChecksums(child, partial); err != nil {
				return err
			}
		}
	}
	return nil
}

func (o *DataOperations) checksumSources(raw string, partial bool) ([]ResourceKey, error) {
	var sources []ResourceKey
	for value := range strings.SplitSeq(raw, ",") {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		parts := strings.Split(value, "/")
		if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
			if partial {
				o.Unresolved = o.Unresolved || strings.Contains(value, draftValue)
				continue
			}
			return nil, fmt.Errorf("invalid %s reference '%s' must be in the format 'Kind/namespace/name'",
				fluxopv1.ChecksumFromAnnotation, value)
		}
		if parts[0] != configMapKind && parts[0] != secretKind &&
			(!partial || !strings.Contains(parts[0], draftValue)) {
			if partial {
				continue
			}
			return nil, fmt.Errorf("unsupported kind '%s' in %s, only ConfigMap and Secret are allowed",
				parts[0], fluxopv1.ChecksumFromAnnotation)
		}
		sources = append(sources, ResourceKey{Kind: parts[0], Namespace: parts[1], Name: parts[2]})
	}
	return sources, nil
}
