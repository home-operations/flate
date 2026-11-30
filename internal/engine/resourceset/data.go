package resourceset

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"maps"
	"slices"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	digest "github.com/opencontainers/go-digest"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/home-operations/flate/internal/core/resourcesetinput"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/pkg/manifest"
)

// ApplyDataOperations completes copies before checking pending documents for checksums.
func ApplyDataOperations(
	documents []map[string]any,
	operations *resourcesetinput.DataOperations,
	external map[resourcesetinput.ResourceKey]*values.SourceData,
) ([]resourcesetinput.ResourceKey, error) {
	var omitted []resourcesetinput.ResourceKey
	var omittedCopies map[int]struct{}
	for _, operation := range operations.Copies {
		source := external[operation.Source]
		if source == nil {
			if omittedCopies == nil {
				omittedCopies = make(map[int]struct{})
			}
			omittedCopies[operation.Document] = struct{}{}
			if !slices.Contains(omitted, operation.Source) {
				omitted = append(omitted, operation.Source)
			}
			continue
		}
		if err := copyTo(source, documents[operation.Document], operation.Source); err != nil {
			return nil, err
		}
	}
	if len(operations.Checksums) == 0 {
		return omitted, nil
	}
	sources := checksumSources{
		documents: documents, pending: operations.Pending, external: external,
		omittedCopies: omittedCopies, canonical: make(map[resourcesetinput.ResourceKey][]byte),
	}
	return sources.applyChecksums(operations.Checksums, omitted)
}

type checksumSources struct {
	documents     []map[string]any
	pending       map[resourcesetinput.ResourceKey]int
	external      map[resourcesetinput.ResourceKey]*values.SourceData
	omittedCopies map[int]struct{}
	canonical     map[resourcesetinput.ResourceKey][]byte
}

func (s *checksumSources) applyChecksums(
	checksums []resourcesetinput.Checksum,
	omitted []resourcesetinput.ResourceKey,
) ([]resourcesetinput.ResourceKey, error) {
	for _, checksum := range checksums {
		var input bytes.Buffer
		complete := true
		for _, id := range checksum.Sources {
			frame, omittedCopy, err := s.frame(id)
			if err != nil {
				return nil, err
			}
			if frame == nil {
				complete = false
				if !omittedCopy && !slices.Contains(omitted, id) {
					omitted = append(omitted, id)
				}
				continue
			}
			input.Write(frame)
		}
		if complete {
			checksum.Annotations[fluxopv1.ChecksumAnnotation] = digest.FromBytes(input.Bytes()).String()
		} else {
			delete(checksum.Annotations, fluxopv1.ChecksumAnnotation)
		}
	}
	return omitted, nil
}

//nolint:nonamedreturns // An omitted copy must retain its source diagnostic.
func (s *checksumSources) frame(id resourcesetinput.ResourceKey) (frame []byte, omittedCopy bool, err error) {
	if cached, found := s.canonical[id]; found {
		return cached, false, nil
	}
	data := s.external[id]
	if index, pending := s.pending[id]; pending {
		if _, omitted := s.omittedCopies[index]; omitted {
			return nil, true, nil
		}
		data, err = pendingChecksumData(id, s.documents[index])
		if err != nil {
			return nil, false, err
		}
	}
	frame = checksumFrame(data, id)
	s.canonical[id] = frame
	return frame, false, nil
}

//nolint:nilnil // Deferred conversion makes the pending material unavailable.
func pendingChecksumData(id resourcesetinput.ResourceKey, doc map[string]any) (*values.SourceData, error) {
	obj := unstructured.Unstructured{Object: doc}
	if id.Kind == manifest.KindConfigMap && obj.GetAPIVersion() == "v1" {
		if _, convert := obj.GetAnnotations()[fluxopv1.ConvertKubeConfigFromAnnotation]; convert {
			return nil, nil
		}
	}
	return values.ReadDataDocument(id, doc, true)
}

func copyTo(s *values.SourceData, target map[string]any, id resourcesetinput.ResourceKey) error {
	textField, binaryField := "data", "binaryData"
	var binary map[string]any
	if id.Kind == manifest.KindSecret {
		if err := copySecretType(target, s.SecretType, id); err != nil {
			return err
		}
		textField, binaryField = "stringData", "data"
		if len(s.Binary) != 0 && target[binaryField] != nil {
			var err error
			binary, _, err = unstructured.NestedMap(target, binaryField)
			if err != nil {
				return manifest.NewError(manifest.ErrInput, err, "copy into invalid target Secret data")
			}
		}
	}
	if len(s.Binary) != 0 {
		if binary == nil {
			binary = make(map[string]any, len(s.Binary))
		}
		for key, value := range s.Binary {
			binary[key] = base64.StdEncoding.EncodeToString(value)
		}
		target[binaryField] = binary
	}
	if err := unstructured.SetNestedStringMap(target, s.Text, textField); err != nil {
		return manifest.NewError(manifest.ErrInput, fmt.Errorf("copy data from %s: %w", sourceName(id), err), "")
	}
	return nil
}

func copySecretType(target map[string]any, source any, id resourcesetinput.ResourceKey) error {
	_, present, err := unstructured.NestedString(target, "type")
	if err != nil {
		return manifest.NewError(
			manifest.ErrInput,
			fmt.Errorf("type field of %s is not a string: %w", sourceName(id), err),
			"",
		)
	}
	if present {
		return nil
	}
	secretType, valid := source.(string)
	if !valid && source != nil {
		return manifest.NewError(
			manifest.ErrInput,
			nil,
			fmt.Sprintf("type field of %s is not a string", sourceName(id)),
		)
	}
	if secretType == "" {
		secretType = "Opaque"
	}
	target["type"] = secretType
	return nil
}

func checksumFrame(s *values.SourceData, id resourcesetinput.ResourceKey) []byte {
	if s == nil {
		return nil
	}
	data := make(map[string][]byte, len(s.Text)+len(s.Binary))
	maps.Copy(data, s.Binary)
	for key, text := range s.Text {
		if _, binary := data[key]; !binary || id.Kind == manifest.KindSecret {
			data[key] = []byte(text)
		}
	}
	frame := append([]byte(sourceName(id)), 0)
	for _, key := range slices.Sorted(maps.Keys(data)) {
		frame = append(frame, key...)
		frame = append(frame, 0)
		frame = append(frame, data[key]...)
		frame = append(frame, 0)
	}
	return frame
}

func sourceName(id resourcesetinput.ResourceKey) string {
	return id.Kind + "/" + id.Namespace + "/" + id.Name
}
