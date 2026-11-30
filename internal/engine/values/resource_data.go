package values

import (
	"encoding/base64"
	"fmt"
	"maps"
	"slices"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/home-operations/flate/internal/core/resourcesetinput"
	"github.com/home-operations/flate/internal/core/sopsdata"
	"github.com/home-operations/flate/pkg/manifest"
)

// SourceData keeps the text and binary fields distinct so each transform can apply its own precedence.
type SourceData struct {
	Text       map[string]string
	Binary     map[string][]byte
	SecretType any
}

// ReadSourceData preserves the unreadable keys recorded outside the snapshot.
//
//nolint:nilnil // An unavailable source is a valid result of this read.
func ReadSourceData(id resourcesetinput.ResourceKey, data manifest.Data) (*SourceData, error) {
	if data == nil {
		return nil, nil
	}
	doc := data.Snapshot()
	source, err := ReadDataDocument(id, doc, false)
	if err != nil || source == nil {
		return source, err
	}
	for key := range data.Keys() {
		if _, readable := source.Text[key]; readable {
			continue
		}
		if _, readable := source.Binary[key]; readable && id.Kind == manifest.KindSecret {
			continue
		}
		// Supplied ciphertext can contribute key evidence without entering a snapshot.
		value, err := data.Value(key)
		if err != nil {
			return nil, err
		}
		if value.Encrypted {
			return nil, nil
		}
	}
	return source, nil
}

// ReadDataDocument preserves malformed binary errors even when stringData replaces the same key.
//
//nolint:nilnil // An unavailable source is a valid result of this read.
func ReadDataDocument(id resourcesetinput.ResourceKey, doc map[string]any, pending bool) (*SourceData, error) {
	textField, binaryField := "data", "binaryData"
	if id.Kind == manifest.KindSecret {
		textField, binaryField = "stringData", "data"
	}
	text, unavailableText, err := sourceField(doc, textField, id, pending)
	if err != nil {
		return nil, err
	}
	binary, unavailableBinary, err := sourceField(doc, binaryField, id, pending)
	if err != nil {
		return nil, err
	}
	for _, value := range text {
		unavailableText = unavailableText || sopsdata.Encrypted(value, nil, false)
	}
	var decoded map[string][]byte
	if len(binary) != 0 {
		decoded = make(map[string][]byte, len(binary))
	}
	for _, key := range slices.Sorted(maps.Keys(binary)) {
		value, encrypted, decodeErr := decodeDataField(binary[key])
		if decodeErr != nil {
			return nil, manifest.NewError(manifest.ErrInput,
				fmt.Errorf("failed to decode base64 in %s %s[%q]: %w", sourceName(id), binaryField, key, decodeErr), "")
		}
		if !encrypted {
			decoded[key] = value
		} else if _, replaced := text[key]; id.Kind != manifest.KindSecret || !replaced {
			unavailableBinary = true
		}
	}
	if unavailableText || unavailableBinary {
		return nil, nil
	}
	return &SourceData{Text: text, Binary: decoded, SecretType: doc["type"]}, nil
}

//nolint:nonamedreturns // Ciphertext and invalid base64 produce distinct results.
func decodeDataField(raw string) (value []byte, encrypted bool, err error) {
	if sopsdata.Encrypted(raw, nil, false) {
		return nil, true, nil
	}
	value, err = base64.StdEncoding.DecodeString(raw)
	return value, sopsdata.EncryptedBytes(value), err
}

//nolint:nonamedreturns // Distinguish unavailable material from malformed fields.
func sourceField(
	doc map[string]any, name string, id resourcesetinput.ResourceKey, pending bool,
) (fields map[string]string, encrypted bool, err error) {
	if raw, ok := doc[name].(string); ok && sopsdata.Encrypted(raw, nil, false) {
		return nil, true, nil
	}
	if pending {
		field, _, _ := unstructured.NestedStringMap(doc, name)
		return field, false, nil
	}
	field, _, err := unstructured.NestedNullCoercingStringMap(doc, name)
	if err != nil {
		return nil, false, manifest.NewError(
			manifest.ErrInput,
			nil,
			fmt.Sprintf("%s has invalid %s", sourceName(id), name),
		)
	}
	return field, false, nil
}

func (r *Result) resolveResourceSetData(allowed bool) {
	switch {
	case r.materialized:
		r.effect = Used
	case allowed:
		r.effect = Omitted
		r.inputWarning(ResourceSetDemand, true)
	default:
		r.err = r.failure(false)
	}
}

func sourceName(id resourcesetinput.ResourceKey) string {
	return id.Kind + "/" + id.Namespace + "/" + id.Name
}

func (r *Result) captureResourceSetData() error {
	id := r.ref.NamedResource
	source, err := ReadSourceData(
		resourcesetinput.ResourceKey{Kind: id.Kind, Namespace: id.Namespace, Name: id.Name},
		r.data,
	)
	if err != nil {
		return err
	}
	r.whole = source
	r.materialized, r.certain = source != nil, source != nil
	if source == nil && r.present {
		r.cause = "is unreadable offline; supply a readable document"
	}
	return nil
}
