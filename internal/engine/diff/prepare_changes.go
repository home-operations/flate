package diff

import (
	"bytes"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"fmt"
	"iter"

	"sigs.k8s.io/yaml"

	"github.com/home-operations/flate/pkg/manifest"
)

func (p *prepared) changes() iter.Seq[*pair] {
	return func(yield func(*pair) bool) {
		for i := range p.Pairs {
			pair := &p.Pairs[i]
			if pair.Status != "" && !yield(pair) {
				return
			}
		}
	}
}

func (p *prepared) classify(useJSON bool) (int, error) {
	p.changeCount = 0
	for i := range p.Pairs {
		pair := &p.Pairs[i]
		side, err := pair.serialize(useJSON)
		if err != nil {
			return side, err
		}
		switch {
		case pair.Old == nil && pair.New == nil:
			continue
		case pair.Old == nil:
			pair.Status = statusAdded
		case pair.New == nil:
			pair.Status = StatusRemoved
		case pair.ContentChanged || pair.ProducerChange != nil:
			pair.Status = "changed"
		default:
			continue
		}
		p.changeCount++
	}
	return 0, nil
}

func (p *pair) serialize(useJSON bool) (int, error) {
	documents := [2]map[string]any{p.Old, p.New}
	var encoded [2][]byte
	for side, document := range documents {
		if document == nil {
			continue
		}
		raw, err := jsonv2.Marshal(&document, json.DefaultOptionsV1())
		if err != nil {
			return side, fmt.Errorf("error marshaling into JSON: %w", err)
		}
		encoded[side] = raw
	}
	if useJSON {
		p.ContentChanged = !manifest.ValueEqual(p.Old, p.New)
	} else {
		equal := bytes.Equal(encoded[0], encoded[1])
		for side, raw := range encoded {
			if raw == nil {
				continue
			}
			data, err := yaml.JSONToYAML(raw)
			if err != nil {
				return side, fmt.Errorf("convert JSON to YAML: %w", err)
			}
			encoded[side] = data
			if equal {
				encoded[1] = data
				break
			}
		}
		p.ContentChanged = !bytes.Equal(encoded[0], encoded[1])
	}
	p.Serialized = encoded
	return 0, nil
}

func chartLabel(m map[string]any) string {
	if m == nil {
		return ""
	}
	meta, ok := m["metadata"].(map[string]any)
	if !ok {
		return ""
	}
	labels, ok := meta["labels"].(map[string]any)
	if !ok {
		return ""
	}
	s, _ := labels[helmChartLabel].(string)
	return s
}
