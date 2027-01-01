package diff

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/gonvenience/ytbx"
	"github.com/homeport/dyff/pkg/dyff"
	yamlv3 "go.yaml.in/yaml/v3" // ytbx and dyff v1.12.0 require yaml/v3 nodes.

	"github.com/home-operations/flate/pkg/manifest"
)

func (p *prepared) native() (dyff.Report, error) {
	paired := p.Pairs
	var fromSize, toSize int
	for i := range paired {
		fromSize += nativeDocumentSize(paired[i].Serialized[0])
		toSize += nativeDocumentSize(paired[i].Serialized[1])
	}
	// The YAML decoder owns its nodes, so the two streams can share scratch space.
	scratch := make([]byte, 0, max(fromSize, toSize))
	from, err := nativeInput(nativeFrom, paired, scratch)
	if err != nil {
		return dyff.Report{}, err
	}
	to, err := nativeInput(nativeTo, paired, scratch)
	if err != nil {
		return dyff.Report{}, err
	}
	report := dyff.Report{From: from, To: to}
	rank := func(p pair) int {
		switch p.Status {
		case statusAdded:
			return nativeAddedRank
		case StatusRemoved:
			return nativeRemovedRank
		default:
			return 0
		}
	}
	slices.SortFunc(paired, func(a, b pair) int {
		return cmp.Or(cmp.Compare(rank(a), rank(b)), cmp.Compare(a.OldPos, b.OldPos), cmp.Compare(a.NewPos, b.NewPos))
	})
	for p := range p.changes() {
		switch p.Status {
		case statusAdded:
			report.Diffs = append(report.Diffs, dyff.Diff{
				Path:    &ytbx.Path{Root: &report.To, DocumentIdx: p.NewPos},
				Details: []dyff.Detail{{Kind: dyff.ADDITION, To: to.Documents[p.NewPos]}},
			})
		case StatusRemoved:
			report.Diffs = append(report.Diffs, dyff.Diff{
				Path:    &ytbx.Path{Root: &report.From, DocumentIdx: p.OldPos},
				Details: []dyff.Detail{{Kind: dyff.REMOVAL, From: from.Documents[p.OldPos]}},
			})
		default:
			if !p.ContentChanged {
				continue
			}
			compared, err := dyff.CompareInputFiles(
				nativeWrapped(from.Documents[p.OldPos]), nativeWrapped(to.Documents[p.NewPos]),
			)
			if err != nil {
				return dyff.Report{}, fmt.Errorf("dyff compare: %w", err)
			}
			for _, d := range compared.Diffs {
				// The private outer map prevents dyff from matching documents again;
				// Kubernetes detection must remain enabled for nested named lists.
				d.Path.PathElements = d.Path.PathElements[1:]
				d.Path.Root, d.Path.DocumentIdx = &report.From, p.OldPos
				report.Diffs = append(report.Diffs, d)
			}
		}
	}
	return report, nil
}

func nativeWrapped(node *yamlv3.Node) ytbx.InputFile {
	return ytbx.InputFile{Documents: []*yamlv3.Node{{
		Kind: yamlv3.DocumentNode,
		Content: []*yamlv3.Node{{Kind: yamlv3.MappingNode, Tag: "!!map", Content: []*yamlv3.Node{
			{Kind: yamlv3.ScalarNode, Tag: "!!str", Value: "resource"}, node.Content[0],
		}}},
	}}}
}

func nativeDocumentSize(raw []byte) int {
	if raw == nil {
		return 0
	}
	return len(nativeSeparator) + len(raw)
}

func nativeInput(location string, paired []pair, scratch []byte) (ytbx.InputFile, error) {
	slices.SortFunc(paired, func(a, b pair) int {
		if location == nativeFrom {
			return cmp.Compare(a.OldPos, b.OldPos)
		}
		return cmp.Compare(a.NewPos, b.NewPos)
	})
	stream := scratch[:0]
	input := ytbx.InputFile{Location: location}
	for i := range paired {
		p := &paired[i]
		m, pos, raw := p.Old, &p.OldPos, p.Serialized[0]
		if location == nativeTo {
			m, pos, raw = p.New, &p.NewPos, p.Serialized[1]
		}
		if m == nil {
			continue
		}
		stream = append(stream, nativeSeparator...)
		stream = append(stream, raw...)
		*pos = len(input.Names)
		id := manifest.DocIdentity(m)
		label := manifest.DocAPIVersion(m) + "/" + id.Kind + "/"
		meta, _ := m["metadata"].(map[string]any)
		if _, ok := meta["namespace"]; ok {
			label += id.Namespace + "/"
		}
		if input.Names == nil {
			input.Names = make([]string, 0, len(paired))
		}
		input.Names = append(input.Names, label+id.Name)
	}
	if len(stream) != 0 {
		parsed, err := ytbx.LoadYAMLDocuments(stream)
		if err != nil {
			return ytbx.InputFile{}, fmt.Errorf("load %s: %w", location, err)
		}
		input.Documents = parsed
	}
	return input, nil
}

const (
	nativeFrom      = "from"
	nativeTo        = "to"
	nativeSeparator = "---\n"

	nativeAddedRank   = 2
	nativeRemovedRank = 1
)
