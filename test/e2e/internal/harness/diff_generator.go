package harness

import (
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/kustomize/api/hasher"
	"sigs.k8s.io/kustomize/kyaml/filesys"
	"sigs.k8s.io/kustomize/kyaml/yaml"

	"github.com/home-operations/flate/internal/engine/kustomize"
	"github.com/home-operations/flate/internal/engine/kustomize/krusty"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func matchGeneratorRows(
	rows map[objectID]expectedRow, changes [2]map[objectID][]document,
	renders [2][]renderGroup[document], witnesses [2]map[objectID]string,
) {
	type generatorID struct {
		resource rowIdentity
		owner    manifest.NamedResource
	}
	type candidates struct {
		ids   [2]objectID
		count [2]int
	}
	generators := map[generatorID]candidates{}
	for side, groups := range renders {
		for _, group := range groups {
			for _, doc := range group.Payload {
				id := objectIdentity(group.Cluster, doc)
				row, ok := rows[id]
				if len(changes[side][id]) == 0 || !ok || row.present[1-side] {
					continue
				}
				stem := generatorStem(doc, witnesses[side])
				if stem == "" {
					continue
				}
				key := generatorID{resourceIdentity(&id), renderedOwner(doc)}
				key.resource.resource.Name = stem
				pair := generators[key]
				pair.ids[side] = id
				pair.count[side]++
				generators[key] = pair
			}
		}
	}
	for key := range generators {
		pair := generators[key]
		if pair.count != [2]int{1, 1} {
			continue
		}
		delete(rows, pair.ids[0])
		rows[pair.ids[1]] = expectedRow{ends: pair.ids, present: [2]bool{true, true}}
	}
}

func generatorStem(doc document, witnesses map[objectID]string) string {
	id := objectIdentity("", doc)
	if name := witnesses[id]; name != "" {
		return name
	}
	return generatedName(doc, id.Name)
}

func (d *diffInvocation) generatorWitness(t *testing.T) [2]map[objectID]string {
	t.Helper()
	var witnesses [2]map[objectID]string
	relative := d.step.Invoke.ProbeGeneratorPath
	if relative == "" {
		return witnesses
	}
	krusty.BuildMutex.Lock()
	defer krusty.BuildMutex.Unlock()
	for side, path := range d.paths {
		raw, err := krusty.Build(filesys.MakeFsOnDisk(), filepath.Join(path, relative), false)
		assert.NoError(t, err)
		witnesses[side] = map[objectID]string{}
		for _, resource := range raw.Resources() {
			doc, err := resource.Map()
			assert.NoError(t, err)
			id := objectIdentity("", doc)
			if name := generatedName(doc, id.Name); name != "" {
				witnesses[side][id] = name
			}
		}
	}
	return witnesses
}

func generatedName(doc document, name string) string {
	kind := manifest.DocKind(doc)
	if kind != manifest.KindConfigMap && kind != manifest.KindSecret {
		return ""
	}
	index := kustomize.GeneratorHashSeparator(name)
	if index < 0 {
		return ""
	}
	stem := name[:index]
	node, err := yaml.FromMap(doc)
	if err != nil || node.SetName(stem) != nil {
		return ""
	}
	hash, err := new(hasher.Hasher).Hash(node)
	if err != nil || !strings.HasSuffix(name, "-"+hash) {
		return ""
	}
	return stem
}
