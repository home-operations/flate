package orchestrator

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"errors"
	"maps"
	"slices"

	"sigs.k8s.io/yaml"

	"sigs.k8s.io/kustomize/api/types"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

func renderModelSeeds() []string {
	return []string{
		"late-child-support", "source-qualified-path", "orphan-and-shared-input",
		"negative-read-and-ordering", "two-sided-delete-ignore", "shallow-and-unavailable", "empty-output",
	}
}

type renderModelCase struct {
	modelCase

	committed  bool
	scan       string
	beforeScan string
	selfURLs   []string
}

func renderModelSource(w modelWorld) modelSource {
	for _, id := range modelIDs(modelProducerIDs(w)) {
		if id.kind == "GitRepository" {
			return id.source
		}
	}
	panic("model source missing")
}

func renderModelSourceID(source modelSource) modelID {
	return modelID{
		source:    source,
		group:     sourcev1.GroupVersion.Group,
		kind:      sourcev1.GitRepositoryKind,
		namespace: "flux-system",
		name:      source.binding,
	}
}

func newRenderModelWorld(binding string) modelWorld {
	source := modelSource{binding: binding, revision: "working", root: "repo"}
	return modelWorld{
		files:     map[modelPath]modelFile{{source: source, path: "flux"}: {included: true, directory: true}},
		producers: map[modelID]modelProducer{renderModelSourceID(source): {alias: true}},
	}
}

func putRenderModelFile(w modelWorld, name, body string) modelPath {
	file := modelPath{source: renderModelSource(w), path: name}
	w.files[file] = modelFile{body: []byte(body), included: true}
	return file
}

func addRenderModelKS(w modelWorld, name, namespace, directory string) modelID {
	source := renderModelSource(w)
	id := modelID{
		source:    source,
		group:     kustomizev1.GroupVersion.Group,
		kind:      kustomizev1.KustomizationKind,
		namespace: namespace,
		name:      name,
	}
	declaration := manifesttest.YAML(
		manifesttest.KustomizationFrom(
			namespace,
			name,
			"./"+directory,
			manifesttest.GitSource("flux-system", source.binding),
		),
	)
	putRenderModelFile(w, "flux/"+name+"-"+namespace+".yaml", declaration)
	input := putRenderModelFile(w, directory+"/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	body := putRenderModelFile(
		w,
		directory+"/cm.yaml",
		manifesttest.YAML(manifesttest.ConfigMap("", name+"-output", map[string]string{"value": "old"})),
	)
	w.producers[id] = modelProducer{
		declaration: []byte(declaration),
		reads:       []modelRead{{file: input}, {file: body}},
		sources:     []modelID{renderModelSourceID(source)},
		documents: []modelDocument{
			{
				id: modelObjectID{
					modelID: modelID{source: source, kind: "ConfigMap", name: name + "-output"},
					version: "v1",
				},
			},
		},
	}
	return id
}

func (p *modelProducer) kustomization() *kustomizev1.Kustomization {
	var obj kustomizev1.Kustomization
	if err := yaml.Unmarshal(p.declaration, &obj); err != nil {
		panic(err)
	}
	return &obj
}

func (p *modelProducer) childDeclaration() string {
	child := p.kustomization()
	child.Namespace = ""
	return manifesttest.YAML(child)
}

func (p *modelProducer) updateKustomization(edit func(*kustomizev1.Kustomization)) {
	owner := p.kustomization()
	edit(owner)
	p.declaration = []byte(manifesttest.YAML(owner))
}

func changeRenderModelDeclaration(w modelWorld, id *modelID, edit func(*kustomizev1.Kustomization)) {
	producer := w.producers[*id]
	producer.updateKustomization(edit)
	w.producers[*id] = producer
	putRenderModelFile(w, "flux/"+id.name+"-"+id.namespace+".yaml", string(producer.declaration))
}

func decodeRenderModelCase(data []byte) renderModelCase {
	if len(data) > 0 && data[0] == 255 {
		return decodeMetamorphicRenderModelCase(data)
	}
	r := modelBytes{data: data}
	seed, variant := int(r.next())%len(renderModelSeeds()), r.next()
	directory := variant&128 != 0
	variant = (variant & 127) % 30
	if variant >= 4 {
		switch variant {
		case 10:
			seed = 2
		case 12, 27, 28:
			seed = 4
		case 13, 18, 22, 25, 26, 29:
			seed = 0
		default:
			seed = 1
		}
	}
	before := newRenderModelWorld("cluster")
	app := addRenderModelKS(before, "app", "flux-system", "apps/app")
	stable := addRenderModelKS(before, "stable", "flux-system", "apps/stable")
	file := modelPath{source: app.source, path: "apps/app/cm.yaml"}
	operations := []modelOperation{
		{
			kind:     "write",
			file:     file,
			body:     bytes.Replace(before.files[file].body, []byte("old"), []byte("new"), 1),
			included: true,
		},
	}
	result := renderModelCase{scan: "flux"}
	decodeRenderModelCaseSegment(
		&decodeRenderModelCaseSegmentInputs{
			seed:       &seed,
			variant:    &variant,
			before:     &before,
			app:        &app,
			stable:     &stable,
			file:       &file,
			operations: &operations,
			result:     &result,
		},
	)
	result.before = before
	result.operations = operations
	applyModelOperationsResult1 := applyModelOperations(before, operations)
	result.after, result.unsupported = applyModelOperationsResult1.world, applyModelOperationsResult1.unsupported
	if seed == 4 {
		putRenderModelFile(result.after, "apps/app/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		p := result.after.producers[app]
		p.reads, p.documents = p.reads[:2], p.documents[:1]
		result.after.producers[app] = p
	}
	if seed == 5 {
		p := result.after.producers[app]
		p.documents = []modelDocument{
			{
				id: modelObjectID{
					modelID: modelID{source: app.source, kind: "ConfigMap", name: "recovered"},
					version: "v1",
				},
			},
		}
		result.after.producers[app] = p
	}
	if variant == 1 && seed == 1 {
		changeRenderModelDeclaration(result.after, &app, func(ks *kustomizev1.Kustomization) { ks.Spec.Suspend = true })
		p := result.after.producers[app]
		p.suspended = true
		result.after.producers[app] = p
	}
	extendRenderModel(&result, seed, variant)
	if directory {
		result.committed = false
	}
	for steps := 0; r.at < len(r.data) && steps < 24 && result.beforeScan == ""; steps++ {
		opcode, target, value := r.next(), r.next(), r.next()
		previous := cloneModelWorld(result.after)
		mutateRenderModel(&result, opcode, target, value)
		if len(modelWorldOperations(result.before, result.after)) > 24 {
			result.after = previous
			result.unsupported["operation-limit"]++
		}
	}
	if r.at < len(r.data) {
		category := "operation-limit"
		if result.beforeScan != "" {
			category = "root-placement-operations"
		}
		result.unsupported[category] += min(24, (len(r.data)-r.at+2)/3)
	}
	result.operations = modelWorldOperations(result.before, result.after)
	applyModelOperationsResult2 := applyModelOperations(result.before, result.operations)
	result.after, _ = applyModelOperationsResult2.world, applyModelOperationsResult2.unsupported
	result.unsupported["ResourceSet-frozen-semantics"]++
	return result
}

func renderModelSubchart(value string) []byte {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	archive := tar.NewWriter(gz)
	files := map[string]string{
		"child/Chart.yaml": manifesttest.ChartMetadata("child", "1.0.0"),
		"child/templates/cm.yaml": manifesttest.YAML(
			manifesttest.ConfigMap("flux-system", "child-output", map[string]string{"value": value}),
		),
	}
	for _, name := range slices.Sorted(maps.Keys(files)) {
		body := files[name]
		if err := archive.WriteHeader(&tar.Header{Name: name, Mode: 0o600, Size: int64(len(body))}); err != nil {
			panic(err)
		}
		if _, err := archive.Write([]byte(body)); err != nil {
			panic(err)
		}
	}
	if err := errors.Join(archive.Close(), gz.Close()); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

type decodeRenderModelCaseSegmentInputs struct {
	seed       *int
	variant    *byte
	before     *modelWorld
	app        *modelID
	stable     *modelID
	file       *modelPath
	operations *[]modelOperation
	result     *renderModelCase
}

func decodeRenderModelCaseSegment(statementInput *decodeRenderModelCaseSegmentInputs) {
	switch *statementInput.seed {
	case 0:
		parent := addRenderModelKS((*statementInput.before), "parent", "flux-system", "parents")
		child := statementInput.before.producers[(*statementInput.app)]
		child.emitter = &parent
		statementInput.before.producers[(*statementInput.app)] = child
		delete(
			statementInput.before.files,
			modelPath{source: statementInput.app.source, path: "flux/app-flux-system.yaml"},
		)
		putRenderModelFile(
			(*statementInput.before),
			"parents/kustomization.yaml",
			manifesttest.YAML(types.Kustomization{Namespace: "flux-system", Resources: []string{"child.yaml"}}),
		)
		putRenderModelFile(
			(*statementInput.before),
			"parents/child.yaml",
			child.childDeclaration(),
		)
		p := statementInput.before.producers[parent]
		p.reads = []modelRead{
			{file: modelPath{source: statementInput.app.source, path: "parents/kustomization.yaml"}},
			{file: modelPath{source: statementInput.app.source, path: "parents/child.yaml"}},
		}
		p.documents = []modelDocument{
			{id: modelObjectID{modelID: (*statementInput.app), version: "v1", namespacePresent: true}},
		}
		statementInput.before.producers[parent] = p
		delete(statementInput.before.files, modelPath{source: statementInput.app.source, path: "parents/cm.yaml"})
	case 1:
		statementInput.result.committed = true
		putRenderModelFile((*statementInput.before), "unrelated.txt", "committed\n")
	case 2:
		shared := putRenderModelFile(
			(*statementInput.before),
			"shared/component/kustomization.yaml",
			manifesttest.YAML(
				types.Kustomization{
					APIVersion:        types.ComponentVersion,
					Kind:              types.ComponentKind,
					CommonAnnotations: map[string]string{"shared": "old"},
				},
			),
		)
		for _, id := range []modelID{(*statementInput.app), (*statementInput.stable)} {
			p := statementInput.before.producers[id]
			input := p.reads[0].file
			putRenderModelFile(
				(*statementInput.before),
				input.path,
				manifesttest.YAML(
					types.Kustomization{Resources: []string{"cm.yaml"}, Components: []string{"../../shared/component"}},
				),
			)
			p.reads = append(p.reads, modelRead{file: shared})
			statementInput.before.producers[id] = p
		}
		(*statementInput.operations) = []modelOperation{
			{
				kind:     "write",
				file:     shared,
				body:     bytes.Replace(statementInput.before.files[shared].body, []byte("old"), []byte("new"), 1),
				included: true,
			},
		}
	case 3:
		statementInput.result.committed = (*statementInput.variant) == 1
		optional := modelPath{source: statementInput.app.source, path: "flux/optional.yaml"}
		changeRenderModelDeclaration(*statementInput.before, statementInput.app, func(ks *kustomizev1.Kustomization) {
			ks.Spec.PostBuild = manifesttest.SubstituteFrom("ConfigMap", "optional")
			ks.Spec.PostBuild.SubstituteFrom[0].Optional = true
		})
		p := statementInput.before.producers[(*statementInput.app)]
		p.reads = append(p.reads, modelRead{file: optional, optional: true})
		statementInput.before.producers[(*statementInput.app)] = p
		putRenderModelFile(
			(*statementInput.before),
			statementInput.file.path,
			manifesttest.YAML(manifesttest.ConfigMap("", "app-output", map[string]string{"value": "${VALUE:=old}"})),
		)
		changeRenderModelDeclaration(
			*statementInput.before,
			statementInput.stable,
			func(ks *kustomizev1.Kustomization) {
				ks.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: statementInput.app.name}}
			},
		)
		s := statementInput.before.producers[(*statementInput.stable)]
		s.ordering = []modelID{(*statementInput.app)}
		statementInput.before.producers[(*statementInput.stable)] = s
		(*statementInput.operations) = slices.Grow([]modelOperation{
			{
				kind: "write",
				file: optional,
				body: []byte(
					manifesttest.YAML(
						manifesttest.ConfigMap("flux-system", "optional", map[string]string{"VALUE": "new"}),
					),
				),
				included: true,
			},
		}, 2-1)
	case 4:
		statementInput.result.committed = true
		p := statementInput.before.producers[(*statementInput.app)]
		p.reads = append(
			p.reads,
			modelRead{file: modelPath{source: statementInput.app.source, path: "apps/app/removed.yaml"}},
		)
		p.documents = append(
			p.documents,
			modelDocument{
				id: modelObjectID{
					modelID: modelID{source: statementInput.app.source, kind: "ConfigMap", name: "removed"},
					version: "v1",
				},
			},
		)
		statementInput.before.producers[(*statementInput.app)] = p
		putRenderModelFile(
			(*statementInput.before),
			"apps/app/removed.yaml",
			manifesttest.YAML(manifesttest.ConfigMap("", "removed", nil)),
		)
		putRenderModelFile(
			(*statementInput.before),
			"apps/app/kustomization.yaml",
			manifesttest.Resources("cm.yaml", "removed.yaml"),
		)
		(*statementInput.operations) = append(
			(*statementInput.operations),
			modelOperation{
				kind: "delete-file",
				file: modelPath{source: statementInput.app.source, path: "apps/app/removed.yaml"},
			},
		)
	case 5:
		p := statementInput.before.producers[(*statementInput.app)]
		missing := modelPath{source: statementInput.app.source, path: "apps/app/missing.yaml"}
		p.reads = append(p.reads, modelRead{file: missing})
		p.documents = nil
		statementInput.before.producers[(*statementInput.app)] = p
		putRenderModelFile(
			(*statementInput.before),
			"apps/app/kustomization.yaml",
			manifesttest.Resources("missing.yaml"),
		)
		(*statementInput.operations) = []modelOperation{
			{
				kind:     "write",
				file:     missing,
				body:     []byte(manifesttest.YAML(manifesttest.ConfigMap("", "recovered", nil))),
				included: true,
			},
		}
	case 6:
		putRenderModelFile((*statementInput.before), "apps/app/kustomization.yaml", manifesttest.Resources())
		delete(statementInput.before.files, (*statementInput.file))
		p := statementInput.before.producers[(*statementInput.app)]
		p.reads, p.documents = p.reads[:1], nil
		statementInput.before.producers[(*statementInput.app)] = p
		input := modelPath{source: statementInput.app.source, path: "apps/app/kustomization.yaml"}
		(*statementInput.operations) = []modelOperation{
			{
				kind:     "write",
				file:     input,
				body:     []byte(manifesttest.Resources() + "# changed empty producer\n"),
				included: true,
			},
		}
	}
}

func decodeMetamorphicRenderModelCase(data []byte) renderModelCase {
	control := decodeRenderModelCase([]byte{1, 0})
	var kind byte
	if len(data) > 1 {
		kind = data[1] % 4
	}
	switch kind {
	case 0:
		addRenderModelKS(control.before, "disjoint", "flux-system", "apps/disjoint")
		addRenderModelKS(control.after, "disjoint", "flux-system", "apps/disjoint")
	case 1:
		control.before = renameRenderModelSource(control.before, "renamed-source")
		control.after = renameRenderModelSource(control.after, "renamed-source")
	case 2:
		control.before, control.after = control.after, control.before
	case 3:
		control.before, control.after = relocateRenderModel(control.before), relocateRenderModel(control.after)
		control.scan = "nested/flux"
	}
	if len(data) > 2 {
		control.unsupported["metamorphic-operations"] = min(24, (len(data)-2+2)/3)
	}
	control.operations = modelWorldOperations(control.before, control.after)
	applyModelOperationsResult3 := applyModelOperations(control.before, control.operations)
	control.after, _ = applyModelOperationsResult3.world, applyModelOperationsResult3.unsupported
	return control
}
