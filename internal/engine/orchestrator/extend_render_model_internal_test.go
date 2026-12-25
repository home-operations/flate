package orchestrator

import (
	"bytes"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	chartv2 "helm.sh/helm/v4/pkg/chart/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
)

func extendRenderModel(f *renderModelCase, seed int, variant byte) {
	if variant < 4 {
		return
	}
	source := renderModelSource(f.before)
	app := modelID{
		source:    source,
		group:     kustomizev1.GroupVersion.Group,
		kind:      kustomizev1.KustomizationKind,
		namespace: "flux-system",
		name:      "app",
	}
	if variant == 14 || variant == 15 {
		other := newRenderModelWorld("other")
		pinned := addRenderModelKS(other, "pinned", "flux-system", "apps/app")
		coordinate := pinned.source
		coordinate.revision, coordinate.root = "pinned", "artifact"
		for _, w := range []modelWorld{f.before, f.after} {
			for file, content := range other.files {
				file.source = coordinate
				if strings.HasPrefix(file.path, "flux/") {
					file.source = source
				}
				content.body = bytes.ReplaceAll(content.body, []byte("value: old"), []byte("value: pin"))
				w.files[file] = content
			}
			p := other.producers[pinned]
			p.reads = slices.Clone(p.reads)
			for i := range p.reads {
				p.reads[i].file.source = coordinate
			}
			p.sources = []modelID{renderModelSourceID(coordinate)}
			p.documents = []modelDocument{
				{
					id: modelObjectID{
						modelID: modelID{source: coordinate, kind: "ConfigMap", name: "pinned-output"},
						version: "v1",
					},
					sdk: manifesttest.Document(
						&corev1.ConfigMap{
							Data: map[string]string{"value": "pin"},
							Labels: map[string]string{
								"kustomize.toolkit.fluxcd.io/name":      "pinned",
								"kustomize.toolkit.fluxcd.io/namespace": "flux-system",
							},
							Name: "pinned-output",
						},
					),
				},
			}
			id := pinned
			id.source = coordinate
			w.producers[id] = p
			declaration := putRenderModelFile(
				w,
				"flux/source-other.yaml",
				manifesttest.YAML(
					&sourcev1.GitRepository{
						Name:      "other",
						Namespace: "flux-system",
						Spec: sourcev1.GitRepositorySpec{
							URL:       "file:///model-other",
							Reference: &sourcev1.GitRepositoryRef{Commit: "before"},
						},
					},
				),
			)
			w.producers[renderModelSourceID(coordinate)] = modelProducer{reads: []modelRead{{file: declaration}}}
		}
		if variant == 15 {
			file := modelPath{source: source, path: "apps/app/cm.yaml"}
			f.after.files[file] = f.before.files[file]
			input := modelPath{source: coordinate, path: "apps/app/cm.yaml"}
			writeRenderModelFile(
				f,
				input,
				bytes.ReplaceAll(f.after.files[input].body, []byte("value: pin"), []byte("value: new")),
			)
			declaration := modelPath{source: source, path: "flux/source-other.yaml"}
			writeRenderModelFile(
				f,
				declaration,
				bytes.ReplaceAll(f.after.files[declaration].body, []byte("commit: before"), []byte("commit: after")),
			)
			id := pinned
			id.source = coordinate
			p := f.after.producers[id]
			p.documents = slices.Clone(p.documents)
			doc := maps.Clone(p.documents[0].sdk.(map[string]any))
			doc["data"] = map[string]any{"value": "new"}
			p.documents[0].sdk = doc
			f.after.producers[id] = p
		}
		return
	}
	if returned := extendRenderModelSegment(&f, &variant, &source, &app); returned {
		return
	}
	extendRenderModelTail(
		&extendRenderModelTailInputs{variant: &variant, source: &source, f: &f, app: &app, seed: &seed},
	)
}

func extendRenderModelTail(tailCaseInput *extendRenderModelTailInputs) {
	switch *tailCaseInput.variant {
	case 16:
		file := modelPath{source: (*tailCaseInput.source), path: "apps/app/cm.yaml"}
		writeRenderModelFile(
			(*tailCaseInput.f),
			file,
			bytes.Replace(
				(*tailCaseInput.f).after.files[file].body,
				[]byte("apiVersion: v1"),
				[]byte("apiVersion: example.test/v1"),
				1,
			),
		)
		p := (*tailCaseInput.f).after.producers[(*tailCaseInput.app)]
		p.documents = slices.Clone(p.documents)
		p.documents[0].id.group = "example.test"
		(*tailCaseInput.f).
			after.producers[(*tailCaseInput.app)] = p
	case 17:
		for _, w := range []modelWorld{(*tailCaseInput.f).before, (*tailCaseInput.f).after} {
			configMap := &unstructured.Unstructured{
				Object: manifesttest.Document(
					&metav1.PartialObjectMetadata{APIVersion: "example.test/v1", Kind: "ConfigMap", Name: "app-output"},
				),
			}
			configMap.Object["spec"] = map[string]any{"value": "foreign"}
			file := putRenderModelFile(
				w,
				"apps/app/foreign.yaml",
				manifesttest.YAML(configMap),
			)
			putRenderModelFile(w, "apps/app/kustomization.yaml", manifesttest.Resources("cm.yaml", "foreign.yaml"))
			p := w.producers[(*tailCaseInput.app)]
			p.reads = append(p.reads, modelRead{file: file})
			p.documents = append(
				p.documents,
				modelDocument{
					id: modelObjectID{
						modelID: modelID{
							source: (*tailCaseInput.source),
							group:  "example.test",
							kind:   "ConfigMap",
							name:   "app-output",
						},
						version: "v1",
					},
				},
			)
			w.producers[(*tailCaseInput.app)] = p
		}
	case 18:
		tailCaseInput.addGeneratedValues()
	case 19, 20:
		tailCaseInput.absentValues(*tailCaseInput.variant == 19)
	case 22:
		tailCaseInput.addLateSourceAlias()
	case 23:
		tailCaseInput.changeSourceBinding()
	case 24:
		(*tailCaseInput.f).
			committed = false
		(*tailCaseInput.f).
			after = relocateRenderModel((*tailCaseInput.f).after)
		(*tailCaseInput.f).
			beforeScan, (*tailCaseInput.f).scan = (*tailCaseInput.f).scan, "nested/"+(*tailCaseInput.f).scan
	case 25:
		old := modelID{
			source:    (*tailCaseInput.source),
			group:     tailCaseInput.app.group,
			kind:      tailCaseInput.app.kind,
			namespace: tailCaseInput.app.namespace,
			name:      "parent",
		}
		next := old
		next.name = "new-owner"
		p := (*tailCaseInput.f).after.producers[old]
		p.updateKustomization(func(ks *kustomizev1.Kustomization) { ks.Name = next.name })
		(*tailCaseInput.f).
			after.producers[old] = p
		rekeyRenderModel((*tailCaseInput.f).after, old, next)
		delete(
			(*tailCaseInput.f).after.files,
			modelPath{source: (*tailCaseInput.source), path: "flux/parent-flux-system.yaml"},
		)
		writeRenderModelFile(
			(*tailCaseInput.f),
			modelPath{source: (*tailCaseInput.source), path: "flux/new-owner-flux-system.yaml"},
			p.declaration,
		)
	case 26:
		for i, w := range []modelWorld{(*tailCaseInput.f).before, (*tailCaseInput.f).after} {
			value := []string{"old", "new"}[i]
			putRenderModelFile(
				w,
				"parents/kustomization.yaml",
				manifesttest.YAML(
					types.Kustomization{
						Namespace: "flux-system",
						Resources: []string{"child.yaml"},
						Patches: []types.Patch{
							{
								Target: &types.Selector{Kind: kustomizev1.KustomizationKind, Name: "app"},
								Patch: manifesttest.JSONPatch(
									"add",
									"/spec/postBuild",
									kustomizev1.PostBuild{Substitute: map[string]string{"EXTRA": value}},
								),
							},
						},
					},
				),
			)
			putRenderModelFile(
				w,
				"apps/app/cm.yaml",
				manifesttest.YAML(manifesttest.ConfigMap("", "app-output", map[string]string{"value": "${EXTRA}"})),
			)
			p := w.producers[(*tailCaseInput.app)]
			p.updateKustomization(func(ks *kustomizev1.Kustomization) {
				ks.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"EXTRA": value}}
			})
			w.producers[(*tailCaseInput.app)] = p
		}
	case 27:
		(*tailCaseInput.f).
			before, (*tailCaseInput.f).after = (*tailCaseInput.f).after, (*tailCaseInput.f).before
	case 28:
		extendRenderModel((*tailCaseInput.f), (*tailCaseInput.seed), 12)
		(*tailCaseInput.f).
			before, (*tailCaseInput.f).after = (*tailCaseInput.f).after, (*tailCaseInput.f).before
	case 29:
		parent := modelID{
			source:    (*tailCaseInput.source),
			group:     tailCaseInput.app.group,
			kind:      tailCaseInput.app.kind,
			namespace: tailCaseInput.app.namespace,
			name:      "parent",
		}
		file := modelPath{source: (*tailCaseInput.source), path: "parents/kustomization.yaml"}
		writeRenderModelFile(
			(*tailCaseInput.f),
			file,
			bytes.Replace(
				(*tailCaseInput.f).after.files[file].body,
				[]byte("namespace: flux-system"),
				[]byte("namespace: ns-1"),
				1,
			),
		)
		p := (*tailCaseInput.f).after.producers[(*tailCaseInput.app)]
		p.updateKustomization(func(ks *kustomizev1.Kustomization) { ks.Namespace = "ns-1" })
		(*tailCaseInput.f).
			after.producers[(*tailCaseInput.app)] = p
		next := (*tailCaseInput.app)
		next.namespace = "ns-1"
		rekeyRenderModel((*tailCaseInput.f).after, (*tailCaseInput.app), next)
		pp := (*tailCaseInput.f).after.producers[parent]
		pp.documents = slices.Clone(pp.documents)
		pp.documents[0].id.namespace = "ns-1"
		(*tailCaseInput.f).
			after.producers[parent] = pp
	case 21:
		id := (*tailCaseInput.app)
		id.group, id.kind = fluxopv1.GroupVersion.Group, "ResourceSet"
		crd := modelID{
			source: (*tailCaseInput.source),
			group:  apix.GroupName,
			kind:   "CustomResourceDefinition",
			name:   "widgets.example.test",
		}
		for i, w := range []modelWorld{(*tailCaseInput.f).before, (*tailCaseInput.f).after} {
			delete(w.producers, (*tailCaseInput.app))
			delete(w.files, modelPath{source: (*tailCaseInput.source), path: "flux/app-flux-system.yaml"})
			declaration := manifesttest.YAML(
				&fluxopv1.ResourceSet{
					Name:        "app",
					Namespace:   "flux-system",
					Annotations: map[string]string{"revision": strconv.Itoa(i)},
					Spec: fluxopv1.ResourceSetSpec{
						DependsOn: []fluxopv1.Dependency{
							{
								APIVersion: "apiextensions.k8s.io/v1",
								Kind:       "CustomResourceDefinition",
								Name:       "widgets.example.test",
							},
						},
						Resources: []*apix.JSON{},
					},
				},
			)
			putRenderModelFile(w, "flux/rs.yaml", declaration)
			w.producers[id] = modelProducer{declaration: []byte(declaration), ordering: []modelID{crd}}
		}
	case 4:
		for _, w := range []modelWorld{(*tailCaseInput.f).before, (*tailCaseInput.f).after} {
			p := w.producers[(*tailCaseInput.app)]
			delete(w.files, p.reads[1].file)
			input := putRenderModelFile(w, "apps/app/value.txt", "old\n")
			putRenderModelFile(
				w,
				"apps/app/kustomization.yaml",
				manifesttest.YAML(
					types.Kustomization{
						GeneratorOptions: &types.GeneratorOptions{DisableNameSuffixHash: true},
						ConfigMapGenerator: []types.ConfigMapArgs{
							{Name: "app-output", FileSources: []string{"value.txt"}},
						},
					},
				),
			)
			p.reads[1].file = input
			w.producers[(*tailCaseInput.app)] = p
		}
		writeRenderModelFile(
			(*tailCaseInput.f),
			modelPath{source: (*tailCaseInput.source), path: "apps/app/value.txt"},
			[]byte("new\n"),
		)
	case 10:
		mutateRenderModel((*tailCaseInput.f), 8, 1, 0)
	case 11:
		for _, w := range []modelWorld{(*tailCaseInput.f).before, (*tailCaseInput.f).after} {
			p := w.producers[(*tailCaseInput.app)]
			patch := putRenderModelFile(
				w,
				"shared/patch.yaml",
				manifesttest.YAML(manifesttest.ConfigMap("", "app-output", map[string]string{"patched": "old"})),
			)
			putRenderModelFile(
				w,
				"apps/app/kustomization.yaml",
				manifesttest.YAML(
					types.Kustomization{
						Resources: []string{"cm.yaml"},
						Patches:   []types.Patch{{Path: "../../shared/patch.yaml"}},
					},
				),
			)
			p.reads = append(p.reads, modelRead{file: patch})
			w.producers[(*tailCaseInput.app)] = p
		}
		writeRenderModelFile((*tailCaseInput.f), modelPath{source: (*tailCaseInput.source), path: "shared/patch.yaml"},
			[]byte(manifesttest.YAML(manifesttest.ConfigMap("", "app-output", map[string]string{"patched": "new"}))),
		)
	case 12:
		for _, w := range []modelWorld{(*tailCaseInput.f).before, (*tailCaseInput.f).after} {
			p := w.producers[(*tailCaseInput.app)]
			p.reads = p.reads[:2]
			p.documents = p.documents[:1]
			w.producers[(*tailCaseInput.app)] = p
			delete(w.files, modelPath{source: (*tailCaseInput.source), path: "apps/app/removed.yaml"})
			putRenderModelFile(w, "apps/app/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		}
		file := modelPath{source: (*tailCaseInput.source), path: "apps/app/cm.yaml"}
		content := (*tailCaseInput.f).before.files[file]
		content.included = false
		(*tailCaseInput.f).
			before.files[file] = content
		putRenderModelFile((*tailCaseInput.f).before, ".sourceignore", "apps/app/cm.yaml\n")
		putRenderModelFile((*tailCaseInput.f).after, ".sourceignore", "")
	case 13:
		if (*tailCaseInput.seed) == 0 {
			p := (*tailCaseInput.f).after.producers[(*tailCaseInput.app)]
			p.emitter = nil
			(*tailCaseInput.f).
				after.producers[(*tailCaseInput.app)] = p
			putRenderModelFile((*tailCaseInput.f).after, "flux/app-flux-system.yaml", string(p.declaration))
			parent := modelID{
				source:    (*tailCaseInput.source),
				group:     tailCaseInput.app.group,
				kind:      tailCaseInput.app.kind,
				namespace: tailCaseInput.app.namespace,
				name:      "parent",
			}
			delete((*tailCaseInput.f).after.producers, parent)
			delete(
				(*tailCaseInput.f).after.files,
				modelPath{source: (*tailCaseInput.source), path: "flux/parent-flux-system.yaml"},
			)
			delete(
				(*tailCaseInput.f).after.files,
				modelPath{source: (*tailCaseInput.source), path: "parents/kustomization.yaml"},
			)
			delete(
				(*tailCaseInput.f).after.files,
				modelPath{source: (*tailCaseInput.source), path: "parents/child.yaml"},
			)
		}
	}
}

func writeRenderModelFile(f *renderModelCase, file modelPath, body []byte) {
	f.after.files[file] = modelFile{body: body, included: renderModelFileIncluded(f.after, file)}
}

func renderModelFileIncluded(w modelWorld, file modelPath) bool {
	ignore := w.files[modelPath{source: file.source, path: ".sourceignore"}]
	return !slices.Contains(strings.Split(string(ignore.body), "\n"), file.path)
}

//nolint:gocritic // Value parameters preserve inlining and the private next snapshot retained by emitter records.
func rekeyRenderModel(w modelWorld, old, next modelID) {
	producer := w.producers[old]
	delete(w.producers, old)
	w.producers[next] = producer
	for id, p := range w.producers { //nolint:gocritic // Map iteration preserves the value snapshot without an extra lookup.
		for _, refs := range [][]modelID{p.content, p.ordering, p.sources} {
			for i := range refs {
				if refs[i] == old {
					refs[i] = next
				}
			}
		}
		if p.emitter != nil && *p.emitter == old {
			p.emitter = &next
		}
		w.producers[id] = p
	}
}

type extendRenderModelTailInputs struct {
	variant *byte

	source *modelSource

	f **renderModelCase

	app *modelID

	seed *int
}

func extendRenderModelSegment(f **renderModelCase, variant *byte, source *modelSource, app *modelID) bool {
	if (*variant) >= 5 && (*variant) <= 9 {
		for i, w := range []modelWorld{(*f).before, (*f).after} {
			delete(w.files, modelPath{source: (*source), path: "flux/app-flux-system.yaml"})
			delete(w.files, modelPath{source: (*source), path: "apps/app/kustomization.yaml"})
			delete(w.files, modelPath{source: (*source), path: "apps/app/cm.yaml"})
			delete(w.producers, (*app))
			hr := (*app)
			hr.kind, hr.group = "HelmRelease", helmv2.GroupVersion.Group
			release := &helmv2.HelmRelease{
				Name:      "app",
				Namespace: "flux-system",
				Spec: helmv2.HelmReleaseSpec{
					Interval: metav1.Duration{Duration: 10 * time.Minute},
					Chart: &helmv2.HelmChartTemplate{
						Spec: helmv2.HelmChartTemplateSpec{
							Chart: "charts/app",
							SourceRef: &helmv2.CrossNamespaceObjectReference{
								Kind:      sourcev1.GitRepositoryKind,
								Name:      "cluster",
								Namespace: "flux-system",
							},
						},
					},
				},
			}
			switch *variant {
			case 7:
				release.Spec.Values = manifesttest.JSON(map[string]string{"value": []string{"old", "new"}[i]})
			case 8:
				release.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: "ConfigMap", Name: "values"}}
			}
			declaration := manifesttest.YAML(release)
			putRenderModelFile(w, "flux/app-flux-system.yaml", declaration)
			chart := putRenderModelFile(w, "charts/app/Chart.yaml", manifesttest.ChartMetadata("app", "1.0.0"))
			values := putRenderModelFile(
				w,
				"charts/app/values.yaml",
				manifesttest.YAML(map[string]string{"value": "old"}),
			)
			template := putRenderModelFile(
				w,
				"charts/app/templates/cm.yaml",
				manifesttest.YAML(
					manifesttest.ConfigMap(
						"flux-system",
						"app-output",
						map[string]string{"value": "{{ .Values.value }}"},
					),
				),
			)
			w.producers[hr] = modelProducer{
				declaration: []byte(declaration),
				reads:       []modelRead{{file: chart}, {file: values}, {file: template}},
				sources:     []modelID{renderModelSourceID((*source))},
				documents: []modelDocument{
					{
						id: modelObjectID{
							modelID: modelID{
								source:    (*source),
								kind:      "ConfigMap",
								namespace: "flux-system",
								name:      "app-output",
							},
							version:          "v1",
							namespacePresent: true,
						},
					},
				},
			}
		}
		hr := (*app)
		hr.kind, hr.group = "HelmRelease", helmv2.GroupVersion.Group
		switch *variant {
		case 5:
			file := modelPath{source: (*source), path: "charts/app/templates/cm.yaml"}
			writeRenderModelFile(
				(*f),
				file,
				bytes.Replace(
					(*f).before.files[file].body,
					[]byte(".Values.value"),
					[]byte(".Values.value | upper"),
					1,
				),
			)
		case 6:
			file := modelPath{source: (*source), path: "charts/app/values.yaml"}
			writeRenderModelFile((*f), file, []byte(manifesttest.YAML(map[string]string{"value": "new"})))
		case 8:
			for _, w := range []modelWorld{(*f).before, (*f).after} {
				file := putRenderModelFile(
					w,
					"flux/values.yaml",
					manifesttest.YAML(
						manifesttest.ConfigMap(
							"flux-system",
							"values",
							map[string]string{"values.yaml": manifesttest.YAML(map[string]string{"value": "old"})},
						),
					),
				)
				p := w.producers[hr]
				p.reads = append(p.reads, modelRead{file: file})

				w.producers[hr] = p
				putRenderModelFile(w, "flux/app-flux-system.yaml", string(p.declaration))
			}
			file := modelPath{source: (*source), path: "flux/values.yaml"}
			writeRenderModelFile(
				(*f),
				file,
				bytes.Replace((*f).before.files[file].body, []byte("value: old"), []byte("value: new"), 1),
			)
		case 9:
			file := modelPath{source: (*source), path: "charts/app/charts/child-1.0.0.tgz"}
			for _, w := range []modelWorld{(*f).before, (*f).after} {
				p := w.producers[hr]
				putRenderModelFile(
					w,
					"charts/app/Chart.yaml",
					manifesttest.YAML(
						chartv2.Metadata{
							APIVersion: chartv2.APIVersionV2,
							Name:       "app",
							Version:    "1.0.0",
							Dependencies: []*chartv2.Dependency{
								{Name: "child", Version: "1.0.0", Repository: "file://charts/child"},
							},
						},
					),
				)
				w.files[file] = modelFile{body: renderModelSubchart("old"), included: true}
				p.reads = append(p.reads, modelRead{file: file})
				p.documents = append(
					p.documents,
					modelDocument{
						id: modelObjectID{
							modelID: modelID{
								source:    (*source),
								kind:      "ConfigMap",
								namespace: "flux-system",
								name:      "child-output",
							},
							version:          "v1",
							namespacePresent: true,
						},
					},
				)
				w.producers[hr] = p
			}
			writeRenderModelFile((*f), file, renderModelSubchart("new"))
		}
		return true
	}
	return false
}

func (s *extendRenderModelTailInputs) absentValues(optional bool) {
	for _, w := range []modelWorld{(*s.f).before, (*s.f).after} {
		changeRenderModelDeclaration(w, s.app, func(ks *kustomizev1.Kustomization) {
			ks.Spec.PostBuild = manifesttest.SubstituteFrom("ConfigMap", "absent")
			ks.Spec.PostBuild.SubstituteFrom[0].Optional = optional
		})
		p := w.producers[*s.app]
		file := modelPath{source: *s.source, path: "flux/absent.yaml"}
		p.reads = append(p.reads, modelRead{file: file, optional: optional})
		if !optional {
			p.content = []modelID{
				{source: *s.source, kind: "ConfigMap", namespace: "flux-system", name: "absent"},
			}
			p.documents = nil
		}
		w.producers[*s.app] = p
	}
}

func (s *extendRenderModelTailInputs) addGeneratedValues() {
	for _, w := range []modelWorld{(*s.f).before, (*s.f).after} {
		data := addRenderModelKS(w, "z-data", "flux-system", "data")
		putRenderModelFile(
			w,
			"data/cm.yaml",
			manifesttest.YAML(
				manifesttest.ConfigMap("flux-system", "generated-values", map[string]string{"VALUE": "old"}),
			),
		)
		d := w.producers[data]
		d.documents = []modelDocument{
			{
				id: modelObjectID{
					modelID: modelID{
						source:    (*s.source),
						kind:      "ConfigMap",
						namespace: "flux-system",
						name:      "generated-values",
					},
					version:          "v1",
					namespacePresent: true,
				},
			},
		}
		w.producers[data] = d
		p := w.producers[(*s.app)]
		p.content = []modelID{data}
		p.updateKustomization(func(ks *kustomizev1.Kustomization) {
			ks.Spec.PostBuild = manifesttest.SubstituteFrom("ConfigMap", "generated-values")
		})
		w.producers[(*s.app)] = p
		putRenderModelFile(
			w,
			"parents/child.yaml",
			p.childDeclaration(),
		)
		putRenderModelFile(
			w,
			"apps/app/cm.yaml",
			manifesttest.YAML(manifesttest.ConfigMap("", "app-output", map[string]string{"value": "${VALUE}"})),
		)
	}
	file := modelPath{source: (*s.source), path: "data/cm.yaml"}
	writeRenderModelFile((*s.f), file,
		bytes.ReplaceAll((*s.f).after.files[file].body, []byte("VALUE: old"), []byte("VALUE: new")),
	)
}

func (s *extendRenderModelTailInputs) addLateSourceAlias() {
	(*s.f).
		selfURLs = []string{"git://fixture.invalid/cluster"}
	other := (*s.source)
	other.binding = "late"
	parent := modelID{
		source:    (*s.source),
		group:     s.app.group,
		kind:      s.app.kind,
		namespace: s.app.namespace,
		name:      "parent",
	}
	for _, w := range []modelWorld{(*s.f).before, (*s.f).after} {
		p := w.producers[(*s.app)]
		ownerSpec := p.kustomization()
		ownerSpec.Spec.SourceRef.Name = other.binding
		p.declaration = []byte(manifesttest.YAML(ownerSpec))
		p.reads = slices.Clone(p.reads)
		for i := range p.reads {
			file := p.reads[i].file
			p.reads[i].file.source = other
			w.files[p.reads[i].file] = w.files[file]
		}
		p.sources = []modelID{renderModelSourceID(other)}
		p.documents = slices.Clone(p.documents)
		for i := range p.documents {
			p.documents[i].id.source = other
		}
		id := (*s.app)
		id.source = other
		delete(w.producers, (*s.app))
		w.producers[id] = p
		putRenderModelFile(
			w,
			"parents/child.yaml",
			p.childDeclaration(),
		)
		putRenderModelFile(
			w,
			"parents/kustomization.yaml",
			manifesttest.YAML(
				types.Kustomization{Namespace: "flux-system", Resources: []string{"child.yaml", "source.yaml"}},
			),
		)
		declaration := putRenderModelFile(
			w,
			"parents/source.yaml",
			manifesttest.YAML(
				manifesttest.GitRepository("flux-system", "late", "git://fixture.invalid/cluster"),
			),
		)
		pp := w.producers[parent]
		pp.reads = append(pp.reads, modelRead{file: declaration})
		object := renderModelSourceID(other)
		object.source = (*s.source)
		pp.documents = append(
			pp.documents,
			modelDocument{id: modelObjectID{modelID: object, version: "v1", namespacePresent: true}},
		)
		w.producers[parent] = pp
		w.producers[renderModelSourceID(other)] = modelProducer{emitter: &parent}
	}
}

func (s *extendRenderModelTailInputs) changeSourceBinding() {
	other := (*s.source)
	other.binding = "other"
	p := (*s.f).after.producers[(*s.app)]
	ownerSpec := p.kustomization()
	ownerSpec.Spec.SourceRef.Name = other.binding
	p.declaration = []byte(manifesttest.YAML(ownerSpec))
	p.reads = slices.Clone(p.reads)
	for i := range p.reads {
		file := p.reads[i].file
		p.reads[i].file.source = other
		(*s.f).
			after.files[p.reads[i].file] = (*s.f).after.files[file]
	}
	p.sources = []modelID{renderModelSourceID(other)}
	p.documents = slices.Clone(p.documents)
	for i := range p.documents {
		p.documents[i].id.source = other
	}
	id := (*s.app)
	id.source = other
	delete((*s.f).after.producers, (*s.app))
	(*s.f).
		after.producers[id] = p
	(*s.f).
		after.producers[renderModelSourceID(other)] = modelProducer{}
	writeRenderModelFile(
		(*s.f),
		modelPath{source: (*s.source), path: "flux/app-flux-system.yaml"},
		p.declaration,
	)
}
