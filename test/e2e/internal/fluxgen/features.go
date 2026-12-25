package fluxgen

import (
	"path"
	"path/filepath"
	"strings"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	substitutionKey = "VALUE"
	conflictOwner   = "owner"
)

func (s *Spec) placementValue(index int, edited bool) string {
	if index == 0 && edited {
		if s.Edit.MissingInput {
			return ""
		}
		if s.Edit.Value != "" {
			return s.Edit.Value
		}
	}
	return s.Value
}

func (s *Spec) ownerDeclaration(i int, edited bool, workloadName string) *kustomizev1.Kustomization {
	declaration := fluxKustomization(&s.Owners[i], repositorySource(s.Seed))
	spec := &declaration.Spec
	for index, p := range s.Placements {
		if p.Feature == ArtifactFanout && (i == p.Subject || i == p.Peer) {
			ref := artifactSource(&s.Owners[p.Subject])
			spec.SourceRef = kustomizev1.CrossNamespaceSourceReference{
				Kind:      ref.Kind,
				Name:      ref.Name,
				Namespace: ref.Namespace,
			}
			if i == s.Edit.Owner && edited && s.Edit.PatchConsumer {
				spec.Patches = append(spec.Patches,
					workloadPatch(workloadName, "/spec/template/spec/containers/0/image", s.Edit.Workload.Image),
				)
			}
		}
		if i != p.Subject {
			continue
		}
		switch p.Feature { //nolint:exhaustive // Other features add no fields to this declaration.
		case Patch:
			spec.Patches = append(spec.Patches,
				workloadPatch(workloadName, "/metadata/annotations/generated", s.placementValue(index, edited)),
			)
		case DependsOn, DependsOnXNS:
			peer := s.Owners[p.Peer]
			ref := kustomizev1.DependencyReference{Name: peer.Name}
			if p.Feature == DependsOnXNS {
				ref.Namespace = peer.Namespace
			}
			spec.DependsOn = append(spec.DependsOn, ref)
		case Substitute:
			spec.PostBuild = &kustomizev1.PostBuild{
				Substitute: map[string]string{substitutionKey: s.placementValue(index, edited)},
			}
		case SubstituteFromProduced:
			spec.PostBuild = &kustomizev1.PostBuild{SubstituteFrom: []kustomizev1.SubstituteReference{{
				Kind: manifest.KindConfigMap, Name: substitutionName(&s.Owners[p.Subject]),
			}}}
		}
	}
	return declaration
}

func workloadPatch(name, field, value string) fluxpatch.Patch {
	operation := replaceOperation(field, value)
	return fluxpatch.Patch{
		Target: &fluxpatch.Selector{Kind: deploymentKind, Name: name},
		Patch:  string(manifesttest.JSON([]fluxpatch.JSON6902{operation}).Raw),
	}
}

func substitutionName(consumer *Owner) string { return consumer.Name + "-settings" }

type packageInput struct {
	resources []string
	config    *types.Kustomization
	outputs   []contribution
}

func (s *Spec) packageInputs(l *layout, i int, edited bool) (string, packageInput) {
	owner := &s.Owners[i]
	annotation := "literal"
	if i == s.Edit.Owner && edited && s.Edit.WorkloadAnnotation != "" {
		annotation = s.Edit.WorkloadAnnotation
	}
	input := packageInput{config: nativeKustomization(nil)}
	for index, p := range s.Placements {
		value := s.placementValue(index, edited)
		input.resources = append(input.resources, s.helmPackageInputs(l, p, i, value)...)
		if p.Feature == ResourceSetInputs {
			input.resources = append(input.resources, s.providerPackage(l, p, i, value)...)
			continue
		}
		if i == p.Peer && p.Feature == SubstituteFromProduced {
			name := substitutionName(&s.Owners[p.Subject])
			file := name + ".yaml"
			l.files[path.Join(owner.Path, file)] = manifesttest.Manifests(
				manifesttest.ConfigMap(owner.Namespace, name, map[string]string{substitutionKey: value}),
			)
			input.resources = append(input.resources, file)
		}
		if p.Feature == Conflict && (i == p.Subject || i == p.Peer) {
			name := s.Owners[p.Subject].Name + "-collision"
			file := name + ".yaml"
			input.resources = append(input.resources, file)
			output := configMapOutput(owner, name, owner.Namespace, owner.Name)
			l.files[path.Join(owner.Path, file)] = manifesttest.Manifests(
				manifesttest.ConfigMap(owner.Namespace, name, map[string]string{conflictOwner: owner.Name}),
			)
			input.outputs = append(input.outputs, output)
		}
		if p.Feature == Component && (i == p.Subject || i == p.Peer) {
			input.writeComponent(l, owner, &s.Owners[p.Subject], value)
		}
		if i != p.Subject {
			continue
		}
		switch p.Feature { //nolint:exhaustive // Other features use the ordinary workload package.
		case Nested:
			input.resources = append(input.resources, s.Owners[p.Peer].Name+".yaml")
		case NamespaceXform:
			input.config.Namespace = owner.Namespace + "-target"
		case Substitute, SubstituteFromProduced:
			annotation = "${" + substitutionKey + "}"
		}
	}
	return annotation, input
}

func (pi *packageInput) writeComponent(l *layout, owner, subject *Owner, value string) {
	name := subject.Name + "-component"
	componentDir := path.Join("components-"+subject.Name, subject.Name)
	componentFile := name + ".yaml"
	componentInput := path.Join(componentDir, componentFile)
	componentRecipe := path.Join(componentDir, kustFile)
	relative, err := filepath.Rel(owner.Path, componentDir)
	if err != nil {
		panic(err) // Both paths are relative to the generated repository.
	}
	pi.config.Components = append(pi.config.Components, filepath.ToSlash(relative))
	l.reads(componentInput, owner.identity())
	l.reads(componentRecipe, owner.identity())
	if owner == subject {
		doc := nativeKustomization([]string{componentFile})
		doc.TypeMeta = types.TypeMeta{APIVersion: types.ComponentVersion, Kind: types.ComponentKind}
		l.files[componentRecipe] = manifesttest.YAML(doc)
	}
	if value == "" {
		return
	}
	output := configMapOutput(owner, name, subject.Namespace, value)
	if owner == subject {
		l.files[componentInput] = manifesttest.Manifests(
			manifesttest.ConfigMap(subject.Namespace, name, map[string]string{providerValue: value}),
		)
	}
	pi.outputs = append(pi.outputs, output)
}

func configMapOutput(owner *Owner, name, namespace, data string) contribution {
	return contribution{
		id:        manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: namespace, Name: name},
		publisher: owner.identity(), data: data,
	}
}

func artifactSource(subject *Owner) manifest.NamedResource {
	return manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindExternalArtifact,
		Namespace: subject.Namespace,
		Name:      subject.Name,
	}
}

func artifactGenerator(artifact, repo manifest.NamedResource, inputs ...string) *watcherv1.ArtifactGenerator {
	source := watcherv1.SourceReference{Alias: repo.Name, Kind: repo.Kind, Name: repo.Name, Namespace: repo.Namespace}
	output := watcherv1.OutputArtifact{Name: artifact.Name}
	for _, input := range inputs {
		output.Copy = append(
			output.Copy,
			watcherv1.CopyOperation{
				From: "@" + source.Alias + "/" + input,
				To:   "@" + watcherv1.ArtifactAlias + "/" + strings.TrimSuffix(input, "**"),
			},
		)
	}
	return &watcherv1.ArtifactGenerator{
		Name: artifact.Name, Namespace: artifact.Namespace,
		Spec: watcherv1.ArtifactGeneratorSpec{
			Sources:         []watcherv1.SourceReference{source},
			OutputArtifacts: []watcherv1.OutputArtifact{output},
		},
	}
}

func (f Feature) addsOwner() bool {
	switch f { //nolint:exhaustive // Only these features add an owner to the generated layout.
	case RootKS, FluxInstanceRoot, HelmLocal, ValuesFrom, ResourceSetInputs:
		return true
	default:
		return false
	}
}

func replaceOperation(field string, value any) fluxpatch.JSON6902 {
	return fluxpatch.JSON6902{Op: "replace", Path: field, Value: manifesttest.JSON(value)}
}
