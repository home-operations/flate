package fluxgen

import (
	"fmt"
	"path"
	"strings"

	"github.com/home-operations/flate/pkg/manifest"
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

func (s *Spec) ownerDeclaration(i int, edited bool, workloadName string) string {
	owner := &s.Owners[i]
	ref := repositorySource()
	var extra strings.Builder
	for index, p := range s.Placements {
		if p.Feature == ArtifactFanout && (i == p.Subject || i == p.Peer) {
			ref = artifactSource(&s.Owners[p.Subject])
			if i == s.Edit.Owner && edited && s.Edit.PatchConsumer {
				extra.WriteString(
					workloadPatch(workloadName, "/spec/template/spec/containers/0/image", s.Edit.Workload.Image),
				)
			}
		}
		if i != p.Subject {
			continue
		}
		switch p.Feature { //nolint:exhaustive // Other features add no fields to this declaration.
		case Patch:
			extra.WriteString(
				workloadPatch(workloadName, "/metadata/annotations/generated", s.placementValue(index, edited)),
			)
		case DependsOn, DependsOnXNS:
			peer := s.Owners[p.Peer]
			fmt.Fprintf(&extra, "  dependsOn: [{name: %s", peer.Name)
			if p.Feature == DependsOnXNS {
				extra.WriteString(", namespace: " + peer.Namespace)
			}
			extra.WriteString("}]\n")
		case Substitute:
			extra.WriteString("  postBuild: {substitute: {VALUE: " + s.placementValue(index, edited) + "}}\n")
		case SubstituteFromProduced:
			extra.WriteString("  postBuild: {substituteFrom: [{kind: ConfigMap, name: settings}]}\n")
		}
	}
	return kustomization(owner, ref, extra.String())
}

func workloadPatch(name, field, value string) string {
	return fmt.Sprintf(`  patches:
    - target: {kind: Deployment, name: %s}
      patch: |
        - op: replace
          path: %s
          value: '%s'
`, name, field, value)
}

const componentDir = "components/shared"

type packageInput struct {
	resources []string
	config    string
	namespace string
	outputs   []contribution
}

func (s *Spec) packageInputs(l *layout, i int, edited bool) (string, packageInput) {
	owner := &s.Owners[i]
	annotation := "literal"
	if i == s.Edit.Owner && edited && s.Edit.WorkloadAnnotation != "" {
		annotation = s.Edit.WorkloadAnnotation
	}
	var input packageInput
	for index, p := range s.Placements {
		value := s.placementValue(index, edited)
		if i == p.Peer && p.Feature == SubstituteFromProduced {
			l.files[path.Join(owner.Path, "settings.yaml")] = configMap(
				"settings",
				owner.Namespace,
				"VALUE: '"+value+"'",
			)
			input.resources = append(input.resources, "settings.yaml")
		}
		if p.Feature == Conflict && (i == p.Subject || i == p.Peer) {
			input.resources = append(input.resources, "shared.yaml")
			output := configMapOutput(owner, "shared-output", owner.Namespace, "owner: '"+owner.Name+"'")
			l.files[path.Join(owner.Path, "shared.yaml")] = configMap(output.id.Name, output.id.Namespace, output.data)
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
			input.namespace = "transformed"
			input.config += "namespace: " + input.namespace + "\n"
		case HelmLocal, ValuesFrom:
			input.resources = append(input.resources, l.writeHelmFeature(owner, p.Feature, value)...)
		case Substitute, SubstituteFromProduced:
			annotation = "${VALUE}"
		case ResourceSetInputs:
			const name = "generated"
			l.files[path.Join(owner.Path, "set.yaml")] = resourceSet(
				name, owner.Namespace, "\n    - value: '"+value+"'", "set-output",
			)
			l.links(owner.identity(), manifest.NamedResource{
				Group:     manifest.FluxOperatorDomain,
				Kind:      manifest.KindResourceSet,
				Namespace: owner.Namespace,
				Name:      name,
			})
			input.resources = append(input.resources, "set.yaml")
		}
	}
	return annotation, input
}

func (pi *packageInput) writeComponent(l *layout, owner, subject *Owner, value string) {
	componentInput := path.Join(componentDir, "input.yaml")
	componentRecipe := path.Join(componentDir, kustFile)
	pi.config += "components: [../../" + componentDir + "]\n"
	l.reads(componentInput, owner.identity())
	l.reads(componentRecipe, owner.identity())
	if owner == subject {
		l.files[componentRecipe] = component("resources: [input.yaml]\n")
	}
	if value == "" {
		return
	}
	output := configMapOutput(owner, "component-input", subject.Namespace, "value: '"+value+"'")
	if owner == subject {
		l.files[componentInput] = configMap(output.id.Name, output.id.Namespace, output.data)
	}
	pi.outputs = append(pi.outputs, output)
}

func configMapOutput(owner *Owner, name, namespace, data string) contribution {
	return contribution{
		id:        manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: namespace, Name: name},
		publisher: owner.identity(), data: data,
	}
}

func component(config string) string {
	return "apiVersion: kustomize.config.k8s.io/v1alpha1\nkind: Component\n" + config
}

func configMap(name, namespace, data string) string {
	return fmt.Sprintf(`apiVersion: v1
kind: ConfigMap
metadata: {name: %s, namespace: %s}
data: {%s}
`, name, namespace, data)
}

type localHelm struct {
	name, namespace, interval, release string
	chart, template, output, values    string
	source                             manifest.NamedResource
}

func (h *localHelm) write(files map[string]string) {
	files[h.chart+"/Chart.yaml"] = "apiVersion: v2\nname: " + path.Base(h.chart) + "\nversion: 1.0.0\n"
	files[h.chart+"/templates/"+h.template] = configMap(h.output, h.namespace, "value: {{ .Values.value | quote }}")
	namespace := ""
	if h.source.Namespace != "" {
		namespace = ", namespace: " + h.source.Namespace
	}
	files[h.release] = fmt.Sprintf(`apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata: {name: %s, namespace: %s}
spec:
  interval: %s
  chart:
    spec:
      chart: %s
      sourceRef: {kind: %s, name: %s%s}
%s`, h.name, h.namespace, h.interval, h.chart, h.source.Kind, h.source.Name, namespace, h.values)
}

func (l *layout) writeHelmFeature(owner *Owner, feature Feature, value string) []string {
	helm := localHelm{
		name: "generated", namespace: owner.Namespace, interval: "10m", release: path.Join(owner.Path, "release.yaml"),
		source: repositorySource(), chart: "charts/generated",
		template: "settings.yaml", output: "chart-output", values: "  values: {value: '" + value + "'}\n",
	}
	resources := []string{"release.yaml"}
	if feature == ValuesFrom {
		helm.values = "  valuesFrom: [{kind: ConfigMap, name: chart-values}]\n"
		l.files[path.Join(owner.Path, "values.yaml")] = configMap(
			"chart-values", owner.Namespace, "values.yaml: 'value: "+value+"'",
		)
		resources = append(resources, "values.yaml")
	}
	helm.write(l.files)
	child := manifest.NamedResource{
		Group: manifest.HelmReleaseDomain, Kind: manifest.KindHelmRelease, Namespace: helm.namespace, Name: helm.name,
	}
	l.reads(helm.chart+"/", child)
	l.links(owner.identity(), child)
	return resources
}

func resourceSet(name, namespace, inputs, output string) string {
	return fmt.Sprintf(`apiVersion: fluxcd.controlplane.io/v1
kind: ResourceSet
metadata: {name: %s, namespace: %s}
spec:
  inputs:%s
  resources:
    - apiVersion: v1
      kind: ConfigMap
      metadata: {name: %s, namespace: %s}
      data: {value: '<< inputs.value >>'}
`, name, namespace, inputs, output, namespace)
}

func artifactSource(subject *Owner) manifest.NamedResource {
	return manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindExternalArtifact,
		Namespace: subject.Namespace,
		Name:      "generated",
	}
}

func artifactGenerator(artifact manifest.NamedResource, inputs [2]string) string {
	repo := repositorySource()
	return fmt.Sprintf(`apiVersion: source.extensions.fluxcd.io/v1beta1
kind: ArtifactGenerator
metadata: {name: generator, namespace: %s}
spec:
  artifacts:
    - name: %s
      copy:
        - {from: '@repo/%s', to: '@artifact/%s'}
        - {from: '@repo/%s', to: '@artifact/%s'}
  sources:
    - {alias: repo, kind: GitRepository, name: %s, namespace: %s}
`, artifact.Namespace, artifact.Name, inputs[0], inputs[0], inputs[1], inputs[1], repo.Name, repo.Namespace)
}

func (f Feature) addsOwner() bool {
	switch f { //nolint:exhaustive // Only these features add an owner to the generated layout.
	case RootKS, FluxInstanceRoot, HelmLocal, ValuesFrom, ResourceSetInputs:
		return true
	default:
		return false
	}
}
