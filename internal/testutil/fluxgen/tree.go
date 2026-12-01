package fluxgen

import (
	"fmt"
	"path"
	"strings"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	sourceURL = "https://example.test/generated.git"
	system    = "flux-system"
	kustFile  = "kustomization.yaml"
)

func repositorySource() manifest.NamedResource {
	return manifest.NamedResource{
		Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: system, Name: "cluster",
	}
}

type layout struct {
	files   map[string]string
	readers map[string][]manifest.NamedResource
	reaches map[manifest.NamedResource][]manifest.NamedResource
	outputs []contribution
}

func (l *layout) reads(input string, reader manifest.NamedResource) {
	l.readers[input] = append(l.readers[input], reader)
}

func (l *layout) links(from, to manifest.NamedResource) {
	l.reaches[from] = append(l.reaches[from], to)
}

func (o *Owner) identity() manifest.NamedResource {
	return manifest.NamedResource{
		Group: manifest.FluxKustomizeDomain, Kind: manifest.KindKustomization, Namespace: o.Namespace, Name: o.Name,
	}
}

// Files renders a fresh tree from the recorded choices.
func (s *Spec) Files(side Side) map[string]string {
	return s.layout(side).files
}

func (s *Spec) layout(side Side) *layout {
	l := &layout{
		files: make(map[string]string), readers: make(map[string][]manifest.NamedResource),
		reaches: make(map[manifest.NamedResource][]manifest.NamedResource),
	}
	entry, definitions := s.Entry, s.Entry
	repository := repositorySource()
	var publisher manifest.NamedResource
	var entryFiles []string
	var generatedSource bool
	for _, placement := range s.Placements {
		switch placement.Feature { //nolint:exhaustive // Other placements do not change the entry point.
		case RootKS:
			definitions = "definitions"
			root := Owner{Name: "root", Namespace: system, Path: definitions}
			publisher = root.identity()
			entryFiles = append(entryFiles, "root.yaml")
			l.files[path.Join(entry, "root.yaml")] = kustomization(&root, repository, "")
		case FluxInstanceRoot:
			generatedSource = true
			publisher = (&Owner{Name: repository.Name, Namespace: repository.Namespace}).identity()
			entryFiles = append(entryFiles, "instance.yaml")
			l.files[path.Join(entry, "instance.yaml")] = fmt.Sprintf(`apiVersion: fluxcd.controlplane.io/v1
kind: FluxInstance
metadata: {name: flux, namespace: %s}
spec:
  distribution: {version: 2.6.x}
  sync: {name: %s, kind: %s, url: %s, ref: refs/heads/main, path: ./%s}
`, repository.Namespace, repository.Name, repository.Kind, sourceURL, entry)
		}
	}
	if !generatedSource {
		entryFiles = append(entryFiles, "source.yaml")
		l.files[path.Join(entry, "source.yaml")] = fmt.Sprintf(`apiVersion: %s/v1
kind: %s
metadata: {name: %s, namespace: %s}
spec: {url: %s, ref: {branch: main}}
`, repository.Group, repository.Kind, repository.Name, repository.Namespace, sourceURL)
	}

	resources := s.writeOwners(l, definitions, publisher, side != Base)
	if definitions == entry {
		entryFiles = append(entryFiles, resources...)
	} else {
		l.files[path.Join(definitions, kustFile)] = kustResources(resources)
	}
	l.files[path.Join(entry, kustFile)] = kustResources(entryFiles)
	return l
}

func (s *Spec) writeOwners(l *layout, dir string, publisher manifest.NamedResource, edited bool) []string {
	resources := make([]string, 0, len(s.Owners)+1)
	for i := range s.Owners {
		owner := &s.Owners[i]
		id := owner.identity()
		filename := owner.Name + ".yaml"
		parent, enclosing := dir, publisher
		for _, p := range s.Placements {
			if p.Feature == Nested && i == p.Peer {
				subject := s.Owners[p.Subject]
				parent, enclosing = subject.Path, subject.identity()
				l.links(enclosing, id)
			}
		}
		declaration := path.Join(parent, filename)
		if parent == dir {
			resources = append(resources, filename)
		}
		if enclosing.Name != "" {
			l.links(id, enclosing)
		}
		l.reads(declaration, id)
		l.reads(owner.Path+"/", id)
		workloads := s.workloads(i, edited)
		l.files[declaration] = s.ownerDeclaration(i, edited, workloads[0].Name)
		annotation, input := s.packageInputs(l, i, edited)
		packageFiles := make([]string, 0, len(workloads)+len(input.resources))
		for _, item := range workloads {
			l.files[path.Join(owner.Path, item.File)] = deployment(item, owner.Namespace, annotation)
			packageFiles = append(packageFiles, item.File)
		}
		l.files[path.Join(owner.Path, kustFile)] = kustResources(
			append(packageFiles, input.resources...),
		) + input.config

		for j := range input.outputs {
			output := &input.outputs[j]
			output.id = manifest.Resolve(output.id, input.namespace, "")
		}
		l.outputs = append(l.outputs, input.outputs...)
	}
	for _, p := range s.Placements {
		switch p.Feature { //nolint:exhaustive // Only placements that connect owner packages add edges here.
		case DependsOn, DependsOnXNS, SubstituteFromProduced, Conflict:
			subject, peer := &s.Owners[p.Subject], &s.Owners[p.Peer]
			l.links(subject.identity(), peer.identity())
			l.links(peer.identity(), subject.identity())
		case ArtifactFanout:
			resources = append(resources, "artifact.yaml")
			l.writeArtifact(path.Join(dir, "artifact.yaml"), &s.Owners[p.Subject], &s.Owners[p.Peer])
		}
	}
	return resources
}

func (l *layout) writeArtifact(declaration string, subject, peer *Owner) {
	artifact := artifactSource(subject)
	inputs := [2]string{subject.Path + "/", peer.Path + "/"}
	l.files[declaration] = artifactGenerator(artifact, inputs)
	generator := manifest.NamedResource{
		Group: manifest.SourceExtensionsDomain, Kind: manifest.KindArtifactGenerator,
		Namespace: subject.Namespace, Name: "generator",
	}
	l.reads(declaration, generator)
	for _, input := range inputs {
		l.reads(input, generator)
	}
	l.links(generator, subject.identity())
	l.links(generator, peer.identity())
}

func (s *Spec) workloads(i int, edited bool) []Workload {
	base := s.Owners[i].Workload
	edit := s.Edit
	if i == edit.Owner {
		switch edit.Kind {
		case Add, Remove:
			if edited == (edit.Kind == Add) {
				return []Workload{base, edit.Workload}
			}
		case Rename, EditInput, EditValues:
			if edited && !edit.PatchConsumer && edit.Workload.File != "" {
				return []Workload{edit.Workload}
			}
		case NoOp:
		}
	}
	return []Workload{base}
}

func kustResources(resources []string) string {
	return "apiVersion: kustomize.config.k8s.io/v1beta1\nkind: Kustomization\nresources:\n- " +
		strings.Join(resources, "\n- ") + "\n"
}

func kustomization(owner *Owner, ref manifest.NamedResource, extra string) string {
	spec := fmt.Sprintf("  interval: 10m\n  path: ./%s\n  prune: true\n", owner.Path)
	spec += fmt.Sprintf("  sourceRef: {kind: %s, name: %s, namespace: %s}\n", ref.Kind, ref.Name, ref.Namespace)
	return testutil.KustomizationYAML(owner.Name, owner.Namespace, spec+extra)
}

func deployment(w Workload, namespace, value string) string {
	return fmt.Sprintf(`apiVersion: apps/v1
kind: Deployment
metadata:
  name: %s
  namespace: %s
  annotations: {generated: '%s'}
spec:
  selector: {matchLabels: {app: %s}}
  template:
    metadata: {labels: {app: %s}}
    spec:
      containers: [{name: app, image: %s}]
`, w.Name, namespace, value, w.Name, w.Name, w.Image)
}
