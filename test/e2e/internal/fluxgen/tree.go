package fluxgen

import (
	"fmt"
	"net/url"
	"path"
	"strings"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	system   = fluxopv1.DefaultNamespace
	kustFile = "kustomization.yaml"
)

func repositorySource(seed uint64) manifest.NamedResource {
	return manifest.NamedResource{
		Group: sourcev1.GroupVersion.Group, Kind: sourcev1.GitRepositoryKind, Namespace: system,
		Name: fmt.Sprintf("%s-%x", strings.ToLower(sourcev1.GitRepositoryKind), seed),
	}
}

func gitRepository(
	source manifest.NamedResource,
	origin string,
	ref *sourcev1.GitRepositoryRef,
) *sourcev1.GitRepository {
	return &sourcev1.GitRepository{
		Name: source.Name, Namespace: source.Namespace,
		Spec: sourcev1.GitRepositorySpec{
			URL:       origin,
			Interval:  metav1.Duration{Duration: time.Minute},
			Reference: ref,
		},
	}
}

func localGitRepository(source manifest.NamedResource) *sourcev1.GitRepository {
	return gitRepository(source, gitURL(source, "https"), &sourcev1.GitRepositoryRef{Branch: plumbing.Main.Short()})
}

func gitURL(source manifest.NamedResource, scheme string) string {
	u := url.URL{Scheme: scheme, Host: source.Name + ".invalid", Path: source.Name + ".git"}
	return u.String()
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
		Group:     kustomizev1.GroupVersion.Group,
		Kind:      kustomizev1.KustomizationKind,
		Namespace: o.Namespace,
		Name:      o.Name,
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
	repository := repositorySource(s.Seed)
	git := localGitRepository(repository)
	sourceFile := repository.Name + ".yaml"
	var publisher manifest.NamedResource
	var entryFiles []string
	var generatedSource bool
	for _, placement := range s.Placements {
		if chart := placement.Chart; chart != nil && chart.Source.Kind == sourcev1.ExternalArtifactKind {
			file := chart.Source.Name + ".yaml"
			entryFiles = append(entryFiles, file)
			l.files[path.Join(entry, file)] = manifesttest.YAML(
				artifactGenerator(chart.Source, repository, chart.Name+"/**"),
			)
		}
		switch placement.Feature { //nolint:exhaustive // Other placements do not change the entry point.
		case RootKS:
			root := s.definitionRoot()
			definitions = root.Path
			publisher = root.identity()
			file := root.Name + ".yaml"
			entryFiles = append(entryFiles, file)
			l.files[path.Join(entry, file)] = manifesttest.Manifests(fluxKustomization(root, repository))
		case FluxInstanceRoot:
			generatedSource = true
			publisher = (&Owner{Name: repository.Name, Namespace: repository.Namespace}).identity()
			entryFiles = append(entryFiles, sourceFile)
			l.files[path.Join(entry, sourceFile)] = manifesttest.YAML(s.instance(repository))
		}
	}
	if !generatedSource {
		entryFiles = append(entryFiles, sourceFile)
		l.files[path.Join(entry, sourceFile)] = manifesttest.YAML(git)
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

func (s *Spec) definitionRoot() *Owner {
	names := namesFor(s.Seed)
	return &Owner{Name: names.label("root"), Namespace: system, Path: names.label("definitions")}
}

func (s *Spec) instance(source manifest.NamedResource) *fluxopv1.FluxInstance {
	return &fluxopv1.FluxInstance{
		Name: fluxopv1.DefaultInstanceName, Namespace: source.Namespace,
		Spec: fluxopv1.FluxInstanceSpec{
			Distribution: fluxopv1.Distribution{
				Version:  fluxVersion,
				Registry: source.Name + ".invalid/" + source.Namespace,
			},
			Sync: &fluxopv1.Sync{
				Name: source.Name,
				Kind: source.Kind,
				URL:  localGitRepository(source).Spec.URL,
				Ref:  plumbing.Main.String(),
				Path: "./" + s.Entry,
			},
		},
	}
}

func (s *Spec) writeOwners(l *layout, dir string, publisher manifest.NamedResource, edited bool) []string {
	resources := make([]string, 0, len(s.Owners)+1)
	for i := range s.Owners {
		owner := &s.Owners[i]
		id := owner.identity()
		filename := owner.Name + ".yaml"
		parent := s.ownerParent(l, i, dir, publisher)
		declaration := path.Join(parent, filename)
		if parent == dir {
			resources = append(resources, filename)
		}
		l.reads(declaration, id)
		l.reads(owner.Path+"/", id)
		workloads := s.workloads(i, edited)
		l.files[declaration] = manifesttest.Manifests(s.ownerDeclaration(i, edited, workloads[0].Name))
		annotation, input := s.packageInputs(l, i, edited)
		packageFiles := make([]string, 0, len(workloads)+len(input.resources))
		for _, item := range workloads {
			l.files[path.Join(owner.Path, item.File)] = manifesttest.Manifests(
				deployment(item, owner.Namespace, annotation),
			)
			packageFiles = append(packageFiles, item.File)
		}
		packageFiles = append(packageFiles, input.resources...)
		input.config.Resources = packageFiles
		l.files[path.Join(owner.Path, kustFile)] = manifesttest.YAML(input.config)

		for j := range input.outputs {
			output := &input.outputs[j]
			output.id = manifest.Resolve(output.id, input.config.Namespace, "")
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
			file := s.Owners[p.Subject].Name + "-" + strings.ToLower(manifest.KindArtifactGenerator) + ".yaml"
			resources = append(resources, file)
			s.writeArtifact(l, path.Join(dir, file), &s.Owners[p.Subject], &s.Owners[p.Peer])
		}
	}
	return resources
}

func (s *Spec) ownerParent(l *layout, i int, dir string, publisher manifest.NamedResource) string {
	id := s.Owners[i].identity()
	parent, enclosing := dir, publisher
	for _, placement := range s.Placements {
		if placement.Feature == Nested && i == placement.Peer {
			subject := s.Owners[placement.Subject]
			parent, enclosing = subject.Path, subject.identity()
			l.links(enclosing, id)
		}
	}
	if enclosing.Name != "" {
		l.links(id, enclosing)
		if parent == dir {
			l.links(enclosing, id)
		}
	}
	return parent
}

func (s *Spec) writeArtifact(l *layout, declaration string, subject, peer *Owner) {
	artifact := artifactSource(subject)
	inputs := []string{subject.Path + "/", peer.Path + "/"}
	l.files[declaration] = manifesttest.YAML(artifactGenerator(artifact, repositorySource(s.Seed), inputs...))
	generator := manifest.NamedResource{
		Group: manifest.SourceExtensionsDomain, Kind: manifest.KindArtifactGenerator,
		Namespace: subject.Namespace, Name: artifact.Name,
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
	return manifesttest.YAML(nativeKustomization(resources))
}

func deployment(w Workload, namespace, value string) *appsv1.Deployment {
	return &appsv1.Deployment{
		Name:        w.Name,
		Namespace:   namespace,
		Annotations: map[string]string{"generated": value},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{appName: w.Name}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{appName: w.Name}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: appName, Image: w.Image}}},
			},
		},
	}
}
