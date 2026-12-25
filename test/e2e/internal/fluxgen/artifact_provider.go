package fluxgen

import (
	"cmp"
	"path"
	"slices"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	"github.com/go-git/go-git/v6/plumbing"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktypes "k8s.io/apimachinery/pkg/types"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	artifactRole     = "role"
	artifactGreeting = "greeting"
	messageKey       = "message"
)

// GenerateArtifactProvider feeds generated artifacts to a ResourceSet, changing an exported value or namespace eligibility.
func GenerateArtifactProvider(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	c := generateComposition(seed)
	edge := c.Graph.Placements[0]
	app, peer := c.Graph.Owners[edge.Subject], c.Graph.Owners[edge.Peer]
	tenant := app.Namespace
	source := manifest.BootstrapSourceID
	app.Namespace, peer.Namespace = source.Namespace, source.Namespace
	dir := path.Join(inputsDir, "{team}")
	g := artifactGenerator(artifactSource(&peer), source, dir+"/**")
	g.Spec.PathPattern = "@" + source.Name + "/" + dir
	out := &g.Spec.OutputArtifacts[0]
	out.Copy[0].To = "@" + watcherv1.ArtifactAlias + "/"
	target := operatorSetObject(app.Name, app.Namespace)
	provider := operatorProvider(peer.Name, app.Namespace, fluxopv1.InputProviderExternalArtifact)
	target.Spec.InputsFrom = []fluxopv1.InputProviderReference{namedProvider(provider.Name)}
	files := map[string]string{
		path.Join(c.Graph.Entry, app.Name+".yaml"): manifesttest.Manifests(fluxKustomization(&app, source)),
	}
	labels := map[string]string{artifactRole: app.Name}
	const (
		changeExport = iota
		_
		removeLabel
		variants
	)
	state := artifactSelection{
		app: app, peer: peer, tenant: tenant, producer: g, provider: provider, target: target,
		labels: labels, files: files,
	}
	var change providerEdit
	switch seed % variants {
	case changeExport:
		change = state.exportedInput(c.Graph.Value)
	default:
		change = state.namespaceLabel(c.Graph.Entry, seed%variants == removeLabel)
	}
	files[path.Join(app.Path, app.Name+".yaml")] = manifesttest.Manifests(provider, target)
	a := c.publish(g)
	a.command.cache, a.command.Format = "", jsonFormat
	copyFiles(a.plan.Files, repository, files)
	change.run(tb, a)
	return a.plan, a.want
}

type artifactSelection struct {
	app, peer     Owner
	tenant        string
	producer      *watcherv1.ArtifactGenerator
	provider      *fluxopv1.ResourceSetInputProvider
	target        *fluxopv1.ResourceSet
	labels, files map[string]string
}

type providerEdit struct {
	file, body string
	expected   CLIProperty
}

func (s *artifactSelection) publishedMap(name string, data map[string]string) map[string]any {
	object := manifesttest.ConfigMap("", name, data)
	object.Labels = ownerLabels(
		manifest.NamedResource{
			Group:     fluxopv1.GroupOwnerLabelResourceSet,
			Name:      s.target.Name,
			Namespace: s.target.Namespace,
		},
	)
	return modeledObject(object)
}

func (s *artifactSelection) exportedInput(base string) providerEdit {
	app, peer, tenant := s.app, s.peer, s.tenant
	g, provider, target, files := s.producer, s.provider, s.target, s.files
	source, labels := manifest.BootstrapSourceID, s.labels
	out := &g.Spec.OutputArtifacts[0]
	g.UID = ktypes.UID(peer.Name)
	out.Name = "{team}-" + peer.Name
	out.InputsFrom = g.Spec.PathPattern + "/" + provider.Name + ".yaml"
	g.Spec.CommonMetadata = &watcherv1.CommonMetadata{Labels: labels}
	provider.Spec.Selectors = []fluxopv1.ExternalArtifactSelector{
		{
			MatchLabels:      labels,
			MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "team", Operator: metav1.LabelSelectorOpExists}},
		},
	}
	provider.Spec.DefaultValues = manifesttest.SetInput(map[string]any{artifactGreeting: peer.Name, "suffix": app.Name})
	child := fluxKustomization(&peer, source)
	child.Name = "<< inputs.team >>"
	child.Spec.PostBuild = &kustomizev1.PostBuild{
		Substitute: map[string]string{substitutionKey: "<< inputs.greeting >>"},
	}
	target.Spec.Resources = setTemplates(
		manifesttest.ConfigMap("", "<< inputs.name >>-<< inputs.suffix >>", map[string]string{
			messageKey: "<< inputs.greeting >>-<< inputs.role >>-<< inputs.team >>",
		}),
		child,
	)
	files[path.Join(app.Path, kustFile)] = manifesttest.Resources(g.Name+".yaml", app.Name+".yaml")
	files[path.Join(app.Path, g.Name+".yaml")] = manifesttest.Manifests(g)
	files[path.Join(peer.Path, peer.Name+".yaml")] = manifesttest.Manifests(
		manifesttest.ConfigMap("", peer.Name, map[string]string{messageKey: "${VALUE}"}),
	)
	edit := path.Join(inputsDir, tenant, provider.Name+".yaml")
	input := func(value string) string {
		return manifesttest.YAML(map[string]string{artifactGreeting: value, artifactRole: tenant})
	}
	files[edit] = input(base)
	body := input(peer.Name + "-" + base)
	expected := func(value string) []map[string]any {
		deployment := manifesttest.ConfigMap("", peer.Name, map[string]string{messageKey: value})
		deployment.Labels = ownerLabels(
			manifest.NamedResource{Group: manifest.FluxKustomizeDomain, Name: tenant, Namespace: source.Namespace},
		)
		instance := child.DeepCopy()
		instance.Name = tenant
		instance.Spec.PostBuild.Substitute[substitutionKey] = value
		instance.Labels = ownerLabels(
			manifest.NamedResource{
				Group:     fluxopv1.GroupOwnerLabelResourceSet,
				Name:      target.Name,
				Namespace: target.Namespace,
			},
		)
		id := manifest.NamedResource{Namespace: source.Namespace, Name: tenant + "-" + peer.Name}
		artifact := publishedArtifact(
			g,
			id,
			map[string]string{"team": tenant},
			manifesttest.SetInput(map[string]any{artifactGreeting: value, artifactRole: tenant}),
		)
		return []map[string]any{
			s.publishedMap(id.Name+"-"+app.Name, map[string]string{messageKey: value + "-" + app.Name + "-" + tenant}),
			modeledObject(deployment), modeledObject(instance), artifact,
		}
	}
	before, after := expected(base), expected(peer.Name+"-"+base)
	parents := make(map[manifest.NamedResource]manifest.NamedResource)
	for _, doc := range after {
		if manifest.DocKind(doc) != manifest.KindConfigMap || manifest.DocMetadata(doc).Name != peer.Name {
			parents[manifest.DocIdentity(doc)] = app.identity()
		}
	}
	return providerEdit{edit, body, CLIProperty{Before: before, Documents: after, Parents: parents}}
}

func (s *artifactSelection) namespaceLabel(entry string, remove bool) providerEdit {
	app, peer, tenant := s.app, s.peer, s.tenant
	g, provider, target, files := s.producer, s.provider, s.target, s.files
	source, labels := manifest.BootstrapSourceID, s.labels
	out := &g.Spec.OutputArtifacts[0]
	out.Namespace = "{team}"
	provider.Spec.Selectors = []fluxopv1.ExternalArtifactSelector{
		{NamespaceSelector: &metav1.LabelSelector{MatchLabels: labels}},
	}
	target.Spec.Resources = setTemplates(
		manifesttest.ConfigMap("", app.Name+"-<< inputs.name >>-<< inputs.namespace >>", nil),
	)
	stable := "stable-" + tenant
	bootstrap := Owner{Name: app.Name, Namespace: stable, Path: "."}
	fixed := artifactGenerator(artifactSource(&app), source, stable+"/**")
	fixed.Spec.OutputArtifacts[0].Namespace = stable
	fixed.Spec.OutputArtifacts[0].Copy[0].To = out.Copy[0].To
	files[path.Join(entry, stable+".yaml")] = manifesttest.Manifests(
		fixed,
		fluxKustomization(&bootstrap, artifactSource(&bootstrap)),
	)
	files[path.Join(stable, app.Name+".yaml")] = manifesttest.Manifests(&corev1.ServiceAccount{Name: app.Name})
	namespaces := Owner{Name: tenant, Namespace: source.Namespace, Path: tenant}
	files[path.Join(entry, tenant+".yaml")] = manifesttest.Manifests(
		fluxKustomization(&namespaces, source),
		fluxKustomization(&peer, source),
	)
	files[path.Join(peer.Path, g.Name+".yaml")] = manifesttest.Manifests(g)
	for _, ns := range []string{stable, tenant} {
		files[path.Join(inputsDir, ns, provider.Name)] = ns
	}
	files[path.Join(tenant, stable+".yaml")] = manifesttest.Manifests(&corev1.Namespace{Name: stable, Labels: labels})
	edit := path.Join(tenant, tenant+".yaml")
	active, inactive := &corev1.Namespace{Name: tenant, Labels: labels}, &corev1.Namespace{Name: tenant}
	files[edit] = manifesttest.Manifests(inactive)
	body := manifesttest.Manifests(active)
	before := make([]map[string]any, 0, len(files))
	for _, name := range []string{fixed.Name, g.Name} {
		before = append(before, s.publishedMap(app.Name+"-"+name+"-"+stable, nil))
	}
	after := append(slices.Clone(before), s.publishedMap(app.Name+"-"+g.Name+"-"+tenant, nil))
	if remove {
		files[edit], body = body, files[edit]
		before, after = after, before
	}

	return providerEdit{edit, body, CLIProperty{Before: before, Documents: after}}
}

func (e *providerEdit) run(tb testing.TB, a *artifactPublication) {
	tb.Helper()
	want := &e.expected
	model := func(docs []map[string]any) *CLIProperty {
		if want.Parents != nil {
			return &CLIProperty{Documents: docs[:2]}
		}
		slices.SortFunc(docs, func(a, b map[string]any) int {
			return cmp.Compare(manifest.DocMetadata(a).Name, manifest.DocMetadata(b).Name)
		})
		return &CLIProperty{Stdout: jsonOutput(tb, docs)}
	}
	a.build(nil, manifest.KindConfigMap, model(want.Before))
	a.edit(e.file, e.body)
	if want.Parents != nil {
		a.invoke(a.command.diff(comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}, jsonFormat), want)
	} else {
		a.build(nil, manifest.KindConfigMap, model(want.Documents))
	}
	changed := a.build(nil, manifest.KindConfigMap, model(want.Documents))
	changed.Argv = append(changed.Argv, baseFlag, plumbing.HEAD.String())
}
