package fluxgen

import (
	"fmt"
	"path"
	"path/filepath"
	"testing"

	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	tenantCapture  = "{" + tenantField + "}"
	packageCapture = "{package}"
	capturePath    = tenantCapture + "/" + packageCapture
)

// GenerateArtifactPaths fans one Git source out to per-tenant packages with a shared component.
func GenerateArtifactPaths(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	const (
		_ = iota
		reverse
		required
		sync
		modes
	)
	mode := seed % modes
	c := generateComposition(seed)
	edge := c.Graph.Placements[0]
	reader, peer := c.Graph.Owners[edge.Subject], c.Graph.Owners[edge.Peer]
	source := repositorySource(seed)
	if mode == sync {
		return c.artifactInstaller(tb, &reader, source)
	}
	root := path.Dir(reader.Path)
	capture := path.Join(root, capturePath)
	g := artifactGenerator(source, source)
	g.UID = ktypes.UID(source.Name)
	alias := "@" + source.Name + "/"
	destination := "@" + watcherv1.ArtifactAlias + "/"
	g.Spec.PathPattern = alias + capture
	shared := source.Name
	inputDir := path.Join(shared, inputsDir)
	baseDir := path.Join(shared, peer.Name)
	g.Spec.OutputArtifacts = []watcherv1.OutputArtifact{{
		Name: packageCapture, Namespace: tenantCapture, InputsFrom: alias + inputDir + "/" + capturePath + ".yaml",
		Copy: []watcherv1.CopyOperation{
			{From: alias + capture + "/**", To: destination},
			{From: alias + baseDir + "/" + capturePath + "/**", To: destination, Optional: mode != required},
			{
				From:     alias + shared + "/" + capturePath + ".yaml",
				To:       destination + reader.Name + "/" + peer.Name + ".yaml",
				Optional: true,
			},
			{From: alias + peer.Name + "/**", To: destination + shared + "/"},
		},
	}}
	a := c.publish(g)
	owners := []Owner{{Name: reader.Name, Namespace: reader.Name, Path: reader.Name}}
	for _, o := range c.Graph.Owners {
		if o.Name == reader.Name || o.Name == peer.Name {
			continue
		}
		owners = append(owners, Owner{Name: peer.Name, Namespace: reader.Namespace + "-" + o.Name})
	}
	values := []string{c.Graph.Value, peer.Name}
	if mode == reverse {
		values[0], values[1] = values[1], values[0]
	}
	docs := a.tenantPackages(owners, root, values[0], c.Graph.Value)
	if mode == required {
		missing := path.Join(baseDir, reader.Name, reader.Name, "**")
		failure := fmt.Sprintf(
			"evaluate %s: no files match pattern '%s' in source '%s'",
			reader.Name,
			missing,
			source.Name,
		)
		a.build(nil, manifest.KindConfigMap, &CLIProperty{Code: 1, Stderr: artifactFailure(g, failure, owners)})
	} else {
		a.build(&owners[0], "", &CLIProperty{Documents: docs[:2]})
		a.build(nil, manifest.KindConfigMap, &CLIProperty{Documents: docs})
		a.exportedInputs(tb, owners, inputDir, values)
	}
	return a.plan, a.want
}

func (a *artifactPublication) tenantPackages(
	owners []Owner,
	rootDir, selected, value string,
) []map[string]any {
	source := repositorySource(*a.plan.Schema.Source.Seed)
	files := a.plan.Files
	root := nativeKustomization([]string{source.Name + ".yaml"})
	entry := path.Join(repository, a.command.Entry)
	files[path.Join(entry, root.Resources[0])] = manifesttest.Manifests(localGitRepository(source), a.producer)
	peer := owners[1]
	const resourcesPerPackage = 2
	docs := make([]map[string]any, 0, len(owners)*resourcesPerPackage)
	for i, owner := range owners {
		decl := fluxKustomization(&owner, artifactSource(&owner))
		decl.Namespace, decl.Spec.SourceRef.Namespace = "", ""
		decl.Spec.TargetNamespace = owner.Namespace
		decl.Spec.Components = []string{path.Join("..", source.Name)}
		input := owner.Namespace
		app := path.Join(repository, rootDir, owner.Namespace, owner.Name, owner.Path)
		file := owner.Name + ".yaml"
		if i == 0 {
			input = selected
			staged := manifesttest.ConfigMap(owner.Namespace, source.Name, nil)
			files[path.Join(repository, source.Name, owner.Namespace, file)] = manifesttest.YAML(staged)
		} else {
			decl.Spec.Components = []string{"./" + source.Name}
			files[path.Join(repository, source.Name, peer.Name, owner.Namespace, owner.Name, providerValue+".txt")] = value
		}
		files[path.Join(app, kustFile)] = manifesttest.Resources(file)
		data := map[string]string{providerValue: owner.Namespace}
		files[path.Join(app, file)] = manifesttest.YAML(manifesttest.ConfigMap(owner.Namespace, owner.Name, data))
		files[path.Join(repository, source.Name, inputsDir, owner.Namespace, file)] = manifesttest.YAML(
			map[string]string{providerValue: input},
		)
		root.Resources = append(root.Resources, owner.Namespace)
		tenant := nativeKustomization([]string{file})
		tenant.Namespace = owner.Namespace
		files[path.Join(entry, owner.Namespace, kustFile)] = manifesttest.YAML(tenant)
		files[path.Join(entry, owner.Namespace, file)] = manifesttest.YAML(decl)
		docs = append(
			docs,
			configMapModel(owner.identity(), owner.Name, data),
			configMapModel(owner.identity(), source.Name, map[string]string{providerValue: value}),
		)
	}
	files[path.Join(entry, kustFile)] = manifesttest.YAML(root)
	componentFiles(files, peer.Name, source.Name, value)
	return docs
}

func componentFiles(files map[string]string, dir, name, value string) {
	component := nativeKustomization([]string{name + ".yaml"})
	component.TypeMeta = types.TypeMeta{APIVersion: types.ComponentVersion, Kind: types.ComponentKind}
	files[path.Join(repository, dir, kustFile)] = manifesttest.YAML(component)
	files[path.Join(repository, dir, component.Resources[0])] = manifesttest.YAML(
		manifesttest.ConfigMap("", name, map[string]string{providerValue: value}),
	)
}

func (c *composition) artifactInstaller(
	tb testing.TB,
	reader *Owner,
	source manifest.NamedResource,
) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	seed := c.Graph.Seed
	selected := c.Graph.Entry
	shared := source.Name
	tenant := path.Join(selected, source.Namespace)
	capture := path.Join(selected, capturePath)
	reader.Namespace = source.Namespace
	reader.Path = path.Join(tenant, reader.Name, reader.Name)
	g := artifactGenerator(source, source, capture+"/**", shared+"/**")
	g.Namespace, g.Spec.Sources[0].Namespace = "", ""
	g.Spec.PathPattern = "@" + source.Name + "/" + capture
	out := &g.Spec.OutputArtifacts[0]
	out.Name, out.OriginRevision = packageCapture, "@"+source.Name
	app := fluxKustomization(reader, artifactSource(reader))
	app.Namespace, app.Spec.TargetNamespace = "", source.Namespace
	rel, err := filepath.Rel(reader.Path, shared)
	assert.NoError(tb, err)
	app.Spec.Components = []string{filepath.ToSlash(rel)}
	plan := generatedCheckout(seed, source)
	instance := syncInstance(plan, source, "./"+selected)
	release := syncInstaller(plan, source, instance, reader.Name)
	file := reader.Name + ".yaml"
	declarations := nativeKustomization([]string{file, path.Join(reader.Name, file)})
	declarations.Namespace = source.Namespace
	data := map[string]string{providerValue: c.Graph.Value}
	copyFiles(plan.Files, repository, map[string]string{
		path.Join(tenant, kustFile):          manifesttest.YAML(declarations),
		path.Join(tenant, file):              manifesttest.Manifests(g, release),
		path.Join(tenant, reader.Name, file): manifesttest.YAML(app),
		path.Join(reader.Path, file):         manifesttest.YAML(manifesttest.ConfigMap("", reader.Name, data)),
	})
	componentFiles(plan.Files, shared, shared, reader.Name)
	command := cliChoice{
		Entry:  ".",
		Target: allTarget,
		Format: c.Format,
		cache:  repository,
		Only:   cliListOption{Argument: new(manifest.KindConfigMap)},
	}
	plan.Schema.Source.Choices = manifesttest.JSON([]any{g, instance, app}).Raw
	plan.Schema.Case = syncCase(command.build())
	return plan, []CLIProperty{
		{Step: buildVerb, Format: c.Format, Stderr: persistenceNotice(), Documents: []map[string]any{
			configMapModel(
				reader.identity(),
				reader.Name,
				data,
			),
			configMapModel(reader.identity(), shared, map[string]string{providerValue: reader.Name}),
		}},
	}
}

func (a *artifactPublication) exportedInputs(tb testing.TB, owners []Owner, dir string, values []string) {
	tb.Helper()
	reader := owners[0]
	docs := make([]map[string]any, 0, len(owners))
	artifact := func(app *Owner, value string) map[string]any {
		return publishedArtifact(
			a.producer,
			artifactSource(app),
			map[string]string{"tenant": app.Namespace, "package": app.Name},
			map[string]*apix.JSON{providerValue: manifesttest.JSON(value)},
		)
	}
	docs = append(docs, artifact(&reader, values[0]))
	for _, peer := range owners[1:] {
		docs = append(docs, artifact(&peer, peer.Namespace))
	}
	a.build(nil, manifest.KindExternalArtifact, &CLIProperty{Documents: docs})
	file := path.Join(dir, reader.Namespace, reader.Name+".yaml")
	a.edit(file, manifesttest.YAML(map[string]string{providerValue: values[1]}))
	a.delta(tb, "", docs[0], artifact(&reader, values[1]))
}
