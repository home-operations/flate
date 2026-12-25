package fluxgen

import (
	"fmt"
	"net/url"
	"path"
	"slices"
	"testing"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes builtin plugin types only through this package.
	"sigs.k8s.io/kustomize/api/konfig"
	"sigs.k8s.io/kustomize/api/resource"
	"sigs.k8s.io/kustomize/api/types"
	kyaml "sigs.k8s.io/kustomize/kyaml/yaml"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

// GenerateRemoteInputs varies which file is read after links are omitted from a fetched tree.
func GenerateRemoteInputs(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	const (
		plain = iota
		remoteBase
		altResource
		altGenerator
		parentResource
		childResource
		childGenerator
		altControl
		supplied
		modes
	)
	r := newSourceRun(seed, sourcev1.GitRepositoryKind)
	s := &r.plan.Schema
	s.Commits = []testfixture.Commit{syncCommit(baseCommit, "", "", 0)}
	s.Case = syncCase()
	mode := seed % modes
	if mode <= remoteBase || mode == supplied {
		r.linkedBase(tb, mode == remoteBase, mode == supplied)
		return r.plan, r.want
	}

	r.command.cache = repository
	s.Case.ReuseCache = true
	r.plan.Files[path.Join(repository, r.command.Entry, r.git.Name+".yaml")] = manifesttest.Manifests(
		r.git,
		fluxKustomization(&r.app, r.remote),
	)
	child := r.peer.Name
	folder := path.Join(r.git.Name, r.app.Path)
	target := r.source.Name + ".yaml"
	link := kustFile
	parent := nativeKustomization([]string{child})
	nested := mode == childGenerator || mode == childResource
	want := &CLIProperty{}
	switch {
	case nested:
		link = r.app.Name + ".yaml"
		sub := nativeKustomization([]string{link})
		if mode == childGenerator {
			sub.Resources = nil
			sub.ConfigMapGenerator = []types.ConfigMapArgs{{Name: child, FileSources: []string{link}}}
		}
		r.plan.Files[path.Join(folder, child, kustFile)] = manifesttest.YAML(sub)
	default:
		generator := mode == altGenerator || mode == altControl
		if generator {
			parent.Resources, parent.Generators = nil, []string{child}
		}
		doc := r.alternateChild(tb, folder, generator, mode == altResource || mode == altGenerator)
		switch mode {
		case parentResource:
			parent.Resources = append(parent.Resources, path.Join(child, link))
		case altControl:
			want.Documents = []map[string]any{doc}
		default:
			parent.ConfigMapGenerator = []types.ConfigMapArgs{
				{Name: r.app.Name, FileSources: []string{path.Join(child, link)}},
			}
		}
	}
	r.plan.Files[path.Join(folder, kustFile)] = manifesttest.YAML(parent)
	r.plan.Files[path.Join(folder, target)] = manifesttest.YAML(manifesttest.ConfigMap("", r.source.Name, nil))
	symlink := &testfixture.Symlink{Path: path.Join(folder, child, link), Target: path.Join("..", target)}
	publishGit(r.plan, r.git, plumbing.NewBranchReferenceName(r.git.Spec.Reference.Branch), symlink)
	s.Case.Setup = append(s.Case.Setup, testfixture.Operation{Delete: symlink.Path})
	if mode != altControl {
		want = r.missingLink(link, nested, mode == parentResource || mode == childResource)
	}
	r.build(&r.app, "", want)
	s.Source.Choices = manifesttest.JSON([]any{r.app, r.git, parent, symlink, mode}).Raw
	return r.plan, r.want
}

func (r *sourceRun) alternateChild(tb testing.TB, folder string, generator, transform bool) map[string]any {
	tb.Helper()
	child := r.peer.Name
	file := child + ".yaml"
	cm := manifesttest.ConfigMap("", child, map[string]string{providerValue: r.value})
	payload := manifesttest.YAML(cm)
	if generator {
		plugin := manifesttest.Builtin(child, &builtins.ConfigMapGeneratorPlugin{
			LiteralSources: []string{
				providerValue + "=" + r.value,
			},
			Options: &types.GeneratorOptions{DisableNameSuffixHash: true},
		})
		payload = manifesttest.YAML(plugin)
		cm.Annotations = generatorOrigin(tb, path.Join(child, file), plugin)
	}
	folder = path.Join(folder, child)
	r.plan.Files[path.Join(folder, file)] = payload
	sub := nativeKustomization([]string{file})
	if transform {
		t := &builtins.ValueAddTransformerPlugin{}
		// The element type of Targets is private to Kustomize.
		t.Targets = slices.Grow(t.Targets, 1)[:1]
		t.Targets[0].Selector = &types.Selector{Kind: manifest.KindConfigMap}
		t.Targets[0].FieldPath = "data/" + providerValue
		sub.Transformers = []string{r.source.Name + ".yaml"}
		r.plan.Files[path.Join(folder, sub.Transformers[0])] = manifesttest.YAML(manifesttest.Builtin(r.source.Name, t))
	}
	alternate := konfig.RecognizedKustomizationFileNames()[1]
	r.plan.Files[path.Join(folder, alternate)] = manifesttest.YAML(sub)
	return r.app.ownedDocument(tb, cm)
}

func (r *sourceRun) missingLink(link string, nested, resourceRead bool) *CLIProperty {
	id := r.app.identity()
	child := r.peer.Name
	location := path.Join(r.app.Path, child, link)
	missing := fmt.Sprintf("resolve %[1]s: stat %[1]s: file does not exist", location)
	prefix := ""
	if nested {
		prefix = fmt.Sprintf(
			"accumulating resources: accumulation err='accumulating resources from '%[1]s': readfile %[2]s: invalid argument': recursed accumulation of path '/flate-source/%[2]s': ",
			child,
			path.Dir(location),
		)
	} else {
		link = path.Join(child, link)
	}
	cause := fmt.Sprintf("loading KV pairs: file sources: [%s]: %s", link, missing)
	if resourceRead {
		cause = fmt.Sprintf(
			"accumulating resources: accumulation err='accumulating resources from '%[1]s': %[2]s': must build at directory: not a valid directory: %[2]s",
			link,
			missing,
		)
	}
	stderr := fmt.Sprintf(
		"\n  ✗  %s  %s  kustomize build ./%s: %s%s\n%s\n  ✗ 1 failed\n",
		id.Kind,
		id.NamespacedName(),
		r.app.Path,
		prefix,
		cause,
		persistenceNotice(),
	)
	return &CLIProperty{Code: 1, Stderr: stderr}
}

func (r *sourceRun) linkedBase(tb testing.TB, linked, supplied bool) {
	tb.Helper()
	app, peer := r.app, r.peer
	peer.Namespace = app.Namespace
	material := manifesttest.ConfigMap(app.Namespace, peer.Name, map[string]string{providerValue: r.value})
	remoteDir := path.Join(r.git.Name, app.Name)
	r.plan.Files[path.Join(remoteDir, kustFile)] = manifesttest.Resources(peer.Name + ".yaml")
	r.plan.Files[path.Join(remoteDir, peer.Name+".yaml")] = manifesttest.YAML(material)
	decl := path.Join(repository, r.command.Entry, r.git.Name+".yaml")
	branch := plumbing.NewBranchReferenceName(r.git.Spec.Reference.Branch)
	common := app.ownedDocument(tb, material)
	if !linked {
		app.Path = app.Name
		publishGit(r.plan, r.git, branch, nil)
		r.plan.Files[decl] = manifesttest.Manifests(r.git, fluxKustomization(&app, r.remote))
		step := r.build(nil, "", &CLIProperty{Documents: []map[string]any{common}})
		step.Argv = append(step.Argv, "--git-depth", "0")
		if supplied {
			s := &r.plan.Schema
			s.Inputs = inputsDir
			sourceFile := r.git.Name + ".yaml"
			unused := localGitRepository(r.source)
			unused.Spec.URL = gitURL(r.source, "git")
			r.plan.Files[path.Join(inputsDir, sourceFile)] = manifesttest.Manifests(r.git, unused)
			r.plan.Files[decl] = manifesttest.YAML(fluxKustomization(&app, r.remote))
			step.Argv = append(step.Argv, supplyFlag, path.Join("@@inputs@@", sourceFile))
		}
		return
	}
	link := testfixture.Symlink{Path: path.Join(r.git.Name, r.source.Name), Target: r.source.Name + ".txt"}
	r.plan.Files[path.Join(r.git.Name, link.Target)] = r.value
	publishGit(r.plan, r.git, branch, &link)
	s := &r.plan.Schema
	token := repoToken + "/../" + r.git.Name
	remote := &s.Repositories[1]
	remote.Remotes = append(remote.Remotes, testfixture.Remote{Name: r.git.Name, URL: "file://" + token})
	r.plan.Files[path.Join(r.git.Name, peer.Name, kustFile)] = manifesttest.Resources("../" + app.Name)
	s.Case.Setup = append(s.Case.Setup, testfixture.Operation{Commit: branch.Short()})
	r.plan.Files[decl] = manifesttest.Manifests(
		localGitRepository(r.source),
		fluxKustomization(&app, r.source),
		fluxKustomization(&peer, r.source),
	)
	local := app.Name + ".yaml"
	sentinel := "/" + r.git.Name + ".git"
	for _, owner := range []*Owner{&app, &peer} {
		remote := url.URL{
			Scheme:   "file",
			Path:     sentinel + "//" + owner.Name,
			RawQuery: url.Values{"ref": {branch.Short()}}.Encode(),
		}
		sub := nativeKustomization([]string{remote.String()})
		if owner == &app {
			sub.Resources = append(sub.Resources, local)
		} else {
			sub.NamePrefix = r.source.Name + "-"
			material.Name = sub.NamePrefix + material.Name
		}
		location := path.Join(repository, owner.Path, kustFile)
		r.plan.Files[location] = manifesttest.YAML(sub)
		s.Tokens = append(s.Tokens, testfixture.Token{File: location, Sentinel: sentinel, Value: token})
	}
	r.compareLinkedBase(tb, &peer, []map[string]any{common, peer.ownedDocument(tb, material)})
}

func (r *sourceRun) compareLinkedBase(tb testing.TB, peer *Owner, retained []map[string]any) {
	tb.Helper()
	app := r.app
	file := path.Join(app.Path, app.Name+".yaml")
	current := manifesttest.ConfigMap(app.Namespace, app.Name, map[string]string{providerValue: peer.Name})
	r.plan.Files[path.Join(repository, file)] = manifesttest.YAML(current)
	previous := app.ownedDocument(tb, current)
	inputs := append([]map[string]any{previous}, retained...)
	ids := []string{app.identity().NamespacedName(), peer.identity().NamespacedName()}
	slices.Sort(ids)
	report := fmt.Sprintf(
		"\n  ✓  %[1]s  %[2]s\n  ✓  %[1]s  %[3]s\n  ✓  %[4]s  %[5]s\n\n  ✓ 3 passed   <DUR>\n",
		manifest.KindKustomization,
		ids[0],
		ids[1],
		r.source.Kind,
		r.source.NamespacedName(),
	)
	r.invoke(r.command.step(testVerb, cliScope{}), &CLIProperty{Stdout: &report})
	r.command.Skip.Argument = new(r.source.Kind + "," + manifest.KindKustomization)
	r.build(nil, "", &CLIProperty{Documents: inputs})
	current.Data[providerValue] = r.value
	r.edit(file, manifesttest.YAML(current))
	next := app.ownedDocument(tb, current)
	r.build(nil, "", &CLIProperty{Documents: append([]map[string]any{next}, retained...)})
	delta := testutil.UnifiedResource(tb, app.Path, previous, next)
	for range 2 {
		step := r.command.diff(comparisonInput{flag: baseFlag + "=HEAD"}, diffVerb)
		step.Invoke.Argv = append(step.Invoke.Argv, "--"+skipKindsFlag, *r.command.Skip.Argument)
		r.invoke(step, &CLIProperty{Stdout: &delta})
	}
}

func generatorOrigin(tb testing.TB, file string, plugin *unstructured.Unstructured) map[string]string {
	tb.Helper()
	origin := resource.Origin{ConfiguredIn: file, ConfiguredBy: kyaml.ResourceIdentifier{
		APIVersion: plugin.GetAPIVersion(), Kind: plugin.GetKind(), Name: plugin.GetName(),
	}}
	model := resource.Resource{RNode: *kyaml.NewMapRNode(nil)}
	assert.NoError(tb, model.SetOrigin(&origin))
	return model.GetAnnotations()
}
