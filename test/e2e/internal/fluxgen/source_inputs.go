package fluxgen

import (
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"
	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes builtin plugin types only through this package.
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	pinSameRef = iota
	pinIgnore
	pinPatch
	pinDirect
	pinAbsent
	pinBridge
	pinEnv
	pinFile
	pinDirectEnv
	pinDirectFile
	// PinInputLayouts covers each distinct tag, patch or reader change.
	PinInputLayouts
)

type pinSnapshot struct {
	input     string
	documents []map[string]any
	paths     []string
}

// GeneratePinInputs distinguishes a change of the tagged tree from a change to a working reader.
func GeneratePinInputs(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	r := newSourceRun(seed, sourcev1.GitRepositoryKind)
	r.git.Spec.URL = r.plan.Schema.Repositories[0].Remotes[0].URL
	r.git.Spec.Reference = &sourcev1.GitRepositoryRef{Tag: r.app.Name}
	mode := seed % PinInputLayouts
	var trees [2]map[string]string
	var snapshots [2]pinSnapshot
	for i, value := range []string{r.app.Name, r.peer.Name} {
		files := make(map[string]string)
		trees[i] = files
		if mode <= pinPatch {
			snapshots[i] = r.pinStore(tb, files, mode, value)
		} else {
			snapshots[i] = r.pinReader(tb, files, mode, value)
		}
		files[path.Join(r.command.Entry, r.git.Name+".yaml")] = manifesttest.Manifests(
			r.git,
			fluxKustomization(&r.app, r.remote),
		)
	}
	compare := directoryComparison(r.plan, r.command.Entry, trees[0], trees[1])
	input := snapshots[1].input
	dirty := map[string]string{input: manifesttest.Truncated(r.git)}
	if mode == pinPatch {
		r.tagHistory(trees[0], trees[1], r.app.Name, r.peer.Name)
		r.baselineTag(r.app.Name)
		r.git.Spec.Reference.Tag = r.peer.Name
		dirty[path.Join(r.command.Entry, r.git.Name+".yaml")] = manifesttest.Manifests(
			r.git,
			fluxKustomization(&r.app, r.remote),
		)
		r.checkout(nil, dirty)
	} else {
		r.pinDirectories(r.app.Name, dirty)
	}
	if mode >= pinDirect {
		copyFiles(r.plan.Files, repository, trees[0])
		for _, file := range changedFiles(trees[0], trees[1]) {
			r.edit(file, trees[1][file])
		}
	}
	if mode == pinAbsent {
		setup := &r.plan.Schema.Case.Setup
		*setup = append(*setup, testfixture.Operation{Delete: path.Join(repository, input)})
	}
	roots := []string{baselineToken, repoToken}
	for i, root := range roots {
		r.command.root = root
		docs := snapshots[i].documents
		r.build(nil, "", &CLIProperty{Documents: docs})
		if mode >= pinDirectEnv {
			changed := r.build(nil, "", &CLIProperty{Documents: docs[:len(docs)-1]})
			changed.Argv = append(changed.Argv, "--path-orig", path.Join(roots[1-i], r.command.Entry))
		}
	}
	paths := snapshots[1].paths
	parts := make([]string, len(paths))
	for i, folder := range paths {
		parts[i] = testutil.UnifiedResource(tb, folder, snapshots[0].documents[i], snapshots[1].documents[i])
	}
	slices.Sort(parts)
	change := &CLIProperty{Stdout: new(strings.Join(parts, "\n"))}
	diff := r.invoke(r.command.diff(compare, diffVerb), change)
	if mode < pinPatch {
		diff.Argv = append(diff.Argv, "--git-depth", "0")
	}
	if mode == pinPatch {
		r.invoke(r.command.diff(comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}, diffVerb), change)
	}
	r.plan.Schema.Source.Choices = manifesttest.JSON([]any{r.git, r.app, r.peer, mode}).Raw
	return r.plan, r.want
}

func (r *sourceRun) pinStore(
	tb testing.TB,
	files map[string]string,
	mode uint64,
	value string,
) pinSnapshot {
	tb.Helper()
	app := r.app
	file := app.Name + ".yaml"
	folder, input := app.Path, path.Join(app.Path, file)
	cm := manifesttest.ConfigMap(app.Namespace, app.Name, map[string]string{providerValue: r.value})
	body := nativeKustomization([]string{file})
	if mode == pinPatch {
		folder = r.source.Name
		files[path.Join(app.Path, kustFile)] = manifesttest.Resources(
			strings.Repeat("../", strings.Count(app.Path, "/")+1) + folder,
		)
		input = path.Join(r.peer.Name, file)
		body.Patches = []types.Patch{{Path: "../" + input}}
	} else if mode == pinIgnore && value == r.peer.Name {
		r.git.Spec.Ignore = new("/" + r.source.Name + ".txt")
	}
	files[path.Join(folder, kustFile)] = manifesttest.YAML(body)
	files[path.Join(folder, file)] = manifesttest.YAML(cm)
	cm.Data[providerValue] = value
	files[input] = manifesttest.YAML(cm)
	return pinSnapshot{input, []map[string]any{app.ownedDocument(tb, cm)}, []string{app.Path}}
}

func (r *sourceRun) pinReader(
	tb testing.TB,
	files map[string]string,
	mode uint64,
	value string,
) pinSnapshot {
	tb.Helper()
	app, reader := r.app, r.peer
	reader.Namespace = app.Namespace
	git := localGitRepository(r.source)
	git.Spec.Reference = nil
	config := manifesttest.ConfigMap(app.Namespace, app.Name, map[string]string{providerValue: r.value})
	in := path.Join(app.Path, app.Name+".yaml")
	files[in] = manifesttest.YAML(config)
	files[path.Join(app.Path, kustFile)] = manifesttest.Resources(path.Base(in))
	files[path.Join(r.command.Entry, r.source.Name+".yaml")] = manifesttest.YAML(git)
	ks := fluxKustomization(&reader, r.source)
	from := kustomizev1.SubstituteReference{Kind: manifest.KindConfigMap, Name: app.Name, Optional: mode == pinBridge}
	ks.Spec.PostBuild = &kustomizev1.PostBuild{SubstituteFrom: []kustomizev1.SubstituteReference{from}}
	out := config.DeepCopy()
	out.Name = reader.Name
	out.Data[providerValue] = "${" + providerValue + "}"
	out.Data[substitutionKey] = value
	docs, paths := []map[string]any{nil}, []string{reader.Path}
	switch mode {
	case pinBridge:
		bridge := Owner{Name: r.source.Name, Namespace: reader.Namespace, Path: r.source.Name}
		stage := fluxKustomization(&bridge, r.source)
		stage.Spec.PostBuild = ks.Spec.PostBuild.DeepCopy()
		ks.Spec.PostBuild.SubstituteFrom[0].Name = bridge.Name
		data := out.DeepCopy()
		data.Name = bridge.Name
		delete(data.Data, substitutionKey)
		files[path.Join(r.command.Entry, bridge.Name+".yaml")] = manifesttest.Manifests(git, stage)
		files[path.Join(bridge.Path, kustFile)] = manifesttest.Resources(in)
		files[path.Join(bridge.Path, in)] = manifesttest.YAML(data)
		data.Data = maps.Clone(config.Data)
		docs = append(docs, bridge.ownedDocument(tb, data))
	case pinFile, pinEnv, pinDirectEnv, pinDirectFile:
		if mode >= pinDirectEnv {
			ks.Spec.PostBuild.SubstituteFrom = nil
			out.Data[providerValue] = r.value
		}
		ref := kustomizev1.SubstituteReference{Kind: manifest.KindConfigMap, Name: r.source.Name}
		if mode == pinEnv || mode == pinDirectEnv {
			ref.Kind = manifest.KindSecret
		}
		ks.Spec.PostBuild.SubstituteFrom = append(ks.Spec.PostBuild.SubstituteFrom, ref)
		docs = append(docs, r.pinGenerators(tb, files, ref, value)...)
		if mode == pinFile || mode == pinDirectFile {
			paths = append(paths, r.source.Name)
		}
		out.Data[substitutionKey] = "${" + substitutionKey + "}"
	}
	files[path.Join(r.command.Entry, reader.Name+"-"+app.Name+".yaml")] = manifesttest.YAML(ks)
	files[path.Join(reader.Path, kustFile)] = manifesttest.Resources(path.Base(in))
	files[path.Join(reader.Path, path.Base(in))] = manifesttest.YAML(out)
	out.Data[providerValue], out.Data[substitutionKey] = r.value, value
	docs[0] = reader.ownedDocument(tb, out)
	return pinSnapshot{in, append(docs, app.ownedDocument(tb, config)), paths}
}

func (r *sourceRun) pinGenerators(
	tb testing.TB,
	files map[string]string,
	from kustomizev1.SubstituteReference,
	value string,
) []map[string]any {
	tb.Helper()
	reader := r.peer
	reader.Namespace = r.app.Namespace
	publisher := Owner{Name: r.source.Name, Namespace: reader.Namespace, Path: r.source.Name}
	stable := Owner{
		Name:      publisher.Name + "-" + reader.Name,
		Namespace: reader.Namespace,
		Path:      publisher.Name + "-" + reader.Name,
	}
	emit := fluxKustomization(&publisher, r.source)
	sibling := fluxKustomization(&stable, r.source)
	sibling.Spec.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindConfigMap, Name: stable.Name}},
	}
	files[path.Join(r.command.Entry, publisher.Name+"-"+reader.Name+".yaml")] = manifesttest.Manifests(emit, sibling)
	body := nativeKustomization(nil)
	body.Namespace = reader.Namespace
	body.GeneratorOptions = &types.GeneratorOptions{DisableNameSuffixHash: true}
	body.ConfigMapGenerator = []types.ConfigMapArgs{
		{Name: stable.Name, LiteralSources: []string{substitutionKey + "=" + r.value}},
	}
	stableCM := manifesttest.ConfigMap(reader.Namespace, stable.Name, map[string]string{substitutionKey: r.value})
	stableCM.Annotations = generatorOrigin(tb, kustFile, manifesttest.Builtin("", &builtins.ConfigMapGeneratorPlugin{}))
	apps := []map[string]any{publisher.ownedDocument(tb, stableCM)}
	output := manifesttest.ConfigMap(
		reader.Namespace,
		stable.Name+"-"+r.app.Name,
		map[string]string{providerValue: "${" + substitutionKey + "}"},
	)
	files[path.Join(stable.Path, kustFile)] = manifesttest.Resources(stable.Name + ".yaml")
	files[path.Join(stable.Path, stable.Name+".yaml")] = manifesttest.YAML(output)
	output.Data[providerValue] = r.value
	apps = append(apps, stable.ownedDocument(tb, output))
	if from.Kind == manifest.KindSecret {
		src := publisher.Name + ".env"
		body.SecretGenerator = make([]types.SecretArgs, 1)
		body.SecretGenerator[0].Name, body.SecretGenerator[0].EnvSources = from.Name, []string{src}
		files[path.Join(publisher.Path, src)] = substitutionKey + "=" + value + "\n"
	} else {
		src := publisher.Name + ".txt"
		body.ConfigMapGenerator = append(
			body.ConfigMapGenerator,
			types.ConfigMapArgs{Name: from.Name, FileSources: []string{substitutionKey + "=" + src}},
		)
		files[path.Join(publisher.Path, src)] = value
		generated := stableCM.DeepCopy()
		generated.Name, generated.Data[substitutionKey] = from.Name, value
		apps = append([]map[string]any{publisher.ownedDocument(tb, generated)}, apps...)
	}
	files[path.Join(publisher.Path, kustFile)] = manifesttest.YAML(body)
	return apps
}
