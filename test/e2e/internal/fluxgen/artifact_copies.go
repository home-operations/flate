package fluxgen

import (
	"compress/gzip"
	"fmt"
	"maps"
	"path"
	"path/filepath"
	"testing"

	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	"github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/kustomize/kyaml/resid"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func artifactLabels(g *watcherv1.ArtifactGenerator) map[string]string {
	return map[string]string{
		"app.kubernetes.io/managed-by":   "source-watcher",
		watcherv1.ArtifactGeneratorLabel: string(g.UID),
	}
}

func publishedArtifact(
	g *watcherv1.ArtifactGenerator, id manifest.NamedResource, captures map[string]string, inputs map[string]*apix.JSON,
) map[string]any {
	labels := make(map[string]string)
	if g.Spec.CommonMetadata != nil {
		maps.Copy(labels, g.Spec.CommonMetadata.Labels)
	}
	maps.Copy(labels, captures)
	maps.Copy(labels, artifactLabels(g))
	object := &sourcev1.ExternalArtifact{
		Status: sourcev1.ExternalArtifactStatus{ExportedInputs: inputs},
		Name:   id.Name, Namespace: id.Namespace, Labels: labels,
		Spec: sourcev1.ExternalArtifactSpec{SourceRef: &meta.NamespacedObjectKindReference{
			APIVersion: watcherv1.GroupVersion.String(), Kind: watcherv1.ArtifactGeneratorKind,
			Namespace: g.Namespace, Name: g.Name,
		}},
	}
	doc := modeledObject(object)
	if len(inputs) == 0 {
		delete(doc, "status")
	}
	return doc
}

func artifactPatch(g *watcherv1.ArtifactGenerator, edits ...fluxpatch.JSON6902) types.Patch {
	version := watcherv1.GroupVersion
	target := resid.NewGvk(version.Group, version.Version, watcherv1.ArtifactGeneratorKind)
	return types.Patch{Target: &types.Selector{ResId: resid.NewResId(target, g.Name)}, Patch: manifesttest.YAML(edits)}
}

// GenerateArtifactCopies checks merged and unpacked resources against their independent source inputs.
func GenerateArtifactCopies(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	const (
		loose = iota
		_
		partial
		missingInput
		escapedInput
		modes
	)
	c := generateComposition(seed)
	source := repositorySource(seed)
	mode := seed % modes
	edge := c.Graph.Placements[0]
	owner, peer := c.Graph.Owners[edge.Subject], c.Graph.Owners[edge.Peer]
	source.Namespace = owner.Namespace
	g := artifactGenerator(artifactSource(&owner), source)
	g.Name, g.UID = peer.Name, ktypes.UID(source.Name)
	a := c.publish(g)
	plan := a.plan
	if mode >= missingInput {
		return plan, c.failingInput(tb, plan, mode == escapedInput)
	}
	docs := c.mergePackage(tb, plan.Files, g, &owner)
	ks := fluxKustomization(&owner, artifactSource(&owner))
	entry := path.Join(repository, c.Graph.Entry)
	file := source.Name + ".yaml"
	root := nativeKustomization([]string{file})
	var diagnostic string
	if mode == partial {
		docs = append(docs, c.copySiblings(plan.Files, g, root)...)
		last := g.Spec.OutputArtifacts[len(g.Spec.OutputArtifacts)-1].Name
		reason := fmt.Sprintf("evaluate %s: source '%s' does not exist", last, last)
		diagnostic = artifactFailure(g, reason, []Owner{{Name: last, Namespace: g.Namespace}})
	}
	output := &g.Spec.OutputArtifacts[0]
	if mode == loose {
		plan.Files[path.Join(entry, file)] = manifesttest.Manifests(localGitRepository(source), g, ks)
	} else {
		output.OriginRevision, output.Revision = "@"+source.Name, "@"+source.Name
		raw := g.DeepCopy()
		raw.UID = ktypes.UID(owner.Name)
		raw.Spec.OutputArtifacts[0].Copy[1].From = "@" + source.Name + "/" + owner.Name + ".yaml"
		plan.Files[path.Join(entry, file)] = manifesttest.Manifests(raw, ks)
		root.Patches = []types.Patch{
			artifactPatch(
				g,
				replaceOperation("/spec/artifacts/0/copy/1/from", output.Copy[1].From),
				replaceOperation("/metadata/uid", g.UID),
			),
		}
		plan.Files[path.Join(entry, kustFile)] = manifesttest.YAML(root)
		docs = append(docs, modeledObject(g), modeledObject(ks))
	}
	docs = append(docs, publishedArtifact(g, artifactSource(&owner), nil, nil))
	plan.Schema.Source.Choices = manifesttest.JSON(g).Raw
	result := CLIProperty{Documents: docs, Stderr: diagnostic}
	if diagnostic != "" {
		result.Code = 1
	}
	a.command.Skip.Argument = new("")
	a.build(nil, "", &result)
	a.build(nil, "", &result)
	return plan, a.want
}

func (c *composition) mergePackage(
	tb testing.TB,
	files map[string]string,
	g *watcherv1.ArtifactGenerator,
	owner *Owner,
) []map[string]any {
	tb.Helper()
	source := g.Spec.Sources[0]
	dir := owner.Name
	owner.Path = path.Join(dir, dir)
	filename := dir + ".yaml"
	archiveName := g.Name + ".yaml"
	original := manifesttest.ConfigMap(
		owner.Namespace,
		owner.Name,
		map[string]string{providerValue: owner.Name, source.Name: owner.Name},
	)
	extracted := manifesttest.ConfigMap(owner.Namespace, g.Name, map[string]string{providerValue: c.Graph.Value})
	files[path.Join(repository, dir, kustFile)] = manifesttest.Resources(filename, archiveName)
	files[path.Join(repository, dir, filename)] = manifesttest.YAML(original)
	files[path.Join(repository, dir, archiveName)] = manifesttest.YAML(original)
	files[path.Join(repository, filename)] = manifesttest.YAML(original)
	original.Data[source.Name] = c.Graph.Value
	files[path.Join(repository, source.Name+".yaml")] = manifesttest.YAML(original)
	files[path.Join(repository, archiveName)] = manifesttest.MergePatch(
		manifesttest.ConfigMap("", "", map[string]string{providerValue: g.Name}),
	)
	const fileMode = 0o644
	archive := source.Name + ".tgz"
	files[path.Join(repository, archive)] = string(
		testutil.TarGz(tb, map[string]string{archiveName: manifesttest.YAML(extracted)}, fileMode, gzip.BestSpeed),
	)
	from := "@" + source.Alias + "/"
	to := "@" + watcherv1.ArtifactAlias + "/"
	output := to + owner.Path + "/"
	g.Spec.OutputArtifacts[0].Copy = []watcherv1.CopyOperation{
		{From: from + dir + "/", To: to + dir + "/"},
		{From: from + source.Name + ".yaml", To: output + filename},
		{From: from + archiveName, To: output + filename, Strategy: watcherv1.MergeStrategy},
		{From: from + archive, To: output, Strategy: watcherv1.ExtractStrategy},
	}
	original.Data[providerValue] = g.Name
	original.Labels, extracted.Labels = ownerLabels(owner.identity()), ownerLabels(owner.identity())
	return []map[string]any{modeledObject(original), modeledObject(extracted)}
}

func (c *composition) copySiblings(
	files map[string]string,
	g *watcherv1.ArtifactGenerator,
	root *types.Kustomization,
) []map[string]any {
	var docs []map[string]any
	for _, peer := range c.Graph.Owners {
		if peer.Name == g.Spec.OutputArtifacts[0].Name || peer.Name == g.Name {
			continue
		}
		peer.Namespace, peer.Path = g.Namespace, peer.Name
		file := peer.Name + ".yaml"
		consumer := fluxKustomization(&peer, artifactSource(&peer))
		root.Resources = append(root.Resources, file)
		source := g.Spec.Sources[0]
		output := watcherv1.OutputArtifact{
			Name: peer.Name,
			Copy: []watcherv1.CopyOperation{
				{From: "@" + source.Alias + "/" + peer.Path + "/", To: "@" + watcherv1.ArtifactAlias + "/"},
			},
		}
		g.Spec.OutputArtifacts = append(g.Spec.OutputArtifacts, output)
		docs = append(docs, modeledObject(consumer))
		files[path.Join(repository, c.Graph.Entry, file)] = manifesttest.YAML(consumer)
		if len(g.Spec.OutputArtifacts) == len(c.Graph.Owners)-1 {
			break
		}
		data := map[string]string{providerValue: c.Graph.Value}
		files[path.Join(repository, peer.Path, file)] = manifesttest.YAML(
			manifesttest.ConfigMap(peer.Namespace, peer.Name, data),
		)
		docs = append(
			docs,
			configMapModel(peer.identity(), peer.Name, data),
			publishedArtifact(g, artifactSource(&peer), nil, nil),
		)
	}
	return docs
}

func (c *composition) failingInput(tb testing.TB, plan *testfixture.Generated, outside bool) []CLIProperty {
	tb.Helper()
	edge := c.Graph.Placements[0]
	owner, bad := c.Graph.Owners[edge.Subject], c.Graph.Owners[edge.Peer]
	filename := bad.Name + ".txt"
	from := filename
	target := path.Join(bad.Path, filename)
	reason := fmt.Sprintf("resolve %s: stat %s: file does not exist", target, target)
	if outside {
		plan.Schema.Inputs = inputsDir
		file := path.Join(inputsDir, filename)
		plan.Files[file] = c.Graph.Value
		relative, err := filepath.Rel(path.Join(repository, bad.Path), file)
		assert.NoError(tb, err)
		from = providerValue + "=" + filepath.ToSlash(relative)
		ungranted := path.Join("@@inputs@@", filename)
		reason = fmt.Sprintf(
			"fs-security-constraint resolve %[1]s: fs-security-constraint mount %[1]s: mount %[1]s: path escapes tree",
			ungranted,
		)
	}
	generator := nativeKustomization(nil)
	generator.ConfigMapGenerator = []types.ConfigMapArgs{{Name: bad.Name, FileSources: []string{from}}}
	payload := manifesttest.ConfigMap(owner.Namespace, owner.Name, map[string]string{providerValue: c.Graph.Value})
	file := owner.Name + ".yaml"
	a := manifesttest.Kustomization(owner.Namespace, owner.Name, "./"+owner.Path)
	b := manifesttest.Kustomization(bad.Namespace, bad.Name, "./"+bad.Path)
	copyFiles(plan.Files, repository, map[string]string{
		path.Join(c.Graph.Entry, file):  manifesttest.Manifests(a, b),
		path.Join(owner.Path, kustFile): manifesttest.Resources(file),
		path.Join(owner.Path, file):     manifesttest.YAML(payload),
		path.Join(bad.Path, kustFile):   manifesttest.YAML(generator),
	})
	plan.Schema.Source.Choices = manifesttest.JSON([]any{owner, bad, generator}).Raw
	step := c.invoke(buildVerb, repoToken, buildVerb, allTarget)
	step.Invoke.Code = new(1)
	plan.Schema.Case = syncCase(step)
	failure := fmt.Sprintf(
		"\n  ✗  %s  %s  kustomize build ./%s: loading KV pairs: file sources: [%s]: %s\n\n  ✗ 1 failed\n",
		bad.identity().Kind,
		bad.identity().NamespacedName(),
		bad.Path,
		from,
		reason,
	)
	return []CLIProperty{
		{
			Step:      step.ID,
			Code:      1,
			Format:    c.Format,
			Stderr:    failure,
			Documents: []map[string]any{configMapModel(owner.identity(), payload.Name, payload.Data)},
		},
	}
}
