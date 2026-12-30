package fluxgen

import (
	"fmt"
	"path"
	"strings"
	"testing"

	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

type artifactPublication struct {
	cliRun

	producer *watcherv1.ArtifactGenerator
}

func (a *artifactPublication) delta(tb testing.TB, dir string, before, after map[string]any) {
	tb.Helper()
	command := a.command
	command.Skip.Argument = new("")
	if a.producer.ManagesNamespaces() {
		command.Skip.Argument = new(watcherv1.ArtifactGeneratorKind + "," + sourcev1.ExternalArtifactKind)
	}
	step := command.diff(comparisonInput{flag: baseFlag + "=HEAD"}, diffVerb)
	command.Skip.apply(step.Invoke, skipKindsFlag)
	a.invoke(step, &CLIProperty{Stdout: new(testutil.UnifiedResource(tb, dir, before, after))})
}

func (c *composition) publish(g *watcherv1.ArtifactGenerator) *artifactPublication {
	command := cliChoice{Entry: c.Graph.Entry, Target: allTarget, Format: c.Format, cache: repository}
	plan := generatedCheckout(c.Graph.Seed, repositorySource(c.Graph.Seed))
	run := newCLIRun(plan, g, &command)
	run.plan.Schema.Case = syncCase()
	run.plan.Schema.Case.ReuseCache = true
	return &artifactPublication{cliRun: run, producer: g}
}

// GenerateArtifactNamespace contrasts a namespace dependency with a workload that only targets that namespace.
func GenerateArtifactNamespace(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	c := generateComposition(seed)
	edge := c.Graph.Placements[0]
	owner, peer := c.Graph.Owners[edge.Subject], c.Graph.Owners[edge.Peer]
	source := repositorySource(seed)
	tenant := owner.Namespace
	owner.Namespace, owner.Path = source.Namespace, owner.Name
	g := artifactGenerator(artifactSource(&owner), source, owner.Path)
	g.Name, g.UID = peer.Name, ktypes.UID(source.Name)
	second := g.Spec.OutputArtifacts[0]
	second.Name, second.Namespace = peer.Name, tenant
	g.Spec.OutputArtifacts = append(g.Spec.OutputArtifacts, second)
	key := peer.Name
	metadata := path.Join(peer.Path, tenant+".yaml")
	values := []string{c.Graph.Value, owner.Name}
	if seed&1 != 0 {
		values[0], values[1] = values[1], values[0]
	}
	from := &watcherv1.NamespaceMetadataFromSource{
		Path:          "@" + source.Name + "/" + metadata,
		AllowedLabels: map[string]string{key: "value in " + string(manifesttest.JSON(values).Raw)},
	}
	const pruneFlag = 2
	g.Spec.ManagedNamespaces = &watcherv1.ManagedNamespaces{
		AllowedNames: []string{fmt.Sprintf("ns == %q", tenant)},
		Prune:        seed&pruneFlag != 0,
		Metadata:     &watcherv1.ManagedNamespacesMetadata{FromSource: from},
	}
	a := c.publish(g)
	declaration := owner.Name + ".yaml"
	root := nativeKustomization([]string{declaration})
	ref := artifactSource(&owner)
	const directFlag = 4
	if seed&directFlag != 0 {
		ref = source
	}
	consumer := fluxKustomization(&owner, ref)
	consumer.Spec.TargetNamespace = tenant
	body := func(value string) string { return a.tenantMetadata(owner.Name, value) }
	payload := manifesttest.ConfigMap("", owner.Name, map[string]string{providerValue: c.Graph.Value})
	copyFiles(a.plan.Files, repository, map[string]string{
		path.Join(c.Graph.Entry, declaration): manifesttest.Manifests(localGitRepository(source), g, consumer),
		path.Join(c.Graph.Entry, kustFile):    manifesttest.YAML(root),
		path.Join(owner.Path, declaration):    manifesttest.YAML(payload),
		metadata:                              body(values[0]),
	})
	payload.Namespace, payload.Labels = tenant, ownerLabels(owner.identity())
	app, namespace := modeledObject(payload), a.namespace(tenant, values[0])
	work := manifest.KindConfigMap + "," + watcherv1.NamespaceKind
	a.build(nil, work, &CLIProperty{Documents: []map[string]any{app, namespace}})
	a.build(&owner, work, &CLIProperty{Documents: []map[string]any{app}})
	a.account(root, namespace)
	a.edit(metadata, body(values[1]))
	a.delta(tb, "", namespace, a.namespace(tenant, values[1]))
	a.edit(metadata, body(source.Name))
	a.rejected(&owner, app, work, ref == source)
	a.edit(metadata, body(values[0]))
	root.Patches = []types.Patch{artifactPatch(g, fluxpatch.JSON6902{Op: "remove", Path: "/spec/artifacts/1"})}
	a.edit(path.Join(c.Graph.Entry, kustFile), manifesttest.YAML(root))
	a.delta(tb, c.Graph.Entry, namespace, nil)
	a.build(&owner, work, &CLIProperty{Documents: []map[string]any{app}})
	return a.plan, a.want
}

func (a *artifactPublication) account(root *types.Kustomization, namespace map[string]any) {
	g := a.producer
	kinds := sourcev1.ExternalArtifactKind + "," + watcherv1.NamespaceKind
	result := CLIProperty{Documents: []map[string]any{namespace}}
	for i := range g.Spec.OutputArtifacts {
		out := &g.Spec.OutputArtifacts[i]
		id := manifest.NamedResource{Namespace: g.GetArtifactNamespace(out), Name: out.Name}
		result.Documents = append(result.Documents, publishedArtifact(g, id, nil, nil))
	}
	a.build(nil, kinds, &result)
	file := path.Join(a.command.Entry, kustFile)
	root.Patches = []types.Patch{
		artifactPatch(
			g,
			fluxpatch.JSON6902{Op: patchAdd, Path: "/spec/serviceAccountName", Value: manifesttest.JSON(g.Name)},
		),
	}
	a.edit(file, manifesttest.YAML(root))
	a.build(nil, kinds, &result)
	root.Patches = nil
	a.edit(file, manifesttest.YAML(root))
}

func (a *artifactPublication) rejected(owner *Owner, app map[string]any, work string, direct bool) {
	g := a.producer
	from := g.Spec.ManagedNamespaces.Metadata.FromSource
	reason := fmt.Sprintf(
		"namespace reconciliation failed: namespace metadata file %q: label %q with value %q is rejected by the allowed expression %q",
		from.Path,
		g.Name,
		g.Spec.Sources[0].Name,
		from.AllowedLabels[g.Name],
	)
	if direct {
		warning := fmt.Sprintf(
			"[%s] %s %s/%s: %s",
			manifest.WarnUnrelatedFailure,
			watcherv1.ArtifactGeneratorKind,
			g.Namespace,
			g.Name,
			reason,
		)
		a.build(owner, work, &CLIProperty{Documents: []map[string]any{app}, Stderr: persistenceNotice(warning)})
		return
	}
	a.build(nil, work, &CLIProperty{Code: 1, Stderr: artifactFailure(g, reason, []Owner{*owner})})
}

func artifactFailure(g *watcherv1.ArtifactGenerator, reason string, owners []Owner) string {
	var diagnostics strings.Builder
	fmt.Fprintf(&diagnostics, "\n  ✗  %s  %s/%s  %s\n", watcherv1.ArtifactGeneratorKind, g.Namespace, g.Name, reason)
	for _, owner := range owners {
		fmt.Fprintf(&diagnostics,
			"  ✗  %s  %s  not found\n         required by %s\n",
			sourcev1.ExternalArtifactKind,
			owner.identity().NamespacedName(),
			owner.identity().NamespacedName(),
		)
	}
	return diagnostics.String() + persistenceNotice() + fmt.Sprintf(
		"\n  ✗ %d failed · %d blocked\n",
		len(owners)+1,
		len(owners),
	)
}

func (a *artifactPublication) tenantMetadata(unlisted, value string) string {
	m := &watcherv1.NamespaceMetadata{
		Kind:       watcherv1.NamespaceMetadataKind,
		APIVersion: watcherv1.GroupVersion.String(),
	}
	m.Metadata.Labels = map[string]string{a.producer.Name: value, unlisted: a.producer.Spec.Sources[0].Name}
	return manifesttest.YAML(m)
}

func (a *artifactPublication) namespace(tenant, value string) map[string]any {
	n := &metav1.PartialObjectMetadata{
		APIVersion: corev1.SchemeGroupVersion.String(),
		Kind:       watcherv1.NamespaceKind,
		Name:       tenant,
		Labels:     artifactLabels(a.producer),
	}
	n.Labels[a.producer.Name] = value
	return modeledObject(n)
}
