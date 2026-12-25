package fluxgen

import (
	"encoding/base64"
	"fmt"
	"hash/adler32"
	"path"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	"github.com/opencontainers/go-digest"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func (l *resourceSetLayout) copyTargets(
	plan *testfixture.Generated,
	set *fluxopv1.ResourceSet,
	workload *appsv1.Deployment,
) []map[string]any {
	peer := l.CopySource
	source := peer.Namespace + "/" + peer.Name
	input := manifesttest.SetInput(map[string]any{providerValue: source})
	provider := staticProvider(l.Provider, set.Namespace, input)
	set.Spec.InputsFrom = []fluxopv1.InputProviderReference{namedProvider(provider.Name)}
	reference := manifest.KindConfigMap + "/" + source
	for _, t := range l.Tenants {
		target := manifesttest.ConfigMap(t.Name, l.Set, nil)
		target.Annotations = map[string]string{fluxopv1.CopyFromAnnotation: inputValue}
		set.Spec.Resources = append(set.Spec.Resources, manifesttest.JSON(target))
	}
	tenant := l.Tenants[0]
	absent := set.Namespace + "/" + l.Provider
	deferred := tenant.Name + "/" + l.Provider
	missing := manifesttest.ConfigMap(tenant.Name, peer.Name, nil)
	missing.Annotations = map[string]string{fluxopv1.CopyFromAnnotation: absent}
	pending := manifesttest.ConfigMap(tenant.Name, l.Provider, map[string]string{l.Provider: tenant.Name})
	pending.Annotations = map[string]string{fluxopv1.ConvertKubeConfigFromAnnotation: absent}
	omitted := manifest.KindConfigMap + "/" + deferred
	blocked := manifesttest.ConfigMap(tenant.Name, tenant.Name, nil)
	blocked.Annotations = map[string]string{fluxopv1.ChecksumFromAnnotation: omitted}
	refExpression := manifest.KindConfigMap + "/" + inputValue
	workload.Annotations = map[string]string{
		fluxopv1.ChecksumAnnotation:     l.Provider,
		fluxopv1.ChecksumFromAnnotation: strings.Join([]string{omitted, refExpression, omitted}, ","),
	}
	workload.Spec.Template.Annotations = map[string]string{fluxopv1.ChecksumFromAnnotation: refExpression}
	set.Spec.Resources = append(set.Spec.Resources, setTemplates(missing, pending, blocked, workload)...)
	l.writeSet(plan, set, provider)
	plan.Files[path.Join(repository, l.Directory, peer.Name+".yaml")] = manifesttest.Manifests(
		fluxKustomization(peer, l.Source),
	)
	plan.Files[path.Join(repository, peer.Path, kustFile)] = manifesttest.Resources(peer.Name + ".yaml")
	owner := l.tenantMetadata(l.Set).Labels
	missing.Labels, pending.Labels, blocked.Labels, workload.Labels = owner, owner, owner, owner
	workload.Annotations = map[string]string{
		fluxopv1.ChecksumFromAnnotation: strings.Join([]string{omitted, reference, omitted}, ","),
	}
	workload.Spec.Template.Annotations = map[string]string{fluxopv1.ChecksumFromAnnotation: reference}
	return []map[string]any{modeledObject(missing), modeledObject(pending), modeledObject(blocked)}
}

func (l *resourceSetLayout) copyWarnings(snapshot string, withdraw bool) []string {
	peer := l.CopySource
	source := peer.Namespace + "/" + peer.Name
	absent := l.Owner.Namespace + "/" + l.Provider
	deferred := l.Tenants[0].Name + "/" + l.Provider
	warning := func(id string) string {
		return fmt.Sprintf("[%s] %s%s %s: ResourceSet input %s/%s omitted from offline render",
			manifest.WarnOmittedValues, snapshot, manifest.KindConfigMap, id, manifest.KindConfigMap, id)
	}
	rows := []string{warning(absent)}
	if withdraw {
		rows = append(rows, warning(source))
	}
	return append(rows, warning(deferred))
}

func (l *resourceSetLayout) copies(
	tb testing.TB,
	plan *testfixture.Generated,
	set *fluxopv1.ResourceSet,
) []CLIProperty {
	tb.Helper()
	tenant := l.Tenants[0]
	workload := deployment(
		Workload{Name: tenant.Name, Image: image(l.Set, uint64(adler32.Checksum(l.Payload)))},
		tenant.Name,
		l.Set,
	)
	unavailable := l.copyTargets(plan, set, workload)
	peer := l.CopySource
	source := peer.Namespace + "/" + peer.Name
	reference := manifest.KindConfigMap + "/" + source
	inputPath := path.Join(peer.Path, peer.Name+".yaml")
	original := base64.RawURLEncoding.EncodeToString(l.Payload)
	state := func(value string) ([]map[string]any, map[string]any) {
		var data map[string]string
		var published map[string]any
		current := workload.DeepCopy()
		if value != "" {
			data = map[string]string{l.Provider: value}
			cm := manifesttest.ConfigMap(peer.Namespace, peer.Name, data)
			published = peer.ownedDocument(tb, cm)
			current.Spec.Template.Annotations[fluxopv1.ChecksumAnnotation] = digest.FromString(
				strings.Join([]string{reference, l.Provider, value, ""}, "\x00")).String()
		}
		output := make([]map[string]any, 0, len(l.Tenants)+1)
		for _, tenant := range l.Tenants {
			target := manifesttest.ConfigMap(tenant.Name, l.Set, data)
			target.Labels = l.tenantMetadata(l.Set).Labels
			target.Annotations = map[string]string{fluxopv1.CopyFromAnnotation: source}
			output = append(output, modeledObject(target))
		}
		return append(output, modeledObject(current)), published
	}
	sourceBytes := func(value string) string {
		return manifesttest.Manifests(
			manifesttest.ConfigMap(peer.Namespace, peer.Name, map[string]string{l.Provider: value}),
		)
	}
	plan.Files[path.Join(repository, inputPath)] = sourceBytes(original)
	before, published := state(original)
	command := cliChoice{Entry: l.Directory, Target: allTarget, Format: yamlFormat}
	run := cliRun{plan: plan, command: command}
	docs := append(slices.Clone(before), unavailable...)
	sortDocuments(docs)
	want := CLIProperty{Stdout: new(cliModelYAML(tb, docs)), Stderr: warningNotice(l.copyWarnings("", false)...)}
	kinds := manifest.KindConfigMap + ",Deployment"
	if l.Withdraw {
		want.Stdout = new(*want.Stdout + cliModelYAML(tb, []map[string]any{published}))
		run.build(nil, kinds, &want)
	} else {
		run.build(&l.Owner, kinds, &want)
	}
	edited := base64.RawURLEncoding.EncodeToString([]byte(l.Directory))
	if l.Withdraw {
		edited = ""
		run.edit(path.Join(peer.Path, kustFile), manifesttest.Resources())
	} else {
		run.edit(inputPath, sourceBytes(edited))
	}
	after, changed := state(edited)
	diffs := make([]string, 0, len(before)+1)
	for i, doc := range before {
		diffs = append(diffs, testutil.UnifiedResource(tb, l.Owner.Path, doc, after[i]))
	}
	diffs = append(diffs, testutil.UnifiedResource(tb, peer.Path, published, changed))
	rows := append(l.copyWarnings("orig snapshot: ", false), l.copyWarnings("current snapshot: ", l.Withdraw)...)
	run.invoke(command.diff(comparisonInput{flag: baseFlag + "=HEAD"}, diffVerb), &CLIProperty{
		Stdout: new(strings.Join(diffs, "\n")), Stderr: warningNotice(rows...),
	})
	return run.want
}
