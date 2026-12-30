package fluxgen

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"path"
	"slices"
	"strings"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxmeta "github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	emittedInput = iota
	nestedInput
	directSourceInput
	transformedSourceInput
	missingEnvInput
	envWithNeighbor
	lateDependency
	unpublishedDependency
	removedDependency
	// DeclarationLayouts covers admission of emitted children, blocked sources and native generators.
	DeclarationLayouts
)

// GenerateDeclarationFrontier checks exactly which descendants survive an unavailable prerequisite.
func GenerateDeclarationFrontier(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	mode := seed % DeclarationLayouts
	r := newEntryScope(seed, mode)
	r.command.Format = yamlFormat
	r.peer.Namespace = r.app.Namespace
	if mode >= lateDependency {
		r.unavailableDependency(tb, repositorySource(seed), mode)
		return r.plan, r.want
	}
	r.command.Only.Argument = new(manifest.KindConfigMap)
	rng := rand.New(rand.NewPCG(seed, seed)) //nolint:gosec // Reproducible chart pin.
	origin := chooseChart(rng, 1+pinsPerOrigin, &r.app, &r.peer)
	origin.Source.Name = r.app.Name
	origin.Source.Namespace = r.app.Namespace
	d := unavailableInput{
		input:   manifest.NamedResource{Kind: manifest.KindSecret, Namespace: r.app.Namespace, Name: r.value},
		blocked: []manifest.NamedResource{r.app.identity()},
	}
	switch mode {
	case emittedInput, nestedInput:
		r.deferredSecret(tb, &d, origin, mode == nestedInput)
	case directSourceInput, transformedSourceInput:
		r.deferredSource(&d, origin, mode == transformedSourceInput)
	default:
		r.deferredEnvironment(&d, mode == envWithNeighbor)
	}
	return r.plan, r.want
}

type unavailableInput struct {
	input              manifest.NamedResource
	passed, blocked    []manifest.NamedResource
	entryIssue, stdout string
}

func (d *unavailableInput) expect(r *entryScope, flags ...string) {
	slices.SortFunc(d.blocked, manifest.NamedResource.Compare)
	width := 0
	for _, group := range [][]manifest.NamedResource{d.passed, d.blocked} {
		for _, id := range group {
			width = max(width, len(id.Kind))
		}
	}
	var output strings.Builder
	output.WriteByte('\n')
	writeTestRows(&output, width, d.passed)
	extra, build, issue := 0, "\n", ""
	if d.entryIssue != "" {
		extra = 1
		issue = "1 failed · "
		fmt.Fprintf(&output, "  ✗  %-*s  path %q  %s\n", width, "entry", r.command.Entry, d.entryIssue)
		build += failedEntry(r.command.Entry, d.entryIssue)
	}
	required := make([]string, len(d.blocked))
	occurrences := map[string]int{}
	for _, id := range d.blocked {
		occurrences[id.NamespacedName()]++
	}
	for i, id := range d.blocked {
		fmt.Fprintf(
			&output,
			"  ⊘  %-*s  %s  blocked by %s (not found)\n",
			width,
			id.Kind,
			id.NamespacedName(),
			d.input.NamespacedName(),
		)
		required[i] = id.NamespacedName()
		if occurrences[required[i]] > 1 {
			required[i] = id.Kind + " " + required[i]
		}
	}
	fmt.Fprintf(&output, "\n  ✗ %d passed · %s%d blocked   <DUR>\n", len(d.passed), issue, len(d.blocked))
	build += missingInputRow(
		"",
		d.input,
		required...) + persistenceNotice() + fmt.Sprintf(
		"\n  ✗ %d failed · %d blocked\n",
		extra+1,
		len(d.blocked),
	)
	test := r.invoke(r.command.step(testVerb, cliScope{}), &CLIProperty{Code: 1, Stdout: new(output.String())})
	test.Argv = append(test.Argv, flags...)
	inv := r.build(nil, "", &CLIProperty{Code: 1, Stdout: &d.stdout, Stderr: build})
	inv.Argv = append(inv.Argv, flags...)
}

func (r *entryScope) deferredSecret(tb testing.TB, d *unavailableInput, origin *ChartOrigin, nested bool) {
	tb.Helper()
	reader := fluxKustomization(&r.app, manifest.BootstrapSourceID)
	reader.Spec.TargetNamespace = r.app.Namespace
	reader.Spec.PostBuild = manifesttest.SubstituteFrom(d.input.Kind, d.input.Name)
	component := path.Join(r.peer.Path, r.value)
	reader.Spec.Components = []string{relativeTo(tb, r.app.Path, component)}
	set := operatorSetObject(r.peer.Name, r.app.Namespace)
	set.Spec.Resources = setTemplates(reader)
	secret := &corev1.Secret{
		Name:       d.input.Name,
		StringData: map[string]string{substitutionKey: encryptedValue([]byte(r.value), r.app.Namespace, r.peer.Name)},
	}
	sealed := manifesttest.WithSOPS(secret, map[string]any{"mac": r.value})
	payload := map[string]string{providerValue: r.value}
	output := manifesttest.ConfigMap("", r.app.Name, payload)
	file := r.app.Name + ".yaml"
	render := []runtime.Object{output}
	files := map[string]string{
		path.Join(r.command.Entry, file): manifesttest.YAML(set),
		path.Join(component, kustFile): manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.ComponentVersion,
				Kind:       types.ComponentKind,
				Resources:  []string{file},
			},
		),
		path.Join(component, file):      manifesttest.YAML(sealed),
		path.Join(r.app.Path, kustFile): manifesttest.Resources(file),
	}
	if nested {
		leaf := fluxKustomization(&r.peer, manifest.BootstrapSourceID)
		leaf.Spec.PostBuild = reader.Spec.PostBuild
		render = append(render, leaf, origin.ociRepository())
		files[path.Join(r.peer.Path, kustFile)] = manifesttest.Resources(file)
		files[path.Join(r.peer.Path, file)] = manifesttest.YAML(manifesttest.ConfigMap(r.app.Namespace, r.value, nil))
	}
	files[path.Join(r.app.Path, file)] = manifesttest.Manifests(render...)
	copyFiles(r.plan.Files, repository, files)
	d.expect(r)
	if nested {
		return
	}
	secret.Namespace = d.input.Namespace
	secret.StringData[substitutionKey] = r.peer.Name
	given := path.Join(r.value, file)
	r.plan.Files[path.Join(repository, given)] = manifesttest.YAML(secret)
	doc := configMapModel(r.app.identity(), output.Name, payload)
	for _, provided := range []bool{false, true} {
		note := persistenceNotice(unreadableVariable(d.input, ""))
		if provided {
			note = persistenceNotice()
		}
		test := r.invoke(
			r.command.step(testVerb, cliScope{}),
			&CLIProperty{Stdout: passedTests(r.app.identity()), Stderr: note},
		)
		build := r.build(
			nil,
			manifest.KindConfigMap,
			&CLIProperty{Stdout: new(documentStream(tb, []map[string]any{doc})), Stderr: note},
		)
		for _, inv := range []*testfixture.Invocation{test, build} {
			if provided {
				inv.Argv = append(inv.Argv, supplyFlag, path.Join(repoToken, given))
			} else {
				allowSecret(inv)
			}
		}
	}
}

func (r *entryScope) deferredSource(d *unavailableInput, origin *ChartOrigin, transform bool) {
	parent := r.peer
	parent.Namespace = system
	root := fluxKustomization(&parent, manifest.BootstrapSourceID)
	reader := fluxKustomization(&r.app, manifest.BootstrapSourceID)
	reader.Namespace = ""
	reader.Spec.TargetNamespace = r.app.Namespace
	reader.Spec.PostBuild = manifesttest.SubstituteFrom(d.input.Kind, d.input.Name)
	file := r.app.Name + ".yaml"
	builder := nativeKustomization([]string{file})
	builder.Namespace = r.app.Namespace
	source := origin.ociRepository()
	source.Namespace = ""
	objects := []runtime.Object{source}
	files := map[string]string{}
	if transform {
		reader.Spec.TargetNamespace = ""
		name := r.value + ".yaml"
		builder.Transformers = []string{name}
		files[path.Join(parent.Path, name)] = manifesttest.YAML(
			manifesttest.Builtin(r.value, targetNamespaceTransformer(r.app.Namespace)),
		)
		release := testutil.HelmRelease(source.Name, "", "", origin.Source)
		objects = append(objects, release)
	}
	files[path.Join(r.command.Entry, file)] = manifesttest.YAML(root)
	files[path.Join(parent.Path, kustFile)] = manifesttest.YAML(builder)
	files[path.Join(parent.Path, file)] = manifesttest.YAML(reader)
	leaf := nativeKustomization([]string{file})
	if transform {
		leaf.Namespace = r.app.Namespace
	}
	files[path.Join(r.app.Path, kustFile)] = manifesttest.YAML(leaf)
	files[path.Join(r.app.Path, file)] = manifesttest.Manifests(objects...)
	copyFiles(r.plan.Files, repository, files)
	d.passed = []manifest.NamedResource{parent.identity()}
	d.blocked = append(d.blocked, origin.Source)
	d.expect(r)
}

func (r *entryScope) deferredEnvironment(d *unavailableInput, neighbor bool) {
	d.input.Kind = manifest.KindConfigMap
	ref := manifest.BootstrapSourceID
	ref.Kind = sourcev1.OCIRepositoryKind
	reader, provider := fluxKustomization(&r.app, ref), fluxKustomization(&r.peer, ref)
	reader.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: provider.Name}}
	reader.Spec.PostBuild = manifesttest.SubstituteFrom(d.input.Kind, d.input.Name)
	provider.Spec.PostBuild = reader.Spec.PostBuild
	provider.Spec.Path = reader.Spec.Path
	gate := operatorSetObject(r.value, r.app.Namespace)
	gate.Spec.DependsOn = []fluxopv1.Dependency{
		{APIVersion: corev1.SchemeGroupVersion.String(), Kind: d.input.Kind, Name: d.input.Name},
	}
	unreached := manifesttest.ConfigMap(r.app.Namespace, r.app.Name, nil)
	gate.Spec.Resources = setTemplates(unreached)
	missing := "." + d.input.Name + ".env"
	file := r.peer.Name + ".yaml"
	recipe := nativeKustomization([]string{file})
	recipe.ConfigMapGenerator = []types.ConfigMapArgs{
		{Name: d.input.Name, Namespace: d.input.Namespace, EnvSources: []string{missing}},
	}
	recipe.GeneratorOptions = &types.GeneratorOptions{DisableNameSuffixHash: true}
	objects := []runtime.Object{reader, provider, gate}
	files := map[string]string{
		path.Join(r.command.Entry, kustFile): manifesttest.YAML(recipe),
		path.Join(r.app.Path, kustFile):      manifesttest.Resources(file),
		path.Join(r.app.Path, file):          manifesttest.YAML(unreached),
	}
	if neighbor {
		provider.Spec.Path = "./" + r.peer.Path
		provider.Spec.TargetNamespace = r.app.Namespace
		var children []runtime.Object
		for i := range r.allOwners {
			owner := r.allOwners[i]
			if owner.Name == reader.Name || owner.Name == provider.Name {
				continue
			}
			child := reader.DeepCopy()
			child.Name, child.Namespace = owner.Name, ""
			child.Spec.DependsOn = nil
			if len(children) > 0 {
				child.Spec.PostBuild.SubstituteFrom = append(
					child.Spec.PostBuild.SubstituteFrom,
					kustomizev1.SubstituteReference{Kind: d.input.Kind, Name: child.Name},
				)
			}
			children = append(children, child)
		}
		files[path.Join(r.peer.Path, kustFile)] = manifesttest.Resources(file)
		files[path.Join(r.peer.Path, file)] = manifesttest.Manifests(children...)
		idle := Owner{Name: r.value, Namespace: r.app.Namespace, Path: r.value}
		objects = append(objects, fluxKustomization(&idle, ref))
		files[path.Join(idle.Path, kustFile)] = manifesttest.Resources(file)
		files[path.Join(idle.Path, file)] = manifesttest.YAML(&corev1.Namespace{Name: idle.Name})
		d.passed = append(d.passed, idle.identity())
	}
	files[path.Join(r.command.Entry, file)] = manifesttest.Manifests(objects...)
	copyFiles(r.plan.Files, repository, files)
	ref.Group = sourcev1.GroupVersion.Group
	d.passed = append(d.passed, ref)
	d.blocked = append(
		d.blocked,
		r.peer.identity(),
		(&manifest.ResourceSet{Name: gate.Name, Namespace: gate.Namespace}).Named(),
	)
	d.entryIssue = environmentFailure(r.command.Entry, missing)
	d.expect(r)
	if !neighbor {
		d.expect(r, "--allow-missing-kinds", manifest.KindSecret)
	}
}

func (r *entryScope) unavailableDependency(tb testing.TB, source manifest.NamedResource, role uint64) {
	tb.Helper()
	ns := r.app.Namespace
	source.Namespace = ns
	input := testutil.KustomizationID(ns, r.value)
	d := unavailableInput{
		input:   input,
		passed:  []manifest.NamedResource{source},
		blocked: []manifest.NamedResource{r.app.identity()},
	}
	dependent := fluxKustomization(&r.app, source)
	dependent.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: input.Name}}
	file := r.app.Name + ".yaml"
	base := map[string]string{
		path.Join(r.command.Entry, file): manifesttest.Manifests(localGitRepository(source), dependent),
		path.Join(r.app.Path, kustFile):  manifesttest.Resources(file),
		path.Join(r.app.Path, file):      manifesttest.YAML(manifesttest.ConfigMap(ns, input.Name, nil)),
	}
	condition := fmt.Sprintf(
		"dep.status.conditions.exists(c, c.type == %q && c.status == %q && c.message.contains(%q))",
		fluxmeta.ReadyCondition,
		corev1.ConditionFalse,
		input.Name,
	)
	if role == removedDependency {
		r.conditionAfterRemoval(tb, base, dependent, condition)
		return
	}
	head := maps.Clone(base)
	head[path.Join(r.app.Path, file)] = manifesttest.YAML(manifesttest.ConfigMap(ns, r.app.Name, nil))
	if role == lateDependency {
		publisher := operatorSetObject(source.Name, ns)
		publisher.Spec.DependsOn = []fluxopv1.Dependency{
			{
				APIVersion: kustomizev1.GroupVersion.String(),
				Kind:       dependent.Kind,
				Name:       dependent.Name,
				ReadyExpr:  condition,
			},
		}
		reader := operatorSetObject(r.peer.Name, ns)
		reader.Spec.DependsOn = []fluxopv1.Dependency{
			{APIVersion: kustomizev1.GroupVersion.String(), Kind: input.Kind, Name: input.Name},
		}
		reader.Spec.Resources = setTemplates(manifesttest.ConfigMap(ns, r.peer.Name, nil))
		data := map[string]string{providerValue: r.value}
		published := manifesttest.ConfigMap(ns, publisher.Name, data)
		publisher.Spec.Resources = setTemplates(published, reader)
		head[path.Join(r.command.Entry, r.peer.Name+".yaml")] = manifesttest.YAML(publisher)
		producer := manifest.NamedResource{
			Group:     fluxopv1.GroupOwnerLabelResourceSet,
			Namespace: ns,
			Name:      publisher.Name,
		}
		reader.Labels = ownerLabels(producer)
		d.blocked = append(d.blocked, (&manifest.ResourceSet{Name: reader.Name, Namespace: ns}).Named())
		d.stdout = documentStream(
			tb,
			[]map[string]any{configMapModel(producer, published.Name, data), modeledObject(reader)},
		)
	}
	r.plan.Schema.Commits = nil
	route := writeComparison(r.plan, Committed, r.command.Entry, func(side Side) map[string]string {
		if side == Base {
			return base
		}
		return head
	})
	r.plan.Schema.Case.Setup = []testfixture.Operation{*route.prepare}
	d.expect(r, "--log-level", "error")
	d.expect(r, "--log-level", "error", route.flag)
}

func (r *entryScope) conditionAfterRemoval(
	tb testing.TB,
	files map[string]string,
	dependent *kustomizev1.Kustomization,
	condition string,
) {
	tb.Helper()
	r.command.cache = ""
	input := dependent.Spec.DependsOn[0].Name
	ns := dependent.Namespace
	reader := dependent.DeepCopy()
	reader.Name = r.value + "-" + r.peer.Name
	reader.Spec.Path = "./" + reader.Name
	reader.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: dependent.Name, ReadyExpr: condition}}
	parent := dependent.DeepCopy()
	parent.Name = r.peer.Name
	parent.Spec.Path = "./" + r.peer.Path
	parent.Spec.DependsOn = nil
	target := parent.DeepCopy()
	target.Name = input
	target.Spec.Path = "./" + input
	file := r.peer.Name + ".yaml"
	removed := input + ".yaml"
	marker := manifesttest.ConfigMap(ns, parent.Name, nil)
	payload := manifesttest.ConfigMap(ns, reader.Name, map[string]string{providerValue: r.peer.Name})
	files[path.Join(r.command.Entry, file)] = manifesttest.Manifests(parent, reader)
	files[path.Join(r.peer.Path, kustFile)] = manifesttest.Resources(file, removed)
	files[path.Join(r.peer.Path, file)] = manifesttest.YAML(marker)
	files[path.Join(r.peer.Path, removed)] = manifesttest.YAML(target)
	files[path.Join(reader.Name, kustFile)] = manifesttest.Resources(file)
	files[path.Join(reader.Name, file)] = manifesttest.YAML(payload)
	copyFiles(r.plan.Files, repository, files)
	payload.Data[providerValue] = r.value
	r.editFiles(nil, map[string]string{
		path.Join(reader.Name, file):     manifesttest.YAML(payload),
		path.Join(r.peer.Path, kustFile): manifesttest.Resources(file),
	})
	readerID := testutil.KustomizationID(ns, reader.Name)
	docs := []map[string]any{r.peer.ownedDocument(tb, marker), configMapModel(readerID, payload.Name, payload.Data)}
	if readerID.Compare(r.peer.identity()) < 0 {
		slices.Reverse(docs)
	}
	report := "\n" + missingInputRow(
		"",
		testutil.KustomizationID(ns, input),
		r.app.identity().NamespacedName(),
	) + "\n  ✗ 1 failed · 1 blocked\n"
	inv := r.build(nil, "", &CLIProperty{Code: 1, Stdout: new(documentStream(tb, docs)), Stderr: report})
	inv.Argv = append(inv.Argv, "--log-level", "error", baseFlag, plumbing.HEAD.String())
}
