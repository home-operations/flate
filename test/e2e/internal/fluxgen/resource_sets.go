package fluxgen

import (
	"encoding/base64"
	"fmt"
	"hash/adler32"
	"math/rand/v2"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	helmregistry "helm.sh/helm/v4/pkg/registry"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"oras.land/oras-go/v2/registry"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	tenantField  = "tenant"
	tenantVar    = "<< inputs.tenant >>"
	replicaField = "replicas"
	setDataKinds = manifest.KindConfigMap + "," + manifest.KindSecret
)

type tenant struct {
	Name     string `json:"name"`
	Replicas int    `json:"replicas"`
}

type resourceSetLayout struct {
	Source          manifest.NamedResource `json:"source"`
	Version         int                    `json:"version"`
	Owner           Owner                  `json:"owner"`
	Set             string                 `json:"set"`
	Provider        string                 `json:"provider"`
	Directory       string                 `json:"directory"`
	TargetNamespace string                 `json:"targetNamespace"`
	Payload         []byte                 `json:"payload"`
	Tenants         []tenant               `json:"tenants"`
	SelfSync        bool                   `json:"selfSync,omitempty"`
	Substitute      bool                   `json:"substitute,omitempty"`
	Offline         bool                   `json:"offline,omitempty"`
	Stages          int                    `json:"stages,omitempty"`
	Inside          bool                   `json:"inside,omitempty"`
	Sibling         string                 `json:"sibling,omitempty"`
	Metadata        bool                   `json:"metadata,omitempty"`
	Wait            bool                   `json:"wait,omitempty"`
	Child           *Owner                 `json:"child,omitempty"`
	Plain           bool                   `json:"plain,omitempty"`
	AtEntry         bool                   `json:"atEntry,omitempty"`
	CopySource      *Owner                 `json:"copySource,omitempty"`
	Withdraw        bool                   `json:"withdraw,omitempty"`
	Encrypted       bool                   `json:"encrypted,omitempty"`
	Target          string                 `json:"target"`
	Only            cliListOption          `json:"only"`
	Skip            cliListOption          `json:"skip"`
	Fault           string                 `json:"fault,omitempty"`
}

func publicationLayout(seed uint64, payload []byte) *resourceSetLayout {
	const stream, minTenants, maxTenants, maxReplicas, payloadLimit = 9, 2, 4, 7, 48
	rng := rand.New(rand.NewPCG(seed, stream)) //nolint:gosec // Stable tenant graph.
	name := func(prefix string) string { return prefix + strconv.FormatUint(uint64(rng.Uint32()), 36) }
	targets := [...]string{
		manifest.KindKustomization,
		setDataKinds,
		fluxopv1.InputProviderOCIArtifactTag,
		manifest.KindResourceSetInputProvider,
	}
	l := &resourceSetLayout{
		Source:          repositorySource(seed),
		Version:         providerVersion,
		Target:          targets[seed%uint64(len(targets))],
		Set:             name("apps-"),
		Provider:        name("input-"),
		Owner:           Owner{Name: name("fleet-"), Namespace: name("admin-"), Path: name("sets-")},
		Directory:       name("cluster-"),
		TargetNamespace: name("target-"),
		Payload:         append([]byte(name("v")), payload[:min(len(payload), payloadLimit)]...),
	}
	const selfSync, substitute = 2, 4
	variant := seed / uint64(len(targets))
	switch l.Target {
	case manifest.KindKustomization:
		if l.projectTarget(variant, name) {
			break
		}
		l.Offline = variant&1 != 0
		l.SelfSync = variant&selfSync != 0
		l.Substitute = variant&substitute != 0
	case setDataKinds:
		const copyFrom, admission = 8, 16
		switch {
		case variant&copyFrom != 0:
			l.CopySource = &Owner{Name: name("pool-"), Namespace: l.TargetNamespace, Path: name("shared-")}
			l.Withdraw = variant&1 != 0
		case variant&admission == 0:
			l.dataFilter(rng, variant)
		case variant&1 == 0:
			l.Target = manifest.KindResourceSet
			l.Source = manifest.BootstrapSourceID
			l.Child = &Owner{Name: name("work-"), Path: name("workload-"), Namespace: l.Owner.Namespace}
		case variant&selfSync != 0:
			l.Wait = true
			l.Source = manifest.BootstrapSourceID
		default:
			l.Metadata = true
		}
	case manifest.KindResourceSetInputProvider:
		l.Fault = [...]string{"invalid-function", "invalid-operator"}[variant&1]
		if variant&selfSync == 0 {
			l.Source = manifest.BootstrapSourceID
		}
	}
	for i := range minTenants + rng.IntN(maxTenants-minTenants+1) {
		l.Tenants = append(l.Tenants, tenant{fmt.Sprintf("team-%s-%d", l.Set, i), 1 + rng.IntN(maxReplicas)})
	}
	return l
}

func (l *resourceSetLayout) dataFilter(rng *rand.Rand, variant uint64) {
	l.Encrypted = variant&1 != 0
	const explicit, skip = 2, 4
	if variant&explicit != 0 {
		l.Only.Argument = new(setDataKinds)
	}
	if variant&skip != 0 {
		l.Skip.Argument = new(setDataKinds)
	} else if variant&1 != 0 {
		l.Skip.Argument = new("")
	}
	if rng.Uint64()&1 != 0 {
		l.Only.Environment, l.Only.Argument = l.Only.Argument, nil
	}
	if rng.Uint64()&1 != 0 {
		l.Skip.Environment, l.Skip.Argument = l.Skip.Argument, nil
	}
}

// GenerateResourceSets keeps the original declaration and each tenant's expected publication distinct.
func GenerateResourceSets(payload []byte) func(testing.TB, uint64) (*testfixture.Generated, []CLIProperty) {
	return func(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
		tb.Helper()
		l := publicationLayout(seed, payload)
		plan := generatedCheckout(seed, l.Source)
		schema := &plan.Schema
		schema.Source.Choices = manifesttest.JSON(l).Raw
		schema.Case = syncCase()
		switch {
		case l.Metadata:
			return plan, l.metadata(tb, plan)
		case l.Target == manifest.KindResourceSet:
			return plan, l.admission(tb, plan)
		case l.Stages != 0:
			return plan, l.chain(tb, plan)
		case l.Target == manifest.KindHelmRelease:
			return plan, l.releases(tb, plan)
		case l.Child != nil:
			return plan, l.imported(tb, plan)
		}
		source := l.Source
		root := path.Join(repository, l.Directory)
		if !l.Wait {
			plan.Files[path.Join(root, source.Name+".yaml")] = manifesttest.YAML(localGitRepository(source))
		}
		owner := fluxKustomization(&l.Owner, source)
		plan.Files[path.Join(root, l.Owner.Name+".yaml")] = manifesttest.Manifests(owner)
		command := cliChoice{Target: "ks", Scope: cliScope{Name: l.Owner.Name}, Format: jsonFormat}
		if l.SelfSync || l.Target == setDataKinds {
			command.Entry = l.Directory
		}
		set := operatorSetObject(l.Set, l.Owner.Namespace)
		switch l.Target {
		case manifest.KindKustomization:
			return plan, l.children(tb, plan, &command, set)
		case setDataKinds:
			if l.CopySource != nil {
				return plan, l.copies(tb, plan, set)
			}
			return plan, l.data(tb, plan, &command, set)
		default:
			return plan, l.provider(tb, plan, &command)
		}
	}
}

func (l *resourceSetLayout) writeSet(
	plan *testfixture.Generated,
	set *fluxopv1.ResourceSet,
	provider *fluxopv1.ResourceSetInputProvider,
) {
	dir := path.Join(repository, l.Owner.Path)
	members := []string{set.Name + ".yaml"}
	plan.Files[path.Join(dir, members[0])] = manifesttest.Manifests(set)
	if provider != nil {
		file := provider.Name + ".yaml"
		members = append(members, file)
		plan.Files[path.Join(dir, file)] = manifesttest.Manifests(provider)
	}
	plan.Files[path.Join(dir, kustFile)] = manifesttest.YAML(nativeKustomization(members))
}

// A declaration's spec is preserved verbatim. Its owner metadata comes from the publishing edge.
func (l *resourceSetLayout) tenantMetadata(name string) metav1.ObjectMeta {
	owner := manifest.NamedResource{
		Group:     fluxopv1.GroupOwnerLabelResourceSet,
		Name:      l.Set,
		Namespace: l.Owner.Namespace,
	}
	return metav1.ObjectMeta{Name: name, Namespace: l.TargetNamespace, Labels: ownerLabels(owner)}
}

func (l *resourceSetLayout) tenantConfig(name string, data map[string]string) map[string]any {
	return modeledObject(&corev1.ConfigMap{ObjectMeta: l.tenantMetadata(name), Data: data})
}

func (l *resourceSetLayout) children(
	tb testing.TB,
	plan *testfixture.Generated,
	command *cliChoice,
	set *fluxopv1.ResourceSet,
) []CLIProperty {
	tb.Helper()
	command.Scope = cliScope{}
	scenario := &plan.Schema.Case
	scenario.Steps = []testfixture.Step{command.get()}
	command.Target = allTarget
	scenario.Steps = append(scenario.Steps, command.build(), command.step(testVerb, cliScope{}))
	source := l.Source
	owner := &l.Owner
	inventory := []map[string]any{owner.inventory(source)}
	passed := []manifest.NamedResource{owner.identity()}
	var docs []map[string]any
	if l.SelfSync {
		root := Owner{Name: source.Name, Namespace: source.Namespace, Path: l.Directory}
		inventory = append(inventory, root.inventory(source))
		passed = append(passed, root.identity())
		docs = append(docs, l.syncDocuments(tb, plan, &root)...)
	} else {
		set.Spec.CommonMetadata = &fluxopv1.CommonMetadata{
			Labels: map[string]string{l.Set: owner.Name},
		}
	}
	var diagnostic string
	var provider *fluxopv1.ResourceSetInputProvider
	if l.Offline {
		provider = exportedProvider(l.Provider, owner.Namespace, nil)
		set.Spec.InputsFrom = []fluxopv1.InputProviderReference{namedProvider(l.Provider)}
		docs = append(docs, owner.ownedDocument(tb, provider))
		diagnostic = fmt.Sprintf(
			"\n  ⚠ warnings (1)\n    [OfflineInputProvider] ResourceSet %s/%s: dynamic input provider contributes no inputs offline\n      ResourceSetInputProvider.fluxcd.controlplane.io/%s/%s, %s\n",
			owner.Namespace,
			l.Set,
			owner.Namespace,
			l.Provider,
			fluxopv1.InputProviderGitHubBranch,
		)
	}
	child := fluxKustomization(
		&Owner{Name: l.Set + "-" + tenantVar, Namespace: tenantVar, Path: path.Join(l.Set, tenantVar)},
		source,
	)
	if l.Substitute {
		child.Spec.PostBuild = &kustomizev1.PostBuild{
			Substitute: map[string]string{"REPLICAS": "<< inputs.replicas | quote >>"},
		}
	}
	set.Spec.Resources = setTemplates(&corev1.Namespace{Name: tenantVar}, child)
	for _, item := range l.Tenants {
		set.Spec.Inputs = append(
			set.Spec.Inputs,
			manifesttest.SetInput(map[string]any{tenantField: item.Name, replicaField: strconv.Itoa(item.Replicas)}),
		)
		app := Owner{Name: l.Set + "-" + item.Name, Namespace: item.Name, Path: path.Join(l.Set, item.Name)}
		inventory = append(inventory, app.inventory(source))
		passed = append(passed, app.identity())
		docs = append(docs, l.tenantDocuments(tb, plan, item, &app)...)
	}
	l.writeSet(plan, set, provider)
	docs = append(docs, owner.ownedDocument(tb, set))
	passed = append(passed, source)
	return []CLIProperty{
		{Step: getVerb, Format: jsonFormat, Documents: inventory, Stderr: diagnostic},
		{Step: buildVerb, Format: jsonFormat, Documents: docs, Stderr: diagnostic},
		{Step: testVerb, Stdout: passedTests(passed...), Stderr: diagnostic},
	}
}

func (l *resourceSetLayout) syncDocuments(tb testing.TB, plan *testfixture.Generated, root *Owner) []map[string]any {
	tb.Helper()
	source := l.Source
	sync := fluxKustomization(root, source)
	dir := path.Join(repository, l.Directory)
	namespace := &corev1.Namespace{Name: root.Namespace}
	members := []string{
		source.Name + ".yaml",
		l.Owner.Name + ".yaml",
		"sync-" + l.Set + ".yaml",
		"ns-" + l.Set + ".yaml",
	}
	plan.Files[path.Join(dir, members[2])] = manifesttest.Manifests(sync)
	plan.Files[path.Join(dir, members[3])] = manifesttest.Manifests(namespace)
	plan.Files[path.Join(dir, kustFile)] = manifesttest.YAML(nativeKustomization(members))
	return []map[string]any{
		root.ownedDocument(tb, sync),
		root.ownedDocument(tb, fluxKustomization(&l.Owner, source)),
		root.ownedDocument(tb, namespace),
		root.ownedDocument(tb, localGitRepository(source)),
	}
}

func (l *resourceSetLayout) tenantDocuments(
	tb testing.TB,
	plan *testfixture.Generated,
	item tenant,
	app *Owner,
) []map[string]any {
	tb.Helper()
	source := l.Source
	labels := l.tenantMetadata(item.Name).Labels
	if !l.SelfSync {
		labels[l.Set] = l.Owner.Name
	}
	payload := base64.StdEncoding.EncodeToString(l.Payload)
	values := map[string]string{l.Provider: payload, tenantField: item.Name}
	expected := configMapModel(app.identity(), item.Name, values)
	child := fluxKustomization(app, source)
	child.Labels = labels
	if l.Substitute {
		values[replicaField] = "${REPLICAS}"
		assert.NoError(tb, unstructured.SetNestedField(expected, int64(item.Replicas), "data", replicaField))
		child.Spec.PostBuild = &kustomizev1.PostBuild{
			Substitute: map[string]string{"REPLICAS": strconv.Itoa(item.Replicas)},
		}
	}
	file := item.Name + ".yaml"
	plan.Files[path.Join(repository, app.Path, file)] = manifesttest.Manifests(
		manifesttest.ConfigMap(app.Namespace, item.Name, values),
	)
	plan.Files[path.Join(repository, app.Path, kustFile)] = manifesttest.YAML(nativeKustomization([]string{file}))
	return []map[string]any{
		modeledObject(child),
		expected,
		modeledObject(&corev1.Namespace{Name: item.Name, Labels: labels}),
	}
}

func (l *resourceSetLayout) data(
	tb testing.TB,
	plan *testfixture.Generated,
	command *cliChoice,
	set *fluxopv1.ResourceSet,
) []CLIProperty {
	tb.Helper()
	const account = "ServiceAccount"
	cm := manifesttest.ConfigMap(l.TargetNamespace, tenantVar, map[string]string{l.Provider: tenantVar})
	secret := &corev1.Secret{
		Name:       tenantVar,
		Namespace:  l.TargetNamespace,
		StringData: map[string]string{l.Provider: tenantVar},
	}
	sa := &corev1.ServiceAccount{
		Name: tenantVar, Namespace: l.TargetNamespace,
	}
	var ciphertext string
	if l.Encrypted {
		ciphertext = encryptedValue(l.Payload, l.Owner.Name, l.Set)
		cm.Data["encrypted"] = ciphertext
		secret.StringData["encrypted"] = ciphertext
		secret.Data = map[string][]byte{"rawKey": l.Payload}
	}
	set.Spec.Wait = l.Wait
	set.Spec.Resources = setTemplates(cm, secret, sa)
	if l.Encrypted {
		// A SOPS envelope replaces the base64 representation on disk before decryption.
		doc := manifesttest.Document(secret)
		assert.NoError(tb, unstructured.SetNestedField(doc, ciphertext, "data", "encoded"))
		set.Spec.Resources[1] = manifesttest.JSON(doc)
	}
	for _, item := range l.Tenants {
		set.Spec.Inputs = append(set.Spec.Inputs, manifesttest.SetInput(map[string]any{tenantField: item.Name}))
	}
	l.writeSet(plan, set, nil)
	declaration := l.Owner.ownedDocument(tb, set)
	if l.Wait {
		command.Target, command.Scope = allTarget, cliScope{}
	}
	command.Only, command.Skip = l.Only, l.Skip
	step := command.build()
	plan.Schema.Case.Steps = []testfixture.Step{step}
	var docs []map[string]any
	if command.prints(manifest.KindResourceSet) {
		docs = append(docs, declaration)
	}

	for _, item := range l.Tenants {
		values := map[string]string{l.Provider: item.Name}
		if l.Encrypted {
			values["encrypted"] = ciphertext
		}
		metadata := l.tenantMetadata(item.Name)
		secret := modeledObject(&corev1.Secret{ObjectMeta: metadata, StringData: values})
		if l.Encrypted {
			secret["data"] = map[string]string{
				"rawKey":  base64.StdEncoding.EncodeToString(l.Payload),
				"encoded": ciphertext,
			}
		}
		if command.prints(manifest.KindConfigMap) {
			docs = append(docs, l.tenantConfig(item.Name, values))
		}
		if command.prints(manifest.KindSecret) {
			docs = append(docs, secret)
		}
		if command.prints(account) {
			docs = append(docs, modeledObject(&corev1.ServiceAccount{ObjectMeta: metadata}))
		}
	}
	if l.Wait {
		sortDocuments(docs)
		return []CLIProperty{{Step: step.ID, Stdout: jsonOutput(tb, docs)}}
	}
	return []CLIProperty{{Step: step.ID, Format: command.Format, Documents: docs}}
}

func (l *resourceSetLayout) provider(tb testing.TB, plan *testfixture.Generated, command *cliChoice) []CLIProperty {
	tb.Helper()
	command.Only.Argument = new(manifest.KindConfigMap)
	step := command.build()
	plan.Schema.Case.Steps = []testfixture.Step{step}
	set := operatorSetObject(l.Set, l.Owner.Namespace)
	set.Spec.InputsFrom = []fluxopv1.InputProviderReference{namedProvider(l.Provider)}
	color := l.Tenants[0].Name
	if l.Fault != "" {
		step.Invoke.Code = new(1)
		provider := staticProvider(l.Provider, l.Owner.Namespace, tenantInput(color, l.Set))
		var detail string
		if l.Fault == "invalid-function" {
			fn := strings.ReplaceAll(l.Provider, "-", "_")
			set.Spec.ResourcesTemplate = "<< " + fn + " >>"
			detail = fmt.Sprintf(
				"ResourceSet  %s/%s  spec.resourcesTemplate: parse template: template: resourceset:1: function %q not defined",
				l.Owner.Namespace,
				l.Set,
				fn,
			)
		} else {
			bad := metav1.LabelSelectorOperator(l.Set)
			ref := selectedProviders(nil)
			ref.Selector.MatchExpressions = []metav1.LabelSelectorRequirement{{Key: l.Provider, Operator: bad}}
			set.Spec.InputsFrom[0] = ref
			set.Spec.Resources = setTemplates(
				manifesttest.ConfigMap(l.TargetNamespace, tenantVar, map[string]string{l.Provider: tenantVar}),
			)
			detail = fmt.Sprintf(
				"Kustomization  %s/%s  invalid reference selector: %q is not a valid label selector operator",
				l.Owner.Namespace,
				l.Owner.Name,
				bad,
			)
		}
		l.writeSet(plan, set, provider)
		if l.Fault == "invalid-operator" && l.Source != manifest.BootstrapSourceID {
			return []CLIProperty{
				{
					Step:   buildVerb,
					Code:   1,
					Stdout: new(""),
					Stderr: fmt.Sprintf(
						"flate error: invalid reference selector: %q is not a valid label selector operator\n",
						l.Set,
					),
				},
			}
		}
		return []CLIProperty{
			{Step: buildVerb, Code: 1, Stdout: new("[]\n"), Stderr: "\n  ✗  " + detail + "\n\n  ✗ 1 failed\n"},
		}
	}
	tagFile := path.Join("inputs", l.Provider+".json")
	step.Invoke.Argv = append(step.Invoke.Argv, "--registry-config", syncRegistryConfig)
	prefix := l.Provider + "-"
	tags := []string{"z-" + l.Set}
	for _, item := range l.Tenants {
		tags = append(tags, prefix+item.Name)
	}
	selected := prefix + l.Tenants[len(l.Tenants)-1].Name
	if l.Tenants[0].Replicas&1 == 0 {
		slices.Reverse(tags)
	}
	plan.Files[tagFile] = manifesttest.RegistryTags(l.Set, tags...)
	ref := registry.Reference{Registry: l.Set + ".invalid", Repository: l.Set, Reference: selected}
	descriptor := serveRegistryTags(tb, plan, ref, tagFile)
	provider := operatorProvider(l.Provider, l.Owner.Namespace, fluxopv1.InputProviderOCIArtifactTag)
	const digestField, tagField = "digest", "tag"
	provider.Spec.URL = (&url.URL{Scheme: helmregistry.OCIScheme, Host: ref.Registry, Path: ref.Repository}).String()
	provider.Spec.Filter = &fluxopv1.ResourceSetInputFilter{IncludeTag: "^" + regexp.QuoteMeta(prefix), Limit: 1}
	provider.Spec.DefaultValues = manifesttest.SetInput(
		map[string]any{providerColor: color, "id": l.Set, tagField: l.Set, digestField: l.Set},
	)
	set.Spec.Resources = setTemplates(manifesttest.ConfigMap(l.TargetNamespace, "<< inputs.tag >>", map[string]string{
		"id":          "<< inputs.id | quote >>",
		digestField:   "<< inputs.digest >>",
		tagField:      "<< inputs.tag >>",
		providerColor: "<< inputs.color >>",
	}))
	l.writeSet(plan, set, provider)
	expected := l.tenantConfig(selected, map[string]string{
		"id":     strconv.FormatUint(uint64(adler32.Checksum([]byte(selected))), 10),
		tagField: selected, digestField: descriptor.Digest.String(), providerColor: color,
	})
	return []CLIProperty{{Step: buildVerb, Format: jsonFormat, Documents: []map[string]any{expected}}}
}
