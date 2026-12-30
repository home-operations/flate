package fluxgen

import (
	"cmp"
	"fmt"
	"math/rand/v2"
	"path"
	"strconv"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	providerVersion = 2
	providerColor   = "color"
	providerAdded   = "join"
	providerRemoved = "leave"
	providerValue   = "value"
	inputValue      = "<< inputs." + providerValue + " >>"
)

// ProviderGroup fixes the inputs and one edit before either Git snapshot is generated.
type ProviderGroup struct {
	Main        string `json:"provider"`
	Secondary   string `json:"secondary"`
	Idle        string `json:"idle"`
	Consumer    string `json:"consumer"`
	Audit       string `json:"audit"`
	Destination string `json:"destination"`
	Label       string `json:"label"`
	Member      string `json:"member"`
	Standby     string `json:"standby"`
	Format      string `json:"format"`

	Version      int                             `json:"version"`
	Lookup       fluxopv1.InputProviderReference `json:"lookup"`
	ProviderType string                          `json:"providerType"`
	Supplied     bool                            `json:"supplied"`
	Inline       bool                            `json:"inline"`
	Partner      bool                            `json:"partner"`
	Tenants      int                             `json:"tenants"`
	Regions      int                             `json:"regions"`
	Edit         string                          `json:"edit"`
	Target       int                             `json:"target"`
}

func generatedProviders(rng *rand.Rand, seed uint64) *ProviderGroup {
	const maxTenants, minRegions, maxRegions = 3, 2, 3
	// Keep identity and CLI choices independent of the graph stream used by replay seeds.
	const namesStream = 13
	names := rand.New(rand.NewPCG(seed, namesStream)) //nolint:gosec // Stable generated identities.
	name := func(prefix string) string { return prefix + strconv.FormatUint(uint64(names.Uint32()), 36) }
	g := &ProviderGroup{
		Version: providerVersion, ProviderType: fluxopv1.InputProviderStatic, Tenants: 1, Edit: providerValue,
		Main: name("p"), Secondary: name("q"), Idle: name("i"), Consumer: name("tenant-"), Audit: name("audit-"),
		Label: name("key-"), Member: name("match-"), Standby: name("other-"),
		Format: [...]string{jsonFormat, yamlFormat}[names.Uint64()&1],
	}
	if names.Uint64()&1 == 0 {
		g.Destination = name("target-")
	}
	g.Lookup = namedProvider(g.Main)
	if rng.Uint64()&1 == 0 {
		g.Lookup = selectedProviders(map[string]string{g.Label: g.Member})
		if names.Uint64()&1 == 0 {
			g.Lookup.Selector = &metav1.LabelSelector{
				MatchExpressions: []metav1.LabelSelectorRequirement{
					{Key: g.Label, Operator: metav1.LabelSelectorOpIn, Values: []string{g.Member}},
				},
			}
		}
	}
	if rng.Uint64()&1 != 0 {
		g.ProviderType = fluxopv1.InputProviderGitHubBranch
	}
	g.Supplied = rng.Uint64()&1 == 0
	if g.ProviderType != fluxopv1.InputProviderStatic {
		g.Tenants += rng.IntN(maxTenants)
	}
	if rng.Uint64()&1 == 0 {
		g.Regions = minRegions + rng.IntN(maxRegions-minRegions+1)
	} else {
		g.Inline = rng.Uint64()&1 == 0
		if g.Lookup.Selector != nil {
			edits := [...]string{providerAdded, providerRemoved, providerValue}
			g.Edit = edits[rng.IntN(len(edits))]
		}
	}
	g.Target = rng.IntN(g.Tenants)
	g.Partner = g.Regions == 0 && (g.Supplied || rng.Uint64()&1 == 0)
	return g
}

// ResourceSetProviders places the provider beside its consumer or in another owner's package.
func ResourceSetProviders(seed uint64) Spec {
	const minOwners, extraOwners = 3, 3
	rng := rand.New(rand.NewPCG(seed, 1)) //nolint:gosec // Reproducible input graphs.
	count := minOwners + rng.IntN(extraOwners)
	indices := rng.Perm(count)
	subject, peer := indices[0], indices[1]
	if rng.Uint64()&1 == 0 {
		peer = subject
	}
	namespace := "team-" + strconv.FormatUint(rng.Uint64(), 36)
	routes := [...]Mode{Committed, Directories, Dirty}
	s := Spec{
		Seed:   seed,
		Tier:   Pair,
		Mode:   routes[rng.IntN(len(routes))],
		Entry:  namespace,
		Owners: namesFor(seed).owners(count, map[int]string{subject: namespace, peer: namespace}, rng),
		Placements: []Placement{
			{Feature: ResourceSetInputs, Subject: subject, Peer: peer, Providers: generatedProviders(rng, seed)},
		},
		Value: "old-" + strconv.FormatUint(rng.Uint64(), 36),
		Edit:  Edit{Kind: EditValues, Owner: subject, Value: "new-" + strconv.FormatUint(rng.Uint64(), 36)},
	}
	if rng.Uint64()&1 == 0 {
		s.Placements = append(s.Placements, Placement{Feature: RootKS, Subject: subject})
	}
	if rng.Uint64()&1 == 0 {
		s.Tier = Single
	} else if rng.Uint64()&1 == 0 {
		s.Edit.Owner = peer
	}
	return s
}

func (s *Spec) providerPackage(l *layout, p Placement, i int, value string) []string {
	owner := &s.Owners[i]
	consumer := &s.Owners[p.Subject]
	var files []string
	if i == p.Subject {
		writeSet := func(set *fluxopv1.ResourceSet) {
			name := set.Name
			file := name + ".yaml"
			l.files[path.Join(owner.Path, file)] = manifesttest.Manifests(set)
			files = append(files, file)
			l.links(owner.identity(), manifest.NamedResource{
				Kind:      manifest.KindResourceSet,
				Group:     manifest.FluxOperatorDomain,
				Namespace: owner.Namespace,
				Name:      name,
			})
		}
		if p.Providers == nil {
			writeSet(inlineSet(owner, value))
			return files
		}
		for _, name := range []string{p.Providers.Consumer, p.Providers.Audit} {
			writeSet(p.Providers.resourceSet(name, owner.Namespace))
		}
		if p.Subject != p.Peer {
			provider := &s.Owners[p.Peer]
			l.links(provider.identity(), owner.identity())
			l.links(owner.identity(), provider.identity())
		}
	}
	if p.Providers != nil && i == p.Peer {
		file := p.Providers.Main + ".yaml"
		l.files[path.Join(owner.Path, file)] = manifesttest.Manifests(
			p.Providers.declarations(consumer.Namespace, s.Value, value)...)
		files = append(files, file)
	}
	return files
}

func operatorSetObject(name, namespace string) *fluxopv1.ResourceSet {
	return &fluxopv1.ResourceSet{
		Name: name, Namespace: namespace,
	}
}

func operatorProvider(name, namespace, source string) *fluxopv1.ResourceSetInputProvider {
	return &fluxopv1.ResourceSetInputProvider{
		Name: name, Namespace: namespace,
		Spec: fluxopv1.ResourceSetInputProviderSpec{Type: source},
	}
}

func setTemplates(objects ...runtime.Object) []*apiextensionsv1.JSON {
	resources := make([]*apiextensionsv1.JSON, len(objects))
	for i, obj := range objects {
		resources[i] = manifesttest.JSON(obj)
	}
	return resources
}

func inlineSet(owner *Owner, value string) *fluxopv1.ResourceSet {
	set := operatorSetObject(owner.Name, owner.Namespace)
	set.Spec.Inputs = []fluxopv1.ResourceSetInput{manifesttest.SetInput(map[string]any{providerValue: value})}
	set.Spec.Resources = setTemplates(
		manifesttest.ConfigMap(owner.Namespace, owner.Name, map[string]string{providerValue: inputValue}),
	)
	return set
}

func namedProvider(name string) fluxopv1.InputProviderReference {
	return fluxopv1.InputProviderReference{Kind: fluxopv1.ResourceSetInputProviderKind, Name: name}
}

func selectedProviders(labels map[string]string) fluxopv1.InputProviderReference {
	return fluxopv1.InputProviderReference{
		Kind:     fluxopv1.ResourceSetInputProviderKind,
		Selector: &metav1.LabelSelector{MatchLabels: labels},
	}
}

func staticProvider(name, namespace string, input fluxopv1.ResourceSetInput) *fluxopv1.ResourceSetInputProvider {
	provider := operatorProvider(name, namespace, fluxopv1.InputProviderStatic)
	provider.Spec.DefaultValues = input
	return provider
}

func exportedProvider(name, namespace string, rows []fluxopv1.ResourceSetInput) *fluxopv1.ResourceSetInputProvider {
	provider := operatorProvider(name, namespace, fluxopv1.InputProviderGitHubBranch)
	provider.Spec.URL = "https://" + namespace + ".invalid/" + namespace + "/" + name
	provider.Status.ExportedInputs = rows
	return provider
}

func tenantInput(name, color string) fluxopv1.ResourceSetInput {
	return manifesttest.SetInput(map[string]any{tenantField: name, providerColor: color})
}

func (g *ProviderGroup) declarations(namespace, before, current string) []runtime.Object {
	role := g.Member
	if g.Edit == providerAdded && current == before || g.Edit == providerRemoved && current != before {
		role = g.Standby
	}
	tenants := make([]fluxopv1.ResourceSetInput, g.Tenants)
	for i := range g.Tenants {
		color := before
		if g.Edit == providerValue && i == g.Target {
			color = current
		}
		tenants[i] = tenantInput(fmt.Sprintf("%s-%d", g.Main, i), color)
	}
	var main *fluxopv1.ResourceSetInputProvider
	if g.ProviderType == fluxopv1.InputProviderStatic {
		main = staticProvider(g.Main, namespace, tenants[0])
	} else {
		main = exportedProvider(g.Main, namespace, tenants)
	}
	main.Labels = map[string]string{g.Label: role}
	idle := staticProvider(g.Idle, namespace, tenantInput(g.Idle, g.Standby))
	idle.Labels = map[string]string{g.Label: g.Standby}
	foreign := staticProvider(g.Main, "foreign-"+g.Idle, tenantInput("foreign-"+g.Idle, g.Idle))
	foreign.Labels = map[string]string{g.Label: g.Member}
	docs := []runtime.Object{main, idle, foreign}
	if !g.Supplied && (g.Regions > 0 || g.Partner) {
		docs = append(docs, g.secondaryProvider(namespace))
	}
	return docs
}

func (g *ProviderGroup) secondaryProvider(namespace string) *fluxopv1.ResourceSetInputProvider {
	if g.Regions > 0 {
		values := make([]fluxopv1.ResourceSetInput, g.Regions)
		for i := range values {
			values[i] = manifesttest.SetInput(map[string]any{"region": fmt.Sprintf("%s-%d", g.Secondary, i)})
		}
		return exportedProvider(g.Secondary, namespace, values)
	}
	partner := exportedProvider(g.Secondary, namespace, []fluxopv1.ResourceSetInput{tenantInput(g.Secondary, g.Member)})
	if g.Lookup.Selector != nil && !g.Supplied {
		partner.Labels = map[string]string{g.Label: g.Member}
	}
	return partner
}

func (g *ProviderGroup) resourceSet(name, namespace string) *fluxopv1.ResourceSet {
	rs := operatorSetObject(name, namespace)
	spec := &rs.Spec
	key, source := tenantVar, "inputs"
	spec.InputsFrom = []fluxopv1.InputProviderReference{namedProvider(g.Idle)}
	if name == g.Consumer {
		spec.InputsFrom[0] = g.Lookup
		if g.Inline {
			spec.Inputs = []fluxopv1.ResourceSetInput{tenantInput(g.Consumer, g.Label)}
		}
		if g.Regions > 0 {
			spec.InputStrategy = &fluxopv1.InputStrategySpec{Name: fluxopv1.InputStrategyPermute}
			spec.InputsFrom = append(spec.InputsFrom, namedProvider(g.Secondary))
			key, source = "<< inputs."+g.Main+".tenant >>-<< inputs."+g.Secondary+".region >>", "inputs."+g.Main
		} else if g.Partner && (g.Lookup.Selector == nil || g.Supplied) {
			spec.InputsFrom = append(spec.InputsFrom, namedProvider(g.Secondary))
		}
	}
	target := cmp.Or(g.Destination, namespace)
	cm := manifesttest.ConfigMap(target, name+"-"+key, map[string]string{
		providerColor: "<< " + source + ".color >>", "provider": "<< " + source + ".provider.name >>",
	})
	skipped := manifesttest.ConfigMap(target, g.Idle+"-"+key, nil)
	skipped.Annotations = map[string]string{fluxopv1.ReconcileAnnotation: fluxopv1.DisabledValue}
	spec.Resources = setTemplates(cm, skipped)
	return rs
}

// Outputs predicts identities without parsing manifests or evaluating resource templates.
func (g *ProviderGroup) Outputs(namespace, before, current string) []map[string]any {
	var result []map[string]any
	add := func(owner, name, color, source string) {
		publisher := manifest.NamedResource{
			Group:     fluxopv1.GroupOwnerLabelResourceSet,
			Namespace: namespace,
			Name:      owner,
		}
		cm := manifesttest.ConfigMap(
			cmp.Or(g.Destination, namespace),
			name,
			map[string]string{providerColor: color, "provider": source},
		)
		cm.Labels = ownerLabels(publisher)
		result = append(result, modeledObject(cm))
	}
	add(g.Audit, g.Audit+"-"+g.Idle, g.Standby, g.Idle)
	if g.Inline {
		add(g.Consumer, g.Consumer+"-"+g.Consumer, g.Label, g.Consumer)
	}
	if g.Partner {
		add(g.Consumer, g.Consumer+"-"+g.Secondary, g.Member, g.Secondary)
	}
	edited := current != before
	if g.Edit == providerAdded && !edited || g.Edit == providerRemoved && edited {
		return result
	}
	for i := range g.Tenants {
		color := before
		if g.Edit == providerValue && i == g.Target {
			color = current
		}
		tenant := fmt.Sprintf("%s-%s-%d", g.Consumer, g.Main, i)
		if g.Regions == 0 {
			add(g.Consumer, tenant, color, g.Main)
		}
		for j := range g.Regions {
			add(g.Consumer, fmt.Sprintf("%s-%s-%d", tenant, g.Secondary, j), color, g.Main)
		}
	}
	return result
}
