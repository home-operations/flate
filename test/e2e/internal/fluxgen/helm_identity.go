package fluxgen

import (
	"math/rand/v2"
	"path"
	"slices"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes builtin plugin types only through this package.
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

type identityRun struct {
	*releaseRun

	root, app        Owner
	bundle, leaf     string
	packages, caches []string
	externalPatch    bool
}

func newIdentityRun(seed uint64) *identityRun {
	r := newReleaseRun(seed)
	id := r.id()
	r.source.Namespace = system
	root := Owner{Name: r.source.Name, Namespace: system, Path: r.command.Entry}
	rng := rand.New(rand.NewPCG(seed, 1)) //nolint:gosec // Structural choices must replay from the fixture seed.
	app := Owner{Name: id.Name, Namespace: system}
	packages := []string{r.source.Name, app.Name}
	caches := slices.Clone(packages)
	for _, order := range [][]string{packages, caches} {
		if rng.Uint64()&1 != 0 {
			slices.Reverse(order)
		}
	}
	for _, pair := range [][2]*Owner{{&app, &r.peer}, {&r.peer, &app}} {
		dirs := []string{id.Namespace, pair[0].Name, pair[1].Name, r.source.Name}
		pair[0].Path = path.Join(dirs[:2+rng.IntN(len(dirs)-1)]...)
	}
	r.peer.Namespace = system
	bundle := path.Join(root.Path, app.Name)
	leaf := path.Join(app.Path, root.Name)
	r.release = testutil.HelmRelease(r.chart.Name(), "", "./"+path.Join(chartutil.ChartsDir, r.chart.Name()), r.source)
	r.chart = valueChart(r.chart.Name(), "", r.chart.Metadata.Version, false)
	r.chart.Values = map[string]any{providerValue: r.value}
	return &identityRun{
		releaseRun:    r,
		root:          root,
		app:           app,
		bundle:        bundle,
		leaf:          leaf,
		packages:      packages,
		externalPatch: rng.Uint64()&1 != 0,
		caches:        caches,
	}
}

func (r *identityRun) owner(o *Owner) *kustomizev1.Kustomization {
	k := fluxKustomization(o, r.source)
	k.Spec.SourceRef.Namespace = ""
	return k
}

func (r *identityRun) packageFiles() map[string]string {
	name := r.source.Name + ".yaml"
	files := map[string]string{
		path.Join(r.root.Path, kustFile):                manifesttest.Resources(r.packages...),
		path.Join(r.root.Path, r.source.Name, kustFile): manifesttest.Resources(name),
		path.Join(r.root.Path, r.source.Name, name): manifesttest.Manifests(
			localGitRepository(r.source),
			r.owner(&r.root),
		),
		path.Join(r.bundle, kustFile): manifesttest.Resources(
			r.app.Name+".yaml",
			r.peer.Name+".yaml",
		),
	}
	for _, o := range []*Owner{&r.app, &r.peer} {
		files[path.Join(r.bundle, o.Name+".yaml")] = manifesttest.YAML(r.owner(o))
		files[path.Join(o.Path, kustFile)] = manifesttest.YAML(
			&types.Kustomization{Namespace: o.Name, Resources: []string{name}},
		)
		files[path.Join(o.Path, name)] = manifesttest.YAML(r.input(o.Name))
	}
	writeChart(files, r.release.Spec.Chart.Spec.Chart, r.chart)
	return files
}

func (r *identityRun) input(value string) *helmv2.HelmRelease {
	hr := r.release.DeepCopy()
	hr.Spec.Values = manifesttest.JSON(map[string]string{providerValue: value})
	return hr
}

func (r *identityRun) idFor(name string) manifest.NamedResource {
	return testutil.HelmReleaseID(r.app.Name, name)
}

func (r *identityRun) chartResult(name, namespace, value string) map[string]any {
	return configMapModel(
		testutil.HelmReleaseID(namespace, name),
		r.chart.Name(),
		map[string]string{providerValue: value},
	)
}

func (r *identityRun) identitySnapshot(tb testing.TB, mode uint64, edit EditKind, side Side) packageState {
	tb.Helper()
	files := r.packageFiles()
	state := packageState{files: files}
	source, root := localGitRepository(r.source), r.owner(&r.root)
	state.docs = []map[string]any{r.root.ownedDocument(tb, source), r.root.ownedDocument(tb, root)}
	for _, o := range []*Owner{&r.peer, &r.app} {
		ns, value := o.Name, o.Name
		if side == Head && o == &r.app {
			if edit == Rename {
				ns = r.source.Name
			}
			if edit == EditValues {
				value = r.value
			}
		}
		release := r.input(value)
		name := r.source.Name + ".yaml"
		recipe := nativeKustomization([]string{name})
		switch mode {
		case 0:
			plugin := manifesttest.Builtin(o.Name, &builtins.NamespaceTransformerPlugin{UnsetOnly: true})
			plugin.SetNamespace(ns)
			recipe.Transformers = []string{manifesttest.YAML(plugin)}
		case 1:
			recipe.Namespace = ns
		default:
			release.Namespace = ns
		}
		files[path.Join(o.Path, kustFile)] = manifesttest.YAML(recipe)
		files[path.Join(o.Path, name)] = manifesttest.YAML(release)
		release.Namespace = ns
		controller := r.root.ownedDocument(tb, r.owner(o))
		result := manifesttest.ConfigMap(ns, r.chart.Name(), map[string]string{providerValue: value})
		result.Labels = ownerLabels(testutil.HelmReleaseID(ns, release.Name))
		if side == Head && edit == EditInput {
			config := manifesttest.ConfigMap("", r.chart.Name(), map[string]string{providerValue: valueExpression})
			config.Labels = map[string]string{cliRoleLabel: r.source.Name}
			files[path.Join(r.release.Spec.Chart.Spec.Chart, r.chart.Templates[0].Name)] = manifesttest.YAML(config)
			result.Labels[cliRoleLabel] = r.source.Name
		}
		state.docs = append(state.docs, controller, o.ownedDocument(tb, release), modeledObject(result))
	}
	return state
}

func (r *identityRun) changedIdentity(tb testing.TB, mode uint64) {
	tb.Helper()
	const variants = 3
	edit := [...]EditKind{EditInput, EditValues, Rename}[mode/variants]
	variant := mode % variants
	before, after := r.identitySnapshot(tb, variant, edit, Base), r.identitySnapshot(tb, variant, edit, Head)
	r.command.Target, r.command.Format = allTarget, jsonFormat
	r.command.cache = r.root.Name
	r.plan.Schema.Commits = nil
	routes := r.snapshotRoutes(before.files, after.files, true)
	for i, s := range []*packageState{&before, &after} {
		r.command.root = []string{baselineToken, repoToken}[i]
		r.build(nil, "", &CLIProperty{Documents: s.docs})
	}
	r.command.cache = r.app.Name
	for range 2 {
		r.invoke(r.command.diff(routes[1], jsonFormat), &CLIProperty{Before: before.docs, Documents: after.docs})
	}
}

const (
	identityTargets    = 7
	identityPatches    = identityTargets + 6
	identityParents    = identityPatches + 7
	identityOwners     = identityParents + 4
	identityProjection = identityOwners + 8
	identityLookup     = identityProjection + 5
	identityPeer       = identityLookup + 3
	identityOutside    = identityPeer + 1
	identityCandidate  = identityOutside + 7
	identityPair       = identityCandidate + 1
)

const (
	ownedHere = identityPair + 1 + iota
	ownedOutside
	ownedElsewhere
	ownedBeforeMove
	removedSibling
	otherName
	otherNamespace
	// ReleaseIdentityLayouts counts the distinct ownership, ordering and lookup controls.
	ReleaseIdentityLayouts
)

// GenerateReleaseIdentity varies how packages, owners and revisions establish a release's identity.
func GenerateReleaseIdentity(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	r := newIdentityRun(seed)
	mode := seed % ReleaseIdentityLayouts
	choices := map[string]any{"owner": r.app, "peer": r.peer, "root": r.root, "layout": mode}
	choices["packages"], choices["cacheOrder"], choices["external"] = r.packages, r.caches, r.externalPatch
	r.plan.Schema.Source.Choices = manifesttest.JSON(choices).Raw
	switch {
	case mode < identityTargets:
		r.changedIdentity(tb, mode)
	case mode < identityProjection:
		site := r.site()
		switch {
		case mode < identityPatches:
			r.targetSite(tb, &site, mode-identityTargets)
		case mode < identityParents:
			r.patchSite(&site, mode-identityPatches)
		case mode < identityOwners:
			r.parentSite(&site, mode-identityParents)
		default:
			r.ownerSite(&site, mode-identityOwners)
		}
		r.namedIdentity(tb, &site)
	case mode < identityLookup:
		r.failedProjection(tb, mode-identityProjection)
	case mode < identityPeer:
		r.emptyLookup(mode - identityLookup)
	case mode == identityPeer:
		r.differentTarget(tb)
	case mode < identityCandidate:
		r.outside(tb, mode-identityOutside)
	case mode == identityCandidate:
		r.exploreCandidate(tb)
	case mode == identityPair:
		r.pairedOutside()
	default:
		r.ownerHistory(tb, mode)
	}
	return r.plan, r.want
}
