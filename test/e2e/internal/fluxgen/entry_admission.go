package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type entryGate struct {
	files                             map[string]string
	anchor, recipe, included, omitted string
	static, neighbors, admitted       []map[string]any
}

func (r *entryScope) admission(tb testing.TB, role uint64) {
	tb.Helper()
	r.app.Namespace = system
	r.command.Format = yamlFormat
	g := entryGate{files: map[string]string{}, anchor: r.command.Entry}
	r.controlPackage(tb, &g, role == multipleApps || role == removeApp || role == restoreApp)
	ref := manifesttest.GitSource(system, system)
	app, child := &r.app, &r.peer
	ks := manifesttest.KustomizationFrom(child.Namespace, child.Name, "./"+child.Path, ref)
	ks.Spec.Components = []string{"../" + r.value}
	file := app.Name + ".yaml"
	ctrl := manifesttest.ConfigMap(child.Namespace, app.Name, map[string]string{providerValue: r.value})
	g.static = append(g.static, app.ownedDocument(tb, ctrl))
	g.files[path.Join(app.Path, file)] = manifesttest.YAML(ctrl)
	g.files[path.Join(app.Path, child.Name+".yaml")] = manifesttest.YAML(ks)
	k := nativeKustomization([]string{file})
	k.Namespace = child.Namespace
	g.recipe = path.Join(app.Path, kustFile)
	g.omitted = manifesttest.YAML(k)
	g.files[g.recipe] = g.omitted
	k.Resources = append(k.Resources, child.Name+".yaml")
	g.included = manifesttest.YAML(k)
	g.admitted = []map[string]any{app.ownedDocument(tb, ks)}
	if role == sharedTarget || role == outsideTarget {
		r.independent(&g, ks, role == sharedTarget)
	}
	issue := r.targetPackage(tb, &g, role)
	switch role {
	case removeApp, restoreApp:
		r.gateChange(tb, &g, role == restoreApp)
	case sharedTarget, outsideTarget:
		copyFiles(r.plan.Files, repository, g.files)
		r.command.Entry = "."
		r.build(nil, "", &CLIProperty{Documents: slices.Concat(g.static, g.admitted)})
	default:
		r.toggle(&g, issue)
	}
}

func (r *entryScope) controlPackage(tb testing.TB, g *entryGate, neighbors bool) {
	tb.Helper()
	dir := g.anchor
	g.files[kustFile] = manifesttest.Resources(dir)
	ref := manifesttest.GitSource(system, system)
	if neighbors {
		g.anchor = path.Join(dir, r.app.Name)
		g.files[path.Join(dir, kustFile)] = manifesttest.Resources(r.app.Name, r.peer.Name)
		other := Owner{Name: r.value, Namespace: system, Path: path.Join(path.Dir(r.app.Path), r.app.Name+"-"+r.value)}
		dir = path.Join(dir, r.peer.Name)
		ks := manifesttest.KustomizationFrom(other.Namespace, other.Name, "./"+other.Path, ref)
		file := other.Name + ".yaml"
		cm := manifesttest.ConfigMap("", other.Name+"-"+r.peer.Name, nil)
		g.files[path.Join(dir, kustFile)] = manifesttest.Resources(file)
		g.files[path.Join(dir, file)] = manifesttest.YAML(ks)
		g.files[path.Join(other.Path, kustFile)] = manifesttest.Resources(file)
		g.files[path.Join(other.Path, file)] = manifesttest.YAML(cm)
		g.neighbors = []map[string]any{modeledObject(ks), other.ownedDocument(tb, cm)}
	}
	owner := manifesttest.KustomizationFrom(system, r.app.Name, "./"+r.app.Path, ref)
	file := r.app.Name + ".yaml"
	g.files[path.Join(g.anchor, kustFile)] = manifesttest.Resources(file)
	g.files[path.Join(g.anchor, file)] = manifesttest.YAML(owner)
	g.static = []map[string]any{modeledObject(owner)}
}

func (r *entryScope) independent(g *entryGate, ks *kustomizev1.Kustomization, shared bool) {
	if shared {
		r.peer.Name += "-" + r.value
		ks.Name = r.peer.Name
		file := r.peer.Name + ".yaml"
		g.files[file] = manifesttest.YAML(ks)
		g.files[kustFile] = manifesttest.Resources(g.anchor, file)
	} else {
		file := path.Join(r.app.Path, r.peer.Name+".yaml")
		g.files[path.Join(r.value, kustFile)] = manifesttest.Resources("../" + file)
		g.files[kustFile] = manifesttest.Resources(g.anchor, r.value)
	}
	g.admitted[0] = modeledObject(ks)
}

func (r *entryScope) targetPackage(tb testing.TB, g *entryGate, role uint64) string {
	tb.Helper()
	child := &r.peer
	component := path.Join(path.Dir(child.Path), r.value)
	file := r.value + ".yaml"
	backup := manifesttest.ConfigMap("", r.app.Name, nil)
	g.files[path.Join(component, kustFile)] = manifesttest.YAML(&types.Kustomization{
		APIVersion: types.ComponentVersion, Kind: types.ComponentKind, Resources: []string{file},
	})
	g.files[path.Join(component, file)] = manifesttest.YAML(backup)
	g.files[path.Join(component+"-"+r.peer.Name, kustFile)] = manifesttest.YAML(&types.Kustomization{
		Components: []string{"../" + r.value},
	})
	payload := manifesttest.ConfigMap("", r.value, nil)
	target := path.Join(child.Path, file)
	g.files[path.Join(child.Path, kustFile)] = manifesttest.Resources(file)
	if role == invalidSyntax {
		g.files[target] = string(manifesttest.JSON([]string{r.value}).Raw[:1])
		return fmt.Sprintf(
			"kustomize build ./%s: accumulating resources: accumulating resources from '%s': MalformedYAMLError: yaml: line 1: did not find expected node content in File: %s",
			child.Path,
			file,
			file,
		)
	}
	g.admitted = append(g.admitted, child.ownedDocument(tb, backup))
	if role == invalidVersion {
		source := manifesttest.GitRepository(child.Namespace, r.value, "https://"+r.value+".invalid")
		source.APIVersion = sourcev1.GroupVersion.Group + "/"
		source.Kind = sourcev1.GitRepositoryKind
		g.files[target] = manifesttest.YAML(source)
		g.admitted = append(g.admitted, child.ownedDocument(tb, source))
		return fmt.Sprintf("document 1 (%s.%s/%s/%s): invalid apiVersion: Invalid value: %q: must have a valid version",
			source.Kind, sourcev1.GroupVersion.Group, source.Namespace, source.Name, source.APIVersion)
	}
	g.files[target] = manifesttest.YAML(payload)
	g.admitted = append(g.admitted, child.ownedDocument(tb, payload))
	return ""
}

func (r *entryScope) toggle(g *entryGate, issue string) {
	copyFiles(r.plan.Files, repository, g.files)
	scopes := []string{"."}
	if issue == "" {
		scopes = append(scopes, g.anchor)
	}
	probe := func(added []map[string]any, failure string, repeat int) {
		for _, dir := range scopes {
			r.command.Entry = dir
			want := &CLIProperty{Documents: slices.Concat(g.static, added)}
			if dir == "." {
				want.Documents = append(want.Documents, g.neighbors...)
			}
			if failure != "" {
				want.Code = 1
				want.Stderr = fmt.Sprintf(
					"\n  ✗  %s  %s  %s\n",
					manifest.KindKustomization,
					r.peer.identity().NamespacedName(),
					failure,
				) + persistenceNotice() + "\n  ✗ 1 failed\n"
			}
			for range repeat {
				r.build(nil, "", want)
			}
		}
	}
	probe(nil, "", len(scopes))
	r.edit(g.recipe, g.included)
	probe(g.admitted, issue, len(scopes))
	if issue != "" {
		return
	}
	r.edit(g.recipe, g.omitted)
	issue = r.breakPayload()
	probe(nil, "", 1)
	r.edit(g.recipe, g.included)
	probe(g.admitted[:1], issue, 1)
}

func (r *entryScope) gateChange(tb testing.TB, g *entryGate, restore bool) {
	tb.Helper()
	r.command.Entry = "."
	left, right := maps.Clone(g.files), g.files
	if restore {
		right[g.recipe] = g.included
	} else {
		left[g.recipe] = g.included
	}
	route := directoryComparison(r.plan, r.command.Entry, left, right)
	selected := slices.Clone(g.static[1:])
	if restore {
		selected = append(selected, g.admitted...)
	}
	build := r.build(nil, "", &CLIProperty{Documents: selected})
	build.Argv = append(build.Argv, route.flag)
	parts := make([]string, len(g.admitted))
	for i, doc := range g.admitted {
		part := r.peer.Path
		if i == 0 {
			part = r.app.Path
		}
		var old, current map[string]any
		if restore {
			current = doc
		} else {
			old = doc
		}
		parts[i] = testutil.UnifiedResource(tb, part, old, current)
	}
	r.invoke(r.command.diff(route, diffVerb), &CLIProperty{Stdout: new(strings.Join(parts, "\n"))})
}

func (r *entryScope) breakPayload() string {
	missing := r.app.Name + ".txt"
	k := nativeKustomization([]string{r.value + ".yaml"})
	k.ConfigMapGenerator = []types.ConfigMapArgs{{Name: r.app.Name, FileSources: []string{missing}}}
	r.edit(path.Join(r.peer.Path, kustFile), manifesttest.YAML(k))
	target := path.Join(r.peer.Path, missing)
	return fmt.Sprintf(
		"kustomize build ./%s: loading KV pairs: file sources: [%s]: resolve %s: stat %s: file does not exist",
		r.peer.Path,
		missing,
		target,
		target,
	)
}
