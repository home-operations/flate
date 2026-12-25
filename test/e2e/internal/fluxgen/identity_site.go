package fluxgen

import (
	"path"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	"sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/kustomize/kyaml/kio/filters"
	"sigs.k8s.io/kustomize/kyaml/resid"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type identitySite struct {
	files             map[string]string
	index, definition *types.Kustomization
	owner             *kustomizev1.Kustomization
	entry, full, name string
	sibling           string
	additional        map[string]any
	project           string
	absent, copied    bool
	extra             Owner
	work, warm        *PackageWork
	caches            []string
}

func (r *identityRun) site() identitySite {
	files := r.packageFiles()
	name := r.app.Name + ".yaml"
	files[path.Join(r.leaf, name)] = manifesttest.YAML(r.input(r.app.Name))
	owner := r.owner(&r.app)
	owner.Spec.TargetNamespace = r.app.Name
	return identitySite{
		files: files, index: nativeKustomization([]string{name, r.peer.Name + ".yaml"}),
		definition: nativeKustomization([]string{path.Join(path.Base(r.leaf), name)}),
		owner:      owner, entry: r.leaf, full: r.root.Path, name: r.release.Name,
	}
}

func recipePatch(kind, name string, edits ...fluxpatch.JSON6902) types.Patch {
	target := resid.NewGvk("", "", kind)
	return types.Patch{Target: &types.Selector{ResId: resid.NewResId(target, name)}, Patch: manifesttest.YAML(edits)}
}

func (r *identityRun) targetSite(tb testing.TB, s *identitySite, variant uint64) {
	tb.Helper()
	const (
		indexed = iota
		native
		renamed
		overridden
		suffix
		direct
	)
	s.additional = r.chartResult(r.release.Name, r.peer.Name, r.peer.Name)
	file := r.app.Name + ".yaml"
	switch variant {
	case indexed, native, renamed:
		s.files[path.Join(r.app.Path, file)] = manifesttest.YAML(s.owner)
		s.index.Resources[0] = relativeTo(tb, r.bundle, path.Join(r.app.Path, file))
		s.owner = nil
		s.project = s.entry
		if variant == renamed {
			s.name = r.source.Name
			edit := recipePatch(manifest.KindHelmRelease, r.release.Name, replaceOperation(objectNamePath, s.name))
			edit.Target.AnnotationSelector = "!config.kubernetes.io/origin"
			s.definition.Patches = []types.Patch{edit}
		}
		if variant == native {
			s.definition.Namespace = r.peer.Name
			s.absent = true
		}
	case overridden:
		s.entry = r.app.Path
		s.definition.Namespace = r.peer.Name
	case suffix:
		s.definition.Namespace = r.app.Name
		s.definition.NameSuffix = "-" + r.source.Name
		s.name += s.definition.NameSuffix
		s.owner.Spec.TargetNamespace = ""
	case direct:
	}
}

func (r *identityRun) patchSite(s *identitySite, mode uint64) {
	const (
		namespace = iota
		external
		routed
		suspended
		root
		fields
		component
	)
	if mode == namespace {
		s.project = r.root.Path
	}
	owner := s.owner
	s.index.Resources = s.index.Resources[:1]
	if mode >= routed {
		s.definition.Namespace = r.peer.Name
	}
	var edits []fluxpatch.JSON6902
	switch mode {
	case namespace, external, root:
		owner.Spec.TargetNamespace = r.peer.Name
		edits = []fluxpatch.JSON6902{replaceOperation("/spec/targetNamespace", r.app.Name)}
		if mode == root {
			s.entry = r.app.Path
		}
	case routed:
		s.absent = true
		edits = []fluxpatch.JSON6902{replaceOperation("/spec/path", owner.Spec.Path)}
		owner.Spec.Path = "./" + r.peer.Path
	case suspended:
		owner.Spec.Suspend = true
		edits = []fluxpatch.JSON6902{replaceOperation("/spec/suspend", false)}
	case fields, component:
		s.owner = manifesttest.Kustomization(owner.Namespace, owner.Name, "")
		s.owner.Spec.TargetNamespace = r.app.Name
		edits = []fluxpatch.JSON6902{
			{Op: patchAdd, Path: "/spec/path", Value: manifesttest.JSON(owner.Spec.Path)},
			{Op: patchAdd, Path: "/spec/sourceRef", Value: manifesttest.JSON(owner.Spec.SourceRef)},
		}
	}
	patch := recipePatch(manifest.KindKustomization, owner.Name, edits...)
	r.installPatch(s, patch, mode == external || mode >= routed && r.externalPatch, mode == component)
}

func (r *identityRun) installPatch(s *identitySite, edit types.Patch, external, component bool) {
	pkg, dir := s.index, r.bundle
	if component {
		s.index.Components = []string{r.app.Name}
		dir = path.Join(dir, r.app.Name)
		pkg = &types.Kustomization{APIVersion: types.ComponentVersion, Kind: types.ComponentKind}
	}
	if external {
		edit.Path = r.app.Name + "-" + r.source.Name + ".yaml"
		s.files[path.Join(dir, edit.Path)] = edit.Patch
		edit.Patch = ""
	}
	pkg.Patches = []types.Patch{edit}
	if component {
		s.files[path.Join(dir, kustFile)] = manifesttest.YAML(pkg)
	}
}

func (r *identityRun) invalidTarget(k *kustomizev1.Kustomization) {
	edit := replaceOperation("/metadata/missing/name", r.peer.Name)
	target := &fluxpatch.Selector{Kind: manifest.KindHelmRelease, Name: r.release.Name}
	k.Spec.Patches = []fluxpatch.Patch{{Target: target, Patch: manifesttest.YAML([]fluxpatch.JSON6902{edit})}}
}

func (r *identityRun) parentSite(s *identitySite, variant uint64) {
	s.full = r.app.Path
	s.owner = nil
	s.index.Resources = s.index.Resources[1:]
	s.definition.Namespace = r.app.Name
	s.sibling = r.source.Name
	s.additional = r.chartResult(s.sibling, r.app.Name, r.app.Name)
	s.work = &PackageWork{Excluded: "./" + r.app.Path}
	other := r.input(r.app.Name)
	other.Name = s.sibling
	outside := path.Join(r.peer.Name, s.sibling+".yaml")
	s.files[path.Join(r.app.Path, outside)] = manifesttest.YAML(other)
	s.definition.Resources = append(s.definition.Resources, outside)
	switch variant {
	case 0, 1:
		s.project = s.entry
		if variant%2 != 0 {
			edit := fluxpatch.JSON6902{
				Op:    patchAdd,
				Path:  objectLabelsPath,
				Value: manifesttest.JSON(map[string]string{cliRoleLabel: r.app.Name}),
			}
			s.definition.Patches = []types.Patch{recipePatch(manifest.KindHelmRelease, s.name, edit)}
		}
	default:
		hidden := r.owner(&r.app)
		hidden.Name = r.root.Name
		hidden.Spec.TargetNamespace = r.peer.Name
		if variant&1 != 0 {
			hidden.Spec.TargetNamespace = r.app.Name
			r.invalidTarget(hidden)
		}
		s.files[path.Join(r.app.Path, r.peer.Name+".yaml")] = manifesttest.YAML(hidden)
	}
}

func (r *identityRun) publishSite(s *identitySite) {
	if s.owner != nil {
		s.files[path.Join(r.bundle, r.app.Name+".yaml")] = manifesttest.YAML(s.owner)
	}
	s.files[path.Join(r.bundle, kustFile)] = manifesttest.YAML(s.index)
	s.files[path.Join(r.app.Path, kustFile)] = manifesttest.YAML(s.definition)
	copyFiles(r.plan.Files, repository, s.files)
}

func (r *identityRun) compareSelection(s *identitySite, kind string, full, named *CLIProperty) {
	cmd := &r.command
	cmd.Format, cmd.Target, cmd.Entry, cmd.cache, cmd.Scope = yamlFormat, allTarget, s.full, r.root.Name, cliScope{}
	r.build(nil, kind, full)
	cmd.Target, cmd.Entry, cmd.cache = "hr", s.entry, r.app.Name
	cmd.Scope = cliScope{Name: s.name, Namespace: r.app.Name}
	for i := range 2 {
		if s.caches != nil {
			cmd.cache = s.caches[i]
		}
		if i > 0 && s.warm != nil {
			named.Work = s.warm
		}
		r.build(nil, "", named)
	}
}

func (r *identityRun) rendered(tb testing.TB, name string) *CLIProperty {
	tb.Helper()
	cm := r.chartResult(name, r.app.Name, r.app.Name)
	return &CLIProperty{Stdout: new(cliModelYAML(tb, []map[string]any{cm}))}
}

func (r *identityRun) namedIdentity(tb testing.TB, s *identitySite) {
	tb.Helper()
	r.publishSite(s)
	cmd := &r.command
	result := r.chartResult(s.name, r.app.Name, r.app.Name)
	full := &CLIProperty{Documents: []map[string]any{result}}
	if s.additional != nil {
		full.Documents = append(full.Documents, s.additional)
	}
	if s.work != nil && s.work.Accepted.Name != "" {
		alias := r.source
		alias.Namespace = s.owner.Namespace
		full.Stderr = persistenceNotice(aliasMessage([]manifest.NamedResource{alias, r.source}, "", repoToken))
	}
	if s.copied && s.entry == r.bundle {
		marker := manifesttest.ConfigMap("", r.app.Name, nil)
		full.Documents = append(full.Documents, r.root.ownedDocument(tb, marker))
	}
	success := r.rendered(tb, s.name)
	success.Work = s.work
	r.compareSelection(s, manifest.KindConfigMap, full, success)
	if s.project != "" {
		cmd.Entry, cmd.cache = s.project, r.root.Name
		r.build(nil, "", success)
		cmd.Scope.Name, cmd.cache = "", r.peer.Name
		for range 2 {
			r.build(nil, "", success)
		}
	}
	if s.extra.Name != "" {
		kind := manifest.KindHelmRelease
		var doc map[string]any
		if s.copied {
			hr := r.input(r.app.Name)
			hr.Namespace = r.app.Name
			doc = s.extra.ownedDocument(tb, hr)
		} else {
			kind = ""
			doc = s.additional
		}
		cmd.cache = r.peer.Name
		for range 2 {
			r.build(&s.extra, kind, &CLIProperty{Documents: []map[string]any{doc}})
		}
	}
	if s.sibling != "" || s.absent {
		cmd.cache = s.name
		cmd.Scope = cliScope{Name: s.sibling, Namespace: r.app.Name}
		if s.absent {
			cmd.Scope = cliScope{Name: s.name, Namespace: r.peer.Name}
		}
		miss := selectionMiss(manifest.KindHelmRelease, cmd.Scope.Name, false)
		for range 2 {
			r.build(nil, "", miss)
		}
	}
}

func (r *identityRun) ownerSite(s *identitySite, mode uint64) {
	const (
		local = iota
		foreign
		componentNamespace
		configuration
		generated
		copyPackage
		copyParent
		transform
	)
	s.definition.Namespace = r.peer.Name
	s.index.Resources = s.index.Resources[:1]
	switch mode {
	case local, foreign:
		s.full = r.app.Path
		s.definition.Namespace = r.app.Name
		s.owner.Spec.TargetNamespace = r.peer.Name
		if mode == local {
			s.owner.Annotations = map[string]string{filters.LocalConfigAnnotation: flagTrue}
		} else {
			source := manifesttest.GitRepository(system, r.peer.Name, "file:///"+r.source.Name)
			s.owner.Spec.SourceRef.Name = source.Name
			s.files[path.Join(r.bundle, source.Name+".yaml")] = manifesttest.YAML(source)
			s.index.Resources = append(s.index.Resources, source.Name+".yaml")
		}
	case componentNamespace, configuration:
		s.entry = r.app.Path
		s.index.Components = []string{r.root.Name}
		dir := path.Join(r.bundle, r.root.Name)
		component := types.Kustomization{APIVersion: types.ComponentVersion, Kind: types.ComponentKind}
		if mode == componentNamespace {
			s.owner.Namespace = r.peer.Name
			component.Namespace = system
			s.work = &PackageWork{Accepted: r.app.identity()}
		} else {
			file := r.root.Name + ".yaml"
			s.owner.Spec.Path = "./" + r.peer.Path
			pairs := map[string]string{cliPathKey: "./" + r.app.Path}
			s.index.Labels = []types.Label{{Pairs: pairs, IncludeSelectors: true}}
			component.Resources = []string{r.app.Name}
			nested := path.Join(dir, r.app.Name)
			s.files[path.Join(nested, kustFile)] = manifesttest.YAML(
				&types.Kustomization{Configurations: []string{file}},
			)
			fields := types.FsSlice{
				{Group: kustomizev1.GroupVersion.Group, Kind: manifest.KindKustomization, Path: "spec"},
			}
			s.files[path.Join(nested, file)] = manifesttest.YAML(map[string]types.FsSlice{"commonLabels": fields})
		}
		s.files[path.Join(dir, kustFile)] = manifesttest.YAML(component)
	case generated:
		s.index.Resources = nil
		s.index.GeneratorOptions = &types.GeneratorOptions{DisableNameSuffixHash: true}
		s.index.ConfigMapGenerator = []types.ConfigMapArgs{{Name: r.app.Name}}
		s.index.Patches = []types.Patch{recipePatch(manifest.KindConfigMap, r.app.Name,
			replaceOperation("/apiVersion", kustomizev1.GroupVersion.String()),
			replaceOperation("/kind", manifest.KindKustomization),
			fluxpatch.JSON6902{Op: patchAdd, Path: "/metadata/namespace", Value: manifesttest.JSON(system)},
			fluxpatch.JSON6902{Op: patchAdd, Path: objectSpecPath, Value: manifesttest.JSON(s.owner.Spec)},
		)}
		delete(s.files, path.Join(r.bundle, r.app.Name+".yaml"))
		s.owner = nil
	case copyPackage, copyParent:
		r.copiedSite(s, mode == copyParent)
	case transform:
		s.project = s.entry
		s.definition.Namespace = r.app.Name
		s.definition.NamePrefix = r.source.Name + "-"
		s.name = s.definition.NamePrefix + r.release.Name
		s.full = r.app.Path
		s.extra = Owner{Name: r.app.Name, Namespace: r.app.Name, Path: path.Join(r.app.Path, r.app.Name)}
		file := r.peer.Name + ".yaml"
		ks := fluxKustomization(&s.extra, r.source)
		ks.Namespace = ""
		s.files[path.Join(r.leaf, file)] = manifesttest.YAML(ks)
		s.definition.Resources = append(s.definition.Resources, path.Join(path.Base(r.leaf), file))
		s.files[path.Join(s.extra.Path, kustFile)] = manifesttest.Resources(file)
		s.files[path.Join(s.extra.Path, file)] = manifesttest.YAML(
			manifesttest.ConfigMap(r.app.Name, s.extra.Name, nil),
		)
		s.extra.Name = s.definition.NamePrefix + s.extra.Name
		s.additional = configMapModel(s.extra.identity(), r.app.Name, nil)
		s.owner = nil
	}
}

func (r *identityRun) copiedSite(s *identitySite, narrow bool) {
	s.copied = true
	s.definition.Namespace = ""
	source := artifactSource(&r.app)
	gen := artifactGenerator(source, r.source, r.app.Path+"/**")
	gen.Name = r.root.Name
	dest := r.peer.Name
	gen.Spec.OutputArtifacts[0].Copy[0].To = "@" + watcherv1.ArtifactAlias + "/" + dest + "/"
	s.extra = Owner{Name: r.app.Name, Namespace: r.app.Name, Path: dest}
	s.owner = fluxKustomization(&s.extra, source)
	s.owner.Spec.TargetNamespace = r.app.Name
	s.entry = r.root.Path
	file := gen.Name + ".yaml"
	if narrow {
		s.entry = r.bundle
		declaration := r.app.Name + ".yaml"
		s.files[path.Join(r.root.Path, kustFile)] = manifesttest.Resources(append(r.packages, declaration, file)...)
		s.files[path.Join(r.root.Path, declaration)] = manifesttest.YAML(s.owner)
		s.files[path.Join(r.root.Path, file)] = manifesttest.YAML(gen)
		s.files[path.Join(r.bundle, declaration)] = manifesttest.YAML(manifesttest.ConfigMap("", r.app.Name, nil))
		s.owner = nil
	} else {
		s.additional = r.chartResult(r.release.Name, r.peer.Name, r.peer.Name)
		s.index.Resources = append(s.index.Resources, r.peer.Name+".yaml", file)
		s.files[path.Join(r.bundle, file)] = manifesttest.YAML(gen)
	}
}
