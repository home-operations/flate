package fluxgen

import (
	"fmt"
	"path"
	"slices"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	"github.com/go-git/go-git/v6/plumbing"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	removedImport = iota
	boundComponent
	boundRoot
	boundUnread
	syncDefault
	syncCustom
	syncFanout
	syncMetadata
	syncImage
	crossMetadata
	crossImage
	directApplication
	instanceApplication
	aggregateFeedback
	nestedParent
	autoSync
	packagedSync
	unlistedSync
	layeredSync
	componentSync
	directChain
	narrowChain
	namedChain
	restoreChain
	registryChain
	referencedChain
	inlineChain
	filteredChain
	// EntryReadLayouts covers entry removal, sibling component reads, and generated sync sources.
	EntryReadLayouts
)

// GenerateEntryReads tests bootstrap ownership after an imported or generated package changes.
func GenerateEntryReads(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	r := newReleaseRun(seed)
	r.command.Target = allTarget
	mode := seed % EntryReadLayouts
	switch mode {
	case autoSync, packagedSync, unlistedSync, layeredSync, componentSync:
		r.installedEntry(tb, mode)
	case directChain, narrowChain, namedChain, restoreChain:
		r.localChain(tb, mode)
	case registryChain, referencedChain, inlineChain, filteredChain:
		r.remoteChain(tb, mode)
	case aggregateFeedback:
		r.aggregateFeedback(tb)
	case nestedParent:
		r.nestedParent(tb)
	case directApplication, instanceApplication:
		r.movingApplication(tb, mode == instanceApplication)
	case removedImport:
		r.removeImport(tb)
	default:
		r.syncReaders(tb, mode)
	}
	r.plan.Schema.Source.Choices = manifesttest.JSON([]any{r.id(), r.peer, r.source, mode}).Raw
	return r.plan, r.want
}

func (r *releaseRun) syncRoot() Owner {
	return Owner{Name: r.source.Name, Namespace: r.source.Namespace, Path: r.command.Entry}
}

func (r *releaseRun) syncReaders(tb testing.TB, mode uint64) {
	tb.Helper()
	r.command.cache = ""
	r.source.Namespace = system
	if mode != syncCustom {
		r.source.Name = system
	}
	root := r.syncRoot()
	instance := syncInstance(r.plan, r.source, root.Path)
	installer := Owner{Name: r.value, Namespace: system, Path: r.value}
	if mode == syncDefault || mode == syncCustom {
		r.syncPackages(tb, instance, &root, &installer)
		return
	}
	installer.Path = path.Join(root.Path, system, installer.Name, installer.Name)
	instance.Spec.Cluster = &fluxopv1.Cluster{Multitenant: true}
	selector := func(name string) *fluxpatch.Selector {
		return &fluxpatch.Selector{Group: kustomizev1.GroupVersion.Group, Kind: manifest.KindKustomization, Name: name}
	}
	child := fluxpatch.Patch{
		Target: selector(r.release.Name),
		Patch: addPatch(
			"/spec/commonMetadata",
			kustomizev1.CommonMetadata{Annotations: map[string]string{providerValue: r.value}},
		),
	}
	instance.Spec.Kustomize = &fluxopv1.Kustomize{
		Patches: []fluxpatch.Patch{
			{Target: selector(root.Name), Patch: addPatch("/spec/patches", []fluxpatch.Patch{child})},
		},
	}
	release := syncInstaller(r.plan, r.source, instance, installer.Name)
	release.Namespace = system
	reader := fluxKustomization(&installer, r.source)
	var declarations []runtime.Object
	if mode >= syncFanout {
		reader.Spec.SourceRef.Kind = manifest.KindExternalArtifact
		reader.Spec.SourceRef.Name = installer.Name
		capture := path.Join(root.Path, capturePath)
		g := artifactGenerator(r.source, r.source, capture+"/**")
		g.Spec.PathPattern = "@" + r.source.Name + "/" + capture
		g.Spec.OutputArtifacts[0].Name = packageCapture
		declarations = []runtime.Object{reader, g}
		if mode > syncFanout {
			g.Spec.OutputArtifacts[0].Namespace = tenantCapture
			prerequisite := r.syncImages(tb, &root, &installer, mode)
			reader.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: prerequisite.Name}}
			declarations = append(declarations, prerequisite, &corev1.Namespace{Name: system})
		}
	} else {
		git := gitRepository(r.source, instance.Spec.Sync.URL, &sourcev1.GitRepositoryRef{Name: instance.Spec.Sync.Ref})
		source := syncDeclaration(git)
		declarations = []runtime.Object{reader, &unstructured.Unstructured{Object: source}}
	}
	file := installer.Name + ".yaml"
	dir := path.Join(root.Path, system)
	copyFiles(r.plan.Files, repository, map[string]string{
		path.Join(installer.Path, file):     manifesttest.YAML(release),
		path.Join(installer.Path, kustFile): manifesttest.Resources(file),
		path.Join(dir, file):                manifesttest.Manifests(declarations...),
		path.Join(dir, kustFile):            manifesttest.Resources(file),
	})
	if mode >= syncFanout {
		if mode == syncFanout {
			r.syncCharts(&root, &installer)
		}
		return
	}
	r.syncComponent(tb, mode)
}

func syncChange(field, identity, before, after string) string {
	if identity != "" {
		field += "  (" + identity + ")"
	}
	return fmt.Sprintf("%s\n  ± value change\n    - %s\n    + %s\n\n", field, before, after)
}

func (r *releaseRun) syncComponent(tb testing.TB, mode uint64) {
	tb.Helper()
	id := r.id()
	entry := path.Join(r.command.Entry, id.Namespace)
	component := r.peer.Path
	app := nativeKustomization(nil)
	app.Components = []string{relativeTo(tb, entry, component)}
	change := r.componentEdit(map[string]string{path.Join(entry, kustFile): manifesttest.YAML(app)}, mode)
	delta := "\n" + change(id.Name)
	var work *PackageWork
	if mode == boundUnread {
		delta = ""
		work = pairedWork(manifest.WorkHelm, manifest.WorkKustomize)
		work.TotalBuilds = new(0)
	}
	if mode == boundRoot {
		r.command.Entry = "."
	}

	route := comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}
	r.invoke(r.command.diff(route, ""), &CLIProperty{Stdout: &delta, Work: work})
	r.command.Scope.Namespace = system
	r.invoke(r.command.diff(route, ""), &CLIProperty{Stdout: &delta}).ProbeNamespaceIndependent = true
}

func (r *releaseRun) componentEdit(files map[string]string, mode uint64) func(string) string {
	id := r.id()
	component := r.peer.Path
	file := id.Name + ".yaml"
	imported := nativeKustomization([]string{file})
	imported.TypeMeta = types.TypeMeta{APIVersion: types.ComponentVersion, Kind: types.ComponentKind}
	before, after := r.value+".invalid", id.Name+".invalid"
	obj := &corev1.Service{
		Name: id.Name,
		Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeExternalName, ExternalName: before},
	}
	edit := path.Join(component, file)
	other := path.Join(r.source.Name, file)
	files[path.Join(component, kustFile)] = manifesttest.YAML(imported)
	files[edit] = manifesttest.YAML(obj)
	if mode != componentSync {
		files[other] = files[edit]
	}
	if mode == boundUnread {
		edit = other
	}
	copyFiles(r.plan.Files, repository, files)
	obj.Spec.ExternalName = after
	r.edit(edit, manifesttest.YAML(obj))
	return func(name string) string {
		identity := ""
		if name != "" {
			identity = corev1.SchemeGroupVersion.String() + "/Service/" + name
		}
		return syncChange("spec.externalName", identity, before, after)
	}
}

func (r *releaseRun) syncCharts(root, installer *Owner) {
	id := r.id()
	r.command.Entry = "."
	chart := r.release.Spec.Chart.Spec.Chart
	r.chart.Templates[0].Data = []byte(
		manifesttest.YAML(
			manifesttest.ConfigMap(
				id.Namespace,
				"{{ .Release.Name }}",
				map[string]string{providerValue: valueExpression},
			),
		),
	)
	ns := &corev1.Namespace{Name: r.value}
	files := make(map[string]string)
	for _, dir := range []string{path.Join(root.Path, ns.Name), path.Join(ns.Name, root.Path)} {
		files[path.Join(dir, kustFile)] = manifesttest.Resources(ns.Name + ".yaml")
		files[path.Join(dir, ns.Name+".yaml")] = manifesttest.YAML(ns)
	}
	writeChart(files, chart, r.chart)
	tenant := path.Join(root.Path, id.Namespace)
	names := []string{id.Name, r.peer.Name}
	resources := make([]string, 0, len(names))
	var edit, body string
	for _, name := range names {
		app := Owner{Name: name, Namespace: id.Namespace, Path: path.Join(tenant, name, installer.Name)}
		ref := artifactSource(&app)
		ref.Namespace = system
		declaration := path.Join(name, name+".yaml")
		resources = append(resources, declaration)
		files[path.Join(tenant, declaration)] = manifesttest.YAML(fluxKustomization(&app, ref))
		hr := testutil.HelmRelease(name, id.Namespace, chart, r.source)
		hr.Spec.ReleaseName = name
		hr.Spec.Values = manifesttest.JSON(map[string]string{providerValue: r.value})
		files[path.Join(app.Path, kustFile)] = manifesttest.Resources(name + ".yaml")
		file := path.Join(app.Path, name+".yaml")
		files[file] = manifesttest.YAML(hr)
		if name == id.Name {
			hr.Spec.Values = manifesttest.JSON(map[string]string{providerValue: id.Name})
			edit, body = file, manifesttest.YAML(hr)
		}
	}
	files[path.Join(tenant, kustFile)] = manifesttest.Resources(resources...)
	copyFiles(r.plan.Files, repository, files)
	r.edit(edit, body)
	work := pairedWork(manifest.WorkKustomize, manifest.WorkHelm)
	work.Bootstrap = installer.identity()
	const bootstrapAndTwoPairedBuilds = 5
	work.TotalBuilds = new(bootstrapAndTwoPairedBuilds)
	work.paired(manifest.WorkKustomize, root.identity(), 1)
	work.paired(manifest.WorkKustomize, testutil.KustomizationID(id.Namespace, id.Name), 1)
	work.paired(manifest.WorkHelm, id, 1)
	delta := "\n" + syncChange(
		"spec.values."+providerValue,
		helmv2.GroupVersion.String()+"/"+id.Kind+"/"+id.NamespacedName(),
		r.value,
		id.Name,
	)
	delta += syncChange(
		"data."+providerValue,
		corev1.SchemeGroupVersion.String()+"/"+manifest.KindConfigMap+"/"+id.NamespacedName(),
		r.value,
		id.Name,
	)
	route := comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}
	inv := r.invoke(r.command.diff(route, ""), &CLIProperty{Stdout: &delta, Work: work})
	inv.Argv = append(inv.Argv, "--allow-missing-kinds", manifest.KindSecret)
}

func (r *releaseRun) syncPackages(tb testing.TB, instance *fluxopv1.FluxInstance, root, installer *Owner) {
	tb.Helper()
	id := r.id()
	release := syncInstaller(r.plan, r.source, instance, installer.Name)
	release.Namespace = system
	producer := artifactGenerator(r.source, r.source)
	producer.Spec.OutputArtifacts = nil
	names := []string{id.Name, r.peer.Name}
	declarations := slices.Grow([]runtime.Object{producer, fluxKustomization(installer, r.source)}, len(names))
	edit := path.Join(r.peer.Path, id.Name, id.Name+".yaml")
	docs := make([]map[string]any, 0, len(names))
	files := make(map[string]string)
	for _, name := range names {
		app := Owner{Name: name, Namespace: system}
		src := artifactSource(&app)
		owner := fluxKustomization(&app, src)
		owner.Spec.TargetNamespace = id.Namespace
		declarations = append(declarations, owner)
		dir := path.Join(r.peer.Path, name)
		production := watcherv1.OutputArtifact{
			Name: name,
			Copy: []watcherv1.CopyOperation{
				{From: "@" + r.source.Name + "/" + dir + "/**", To: "@" + watcherv1.ArtifactAlias + "/"},
			},
		}
		producer.Spec.OutputArtifacts = append(producer.Spec.OutputArtifacts, production)
		cm := manifesttest.ConfigMap("", name, map[string]string{providerValue: r.value})
		file := path.Join(dir, name+".yaml")
		files[file] = manifesttest.YAML(cm)
		files[path.Join(dir, kustFile)] = manifesttest.Resources(name + ".yaml")

		cm.Namespace = id.Namespace
		docs = append(docs, app.ownedDocument(tb, cm))
	}
	files[path.Join(installer.Path, kustFile)] = manifesttest.Resources(installer.Name + ".yaml")
	files[path.Join(installer.Path, installer.Name+".yaml")] = manifesttest.YAML(release)
	files[path.Join(root.Path, root.Name+".yaml")] = manifesttest.Manifests(declarations...)
	copyFiles(r.plan.Files, repository, files)
	r.build(nil, manifest.KindConfigMap, &CLIProperty{Documents: docs})
	docs = append(docs, root.ownedDocuments(tb, declarations...)...)
	for _, out := range producer.Spec.OutputArtifacts {
		ref := artifactSource(&Owner{Name: out.Name, Namespace: system})
		docs = append(docs, publishedArtifact(producer, ref, nil, nil))
	}
	git, sync := syncResources(instance, root, r.source)
	instance.Labels = ownerLabels(testutil.HelmReleaseID(system, installer.Name))
	docs = append(
		docs,
		installer.ownedDocument(tb, release),
		modeledObject(instance),
		syncDeclaration(git),
		syncDeclaration(sync),
	)
	r.build(nil, "", &CLIProperty{Documents: docs})
	r.edit(edit, manifesttest.YAML(manifesttest.ConfigMap("", id.Name, map[string]string{providerValue: id.Name})))
	delta := "\n" + syncChange(
		"data."+providerValue,
		corev1.SchemeGroupVersion.String()+"/"+manifest.KindConfigMap+"/"+id.NamespacedName(),
		r.value,
		id.Name,
	)
	route := comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}
	r.invoke(r.command.diff(route, ""), &CLIProperty{Stdout: &delta})
}

func syncResources(
	instance *fluxopv1.FluxInstance,
	root *Owner,
	source manifest.NamedResource,
) (*sourcev1.GitRepository, *kustomizev1.Kustomization) {
	spec := instance.Spec.Sync
	git := gitRepository(source, spec.URL, &sourcev1.GitRepositoryRef{Name: spec.Ref})
	sync := fluxKustomization(root, source)
	sync.Spec.SourceRef.Namespace = ""
	sync.Spec.Path = spec.Path
	const syncInterval = 10 * time.Minute
	sync.Spec.Interval.Duration = syncInterval
	return git, sync
}

// FluxInstance emits declarations without the API types' empty status objects.
func syncDeclaration(resource runtime.Object) map[string]any {
	doc := modeledObject(resource)
	delete(doc, "status")
	return doc
}

func (r *releaseRun) syncImages(tb testing.TB, root, installer *Owner, mode uint64) *kustomizev1.Kustomization {
	tb.Helper()
	r.command.Format = jsonFormat
	id := r.id()
	chart := r.release.Spec.Chart.Spec.Chart
	app := deployment(r.peer.Workload, id.Namespace, r.value)
	app.Name = "{{ .Release.Name }}"
	app.Spec.Template.Spec.Containers[0].Image = valueExpression
	r.chart.Templates[0].Data = []byte(manifesttest.YAML(app))
	files := make(map[string]string)
	writeChart(files, chart, r.chart)
	tenant := path.Join(root.Path, id.Namespace)
	file := id.Name + ".yaml"
	reader := Owner{Name: id.Name, Namespace: id.Namespace, Path: path.Join(tenant, id.Name, installer.Name)}
	peer := Owner{Name: r.peer.Name, Namespace: id.Namespace, Path: path.Join(tenant, r.peer.Name, installer.Name)}
	pre := Owner{Name: r.peer.Name, Namespace: system, Path: path.Join(path.Dir(installer.Path), r.peer.Name)}
	declaration := fluxKustomization(&reader, artifactSource(&reader))
	owners := []manifest.NamedResource{installer.identity(), peer.identity(), reader.identity(), pre.identity()}
	documents := []runtime.Object{
		&corev1.Namespace{Name: id.Namespace},
		declaration,
		fluxKustomization(&peer, artifactSource(&peer)),
	}
	scope := nativeKustomization([]string{file})
	secret := ""
	if mode >= crossMetadata {
		scope.Patches = []types.Patch{labelPatch(watcherv1.NamespaceKind, id.Namespace, r.value, id.Name)}
		declaration.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: pre.Name, Namespace: pre.Namespace}}
	} else {
		secret = id.Name + "-" + r.value
		producer := Owner{Name: secret, Namespace: id.Namespace, Path: path.Join(tenant, id.Name, secret)}
		files[path.Join(producer.Path, file)] = manifesttest.YAML(
			manifesttest.ExternalSecret(id.Namespace, secret, secret),
		)
		files[path.Join(producer.Path, kustFile)] = manifesttest.Resources(file)
		declaration.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: producer.Name}}
		declaration.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindSecret, secret)
		documents = append(documents, fluxKustomization(&producer, artifactSource(&reader)))
		owners = append(owners, producer.identity())
	}
	files[path.Join(tenant, file)] = manifesttest.Manifests(documents...)
	files[path.Join(tenant, kustFile)] = manifesttest.YAML(scope)
	files[path.Join(root.Path, kustFile)] = manifesttest.Resources(system, id.Namespace)
	files[path.Join(pre.Path, file)] = manifesttest.YAML(manifesttest.ConfigMap(system, pre.Name, nil))
	files[path.Join(pre.Path, kustFile)] = manifesttest.Resources(file)
	images := r.imageChart(files, []*Owner{&reader, &peer}, mode)
	r.imageSnapshots(tb, owners, images, secret)
	return fluxKustomization(&pre, artifactSource(installer))
}

func (r *releaseRun) imageChart(files map[string]string, owners []*Owner, mode uint64) []string {
	id := r.id()
	chart := r.release.Spec.Chart.Spec.Chart
	file := id.Name + ".yaml"
	images := []string{r.peer.Workload.Image + "-" + id.Name, r.peer.Workload.Image}
	before := images[0]
	edit := map[string]string{}
	for i, owner := range owners {
		release := testutil.HelmRelease(owner.Name, id.Namespace, chart, r.source)
		release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: images[i]})
		if i == 0 && mode < crossMetadata {
			release.Annotations = map[string]string{providerValue: "${" + substitutionKey + "}"}
		}
		files[path.Join(owner.Path, kustFile)] = manifesttest.Resources(file)
		location := path.Join(owner.Path, file)
		files[location] = manifesttest.YAML(release)
		if i == 0 {
			if mode == syncImage || mode == crossImage {
				images[0] = r.peer.Workload.Image + "-" + r.value
				release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: images[0]})
			} else {
				release.Spec.Interval.Duration += time.Minute
			}
			edit[location] = manifesttest.YAML(release)
		}
	}
	copyFiles(r.plan.Files, repository, files)
	r.plan.Schema.Overlays = append(r.plan.Schema.Overlays, writeOverlay(r.plan.Files, headCommit, nil, edit))
	r.plan.Schema.Commits = append(r.plan.Schema.Commits, syncCommit(headCommit, baseCommit, headCommit, 1))
	return []string{before, images[0], images[1]}
}

func (r *releaseRun) imageSnapshots(
	tb testing.TB,

	owners []manifest.NamedResource,
	images []string,
	secret string,
) {
	tb.Helper()
	root := r.syncRoot()
	id := r.id()
	conflicts := append(
		slices.Clone(owners),
		manifest.NamedResource{
			Group:     watcherv1.GroupVersion.Group,
			Kind:      manifest.KindArtifactGenerator,
			Namespace: system,
			Name:      r.source.Name,
		},
	)
	for _, ns := range []string{system, id.Namespace} {
		conflicts = append(conflicts, manifest.DocIdentity(modeledObject(&corev1.Namespace{Name: ns})))
	}
	slices.SortFunc(conflicts, manifest.NamedResource.Compare)
	warnings := make([]string, 0, len(conflicts)+1)
	for _, res := range conflicts {
		warnings = append(warnings, entryConflict(root.identity(), root.Path, "", res))
	}
	both := ""
	if secret != "" {
		warnings = append(warnings, substituteWarning(manifest.KindSecret, secret, ""))
		both = warningNotice(
			substituteWarning(manifest.KindSecret, secret, "orig snapshot: "),
			substituteWarning(manifest.KindSecret, secret, "current snapshot: "),
		)
	}
	full := warningNotice(warnings...)
	owners = append(
		owners,
		root.identity(),
		id,
		testutil.HelmReleaseID(id.Namespace, r.peer.Name),
		testutil.HelmReleaseID(system, owners[0].Name),
	)
	scenario := &r.plan.Schema.Case
	for side, commit := range []string{baseCommit, headCommit} {
		if side == 1 {
			scenario.Steps = append(
				scenario.Steps,
				testfixture.Step{ID: headCommit, Edit: &testfixture.Operation{Commit: commit}},
			)
		}
		r.command.Target = allTarget
		r.invoke(r.command.step(testVerb, cliScope{}), &CLIProperty{Stdout: passedTests(owners...), Stderr: full})
		r.command.Target = imagesTarget
		inventory := []string{images[side], images[2]}
		slices.Sort(inventory)
		r.invoke(r.command.get(), &CLIProperty{Stdout: jsonOutput(tb, inventory), Stderr: full})
	}
	for i, base := range []string{baseCommit, headCommit} {
		delta := []string{}
		if images[0] != images[1] {
			delta = append(delta, images[1-i])
		} else if i == 1 {
			return
		}
		if i == 1 {
			scenario.Steps = append(
				scenario.Steps,
				testfixture.Step{ID: baseCommit, Edit: &testfixture.Operation{Commit: baseCommit}},
			)
		}
		comparison := comparisonInput{flag: baseFlag + "=@@commit:" + base + "@@"}
		r.invoke(r.command.diff(comparison, jsonFormat), &CLIProperty{Stdout: jsonOutput(tb, delta), Stderr: both})
	}
}
