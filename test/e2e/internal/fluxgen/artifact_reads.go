package fluxgen

import (
	"path"
	"slices"
	"strings"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	"github.com/go-git/go-git/v6/plumbing"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	fanoutApp = iota
	fanoutChart
	fanoutExcluded
	artifactComponent
	artifactImport
	artifactUnread
	outsideArtifact
	implicitComponent
	implicitUnread
	selectedParent
	selectedChild
	// ReadLayouts varies which file changes and which producer can observe it.
	ReadLayouts
)

func pairedWork(phases ...manifest.WorkPhase) *PackageWork {
	work := &PackageWork{Attempts: make(map[manifest.WorkPhase]map[manifest.NamedResource][2]uint64)}
	for _, phase := range phases {
		work.Attempts[phase] = make(map[manifest.NamedResource][2]uint64)
	}
	return work
}

func (w *PackageWork) paired(phase manifest.WorkPhase, id manifest.NamedResource, n uint64) {
	w.Attempts[phase][id] = [2]uint64{n, n}
}

// GenerateArtifactReads compares the edited source file to concrete consumers in both snapshots.
func GenerateArtifactReads(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	r := newReleaseRun(seed)
	mode := seed % ReadLayouts
	r.command.Target = allTarget
	switch mode {
	case fanoutApp, fanoutChart, fanoutExcluded:
		r.fanout(tb, mode)
	case implicitComponent, implicitUnread:
		r.implicitReader(tb, mode)
	case selectedParent, selectedChild:
		r.setReader(tb, mode)
	default:
		r.importedReader(tb, mode)
	}
	r.plan.Schema.Source.Choices = manifesttest.JSON([]any{r.id(), r.peer, r.source, mode}).Raw
	return r.plan, r.want
}

func (r *releaseRun) changedReaders(delta string, work *PackageWork, warnings ...string) *testfixture.Invocation {
	route := comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}
	want := &CLIProperty{Stdout: &delta, Work: work}
	if len(warnings) > 0 {
		want.Stderr = persistenceNotice(warnings...)
	}
	inv := r.invoke(r.command.diff(route, diffVerb), want)
	inv.ProbeNamespaceIndependent = r.command.Scope.Namespace != ""
	return inv
}

func (r *releaseRun) fanoutSource(count uint64) (*watcherv1.ArtifactGenerator, *PackageWork) {
	chart := r.release.Spec.Chart.Spec.Chart
	capture := path.Join(r.source.Name, tenantCapture)
	producer := artifactGenerator(artifactSource(&r.peer), r.source, capture+"/**", chart+"/**")
	producer.Spec.PathPattern = "@" + r.source.Name + "/" + capture
	out := &producer.Spec.OutputArtifacts[0]
	out.Name = tenantCapture
	out.Copy[0].To = "@" + watcherv1.ArtifactAlias + "/" + r.release.Name + "/"
	out.Copy[0].Exclude = []string{r.release.Name + ".txt"}
	out.Copy[1].To = out.Copy[0].To + r.chart.Name() + "/"
	actor := manifest.DocIdentity(modeledObject(producer))
	work := pairedWork(
		manifest.WorkHelm,
		manifest.WorkKustomize,
		manifest.WorkEvaluation,
		manifest.WorkAcquisition,
		manifest.WorkCache,
	)
	for _, phase := range []manifest.WorkPhase{manifest.WorkEvaluation, manifest.WorkAcquisition, manifest.WorkCache} {
		work.paired(phase, actor, count)
	}
	work.CacheKind = actor.Kind
	return producer, work
}

func (r *releaseRun) fanout(tb testing.TB, mode uint64) {
	tb.Helper()
	id := r.id()
	owners := []Owner{r.peer, {Name: id.Name}, {Name: r.source.Name}}
	producer, work := r.fanoutSource(uint64(len(owners)))
	chart := r.release.Spec.Chart.Spec.Chart
	directory := r.source.Name
	ignored, mounted := producer.Spec.OutputArtifacts[0].Copy[0].Exclude[0], id.Name
	config := manifesttest.ConfigMap(
		id.Namespace,
		"{{ .Release.Name }}",
		map[string]string{providerValue: valueExpression, directory: r.value},
	)
	r.chart.Templates[0].Data = []byte(manifesttest.YAML(config))
	files := map[string]string{path.Join(r.command.Entry, id.Namespace+".yaml"): manifesttest.YAML(producer)}
	writeChart(files, chart, r.chart)
	slices.SortFunc(owners, func(a, b Owner) int { return strings.Compare(a.Name, b.Name) })
	var deltas []string
	edit := path.Join(chart, r.chart.Templates[0].Name)
	config.Data[directory] = id.Name
	body := manifesttest.YAML(config)
	for i, owner := range owners {
		owner.Namespace, owner.Path = id.Namespace, mounted
		file := owner.Name + ".yaml"
		files[path.Join(r.command.Entry, file)] = manifesttest.YAML(fluxKustomization(&owner, artifactSource(&owner)))
		root := path.Join(directory, owner.Name)
		hr := testutil.HelmRelease(owner.Name, id.Namespace, chart, r.source)
		hr.Spec.Values = manifesttest.JSON(map[string]string{providerValue: r.value})
		hr.Spec.ReleaseName = owner.Name
		files[path.Join(root, kustFile)] = manifesttest.Resources(file)
		files[path.Join(root, file)] = manifesttest.YAML(hr)
		files[path.Join(root, ignored)] = r.value
		if mode == fanoutExcluded {
			edit, body = path.Join(root, ignored), id.Name
			continue
		}
		if mode == fanoutApp && i != 0 {
			continue
		}
		child := testutil.HelmReleaseID(id.Namespace, owner.Name)
		work.paired(manifest.WorkHelm, child, 1)
		work.paired(manifest.WorkKustomize, owner.identity(), 1)
		data := map[string]string{providerValue: r.value, directory: r.value}
		before := configMapModel(child, owner.Name, data)
		data[directory] = id.Name
		if mode == fanoutApp {
			data[directory], data[providerValue] = r.value, id.Name
		}
		deltas = append(deltas, testutil.UnifiedResource(tb, "", before, configMapModel(child, owner.Name, data)))
		if mode == fanoutApp {
			prev := owner.ownedDocument(tb, hr)
			hr.Spec.Values = manifesttest.JSON(map[string]string{providerValue: id.Name})
			edit, body = path.Join(root, file), manifesttest.YAML(hr)
			deltas = append(deltas, testutil.UnifiedResource(tb, mounted, prev, owner.ownedDocument(tb, hr)))
		}
	}
	copyFiles(r.plan.Files, repository, files)
	r.edit(edit, body)
	r.changedReaders(strings.Join(deltas, "\n"), work)
}

func (r *releaseRun) setReader(tb testing.TB, mode uint64) {
	tb.Helper()
	id, parent := r.id(), r.peer
	parent.Namespace = r.source.Namespace
	child := Owner{Name: id.Name, Namespace: r.source.Name, Path: path.Join(parent.Path, id.Name)}
	selected := fluxKustomization(&child, r.source)
	set := operatorSetObject(r.source.Name, id.Namespace)
	work := pairedWork(manifest.WorkKustomize, manifest.WorkEvaluation)
	work.paired(manifest.WorkKustomize, child.identity(), 1)
	work.paired(manifest.WorkEvaluation, manifest.DocIdentity(modeledObject(set)), 1)
	files := make(map[string]string)
	if mode == selectedParent {
		root := fluxKustomization(&parent, r.source)
		root.Spec.Path = "./" + path.Join(path.Dir(parent.Path), tenantVar)
		set.Spec.Inputs = []fluxopv1.ResourceSetInput{tenantInput(parent.Name, id.Name)}
		set.Spec.Resources = setTemplates(root)
		work.paired(manifest.WorkKustomize, parent.identity(), 1)
		other := child
		other.Name, other.Path = parent.Name, path.Join(parent.Path, parent.Name)
		filename := id.Name + ".yaml"
		files[path.Join(parent.Path, kustFile)] = manifesttest.Resources(filename)
		files[path.Join(parent.Path, filename)] = manifesttest.Manifests(selected, fluxKustomization(&other, r.source))
		files[path.Join(other.Path, filename)] = manifesttest.YAML(
			manifesttest.ConfigMap(other.Namespace, other.Name, nil),
		)
		otherSet := operatorSetObject(parent.Name, id.Namespace)
		otherSet.Spec.InputsFrom = []fluxopv1.InputProviderReference{namedProvider(parent.Name)}
		otherSet.Spec.ResourcesTemplate = manifesttest.YAML(
			manifesttest.ExternalSecret(id.Namespace, parent.Name, inputValue),
		)
		provider := staticProvider(
			parent.Name,
			id.Namespace,
			manifesttest.SetInput(map[string]any{providerValue: r.value}),
		)
		files[path.Join(r.command.Entry, filename)] = manifesttest.Manifests(set, otherSet, provider)
	} else {
		provider := staticProvider(
			parent.Name,
			id.Namespace,
			manifesttest.SetInput(map[string]any{providerValue: true}),
		)
		set.Spec.InputsFrom = []fluxopv1.InputProviderReference{namedProvider(provider.Name)}
		set.Spec.ResourcesTemplate = "<< if inputs.value >>\n" + manifesttest.YAML(
			selected,
		) + "<< else >>\n" + manifesttest.YAML(
			manifesttest.ConfigMap(child.Namespace, child.Name, nil),
		) + "<< end >>\n"
		files[path.Join(r.command.Entry, id.Name+".yaml")] = manifesttest.Manifests(set, provider)
	}
	cm := manifesttest.ConfigMap(child.Namespace, id.Name, map[string]string{providerValue: r.value})
	file := path.Join(child.Path, id.Name+".yaml")
	files[file] = manifesttest.YAML(cm)
	copyFiles(r.plan.Files, repository, files)
	before := child.ownedDocument(tb, cm)
	cm.Data[providerValue] = parent.Name
	r.edit(file, manifesttest.YAML(cm))
	r.changedReaders(testutil.UnifiedResource(tb, child.Path, before, child.ownedDocument(tb, cm)), work)
}

func (r *releaseRun) implicitReader(tb testing.TB, mode uint64) {
	tb.Helper()
	id, entry := r.id(), r.command.Entry
	root, shared := path.Join(entry, id.Namespace), r.peer.Name
	file := id.Name + ".yaml"
	pkg := nativeKustomization(nil)
	pkg.Components = []string{relativeTo(tb, root, shared)}
	imported := nativeKustomization([]string{file})
	imported.TypeMeta = types.TypeMeta{APIVersion: types.ComponentVersion, Kind: types.ComponentKind}
	cm := manifesttest.ConfigMap("", shared, map[string]string{providerValue: r.value})
	files := map[string]string{
		path.Join(root, kustFile):   manifesttest.YAML(pkg),
		path.Join(shared, kustFile): manifesttest.YAML(imported),
		path.Join(shared, file):     manifesttest.YAML(cm),
	}
	edit := path.Join(shared, file)
	work := pairedWork(manifest.WorkKustomize, manifest.WorkHelm)
	delta := ""
	if mode == implicitComponent {
		work.paired(manifest.WorkKustomize, manifest.NamedResource{}, 1)
		before := modeledObject(cm)
		cm.Data[providerValue] = id.Name
		delta = testutil.UnifiedResource(tb, entry, before, modeledObject(cm))
	} else {
		edit = path.Join(r.source.Name, file)
		files[edit] = manifesttest.YAML(cm)
		cm.Data[providerValue] = id.Name
	}
	copyFiles(r.plan.Files, repository, files)
	r.edit(edit, manifesttest.YAML(cm))
	warnings := emptyScanWarnings()
	r.changedReaders(delta, work, warnings...)
	r.command.Scope.Namespace = metav1.NamespaceDefault
	r.changedReaders(delta, nil, warnings...)
}

func (r *releaseRun) importedReader(tb testing.TB, mode uint64) {
	tb.Helper()
	id, peer := r.id(), r.peer
	entry, shared := r.command.Entry, peer.Name
	owner := Owner{Name: id.Name, Namespace: id.Namespace, Path: id.Name}
	source := artifactSource(&owner)
	producer := artifactGenerator(source, r.source, owner.Path+"/**", shared+"/**")
	reader := fluxKustomization(&owner, source)
	file := r.source.Name + ".yaml"
	edit := path.Join(shared, file)
	value := manifesttest.ConfigMap(id.Namespace, shared, map[string]string{providerValue: r.value})
	imported := nativeKustomization([]string{file})
	files := map[string]string{edit: manifesttest.YAML(value)}
	updated := value.DeepCopy()
	updated.Data[providerValue] = id.Name
	work := pairedWork(manifest.WorkKustomize, manifest.WorkHelm)
	if mode == artifactComponent {
		reader.Spec.Components = []string{path.Join("..", shared)}
		imported.TypeMeta = types.TypeMeta{APIVersion: types.ComponentVersion, Kind: types.ComponentKind}
		files[path.Join(entry, file)] = manifesttest.Manifests(producer, reader)
		files[path.Join(owner.Path, kustFile)] = manifesttest.Resources()
		files[path.Join(shared, kustFile)] = manifesttest.YAML(imported)
		copyFiles(r.plan.Files, repository, files)
		r.edit(edit, manifesttest.YAML(updated))
		value.Annotations = componentOrigin(tb, path.Join("..", shared, file))
		updated.Annotations = value.Annotations
		work.paired(manifest.WorkKustomize, owner.identity(), 1)
		r.changedReaders(
			testutil.UnifiedResource(tb, owner.Path, owner.ownedDocument(tb, value), owner.ownedDocument(tb, updated)),
			work,
		)
		return
	}
	parent := Owner{Name: r.source.Name, Namespace: r.source.Namespace, Path: entry}
	sync := fluxKustomization(&parent, r.source)
	peer.Path = owner.Path
	second := fluxKustomization(&peer, source)
	second.Spec.NameSuffix = "-" + peer.Name
	producer.Spec.OutputArtifacts[0].OriginRevision = "@" + r.source.Name
	files[path.Join(entry, file)] = manifesttest.Manifests(localGitRepository(r.source), sync, producer, reader, second)
	files[path.Join(entry, kustFile)] = manifesttest.Resources(file)
	files[path.Join(owner.Path, kustFile)] = manifesttest.Resources(file, path.Join("..", shared))
	files[path.Join(owner.Path, file)] = manifesttest.YAML(manifesttest.ConfigMap(id.Namespace, owner.Name, nil))
	files[path.Join(shared, kustFile)] = manifesttest.YAML(imported)
	if mode != outsideArtifact {
		work.paired(manifest.WorkKustomize, parent.identity(), 1)
	}
	r.sharedImport(files, mode, updated, work)
}

func (r *releaseRun) sharedImport(files map[string]string, mode uint64, updated *corev1.ConfigMap, work *PackageWork) {
	id := r.id()
	shared := r.peer.Name
	edit := path.Join(shared, r.source.Name+".yaml")
	body := manifesttest.YAML(updated)
	var changes strings.Builder
	if mode == artifactImport {
		changes.WriteString("\n")
		names := []string{id.Name, shared}
		slices.Sort(names)
		for _, name := range names {
			work.paired(manifest.WorkKustomize, testutil.KustomizationID(id.Namespace, name), 1)
			resource := shared
			if name == shared {
				resource += "-" + name
			}
			changes.WriteString(syncChange(
				"data."+providerValue,
				corev1.SchemeGroupVersion.String()+"/"+manifest.KindConfigMap+"/"+id.Namespace+"/"+resource,
				r.value,
				id.Name,
			))
		}
	} else {
		if mode == outsideArtifact {
			shared = r.source.Name
		}
		edit = path.Join(shared, id.Name+".txt")
		files[edit], body = r.value, id.Name
	}
	copyFiles(r.plan.Files, repository, files)
	r.edit(edit, body)
	delta := changes.String()
	route := comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}
	inv := r.invoke(r.command.diff(route, ""), &CLIProperty{Stdout: &delta, Work: work})
	inv.Argv = append(inv.Argv, "--allow-missing-kinds", manifest.KindSecret)
}

func (r *releaseRun) removeImport(tb testing.TB) {
	tb.Helper()
	id := r.id()
	root := Owner{Name: r.peer.Name, Namespace: r.source.Namespace, Path: r.command.Entry}
	child := Owner{Name: id.Name, Namespace: id.Name, Path: path.Join(r.peer.Path, id.Name)}
	sync := fluxKustomization(&root, r.source)
	ref := kustomizev1.SubstituteReference{Kind: manifest.KindSecret, Name: id.Name}
	sync.Spec.PostBuild = &kustomizev1.PostBuild{
		Substitute:     map[string]string{substitutionKey: r.value},
		SubstituteFrom: []kustomizev1.SubstituteReference{ref},
	}
	app := fluxKustomization(&child, r.source)
	app.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: root.Name, Namespace: root.Namespace}}
	git := localGitRepository(r.source)
	cm := manifesttest.ConfigMap(child.Namespace, child.Name, nil)
	ns := &corev1.Namespace{Name: child.Namespace}
	ext := manifesttest.ExternalSecret(root.Namespace, "${"+substitutionKey+":="+root.Name+"}-"+child.Name, "")
	file := root.Name + ".yaml"
	imported := nativeKustomization([]string{file})
	imported.Namespace = child.Namespace
	entry := path.Join(root.Path, kustFile)
	copyFiles(r.plan.Files, repository, map[string]string{
		entry:                            manifesttest.Resources(file, relativeTo(tb, root.Path, r.peer.Path)),
		path.Join(root.Path, file):       manifesttest.Manifests(git, sync),
		path.Join(r.peer.Path, kustFile): manifesttest.YAML(imported),
		path.Join(r.peer.Path, file):     manifesttest.Manifests(ns, ext, app),
		path.Join(child.Path, file):      manifesttest.YAML(cm),
	})
	ext.SetName(r.value + "-" + child.Name)
	ext.SetNamespace(child.Namespace)
	removed := append([]map[string]any{child.ownedDocument(tb, cm)}, root.ownedDocuments(tb, ext, app, ns)...)
	stable := root.ownedDocuments(tb, git, sync)
	build := func(docs []map[string]any) {
		want := &CLIProperty{Documents: docs, Stderr: persistenceNotice(substituteWarning(ref.Kind, ref.Name, ""))}
		inv := r.build(nil, "", want)
		inv.Cache.Reset = true
		inv.Argv = append(inv.Argv, "--allow-missing-kinds", ref.Kind)
	}
	build(append(slices.Clone(stable), removed...))
	r.edit(entry, manifesttest.Resources(file))
	build(stable)
	work := pairedWork(manifest.WorkKustomize, manifest.WorkHelm)
	work.paired(manifest.WorkKustomize, testutil.KustomizationID("", root.Path), 1)
	work.paired(manifest.WorkKustomize, root.identity(), 1)
	work.Attempts[manifest.WorkKustomize][child.identity()] = [2]uint64{1, 0}
	changes := make([]string, 1, len(removed))
	changes[0] = testutil.UnifiedResource(tb, child.Path, removed[0], nil)
	for _, obj := range removed[1:] {
		changes = append(changes, testutil.UnifiedResource(tb, root.Path, obj, nil))
	}
	inv := r.changedReaders(
		strings.Join(changes, "\n"),
		work,
		substituteWarning(ref.Kind, ref.Name, origSnapshot),
		substituteWarning(ref.Kind, ref.Name, currentSnapshot),
	)
	inv.Cache.Reset = true
	inv.Argv = append(inv.Argv, "--allow-missing-kinds", ref.Kind)
}
