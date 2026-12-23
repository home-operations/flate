package discovery

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestPlan_IndirectAnchorReplay(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		provider store.SourceProvider
		anchors  []bootstrapAnchor
	}{
		{
			name:     "checkout",
			provider: store.ProviderAlias,
			anchors: []bootstrapAnchor{
				{target: "entry", source: (&manifest.GitRepository{Name: "content", Namespace: "apps"}).Named()},
				{target: "outside"},
			},
		},
		{name: "unavailable seed target", provider: store.ProviderAbsent},
		{name: "fetched seed target", provider: store.ProviderFetch, anchors: []bootstrapAnchor{{target: "outside"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p, result := indirectAnchorReplay(t, tc.provider)
			d := p.session
			st := d.cfg.Store
			bootstrap := st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent)
			assert.NoError(t, p.start(t.Context(), &result))
			err := p.reach(t.Context(), &result)
			if errors.Is(err, errPendingSources) {
				assert.NoError(t, constructTestSources(t.Context(), d))
				err = p.reach(t.Context(), &result)
			}
			assert.NoError(t, err)
			assert.Equal(t, st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent), bootstrap)
			slices.SortFunc(
				result.anchors,
				func(a, b bootstrapAnchor) int { return strings.Compare(a.target, b.target) },
			)
			assert.FatalIf(
				t,
				len(result.anchors) != len(tc.anchors),
				"anchors = %+v, want %+v",
				result.anchors,
				tc.anchors,
			)
			for i, anchor := range result.anchors {
				assert.Equal(t, anchor, tc.anchors[i])
			}
			var members []manifest.NamedResource
			for _, occurrence := range result.Occurrences {
				if !occurrence.Identity.KindInfo().IsSource() {
					members = append(members, occurrence.Identity)
				}
			}
			slices.SortFunc(members, manifest.NamedResource.Compare)
			assert.Diff(t, slices.Compact(members), []manifest.NamedResource{
				{Kind: "ConfigMap", Name: "marker"},
				testutil.KustomizationID("apps", "a"), testutil.KustomizationID("apps", "b"),
				testutil.KustomizationID("apps", "c"),
			})
		})
	}
}

func indirectAnchorReplay(t *testing.T, provider store.SourceProvider) (*entryPlanner, clusterRoot) {
	t.Helper()
	root := t.TempDir()
	const localURL = "https://fixture.invalid/local"
	const externalURL = "https://fixture.invalid/external"
	content := &manifest.GitRepository{Name: "content", Namespace: "apps", URL: externalURL}
	files := fstest.MapFS{
		"outside/a.yaml": {Data: []byte(testutil.KustomizationYAML("a", "apps",
			"  path: ./entry\n  sourceRef: {kind: GitRepository, name: content}\n"))},
		"entry/b.yaml":      {Data: []byte(testutil.KustomizationYAML("b", "apps", "  path: ./outside\n"))},
		"entry/marker.yaml": {Data: []byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: marker}\n")},
		"other/c.yaml":      {Data: []byte(testutil.KustomizationYAML("c", "apps", "  path: ./entry\n"))},
	}
	var declarations []store.Declaration
	if provider == store.ProviderAlias {
		const sourceYAML = "apiVersion: source.toolkit.fluxcd.io/v1\nkind: GitRepository\n" +
			"metadata: {name: content, namespace: apps}\nspec: {url: "
		files["catalog/source.yaml"] = &fstest.MapFile{Data: []byte(sourceYAML + localURL + "}\n")}
		files["outside/source.yaml"] = &fstest.MapFile{Data: []byte(sourceYAML + externalURL + "}\n")}
	} else {
		declarations = []store.Declaration{{Obj: content}}
	}
	st := store.New()
	if provider == store.ProviderFetch {
		// An independently supplied artifact can use the same declaration coordinates.
		st.SetArtifact(content.Named(), &store.SourceArtifact{
			Provider: store.ProviderFetch, LocalPath: root, FS: files,
		})
	}
	d, err := Begin(t.Context(), Config{
		Path: root, Input: &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files},
		Store: st, SelfURLs: []string{localURL}, Declarations: declarations,
	})
	assert.NoError(t, err)
	t.Cleanup(d.Close)
	assert.NoError(t, constructTestSources(t.Context(), d))
	d.loader.SourceRoot = root
	_, err = d.loader.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	var result clusterRoot
	for _, dir := range []string{"outside", "entry", "other"} {
		occurrences, occurrenceErr := d.loader.Occurrences(t.Context(), filepath.Join(root, dir), "")
		assert.NoError(t, occurrenceErr)
		for i := range occurrences {
			if occurrences[i].Identity.Kind == manifest.KindKustomization {
				result.seeds = append(result.seeds, occurrences[i])
			}
		}
	}
	p := &entryPlanner{
		session: d, inputs: map[string]*store.SourceArtifact{root: d.cfg.Input},
		coordinates: map[selection.OccurrenceID]bool{}, seen: map[occurrenceKey]rootVisitState{},
	}
	if provider == store.ProviderAlias {
		p.catalog.occurrences, err = d.loader.Occurrences(t.Context(), filepath.Join(root, "catalog"), "")
		assert.NoError(t, err)
	}
	return p, result
}

func TestPlan_PathlessChartSource(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	const sourceYAML = `apiVersion: source.toolkit.fluxcd.io/v1
kind: OCIRepository
metadata: {name: charts, namespace: apps}
spec: {url: oci://registry.invalid/`
	files := fstest.MapFS{
		"app/release.yaml": {Data: []byte(`apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata: {name: app, namespace: apps}
spec:
  interval: 1m
  chartRef: {kind: OCIRepository, name: charts}
`)},
		"first/charts.yaml":  {Data: []byte(sourceYAML + "first}\n")},
		"second/charts.yaml": {Data: []byte(sourceYAML + "second}\n")},
	}
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files}
	st := store.New()
	st.SetArtifact(manifest.BootstrapSourceID, input)
	d := newDiscoverer(&Config{Path: root, Input: input, Store: st})
	t.Cleanup(d.Close)
	_, err := d.resolveTestSources(t.Context(), false)
	assert.NoError(t, err)
	d.loader.SourceRoot = root
	_, err = d.loader.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	app, err := d.loader.Occurrences(t.Context(), filepath.Join(root, "app"), "")
	assert.NoError(t, err)
	assert.FatalIf(t, len(app) != 1, "wanted one HelmRelease occurrence, got %d", len(app))
	assert.Equal(t, app[0].HasPath, false)
	id := (&manifest.OCIRepository{Name: "charts", Namespace: "apps"}).Named()
	planner := entryPlanner{
		session: d, inputs: map[string]*store.SourceArtifact{root: input},
		seen: map[occurrenceKey]rootVisitState{},
	}
	var cluster clusterRoot
	for _, dir := range []string{"first", "second"} {
		sources, err := d.loader.Occurrences(t.Context(), filepath.Join(root, dir), "")
		assert.NoError(t, err)
		scope := rootScope{occurrences: append(slices.Clone(app), sources...)}
		planner.enqueue(&scope)
		assert.NoError(t, planner.reach(t.Context(), &cluster))
		selected, ok := d.resolvedSources.snapshot()[id].object.(*manifest.OCIRepository)
		assert.FatalIf(t, !ok, "%s visit did not resolve the chart source", dir)
		assert.ErrorIf(t, selected.URL != "oci://registry.invalid/first",
			"%s visit selected %s instead of keeping the first chart source", dir, selected.URL)
	}
}

func TestPlan_IndirectAnchorScopedSource(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	const localURL = "https://fixture.invalid/local"
	files := fstest.MapFS{
		"entry/bootstrap/seed.yaml": {Data: []byte(testutil.KustomizationYAML("seed", "apps",
			"  path: ./fanout\n"))},
		"entry/kustomization.yaml": {Data: []byte("resources: [bootstrap/seed.yaml, marker.yaml]\n")},
		"entry/marker.yaml":        {Data: []byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: marker}\n")},
		"shared/return.yaml": {Data: []byte(testutil.KustomizationYAML("return", "apps",
			"  path: ./entry\n  sourceRef: {kind: GitRepository, name: content}\n"))},
	}
	for _, branch := range []struct{ name, url string }{
		{name: "first", url: "https://fixture.invalid/external"},
		{name: "second", url: localURL},
	} {
		files["fanout/"+branch.name+".yaml"] = &fstest.MapFile{
			Data: []byte(testutil.KustomizationYAML(branch.name, "apps",
				"  path: ./"+branch.name+"\n")),
		}
		files[branch.name+"/source.yaml"] = &fstest.MapFile{Data: []byte(
			"apiVersion: source.toolkit.fluxcd.io/v1\nkind: GitRepository\nmetadata: {name: content, namespace: apps}\nspec: {url: " + branch.url + "}\n",
		)}
		files[branch.name+"/gateway.yaml"] = &fstest.MapFile{
			Data: []byte(testutil.KustomizationYAML(branch.name+"-gateway", "apps",
				"  path: ./shared\n")),
		}
	}
	d, err := Begin(t.Context(), Config{
		Path: root, Input: &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files},
		Store: store.New(), SelfURLs: []string{localURL},
	})
	assert.NoError(t, err)
	t.Cleanup(d.Close)
	assert.NoError(t, constructTestSources(t.Context(), d))
	d.loader.SourceRoot = root
	_, err = d.loader.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	seeds, err := d.loader.Occurrences(t.Context(), filepath.Join(root, "entry", "bootstrap"), "")
	assert.NoError(t, err)
	assert.FatalIf(t, len(seeds) != 1, "seeds = %+v", seeds)
	d.planner = &entryPlanner{
		session: d, inputs: map[string]*store.SourceArtifact{root: d.cfg.Input},
		coordinates: map[selection.OccurrenceID]bool{}, seen: map[occurrenceKey]rootVisitState{},
		roots: []clusterRoot{{Path: "entry/bootstrap", seeds: seeds}},
	}
	_, err = d.clusterRoots(t.Context())
	assert.Equal(t, errors.Is(err, errPendingSources), true)
	assert.Diff(t, d.PendingSources(), []manifest.NamedResource{
		(&manifest.GitRepository{Name: "content", Namespace: "apps"}).Named(),
	})
	assert.NoError(t, constructTestSources(t.Context(), d))
	roots, err := d.clusterRoots(t.Context())
	assert.NoError(t, err)
	entries, err := d.clusterEntries(roots, d.cfg.Input, root)
	assert.NoError(t, err)
	assert.FatalIf(t, len(entries) != 1, "entries = %+v", entries)
	assert.Equal(t, entries[0].ID, manifest.ClusterID("entry"))
	assert.Equal(t, entries[0].target, filepath.Join(root, "entry"))
	assert.Equal(t, slices.ContainsFunc(roots[0].Occurrences, func(occurrence selection.OccurrenceFacts) bool {
		return occurrence.Identity == (manifest.NamedResource{Kind: "ConfigMap", Name: "marker"})
	}), true)
}

func TestEntryPlanner_ScopedTagOwnsCheckout(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	const namespace, sourceName = "apps", "fleet"
	catalog := filepath.Join(root, "catalog")
	testutil.WriteFile(t, root, "catalog/source.yaml", `apiVersion: source.toolkit.fluxcd.io/v1
kind: OCIRepository
metadata: {name: fleet, namespace: apps}
spec:
  url: oci://fixture.invalid/fleet
  ref: {digest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
`)
	for directory, name := range map[string]string{"checkout": "tag-config", "fetched": "digest-config"} {
		testutil.WriteFile(t, root, directory+"/payload/kustomization.yaml", "resources: [cm.yaml]\n")
		testutil.WriteFile(t, root, directory+"/payload/cm.yaml",
			"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: "+name+"}\n")
	}
	st := store.New()
	cfg := testConfig(t, Config{
		Store: st, Path: catalog, RepoRoot: root, SourceRoots: []string{"apps/fleet=checkout"},
	})
	d, err := Begin(t.Context(), cfg)
	assert.NoError(t, err)
	t.Cleanup(d.Close)
	assert.NoError(t, constructTestSources(t.Context(), d))
	_, err = d.loader.Load(t.Context(), catalog, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, d.loader.FinalizeIndex(t.Context(), catalog, false))

	tag := &manifest.OCIRepository{Name: sourceName, Namespace: namespace}
	tag.URL = "oci://fixture.invalid/fleet"
	tag.Reference = &sourcev1.OCIRepositoryRef{Tag: "local"}
	digest, ok := d.loader.CatalogObject(tag.Named()).(*manifest.OCIRepository)
	assert.FatalIf(t, !ok || digest.Reference == nil || digest.Reference.Digest == "",
		"catalog must supply the competing digest")
	assert.Equal(t, st.GetArtifact(tag.Named(), store.ArtifactContent), nil)

	tagOwner := &manifest.Kustomization{Name: "tag-entry", Namespace: namespace, Path: "./payload"}
	tagOwner.SourceRef = kustomizev1.CrossNamespaceSourceReference{Kind: manifest.KindOCIRepository, Name: sourceName}
	digestOwner := *tagOwner
	digestOwner.Name = "digest-entry"
	source := selection.OccurrenceFacts{Identity: tag.Named(), Object: tag}
	planner := entryPlanner{session: d, inputs: map[string]*store.SourceArtifact{root: d.cfg.Input}}
	scopes := make([]rootScope, 0, 2)
	for _, candidate := range []struct {
		owner *manifest.Kustomization
		file  string
	}{
		{&digestOwner, "payload/digest-entry.yaml"},
		{tagOwner, "checkout/payload/tag-entry.yaml"},
	} {
		occurrence := d.loader.ProducerFacts(candidate.owner).Occurrence
		occurrence.Declaration = selection.OccurrenceID{Source: root, File: candidate.file}
		scopes = append(scopes, rootScope{occurrences: []selection.OccurrenceFacts{source, occurrence}})
	}
	checkOwner := func() {
		t.Helper()
		var owners []manifest.NamedResource
		for i := range scopes {
			scope := &scopes[i]
			entry, scopeErr := planner.scopedEntry(t.Context(), tag.Named(), tag, scope)
			assert.NoError(t, scopeErr)
			if entry == entryAccepted {
				owners = append(owners, scope.occurrences[1].Identity)
			}
		}
		assert.Diff(t, owners, []manifest.NamedResource{tagOwner.Named()})
	}
	checkOwner()

	ownerScope := &scopes[1]
	planner.objects = map[occurrenceKey]store.Child{objectKey(&ownerScope.occurrences[0], nil): {Obj: tag}}
	application, _ := tagOwner.EntryApplication()
	visit := rootVisit{occurrence: &ownerScope.occurrences[1], scope: ownerScope}
	resolved := rootApplication{visit: &visit, object: tagOwner, application: application}
	ref := sourceReference(tagOwner, tag.Named())
	cluster := clusterRoot{}
	_, err = planner.source(t.Context(), &cluster, &resolved, &ref)
	assert.FatalIf(t, !errors.Is(err, errPendingSources), "tag checkout preparation = %v", err)
	assert.NoError(t, constructTestSources(t.Context(), d))
	selected, err := planner.source(t.Context(), &cluster, &resolved, &ref)
	assert.NoError(t, err)
	fetched := filepath.Join(root, "fetched")
	digestInput := &store.SourceArtifact{
		Provider: store.ProviderCommit, LocalPath: fetched, LocalRoot: root, SourceDirectory: "payload",
		Revision: digest.Reference.Digest, FS: os.DirFS(fetched),
	}
	st.SetArtifact(tag.Named(), digestInput)
	assert.Equal(t, st.GetArtifact(tag.Named(), store.ArtifactContent), store.Artifact(digestInput))
	checkOwner()
	for _, proof := range []struct {
		owner *manifest.Kustomization
		input *store.SourceArtifact
		name  string
	}{
		{tagOwner, selected.input, "tag-config"},
		{&digestOwner, digestInput, "digest-config"},
	} {
		prepared, err := d.preparePackageInventory(t.Context(), proof.owner, proof.input, nil)
		assert.NoError(t, err)
		assert.Equal(t, prepared.owner.Named(), proof.owner.Named())
		assert.FatalIf(
			t,
			len(prepared.children) != 1,
			"%s rendered %d objects",
			proof.owner.Named(),
			len(prepared.children),
		)
		assert.Equal(t, prepared.children[0].Obj.Named().Kind, manifest.KindConfigMap)
		assert.Equal(t, prepared.children[0].Obj.Named().Name, proof.name)
	}
}

func TestEntryPlanner_SuppliedDigestOwnsRoute(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	broad := &manifest.GitRepository{Name: "broad", Namespace: "apps", URL: "https://fixture.invalid/broad.git"}
	tag := &manifest.OCIRepository{Name: "narrow", Namespace: "apps"}
	tag.URL = "oci://fixture.invalid/narrow"
	tag.Reference = &sourcev1.OCIRepositoryRef{Tag: "local"}
	digest := *tag
	digest.Reference = &sourcev1.OCIRepositoryRef{Digest: "sha256:" + strings.Repeat("a", 64)}
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
		"clusters/kustomization.yaml": {Data: []byte("resources: [cm.yaml]\n")},
		"clusters/cm.yaml": {
			Data: []byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: broad-config}\n"),
		},
	}}
	cfg := testConfig(t, Config{
		Path: root, Input: input, Store: st, SelfURLs: []string{broad.URL},
		SourceRoots:  []string{"apps/narrow=clusters/checkout"},
		Declarations: []store.Declaration{{Obj: broad}, {Obj: &digest}},
	})
	d, err := Begin(t.Context(), cfg)
	assert.NoError(t, err)
	t.Cleanup(d.Close)
	assert.NoError(t, constructTestSources(t.Context(), d))
	broadOwner := &manifest.Kustomization{Name: "broad-entry", Namespace: broad.Namespace, Path: "./clusters"}
	broadOwner.SourceRef = kustomizev1.CrossNamespaceSourceReference{Kind: manifest.KindGitRepository, Name: broad.Name}
	narrowOwner := &manifest.Kustomization{Name: "narrow-entry", Namespace: tag.Namespace, Path: "./apps"}
	narrowOwner.SourceRef = kustomizev1.CrossNamespaceSourceReference{Kind: manifest.KindOCIRepository, Name: tag.Name}
	broadEntry := d.loader.ProducerFacts(broadOwner).Occurrence
	broadEntry.Declaration = selection.OccurrenceID{Source: root, File: "clusters/broad.yaml"}
	narrowEntry := d.loader.ProducerFacts(narrowOwner).Occurrence
	narrowEntry.Declaration = selection.OccurrenceID{Source: root, File: "clusters/checkout/apps/narrow.yaml"}
	scope := rootScope{occurrences: []selection.OccurrenceFacts{
		broadEntry, narrowEntry, {Identity: tag.Named(), Object: tag}, {Identity: broad.Named(), Object: broad},
	}}
	planner := entryPlanner{session: d, inputs: map[string]*store.SourceArtifact{root: d.cfg.Input}}
	narrowApplication, applies := narrowEntry.EntryApplication()
	assert.Equal(t, applies, true)
	target := planner.provisionalApplicationTarget(&narrowApplication, &narrowEntry, d.cfg.Input, &scope)
	assert.Equal(t, target, filepath.Join(root, "apps"))

	digestInput := &store.SourceArtifact{Provider: store.ProviderFetch, LocalPath: t.TempDir(), FS: fstest.MapFS{
		"apps/kustomization.yaml": {Data: []byte("resources: [cm.yaml]\n")},
		"apps/cm.yaml":            {Data: []byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: digest-config}\n")},
	}}

	var retained []manifest.NamedResource
	for i, proof := range []struct {
		owner  *manifest.Kustomization
		source manifest.BaseManifest
		name   string
	}{
		{broadOwner, broad, "broad-config"},
		{narrowOwner, &digest, "digest-config"},
	} {
		if proof.source == &digest {
			st.SetArtifact(digest.Named(), digestInput)
		}
		visit := rootVisit{occurrence: &scope.occurrences[i], scope: &scope}
		application, _ := visit.occurrence.EntryApplication()
		resolved := rootApplication{visit: &visit, object: proof.owner, application: application}
		ref := sourceReference(proof.owner, proof.source.Named())
		var cluster clusterRoot
		selected, err := planner.source(t.Context(), &cluster, &resolved, &ref)
		if errors.Is(err, errPendingSources) {
			assert.NoError(t, constructTestSources(t.Context(), d))
			selected, err = planner.source(t.Context(), &cluster, &resolved, &ref)
		}
		assert.NoError(t, err)
		if selected.entry == entryAccepted {
			retained = append(retained, proof.owner.Named())
		}
		assert.Equal(t, selected.object, proof.source)
		assert.FatalIf(t, selected.input == nil, "no material for %s", proof.owner.Named())
		packageBuild, err := d.preparePackageInventory(t.Context(), proof.owner, selected.input, nil)
		assert.NoError(t, err)
		assert.FatalIf(
			t,
			len(packageBuild.children) != 1,
			"%s rendered %d objects",
			proof.owner.Named(),
			len(packageBuild.children),
		)
		assert.Equal(t, packageBuild.children[0].Obj.Named().Kind, manifest.KindConfigMap)
		assert.Equal(t, packageBuild.children[0].Obj.Named().Name, proof.name)
	}
	assert.Diff(t, retained, []manifest.NamedResource{broadOwner.Named()})
}

func TestEntryPlanner_ComparePublishedCheckoutOrigin(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{}}
	st := store.New()
	roots, err := ParseSourceRoots([]string{"apps/narrow=."})
	assert.NoError(t, err)
	prepared, err := roots.Prepare(root)
	assert.NoError(t, err)
	cfg := testConfig(t, Config{Store: st, Input: input, Path: root, PreparedSourceRoots: prepared})
	d := newDiscoverer(&cfg)
	t.Cleanup(d.Close)

	broad := &manifest.GitRepository{Name: "broad", Namespace: "apps", URL: "https://fixture.invalid/broad.git"}
	narrow := &manifest.GitRepository{Name: "narrow", Namespace: "apps", URL: "https://fixture.invalid/narrow.git"}
	entryOccurrence := func(source *manifest.GitRepository, path, file string) selection.OccurrenceFacts {
		app := &manifest.Kustomization{Name: source.Name + "-entry", Namespace: source.Namespace, Path: path}
		app.SourceRef = kustomizev1.CrossNamespaceSourceReference{Kind: manifest.KindGitRepository, Name: source.Name}
		facts := d.loader.ProducerFacts(app).Occurrence
		facts.Declaration = selection.OccurrenceID{Source: root, File: file}
		return facts
	}

	scope := rootScope{
		occurrences: []selection.OccurrenceFacts{entryOccurrence(broad, "./clusters", "clusters/broad.yaml")},
		parent: &rootScope{occurrences: []selection.OccurrenceFacts{
			{Identity: narrow.Named(), Object: narrow},
			entryOccurrence(narrow, "./apps", "clusters/moved/apps/narrow.yaml"),
		}},
	}
	source := &scope.parent.occurrences[0]
	planner := entryPlanner{session: d, objects: map[occurrenceKey]store.Child{
		objectKey(source, nil): {Obj: narrow},
	}}
	retained := func() []manifest.NamedResource {
		var entries []manifest.NamedResource
		for _, candidate := range []struct {
			source     *manifest.GitRepository
			occurrence *selection.OccurrenceFacts
		}{
			{broad, &scope.occurrences[0]},
			{narrow, &scope.parent.occurrences[1]},
		} {
			entry, err := planner.scopedEntry(t.Context(), candidate.source.Named(), candidate.source, &scope)
			assert.NoError(t, err)
			if entry == entryAccepted {
				entries = append(entries, candidate.occurrence.Identity)
			}
		}
		return entries
	}
	assert.Diff(t, retained(), []manifest.NamedResource{scope.occurrences[0].Identity})

	st.AddDeclaration(store.Declaration{Obj: narrow})
	d.resolvedSources = &entrySourcePublisher{mutable: map[manifest.NamedResource]entryResolution{}}
	subtree := &store.SourceArtifact{
		Provider: store.ProviderCommit, LocalPath: t.TempDir(), LocalRoot: filepath.Join(root, "clusters", "moved"),
		SourceDirectory: "clusters/moved", FS: fstest.MapFS{"apps/narrow.yaml": {}},
	}
	d.resolvedSources.record(narrow.Named(), &entryResolution{
		object: narrow, input: input, provider: store.ProviderCommit,
	})
	stale := &store.SourceArtifact{
		Provider: store.ProviderAlias, LocalPath: t.TempDir(), LocalRoot: filepath.Join(root, "clusters"),
		FS: fstest.MapFS{"apps/narrow.yaml": {}},
	}
	st.SetArtifact(narrow.Named(), stale)
	assert.Equal(t, st.GetArtifact(narrow.Named(), store.ArtifactContent), store.Artifact(stale))
	assert.Diff(t, retained(), []manifest.NamedResource{scope.occurrences[0].Identity})

	st.SetArtifact(narrow.Named(), subtree)
	narrowEntry := &scope.parent.occurrences[1]
	application, _ := narrowEntry.EntryApplication()
	admission := d.admission()
	assert.Equal(t, admission.input, input)
	assert.Equal(t, admission.entryArtifact(narrow.Named(), nil, nil), subtree)
	equivalent := *narrow
	assert.Equal(t, admission.entryArtifact(narrow.Named(), nil, &scopedSource{object: &equivalent}), subtree)
	different := equivalent
	different.URL += "-different"
	assert.Equal(t, admission.entryArtifact(narrow.Named(), nil, &scopedSource{object: &different}), nil)
	assert.Equal(t, admission.entryOrigin(&application, nil), "")
	assert.Diff(t, retained(), []manifest.NamedResource{narrowEntry.Identity})
}

func TestPlan_OverlappingAnchorsReachSameSeeds(t *testing.T) {
	t.Parallel()
	for _, fixture := range []string{"rendered-declaration-path", "rendered-declaration-site"} {
		t.Run(fixture, func(t *testing.T) {
			t.Parallel()
			root, err := filepath.Abs(filepath.Join("..", "..", "..", "testdata", fixture, "repo"))
			assert.NoError(t, err)
			entries, err := Plan(t.Context(), Config{Path: root, Input: &store.SourceArtifact{
				Provider: store.ProviderInput, LocalPath: root, FS: os.DirFS(root),
			}})
			assert.NoError(t, err)
			assert.FatalIf(t, len(entries) != 1, "got %d entries for the same seeds", len(entries))
			assert.Equal(t, entries[0].ID, manifest.ClusterID("layer/common"))
		})
	}
}

func TestPlan_PerClusterSourceIgnore(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	for _, name := range []string{"a", "b"} {
		dir := "clusters/" + name
		testutil.WriteFile(t, root, dir+"/flux/sync.yaml", `apiVersion: source.toolkit.fluxcd.io/v1
kind: GitRepository
metadata: {name: flux-system, namespace: flux-system}
spec:
  url: https://example.invalid/repo
  ignore: |
    /*
    !/`+dir+"\n---\n"+testutil.KustomizationYAML("flux-system", "flux-system",
			"  path: ./"+dir+"/flux\n  sourceRef: {kind: GitRepository, name: flux-system}\n"))
	}
	entries, err := Plan(t.Context(), Config{Path: root})
	assert.NoError(t, err)
	ids := make([]manifest.ClusterID, len(entries))
	for i, entry := range entries {
		ids[i] = entry.ID
	}
	assert.Diff(t, ids, []manifest.ClusterID{"clusters/a/flux", "clusters/b/flux"})
}
