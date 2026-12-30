package loader

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"testing/synctest"

	fluxmeta "github.com/fluxcd/pkg/apis/meta"

	chartv2 "helm.sh/helm/v4/pkg/chart/v2"
	corev1 "k8s.io/api/core/v1"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/filtertest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestReaderFinalizer_ChartDependencies(t *testing.T) {
	t.Parallel()
	for _, missing := range []bool{false, true} {
		name := "present"
		if missing {
			name = "missing"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			testutil.WriteFile(
				t,
				root,
				"parent/Chart.yaml",
				manifesttest.YAML(
					chartv2.Metadata{
						APIVersion: chartv2.APIVersionV2,
						Name:       "parent",
						Version:    "1.0.0",
						Dependencies: []*chartv2.Dependency{
							{Name: "child", Version: "1.0.0", Repository: "file://../child"},
						},
					},
				),
			)
			if !missing {
				testutil.WriteFile(t, root, "child/Chart.yaml", manifesttest.ChartMetadata("child", "1.0.0"))
				testutil.WriteManifests(t, root, "child/templates/cm.yaml", manifesttest.ConfigMap("", "child", nil))
			}
			st := store.New()
			admitForTest(st, root)
			l := New(st)
			l.mountSources()
			rf := readerFinalizer{
				loader:         l,
				repoRoot:       root,
				charts:         map[string]chartReaders{},
				templateBodies: map[string][][]byte{},
			}
			inputs, err := rf.chartNames(t.Context(), filepath.Join(root, "parent"), "parent")
			assert.NoError(t, err)
			if missing {
				assert.Diff(t, inputs.missing, []string{"child"})
			} else {
				assert.Equal(t, slices.Contains(inputs.names, "child/templates/cm.yaml"), true)
				assert.Equal(t, len(rf.templateBodies[filepath.Join(root, "parent")]), 1)
			}
			assert.Equal(t, inputs.remote, false)

			artifact := &store.SourceArtifact{FS: os.DirFS(root)}
			ref := manifest.Reference{Use: "artifact", ArtifactOnly: true, ChartPath: "./parent"}
			request := selection.SourceReadRequest{Reference: &ref, Input: artifact}
			footprint := l.ReadReference(t.Context(), &request)
			assert.Equal(t, footprint.Handled, true)
			assert.Equal(t, slices.Contains(footprint.Files, "parent/Chart.yaml"), true)
			assert.Equal(t, slices.Contains(footprint.Roots, "child"), missing)
			if !missing {
				assert.Equal(t, footprint.Complete, true)
				assert.Equal(t, slices.Contains(footprint.Files, "child/templates/cm.yaml"), true)
			}

			request.Input = &store.SourceArtifact{}
			footprint = l.ReadReference(t.Context(), &request)
			assert.Equal(t, footprint.Handled, true)
			assert.Equal(t, footprint.Complete, false)
			assert.Diff(t, footprint.Files, []string(nil))

			request.Input = &store.SourceArtifact{FS: fstest.MapFS{}}
			footprint = l.ReadReference(t.Context(), &request)
			assert.Equal(t, footprint.Handled, true)
			assert.Equal(t, footprint.Complete, true)
			assert.Diff(t, footprint.Roots, []string(nil))
		})
	}
	t.Run("malformed_local_repository", func(t *testing.T) {
		t.Parallel()
		testChartDependencyChange(t, chartDependencyChange{
			file: "repository.yaml", namespace: "charts", before: true, after: true, malformedLocal: true,
		})
	})
}

func TestChartFiles_PartialDependencies(t *testing.T) {
	t.Parallel()
	input := fstest.MapFS{
		"parent/Chart.yaml": {
			Data: []byte(
				manifesttest.YAML(
					chartv2.Metadata{
						APIVersion: chartv2.APIVersionV2,
						Name:       "parent",
						Version:    "1.0.0",
						Dependencies: []*chartv2.Dependency{
							{Name: "invalid", Version: "1.0.0", Repository: "file://../../outside"},
							{Name: "missing", Version: "1.0.0", Repository: "file://../missing"},
							{Name: "present", Version: "1.0.0", Repository: "file://../present"},
							{Name: "remote", Version: "1.0.0", Repository: "https://example.invalid"},
						},
					},
				),
			),
		},
		"present/Chart.yaml":        {Data: []byte(manifesttest.ChartMetadata("present", "1.0.0"))},
		"present/templates/cm.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "child", nil)),
	}
	files, bodies, err := chartFiles(t.Context(), fileInput{fs: input, name: "parent"}, "parent", true)
	assert.NoError(t, err)
	assert.Diff(t, files.names, []string{
		"parent/Chart.yaml",
		"parent/.helmignore",
		"present/.helmignore",
		"present/Chart.yaml",
		"present/templates/cm.yaml",
	})
	assert.Diff(t, files.missing, []string{"missing"})
	assert.Equal(t, files.remote, true)
	assert.Diff(t, bodies, [][]byte{input["present/templates/cm.yaml"].Data})
}

func TestReadReference_ChartCaptureLifetime(t *testing.T) {
	t.Parallel()
	l := New(store.New())
	t.Cleanup(l.Close)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	chart := manifesttest.ChartMetadata("chart", "1.0.0")
	files := &observedChartFS{
		MapFS:  fstest.MapFS{"chart/Chart.yaml": {Data: []byte(chart)}, "chart/templates/before.yaml": {}},
		cancel: cancel,
	}
	input := &store.SourceArtifact{FS: files}
	reader := &manifest.HelmChartSource{
		Name:      "reader",
		Namespace: "apps",
		Chart:     "chart",
		SourceRef: sourcev1.LocalHelmChartSourceReference{Kind: manifest.KindGitRepository, Name: "repo"},
	}
	l.Store.AddDeclaration(store.Declaration{Obj: reader})
	reference := slices.Collect(manifest.References(reader, manifest.ReferenceRelations))[0]
	request := selection.SourceReadRequest{Reader: reader.Named(), Reference: &reference, Input: input}
	first := l.ReadReference(ctx, &request)
	assert.Equal(t, first.Complete, false)
	assert.Equal(t, ctx.Err(), context.Canceled)
	assert.Equal(t, files.stats.Load(), int32(1))

	paths := l.ReadReference(t.Context(), &request)
	assert.Equal(t, paths.Complete, true)
	assert.Equal(t, slices.Contains(paths.Files, "chart/templates/before.yaml"), true)
	readCount := files.stats.Load()
	assert.Equal(t, readCount > 1, true)

	head := New(store.New())
	t.Cleanup(head.Close)
	head.referencePair.Store(&referencePair{
		local: referenceView{footprints: head.footprints()}, peer: referenceView{footprints: l.footprints()},
	})
	headReference := reference
	headReference.ChartPath = "other"
	paired := request
	paired.Reference, paired.Peer = &headReference, true
	assert.Diff(t, head.ReadReference(t.Context(), &paired), paths)
	assert.Equal(t, files.stats.Load() > readCount, true)

	immutable := request
	immutableFiles := &observedChartFS{
		MapFS:  fstest.MapFS{"chart/Chart.yaml": {Data: []byte(chart)}, "chart/templates/before.yaml": {}},
		cancel: cancel,
	}
	immutable.Input = &store.SourceArtifact{Content: "before", FS: immutableFiles}
	assert.Diff(t, l.ReadReference(t.Context(), &immutable), paths)
	immutableReads := immutableFiles.stats.Load()
	for _, name := range []string{"current", "borrowed"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			current := immutable
			if name == "borrowed" {
				current.Input = immutable.Input.WithReads(new(store.ReadSet))
			}
			assert.Diff(t, l.ReadReference(t.Context(), &current), paths)
			assert.Equal(t, immutableFiles.stats.Load(), immutableReads)
		})
	}

	delete(files.MapFS, "chart/templates/before.yaml")
	files.MapFS["chart/templates/renamed.yaml"] = &fstest.MapFile{}
	renamed := l.ReadReference(t.Context(), &request)
	assert.Equal(t, renamed.Complete, true)
	assert.Equal(t, slices.Contains(renamed.Files, "chart/templates/renamed.yaml"), true)
	assert.Equal(t, slices.Contains(renamed.Files, "chart/templates/before.yaml"), false)

	replaced := request
	replaced.Input = input.WithSourceView(fstest.MapFS{
		"chart/Chart.yaml": {Data: []byte(chart)}, "chart/templates/after.yaml": {},
	})
	pathsAfter := l.ReadReference(t.Context(), &replaced)
	assert.Equal(t, pathsAfter.Complete, true)
	assert.Equal(t, slices.Contains(pathsAfter.Files, "chart/templates/after.yaml"), true)
	assert.Equal(t, slices.Contains(pathsAfter.Files, "chart/templates/before.yaml"), false)
}

func TestReadReference_IndexedPeerChart(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, publishedChart string
		want                 []string
	}{
		{name: "index only", want: []string{"before/Chart.yaml", "before/templates/peer.yaml", "before/.helmignore"}},
		{name: "published replacement", publishedChart: "after", want: []string{"after/Chart.yaml", "after/.helmignore"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			base, head := New(store.New()), New(store.New())
			t.Cleanup(base.Close)
			t.Cleanup(head.Close)
			configureSelection(t, base, selection.Request{Changed: true})
			base.configureDocuments()
			reader := &manifest.HelmChartSource{
				Name: "reader", Namespace: "apps", Chart: "before",
				SourceRef: sourcev1.LocalHelmChartSourceReference{Kind: manifest.KindGitRepository, Name: "repo"},
			}
			id := reader.Named()
			ref := slices.Collect(manifest.References(reader, manifest.ReferenceRelations))[0]
			candidate := *reader
			candidate.Chart = "candidate"
			base.candidates = map[manifest.NamedResource]store.Child{id: {Obj: &candidate}}
			base.Index.Records[id] = manifest.DiscoveryRecord{
				Declaration: reader, Refs: []manifest.NamedResource{ref.NamedResource},
			}
			base.locations = map[manifest.NamedResource]authoredOccurrence{
				id: new(occurrenceFacts).compactOccurrence(reader, manifest.TemplateProjection{}),
			}
			peerChart := reader.Chart
			var published manifest.BaseManifest
			if tc.publishedChart != "" {
				replacement := *reader
				replacement.Chart = tc.publishedChart
				base.Store.AddObject(&replacement)
				published, peerChart = &replacement, tc.publishedChart
			}
			chart := manifesttest.ChartMetadata("chart", "1.0.0")
			input := &store.SourceArtifact{Content: "before", FS: fstest.MapFS{
				"before/Chart.yaml":              {Data: []byte(chart)},
				"before/templates/peer.yaml":     {},
				"candidate/Chart.yaml":           {Data: []byte(chart)},
				"candidate/templates/other.yaml": {},
				"after/Chart.yaml":               {Data: []byte(chart)},
			}}
			head.referencePair.Store(&referencePair{
				local: referenceView{footprints: head.footprints()},
				peer: referenceView{
					footprints: base.footprints(),
					declarations: base.captureIndexedReferences(t.Context(),
						map[manifest.NamedResource]*store.SourceArtifact{ref.NamedResource: input}, nil),
				},
			})
			assert.Equal(t, base.Store.GetDeclaration(id), published)
			key := referenceFootprintKey{input: input.Input(store.ArtifactContent), chart: peerChart}
			footprints := base.footprints()
			captured := findFootprint(footprints.footprintBucket(&key).Load(), &key, input, nil)
			if captured == nil {
				t.Error("binding did not capture the peer chart footprint")
			} else {
				assert.Diff(t, captured.paths.Files, tc.want)
			}
			ref.ChartPath = "head"
			got := head.ReadReference(t.Context(), &selection.SourceReadRequest{
				Reader: id, Reference: &ref, Input: input, Peer: true,
			})
			assert.Equal(t, got.Complete, true)
			assert.Diff(t, got.Files, tc.want)
		})
	}
}

type observedChartFS struct {
	fstest.MapFS

	stats  atomic.Int32
	cancel context.CancelFunc
}

func (f *observedChartFS) Stat(name string) (fs.FileInfo, error) {
	f.stats.Add(1)
	f.cancel()
	return f.MapFS.Stat(name)
}

func TestFilter_ChartDependencyRepositoryInputs(t *testing.T) {
	t.Parallel()
	for _, tc := range []chartDependencyChange{
		{name: "full_repository_edit", file: "repository.yaml", namespace: "charts", before: true, after: true, selected: true, full: true},
		{name: "full_secret_edit", file: "secret.yaml", namespace: "charts", before: true, after: true, selected: true, full: true},
		{name: "repository_edit", file: "repository.yaml", namespace: "charts", before: true, after: true, selected: true},
		{name: "repository_creation", file: "repository.yaml", namespace: "charts", after: true, selected: true},
		{name: "repository_deletion", file: "repository.yaml", namespace: "charts", before: true, selected: true},
		{name: "secret_edit", file: "secret.yaml", namespace: "charts", before: true, after: true, selected: true},
		{name: "secret_creation", file: "secret.yaml", namespace: "charts", after: true, selected: true},
		{name: "secret_deletion", file: "secret.yaml", namespace: "charts", before: true, selected: true},
		{name: "certificate_edit", file: "certificate.yaml", namespace: "charts", before: true, after: true, selected: true},
		{name: "certificate_creation", file: "certificate.yaml", namespace: "charts", after: true, selected: true},
		{name: "certificate_deletion", file: "certificate.yaml", namespace: "charts", before: true, selected: true},
		{name: "other_namespace", file: "secret.yaml", namespace: "other", before: true, after: true},
		{name: "sibling_edit", file: "child/Chart.yaml", namespace: "charts", local: true, before: true, after: true, selected: true},
		{name: "sibling_creation", file: "child/Chart.yaml", namespace: "charts", local: true, after: true, selected: true},
		{name: "sibling_deletion", file: "child/Chart.yaml", namespace: "charts", local: true, before: true, selected: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testChartDependencyChange(t, tc)
		})
	}
}

type chartDependencyChange struct {
	name, file, namespace string
	before, after         bool
	selected              bool
	local                 bool
	full                  bool
	malformedLocal        bool
}

func testChartDependencyChange(t *testing.T, tc chartDependencyChange) {
	t.Helper()
	var loaders [2]*Loader
	var stores [2]*store.Store
	var indexes [2]*manifest.DiscoveryIndex
	for side := range loaders {
		root := t.TempDir()
		release := testutil.HelmRelease(
			"release",
			"apps",
			"parent",
			manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "input", Namespace: "charts"},
		)
		release.Spec.Interval.Duration = 0
		files := map[string]string{
			"flux/release.yaml": manifesttest.YAML(release),
			"parent/Chart.yaml": manifesttest.YAML(
				chartv2.Metadata{
					APIVersion: chartv2.APIVersionV2,
					Name:       "parent",
					Version:    "1.0.0",
					Dependencies: []*chartv2.Dependency{
						{Name: "child", Version: "1.0.0", Repository: "https://repo.example"},
					},
				},
			),
			"flux/repository.yaml": manifesttest.YAML(
				&sourcev1.HelmRepository{
					Name:      "declared",
					Namespace: tc.namespace,
					Spec: sourcev1.HelmRepositorySpec{
						URL:           "https://repo.example",
						SecretRef:     &fluxmeta.LocalObjectReference{Name: "auth"},
						CertSecretRef: &fluxmeta.LocalObjectReference{Name: "tls"},
					},
				},
			),
			"flux/secret.yaml": manifesttest.YAML(
				&corev1.Secret{
					Name:       "auth",
					Namespace:  tc.namespace,
					StringData: map[string]string{"password": "before"},
				},
			),
			"flux/certificate.yaml": manifesttest.YAML(
				&corev1.Secret{Name: "tls", Namespace: tc.namespace, StringData: map[string]string{"ca.crt": "before"}},
			),
		}
		changedPath := "flux/" + tc.file
		if tc.local {
			changedPath = tc.file
			files["parent/Chart.yaml"] = strings.ReplaceAll(
				files["parent/Chart.yaml"],
				"https://repo.example",
				"file://../child",
			)
			files[changedPath] = manifesttest.YAML(
				chartv2.Metadata{
					APIVersion:  chartv2.APIVersionV2,
					Name:        "child",
					Version:     "1.0.0",
					Description: "before",
				},
			)
		}
		if tc.malformedLocal {
			files["parent/Chart.yaml"] = strings.ReplaceAll(
				files["parent/Chart.yaml"], "https://repo.example", "file://%zz/child",
			)
		}
		switch {
		case !tc.before && side == 0 || !tc.after && side == 1:
			delete(files, changedPath)
		case side == 1 && tc.file == "repository.yaml":
			files[changedPath] = strings.ReplaceAll(files[changedPath], "repo.example", "repo.changed")
		case side == 1:
			files[changedPath] = strings.ReplaceAll(files[changedPath], "before", "after")
		}
		input := fstest.MapFS{}
		for name, body := range files {
			testutil.WriteFile(t, root, name, body)
			input[name] = &fstest.MapFile{Data: []byte(body)}
		}
		st := store.New()
		admitForTest(st, root)
		st.SetArtifact(
			manifest.BootstrapSourceID,
			&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, LocalRoot: root, FS: input},
		)
		source := &manifest.GitRepository{Name: "input", Namespace: "charts"}
		st.AddObject(source)
		st.SetArtifact(
			source.Named(),
			&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, LocalRoot: root, FS: input},
		)
		l := New(st)
		l.SourceRoot = root
		_, err := l.Load(t.Context(), filepath.Join(root, "flux"), manifest.NamedResource{}, nil)
		assert.NoError(t, err)
		assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
		if tc.full || tc.malformedLocal {
			assertChartDependencyReaders(t, l, tc.full)
		}
		loaders[side], stores[side], indexes[side] = l, st, l.Index
	}
	changes, err := change.Qualify(t.Context(), nil, change.SourcePair{Stores: stores}, manifest.WorkScope{})
	assert.NoError(t, err)
	changes, err = changes.WithReaders(
		t.Context(),
		indexes,
		[2]map[manifest.NamedResource]inputprojection.Projection{},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	id := testutil.HelmReleaseID("apps", "release")
	for side, l := range loaders {
		l.Options.Changes = changes
		l.side, l.sideKnown = manifest.TreeSide(side), true
		configureSelection(t, l, selection.Request{Changed: !tc.full})
		proposal, err := prepareSelection(t.Context(), t, l, selection.PrepareRequest{Invocation: true})
		assert.NoError(t, err)
		assert.ErrorIf(
			t,
			slices.Contains(proposal.Selected, id) != tc.selected,
			"side %d selected=%v, want release selection %v",
			side,
			proposal.Selected,
			tc.selected,
		)
		assert.Equal(t, len(proposal.Request.History), 0)
		proposal.Retire()
		assert.Equal(t, len(l.Store.Warnings()), 0)
		assert.Equal(t, l.Store.GetArtifact(id, store.ArtifactContent) == nil, true)
	}
}

func assertChartDependencyReaders(t *testing.T, l *Loader, want bool) {
	t.Helper()
	release := testutil.HelmReleaseID("apps", "release")
	repository := (&manifest.HelmRepository{Name: "declared", Namespace: "charts"}).Named()
	occurrence, found := l.Occurrence(release)
	assert.Equal(t, found, true)
	assert.ErrorIf(t, slices.ContainsFunc(occurrence.Refs, func(ref manifest.Reference) bool {
		return ref.NamedResource == repository && ref.ContentInput()
	}) != want, "release repository relation: got %v, want presence %t", occurrence.Refs, want)
	for _, file := range []string{"flux/repository.yaml", "flux/secret.yaml"} {
		readers := l.Index.Readers[file]
		assert.ErrorIf(t, slices.ContainsFunc(readers, func(reader manifest.FileReader) bool {
			return reader.Reader == release
		}) != want, "%s readers: got %v, want release presence %t", file, readers, want)
	}
}

func TestReaderFinalizer_RepositoryProjection(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"indexed", "live", "emitted", "already derived"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			l := New(st)
			l.SourceProvider = filtertest.CheckoutProvider(st, l.SourceProvider)
			l.Index.Readers = map[string][]manifest.FileReader{}
			release := &manifest.HelmRelease{Name: "release", Namespace: "apps"}
			repository := &manifest.HelmRepository{
				Name:      "repo",
				Namespace: "apps",
				URL:       "https://repo.example",
				SecretRef: &manifest.LocalObjectReference{Name: "auth"},
			}
			secret := manifest.NamedResource{Kind: manifest.KindSecret, Namespace: "apps", Name: "auth"}
			l.Index.Records[release.Named()] = manifest.DiscoveryRecord{Declaration: release, File: "release.yaml"}
			l.Index.Records[repository.Named()] = manifest.DiscoveryRecord{
				Declaration: repository,
				Builder:     "repo",
				File:        "repository.yaml",
			}
			l.Index.Records[secret] = manifest.DiscoveryRecord{File: "secret.yaml"}
			unrelated := repository.WithNamespace("other")
			l.Index.Records[unrelated.Named()] = manifest.DiscoveryRecord{
				Declaration: unrelated,
				Builder:     "repo",
				File:        "other-repository.yaml",
			}
			occurrence := new(occurrenceFacts).compactOccurrence(release, manifest.TemplateProjection{})
			occurrence.object = release
			original := occurrence.facts
			l.locations = map[manifest.NamedResource]authoredOccurrence{release.Named(): occurrence}
			if name == "already derived" {
				facts := *original
				facts.refs = []manifest.Reference{{NamedResource: repository.Named(), Content: true}}
				facts.reverse = []manifest.NamedResource{repository.Named()}
				facts.derivedInputs = 1
				occurrence.facts = &facts
				l.locations[release.Named()] = occurrence
			}
			liveOnly := &manifest.HelmRepository{Name: "live-only", Namespace: repository.Namespace}
			if name == "live" {
				st.AddObject(release)
				st.AddObject(repository)
				st.AddObject(liveOnly)
				st.AddObject(unrelated)
			}
			if name == "emitted" {
				l.locations = nil
				l.Index.Records[release.Named()] = manifest.DiscoveryRecord{Declaration: release, Builder: "rendered"}
			}
			rf := readerFinalizer{
				loader:       l,
				objects:      map[manifest.NamedResource]manifest.BaseManifest{release.Named(): release},
				repositories: map[string][]manifest.NamedResource{},
				visited:      map[manifest.NamedResource]struct{}{},
			}
			assert.NoError(t, rf.observeRepositories(t.Context(), release.Named(), release.Namespace, false))
			refs := slices.Collect(l.References(release.Named()))
			assert.Equal(
				t,
				len(
					slices.Collect(
						slices.Values(slices.DeleteFunc(slices.Clone(refs), func(ref manifest.Reference) bool {
							return ref.NamedResource != repository.Named()
						})),
					),
				),
				1,
			)
			assert.Equal(t, slices.ContainsFunc(refs, func(ref manifest.Reference) bool {
				return ref.NamedResource == repository.Named() && ref.ContentInput() && ref.Gate == 0
			}), true)
			assert.Equal(t, slices.ContainsFunc(refs, func(ref manifest.Reference) bool {
				return ref.NamedResource == liveOnly.Named() && ref.ContentInput()
			}), name == "live")
			assert.Equal(t, slices.ContainsFunc(refs, func(ref manifest.Reference) bool {
				return ref.NamedResource == unrelated.Named()
			}), false)
			assert.Equal(t, len(original.refs), 0)
			assert.Equal(t, len(l.Index.Readers["repository.yaml"]), 1)
			assert.Equal(t, len(l.Index.Readers["secret.yaml"]), 1)
			assert.Equal(t, len(l.Index.Readers["other-repository.yaml"]), 0)
			view, found := l.Occurrence(release.Named())
			assert.Equal(t, found, true)
			assert.Equal(t, slices.Contains(view.Reverse, repository.Named()), true)
			if name == "already derived" {
				assert.Equal(t, view.DerivedInputs, 1)
				assert.Diff(t, view.Reverse, []manifest.NamedResource{repository.Named()})
			}
			for _, file := range []string{"repository.yaml", "secret.yaml"} {
				l.Options.Changes = detectChanges(t, []string{file}, []string{file})
				configureSelection(t, l, selection.Request{Changed: true})
				proposal, err := prepareSelection(t.Context(), t, l, selection.PrepareRequest{Invocation: true})
				assert.NoError(t, err)
				assert.Equal(t, slices.Contains(proposal.Needed, release.Named()), true)
				assert.Equal(t, slices.Contains(proposal.Needed, unrelated.Named()), false)
				assert.Equal(t, len(proposal.Request.History), 0)
			}
		})
	}
}

func TestReadReference_ConcurrentChartWalks(t *testing.T) {
	t.Parallel()
	for _, distinct := range []bool{false, true} {
		name := "matching"
		if distinct {
			name = "unequal mutable material"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				l := New(store.New())
				defer l.Close()
				walks := make(chan string, 2)
				release := make(chan struct{})
				newInput := func(file string) *store.SourceArtifact {
					return &store.SourceArtifact{FS: &chartOpenObserver{
						FS: fstest.MapFS{
							"chart/Chart.yaml": {Data: []byte(manifesttest.ChartMetadata("chart", "1.0.0"))},
							file:               {},
						},
						onChart: func() {
							walks <- file
							<-release
						},
					}}
				}
				const before, after = "chart/templates/before.yaml", "chart/templates/after.yaml"
				first := newInput(before)
				second, secondFile := first.WithReads(new(store.ReadSet)), before
				if distinct {
					second, secondFile = newInput(after), after
					assert.Equal(t, first.Input(store.ArtifactContent), second.Input(store.ArtifactContent))
				}
				ref := manifest.Reference{Use: "artifact", ArtifactOnly: true, ChartPath: "chart"}
				a, b := make(chan selection.SourceReadPaths, 1), make(chan selection.SourceReadPaths, 1)
				go func() { a <- l.ReadReference(t.Context(), &selection.SourceReadRequest{Reference: &ref, Input: first}) }()
				assert.Equal(t, <-walks, before)
				go func() {
					b <- l.ReadReference(t.Context(), &selection.SourceReadRequest{Reference: &ref, Input: second})
				}()
				synctest.Wait()
				assert.Equal(t, len(walks), 1)
				assert.Equal(t, <-walks, secondFile)
				close(release)

				owner, waiter := <-a, <-b
				assert.Equal(t, owner.Complete, true)
				assert.Equal(t, waiter.Complete, true)
				assert.Equal(t, slices.Contains(owner.Files, before), true)
				assert.Equal(t, slices.Contains(waiter.Files, secondFile), true)
				if distinct {
					assert.Equal(t, slices.Contains(waiter.Files, before), false)
				} else {
					assert.Diff(t, waiter, owner)
				}
				assert.Equal(t, len(walks), 0)
			})
		})
	}
}

type chartOpenObserver struct {
	fs.FS

	onChart func()
}

func (f *chartOpenObserver) Open(name string) (fs.File, error) {
	if name == "chart/Chart.yaml" {
		f.onChart()
	}
	return f.FS.Open(name)
}
