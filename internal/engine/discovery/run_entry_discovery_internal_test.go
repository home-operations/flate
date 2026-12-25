package discovery

import (
	"encoding/json"
	"errors"
	"io/fs"
	"slices"
	"testing"
	"testing/fstest"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/loader"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRun_DiscoveryOnlyEntry(t *testing.T) {
	t.Parallel()
	const root = "/virtual/discovery-only"
	input := fstest.MapFS{
		"Taskfile.yaml": {
			Data: []byte(
				manifesttest.YAML(
					map[string]any{"version": "3", "tasks": map[string]any{"build": map[string][]bool{"cmds": {true}}}},
				),
			),
		},
		"clusters/a/sync.yaml": manifesttest.ManifestFile(manifesttest.Kustomization("apps", "a", "./clusters/a")),
		"clusters/b/sync.yaml": manifesttest.ManifestFile(manifesttest.Kustomization("apps", "b", "./clusters/b")),
	}
	st := store.New()
	observed := &entryGeneratorFS{FS: input}
	result, err := Run(
		t.Context(),
		testConfig(
			t,
			Config{
				Input: &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: observed},
				Path:  root,
				Store: st,
			},
		),
	)
	assert.NoError(t, err)
	assert.Equal(t, result.Binding, Binding{})
	assert.Equal(t, observed.calls.Load(), int64(0))
	for _, name := range []string{"a", "b"} {
		assert.FatalIf(
			t,
			st.GetObject(testutil.KustomizationID("apps", name)) == nil,
			"cluster %s was not discovered",
			name,
		)
	}
	for _, obj := range st.ListObjects(manifest.FluxKustomizeDomain, manifest.KindKustomization) {
		if obj.Named().ReportHidden() {
			t.Fatalf("discovery-only entry published %s", obj.Named())
		}
	}
}

func TestBegin_EntryDemandPackageReadFailure(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	input := &store.SourceArtifact{
		Provider: store.ProviderInput, LocalPath: root,
		FS: unreadableEntryFS{FS: fstest.MapFS{
			"kustomization.yaml": {Data: []byte(manifesttest.Resources())},
		}},
	}
	session, err := Begin(t.Context(), Config{Input: input, Path: root, Store: store.New()})
	if session != nil {
		t.Cleanup(session.Close)
	}
	assert.FatalIf(
		t, !errors.Is(err, manifest.ErrInput) || !errors.Is(err, fs.ErrPermission),
		"entry demand lost the package permission error: %v", err,
	)
	assert.Equal(t, session, nil)
}

func TestRun_EntryApplicationVersionedSourcePatch(t *testing.T) {
	t.Parallel()
	for _, version := range []struct{ flux, source, kind, field, prefix string }{
		{"2.5.x", "v1beta2", manifest.KindOCIRepository, "url", "oci://"},
		{"2.6.x", "v1", manifest.KindOCIRepository, "url", "oci://"},
		{"2.5.x", "v1beta2", manifest.KindBucket, "endpoint", ""},
		{"2.6.x", "v1", manifest.KindBucket, "endpoint", ""},
	} {
		t.Run(version.kind+"/"+version.flux, func(t *testing.T) {
			t.Parallel()
			const root = "/virtual/entry-version"
			files := fstest.MapFS{
				"workload.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "workload", nil)),
				"instance.yaml": manifesttest.ManifestFile(
					&fluxopv1.FluxInstance{Name: "instance", Namespace: "apps", Spec: fluxopv1.FluxInstanceSpec{
						Distribution: fluxopv1.Distribution{Version: version.flux},
						Sync: &fluxopv1.Sync{
							Name: "self",
							Kind: version.kind,
							URL:  version.prefix + "before.fixture.invalid",
							Ref:  "refs/heads/main",
							Path: "./",
						},
						Kustomize: &fluxopv1.Kustomize{
							Patches: []fluxpatch.Patch{
								manifesttest.SyncSourcePatch(
									version.kind,
									version.source,
									&metav1.ObjectMeta{Namespace: "apps", Name: "self"},
									version.prefix+"after.fixture.invalid",
								),
							},
						},
					}},
				),
			}
			st := store.New()
			source := manifest.NamedResource{
				Group: manifest.SourceDomain, Kind: version.kind, Namespace: "apps", Name: "self",
			}
			st.SetArtifact(source, &store.SourceArtifact{
				LocalPath: "/virtual/entry-version-alias", LocalRoot: root, Provider: store.ProviderAlias, FS: files,
			})
			cfg := testConfig(t, Config{
				Input: &store.SourceArtifact{
					Provider:  store.ProviderInput,
					LocalPath: root,
					FS:        files,
				},
				Path:  root,
				Store: st,
			})
			d := newDiscoverer(&cfg)
			_, err := d.resolveTestSources(t.Context(), false)
			assert.NoError(t, err)
			assert.NoError(t, d.loadManifestsTest(t.Context(), root, true))
			assert.Equal(t, d.binding.Producer, testutil.KustomizationID("apps", "self"))
			object, doc, output := st.GetEmission(source)
			defer output.Finish()
			assert.FatalIf(t, object == nil, "generated source %s missing", source)
			assert.Equal(t, object.Named(), source)
			spec, ok := doc["spec"].(map[string]any)
			assert.FatalIf(t, !ok, "generated source document = %v", doc)
			assert.Equal(t, spec[version.field], any(version.prefix+"after.fixture.invalid"))
			assert.Equal(t, manifest.DocAPIVersion(doc), manifest.SourceDomain+"/"+version.source)
		})
	}
}

func TestEntryCandidateReady_SourcePublication(t *testing.T) {
	t.Parallel()
	const root = "/virtual/pending-entry-owner"
	owner := &manifest.Kustomization{
		Name: "owner", Namespace: "apps", Path: "./entry",
		SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: manifest.KindGitRepository, Name: "pending"},
	}
	encoded, err := json.Marshal(testutil.ObjectDocument(owner))
	assert.NoError(t, err)
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
		"entry/kustomization.yaml": {Data: []byte(manifesttest.Resources("owner.yaml", "cm.yaml"))},
		"entry/owner.yaml":         {Data: encoded},
		"entry/cm.yaml": manifesttest.ManifestFile(
			manifesttest.ConfigMap("apps", "output", map[string]string{"source": "published"}),
		),
	}}
	st := store.New()
	st.AddObject(owner)
	d := newDiscoverer(new(testConfig(t, Config{Store: st, Input: input, Path: root + "/entry"})))
	t.Cleanup(d.Close)
	_, err = d.resolveTestSources(t.Context(), false)
	assert.NoError(t, err)
	d.loader.SourceRoot = root
	_, err = d.loader.Load(t.Context(), root+"/entry", manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	_, err = d.resolveEntrySources(t.Context(), true)
	assert.Equal(t, errors.Is(err, errPendingSources), true)
	sourceID := owner.EffectiveSourceID()
	published := d.resolvedSources.snapshot()[sourceID].artifact
	assert.FatalIf(t, published == nil, "missing selected local source")
	assert.Equal(t, st.GetArtifact(sourceID, store.ArtifactContent) == nil, true)
	var reads store.ReadSet
	reads.Init(st, owner.Named(), nil)
	t.Cleanup(reads.ReleaseCapture)
	t.Cleanup(reads.Retire)
	assert.Equal(t, d.entryCandidateReady(t.Context(), &reads, owner), true)
	assert.Equal(t, reads.Valid(), true)
	assert.Equal(t, bindEntryForTest(t, d, root), owner)
	assessment := d.admission().assessment
	assert.FatalIf(t, assessment == nil || !assessment.Valid(), "missing accepted entry assessment")
	assert.Equal(t, d.prepared[owner.Named()] == nil, true)
	_, _, emission := st.GetEmission(owner.Named())
	assert.Equal(t, emission.Complete, false)
	assert.Equal(t, len(emission.Manifests), 0)
	emission.Finish()

	st.SetArtifact(sourceID, published)
	st.UpdateStatus(sourceID, store.StatusInfo{Status: store.StatusReady, Reason: store.ReasonSucceeded})
	assert.Equal(t, reads.Valid(), false)
	assert.Equal(t, assessment.Valid(), false)
	prepared, err := d.prepareStandaloneEntry(t.Context(), root, d.loader, false)
	assert.NoError(t, err)
	assert.Equal(t, prepared, true)
	assert.Equal(t, d.binding.Producer, owner.Named())
	assert.Equal(t, d.binding.Source, sourceID)
	assert.Equal(t, st.GetDeclaration(owner.Named()), manifest.BaseManifest(owner))
	assert.Equal(t, d.admission().assessment != assessment, true)
	assert.Equal(t, d.admission().assessment.Valid(), true)
	frame := d.prepared[owner.Named()]
	assert.FatalIf(
		t,
		frame == nil || !frame.complete || frame.publication != loader.BuiltRegistered,
		"published source did not prepare retained owner",
	)
	assert.Equal(t, frame.source, published)
	children := make([]manifest.NamedResource, 0, len(frame.children))
	for _, child := range frame.children {
		children = append(children, child.Obj.Named())
	}
	output := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "output"}
	want := []manifest.NamedResource{output}
	slices.SortFunc(children, manifest.NamedResource.Compare)
	slices.SortFunc(want, manifest.NamedResource.Compare)
	assert.Diff(t, children, want)
	record, ok := d.loader.Index.Lookup(output)
	assert.Equal(t, ok, true)
	assert.Equal(t, record.Parent, owner.Named())
	assert.Diff(
		t,
		record.Productions,
		[]manifest.Production{{Owner: owner.Named(), Authored: output, Source: sourceID, File: "entry/cm.yaml"}},
	)
	body, err := fs.ReadFile(frame.source.FS, "entry/cm.yaml")
	assert.NoError(t, err)
	assert.Equal(
		t,
		string(body),
		manifesttest.YAML(manifesttest.ConfigMap("apps", "output", map[string]string{"source": "published"})),
	)
}
