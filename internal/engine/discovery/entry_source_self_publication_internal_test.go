package discovery

import (
	"errors"
	"io/fs"
	"testing"

	fluxmeta "github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_PublishSelfSource(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(t, root, "apps/file", "local material")
	st := store.New()
	result, err := Run(t.Context(), Config{Path: root, Store: st, SelfURLs: []string{"https://fixture.invalid/self"}})
	assert.NoError(t, err)
	t.Cleanup(result.Close)
	parsed, err := manifest.ParseDoc(
		manifesttest.Document(manifesttest.GitRepository("apps", "self", "ssh://git@fixture.invalid/self.git")),
		manifest.ParseDocOptions{},
	)
	assert.NoError(t, err)
	id := parsed.Object.Named()
	st.AddObject(parsed.Object)
	published, err := result.Admission.Publish(
		t.Context(),
		id,
		aliasRequestReads(t, st, id),
		func(child store.Child) (bool, error) {
			assert.Equal(t, child.Obj == parsed.Object, true)
			assert.Equal(t, st.GetArtifact(id, store.ArtifactContent) == nil, true)
			return true, nil
		},
	)
	assert.NoError(t, err)
	assert.Equal(t, published, true)
	assert.Equal(t, st.GetArtifact(id, store.ArtifactContent) == nil, true)
	assert.NoError(t, constructAdmissionTest(t.Context(), result.Admission, id))
	material := st.GetArtifact(id, store.ArtifactContent).(*store.SourceArtifact)
	data, err := fs.ReadFile(material.FS, "apps/file")
	assert.NoError(t, err)
	assert.Equal(t, string(data), "local material")
	assert.Equal(t, st.GetObject(id) == parsed.Object, true)
	assert.Equal(t, result.Admission.resolvedSources.snapshot()[id].synthetic, false)
}

func TestAdmission_ProjectedBootstrapReusesCheckout(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		spec         sourcev1.GitRepositorySpec
		sourceIgnore string
		excludesFile bool
		wantProvider store.SourceProvider
	}{
		{name: "default", wantProvider: store.ProviderInput},
		{
			name: "ignore", spec: sourcev1.GitRepositorySpec{Ignore: new("/other/file")},
			excludesFile: true, wantProvider: store.ProviderAlias,
		},
		{
			name:         "include",
			spec:         sourcev1.GitRepositorySpec{Include: []sourcev1.GitRepositoryInclude{{GitRepositoryRef: fluxmeta.LocalObjectReference{Name: "included"}, FromPath: "apps", ToPath: "included"}}},
			wantProvider: store.ProviderAlias,
		},
		{
			name: "sparse", spec: sourcev1.GitRepositorySpec{SparseCheckout: []string{"apps"}},
			excludesFile: true, wantProvider: store.ProviderAlias,
		},
		{name: "submodules", spec: sourcev1.GitRepositorySpec{RecurseSubmodules: true}, wantProvider: store.ProviderFetch},
		{
			name: "admitted policy", sourceIgnore: "/other/file",
			excludesFile: true, wantProvider: store.ProviderAlias,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			testutil.WriteFile(t, root, "apps/file", "local material")
			testutil.WriteFile(t, root, "other/file", "outside apps")
			if tc.sourceIgnore != "" {
				testutil.WriteFile(t, root, ".sourceignore", tc.sourceIgnore+"\n")
			}
			const url = "https://fixture.invalid/self"
			spec := tc.spec
			spec.URL = url
			spec.Reference = &sourcev1.GitRepositoryRef{Name: "refs/heads/main"}
			if spec.RecurseSubmodules {
				repo := testutil.GitInit(t, root)
				head := testutil.GitCommitAll(t, repo, "checkout", &git.CommitOptions{
					Author: &object.Signature{Name: "test", Email: "test@example.com"},
				})
				spec.Reference = &sourcev1.GitRepositoryRef{Commit: head.String()}
			}

			result, err := Run(t.Context(), Config{Path: root, Store: store.New(), SelfURLs: []string{url}})
			assert.NoError(t, err)
			t.Cleanup(result.Close)
			admission := result.Admission
			checkout := admission.Input()
			assert.Equal(t, checkout.Provider, store.ProviderInput)
			checkoutPolicy := gittree.PolicyKey(inputprojection.Authored(checkout).FS)
			assert.Equal(t, checkoutPolicy == gittree.DefaultSourcePolicyKey, tc.sourceIgnore == "")

			id := manifest.BootstrapSourceID
			source, err := manifest.ParseDoc(
				manifesttest.Document(&sourcev1.GitRepository{Name: id.Name, Namespace: id.Namespace, Spec: spec}),
				manifest.ParseDocOptions{},
			)
			assert.NoError(t, err)
			request := sourceRequest{object: source.Object, projected: true}
			if tc.wantProvider == store.ProviderInput {
				planned, planErr := admission.resolve(t.Context(), id, &request)
				assert.NoError(t, planErr)
				assert.Equal(t, planned.provider, store.ProviderAlias)
			}

			var reads store.ReadSet
			reads.Init(admission.store, id, nil)
			defer reads.Retire()
			request.reads = &reads
			selected, err := admission.resolve(t.Context(), id, &request)
			assert.NoError(t, err)
			assert.Equal(t, selected.object, source.Object)
			assert.Equal(t, selected.provider, tc.wantProvider)
			if tc.wantProvider == store.ProviderInput {
				assert.Equal(t, selected.artifact, checkout)
				return
			}
			if tc.wantProvider == store.ProviderFetch {
				assert.Equal(t, selected.artifact, nil)
				// Recursive acquisition returns before resolve can test checkout reuse.
				assert.Equal(t, selected.usesFullGitCheckout(), false)
				return
			}
			assert.FatalIf(t, !selected.artifact.Available(), "expected an available alias view")
			assert.Equal(t, selected.artifact == checkout, false)
			_, err = fs.Stat(selected.artifact.FS, "apps/file")
			assert.NoError(t, err)
			_, err = fs.Stat(selected.artifact.FS, "other/file")
			if tc.excludesFile {
				assert.Equal(t, errors.Is(err, fs.ErrNotExist), true)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestAdmission_ReachedBootstrapReusesMembers(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, sourceIgnore, specIgnore   string
		reuse, excludesFile, otherSource bool
	}{
		{name: "inherited ignore", sourceIgnore: "/unrelated\n", reuse: true},
		{name: "equivalent spec ignore", specIgnore: "/unrelated\n", reuse: true},
		{name: "different members", specIgnore: "/apps/file\n", excludesFile: true},
		{
			name: "different members of same count", sourceIgnore: "/apps/control\n",
			specIgnore: "!/apps/control\n/apps/file\n", excludesFile: true,
		},
		{name: "installer from another source", sourceIgnore: "/unrelated\n", otherSource: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const url = "https://fixture.invalid/self"
			root := t.TempDir()
			testutil.WriteFile(t, root, ".gitignore", "unrelated/\n")
			testutil.WriteFile(t, root, "apps/file", "local material")
			testutil.WriteFile(t, root, "apps/control", "other material")
			if tc.sourceIgnore != "" {
				testutil.WriteFile(t, root, ".sourceignore", tc.sourceIgnore)
			}
			result, err := Run(t.Context(), Config{Path: root, Store: store.New(), SelfURLs: []string{url}})
			assert.NoError(t, err)
			t.Cleanup(result.Close)
			admission := result.Admission
			checkout := admission.Input()
			id := manifest.BootstrapSourceID
			source := &manifest.GitRepository{
				Name: id.Name, Namespace: id.Namespace,
				URL: url, Ignore: new(tc.specIgnore),
			}
			application := &manifest.Kustomization{Name: id.Name, Namespace: id.Namespace}
			selected, err := admission.resolve(t.Context(), id, &sourceRequest{
				object: source, projected: true,
				sync: &syncSource{source: source, application: application, installerUsesSyncSource: !tc.otherSource},
			})
			assert.NoError(t, err)
			assert.FatalIf(t, !selected.artifact.Available(), "expected an available bootstrap source")
			assert.Equal(t, selected.artifact == checkout, tc.reuse)
			assert.Equal(t, selected.artifact.LocalPath == checkout.LocalPath, tc.reuse)
			assert.Equal(t, gittree.PreservesMembers(checkout.FS, selected.artifact.FS), !tc.excludesFile)
			_, err = fs.Stat(selected.artifact.FS, "apps/file")
			if tc.excludesFile {
				assert.Equal(t, errors.Is(err, fs.ErrNotExist), true)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestAdmission_ProvisionalBootstrapKeepsCheckout(t *testing.T) {
	t.Parallel()
	const url = "https://fixture.invalid/self"
	root := t.TempDir()
	testutil.WriteFile(t, root, ".gitignore", "unrelated/\n")
	testutil.WriteFile(t, root, ".sourceignore", "/unrelated.md\n")
	testutil.WriteFile(t, root, "apps/file", "local material")
	st := store.New()
	result, err := Run(t.Context(), Config{Path: root, Store: st, SelfURLs: []string{url}})
	assert.NoError(t, err)
	t.Cleanup(result.Close)
	admission := result.Admission
	checkout := admission.Input()
	id := manifest.BootstrapSourceID
	st.DeleteObject(id)
	st.SetArtifact(id, checkout)
	owner := &manifest.Kustomization{Name: "installer", Namespace: id.Namespace}
	st.AddObject(owner)
	source := &manifest.GitRepository{Name: id.Name, Namespace: id.Namespace, URL: url}
	st.RecordEmitted(owner.Named(), &store.Emission{Children: []store.Child{{
		Obj: source, Generated: true, VisibleGeneration: true,
	}}}, nil)
	reads := aliasRequestReads(t, st, id)
	selected, err := admission.resolve(t.Context(), id, &sourceRequest{object: source, reads: reads})
	assert.NoError(t, err)
	assert.Equal(t, selected.provisional, true)
	assert.Equal(t, selected.provider, store.ProviderInput)
	assert.Equal(t, selected.artifact, checkout)
}
