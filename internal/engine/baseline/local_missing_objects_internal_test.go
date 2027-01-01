package baseline

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	objectcache "github.com/go-git/go-git/v6/plumbing/cache"
	"github.com/go-git/go-git/v6/plumbing/filemode"
	gitindex "github.com/go-git/go-git/v6/plumbing/format/index"
	"github.com/go-git/go-git/v6/plumbing/format/packfile"
	"github.com/go-git/go-git/v6/plumbing/object"
	"github.com/go-git/go-git/v6/plumbing/protocol"
	"github.com/go-git/go-git/v6/plumbing/protocol/capability"
	"github.com/go-git/go-git/v6/plumbing/transport"
	"github.com/go-git/go-git/v6/plumbing/transport/file"
	"github.com/go-git/go-git/v6/storage"
	"github.com/go-git/go-git/v6/storage/filesystem"
	"github.com/go-git/go-git/v6/storage/memory"
	"oras.land/oras-go/v2/content/oci"

	"github.com/home-operations/flate/internal/engine/change"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	sourcegit "github.com/home-operations/flate/internal/engine/source/git"
	"github.com/home-operations/flate/internal/engine/source/gitrepo"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/networktest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAutoResolve_LocalBaseMissingObjects(t *testing.T) {
	t.Parallel()
	for _, missing := range []string{
		"tree", "nested_tree", "clean_candidate_blob", "policy_membership_missing_blob",
		"policy_removal_missing_blob", "policy_only_removal_missing_blob",
	} {
		t.Run(missing, func(t *testing.T) {
			t.Parallel()
			testAutoResolveLocalBaseMissingObjectsCase(t, missing)
		})
	}
}

func testAutoResolveLocalBaseMissingObjectsCase(t *testing.T, missing string) {
	t.Helper()

	root, origin := testutil.TempDir(t), t.TempDir()
	pin := initRepoWithFile(t, root, "apps/file.yaml", "base")
	headPath, headBody, currentBody := "apps/file.yaml", "head", "head"
	switch missing {
	case "policy_membership_missing_blob":
		pin = writeAndCommit(t, root, "apps/.sourceignore", ".sourceignore\nfile.yaml\n")
		headPath, headBody, currentBody = "apps/.sourceignore", ".sourceignore\n", "base"
	case "policy_removal_missing_blob":
		// A mode-only change routes the unchanged bytes through the historical object reader.
		assert.NoError(t, os.Chmod(filepath.Join(root, "apps", "file.yaml"), 0o700))
		fallthrough
	case "policy_only_removal_missing_blob":
		headPath, headBody, currentBody = "apps/.sourceignore", ".sourceignore\nfile.yaml\n", "base"
	}
	repo := openHelper(t, root)
	setRef(t, repo, plumbing.NewBranchReferenceName("selected"), pin)
	writeAndCommit(t, root, headPath, headBody)
	testutil.CopyTree(t, root, origin)
	advanced := writeAndCommit(t, origin, "apps/file.yaml", "moving remote")
	remote := openHelper(t, origin)
	setRef(t, remote, plumbing.NewBranchReferenceName("selected"), advanced)
	setRef(t, remote, plumbing.NewBranchReferenceName("pinned"), pin)
	url := filepath.Join(origin, ".git")
	addOrigin(t, root, url)
	commit, err := repo.CommitObject(pin)
	assert.NoError(t, err)
	tree, err := commit.Tree()
	assert.NoError(t, err)
	absent := tree.Hash
	switch missing {
	case "nested_tree":
		entry, localErr := tree.FindEntry("apps")
		assert.NoError(t, localErr)
		absent = entry.Hash
	case "tree":
	default:
		entry, localErr := tree.FindEntry("apps/file.yaml")
		assert.NoError(t, localErr)
		absent = entry.Hash
	}
	oid := absent.String()
	objectPath := filepath.Join(root, ".git", "objects", oid[:2], oid[2:])
	assert.NoError(t, os.Remove(objectPath))
	repo = openHelper(t, root)
	_, err = repo.CommitObject(pin)
	assert.NoError(t, err)
	wt, err := repo.Worktree()
	assert.NoError(t, err)
	status, err := wt.Status()
	assert.NoError(t, err)
	assert.Equal(t, status.IsClean(), true)
	if missing == "policy_membership_missing_blob" {
		location, localErr := gitrepo.Locate(t.Context(), root, "")
		assert.NoError(t, localErr)
		directory, localErr := admitLocation(t.Context(), location, manifest.WorkScope{})
		assert.NoError(t, localErr)
		t.Cleanup(func() { _ = directory.Close() })
		input := directory.Artifact()
		entries, comparison, localErr := treeEntries(t.Context(), repo.Storer, tree.Hash, nil)
		assert.NoError(t, localErr)
		s := selection{
			repo:     repo,
			worktree: comparisonWorktree(t, input.FS.(*gittree.FS)),
			current:  input.FS.(*gittree.FS),
		}
		candidates, warnings, localErr := s.candidates(t.Context(), entries, comparison)
		assert.NoError(t, localErr)
		assert.Equal(t, len(warnings), 0)
		assert.Diff(t, slices.Sorted(maps.Keys(candidates)), []string{"apps/.sourceignore"})
	}
	owner := cachetest.New(t, "", sourcecache.New)
	var identity string
	network := networktest.New(t)
	var calls atomic.Int32
	server := file.NewTransport(file.Options{})
	connect := func(ctx context.Context, request sourcegit.TransportRequest) (sourcegit.Connection, error) {
		calls.Add(1)
		assert.Equal(t, request.URL.Path, url)
		assert.Equal(t, request.Command, transport.UploadPackService)
		return server.Connect(
			ctx,
			&transport.Request{
				URL:      request.URL,
				Command:  request.Command,
				Protocol: protocol.Version(request.Protocol),
			},
		)
	}
	for round := range 2 {
		routes := sourcegit.Transports{"file": connect}
		initialCalls := calls.Load()
		location, localErr := gitrepo.Locate(t.Context(), root, "")
		assert.NoError(t, localErr)
		initial, localErr := (&selection{repo: repo, owner: owner, network: network, transports: routes}).resolve(
			t.Context(),
			location,
			"selected",
		)
		assert.NoError(t, localErr)
		assert.Equal(t, initial.Hash, pin)
		assert.Equal(t, calls.Load(), initialCalls)
		res, err := AutoResolve(
			t.Context(),
			Config{
				Path:          filepath.Join(root, "apps"),
				Base:          "selected",
				Cache:         owner,
				Network:       network,
				GitTransports: routes,
			},
		)
		routes["file"] = func(context.Context, sourcegit.TransportRequest) (sourcegit.Connection, error) {
			return nil, errors.New("caller changed transport after admission")
		}
		resolvedCalls := calls.Load()
		assert.NoError(t, err)
		assert.Equal(t, res.BaseInput.Revision, pin.String())
		assert.Diff(t, res.Source.Metadata, map[string]string{"baseline-selection": "explicit base revision=selected"})
		selected, admitted := admittedChanges(t, res)
		assert.Diff(t, selected.Paths(), []string{"apps/file.yaml"})
		label := filepath.Join(root, ".flate-base", pin.String())
		assert.Equal(t, res.Source.LocalPath, root)
		assert.Equal(t, res.Source.LocalRoot, root)
		assert.Equal(t, res.Source.Key, "")
		assert.Equal(t, res.BaseInput.LocalPath, label)
		assert.Equal(t, res.BaseInput.LocalRoot, root)
		assert.Equal(t, res.ScanPath, filepath.Join(root, "apps"))
		assert.Equal(t, res.BaseScanPath, filepath.Join(label, "apps"))
		assert.Diff(t, res.SelfURLs, []string{url})
		assert.FatalIf(t, res.BaseInput.Key == "", "%v", "baseline identity is empty")
		if round == 0 {
			identity = res.BaseInput.Key
		}
		assert.Equal(t, res.BaseInput.Key, identity)
		assert.Equal(t, res.BaseInput.Content, res.BaseInput.Key)
		assert.Equal(t, res.BaseInput.Kind, manifest.KindGitRepository)
		before, err := fs.ReadFile(res.BaseInput.FS, "apps/file.yaml")
		assert.NoError(t, err)
		assert.Equal(t, string(before), "base")
		reusedLocalBody := missing == "policy_membership_missing_blob" || missing == "policy_only_removal_missing_blob"
		assert.Equal(t, resolvedCalls > initialCalls, !reusedLocalBody)
		after, readErr := fs.ReadFile(res.Source.FS, "apps/file.yaml")
		assert.NoError(t, readErr)
		assert.Equal(t, string(after), currentBody)
		switch missing {
		case "policy_removal_missing_blob", "policy_only_removal_missing_blob":
			before, readErr := fs.ReadFile(admitted[manifest.TreeBase].FS, "apps/file.yaml")
			assert.NoError(t, readErr)
			assert.Equal(t, string(before), "base")
			assertPolicyRemoval(t, selected, admitted[manifest.TreeHead].FS)
		case "policy_membership_missing_blob":
			for _, mode := range []gittree.ViewMode{gittree.Direct, gittree.Source} {
				derived, derivedIdentity, localErr := gittree.New(t.Context(), nil, plumbing.ZeroHash,
					gittree.ViewOptions{Mode: mode, Current: res.BaseInput.FS})
				assert.NoError(t, localErr)
				data, readErr := fs.ReadFile(derived, "apps/file.yaml")
				if mode == gittree.Direct {
					assert.NoError(t, readErr)
					assert.Equal(t, string(data), "base")
					assert.Equal(t, derivedIdentity, identity)
					data, readErr = fs.ReadFile(derived, "apps/.sourceignore")
					assert.NoError(t, readErr)
					assert.Equal(t, string(data), ".sourceignore\nfile.yaml\n")
				} else {
					assert.Equal(t, errors.Is(readErr, fs.ErrNotExist), true)
				}
			}
		}
		assert.Equal(t, calls.Load(), resolvedCalls)
		assert.Equal(t, errors.Is(repo.Storer.HasEncodedObject(absent), plumbing.ErrObjectNotFound), true)
		_, err = os.Stat(objectPath)
		assert.Equal(t, errors.Is(err, fs.ErrNotExist), true)
	}
}

func assertPolicyRemoval(t *testing.T, selected *change.Set, current fs.FS) {
	t.Helper()
	const name = "apps/file.yaml"
	_, err := fs.ReadFile(current, name)
	assert.ErrorIf(t, !errors.Is(err, fs.ErrNotExist), "current view admitted excluded file: %v", err)
	present, known := selected.Present(manifest.TreeBase, name)
	assert.ErrorIf(t, !present || !known, "base membership: present=%t known=%t", present, known)
	present, known = selected.Present(manifest.TreeHead, name)
	assert.ErrorIf(t, present || !known, "current membership: present=%t known=%t", present, known)
}

func TestSelection_TransferBodiesRetriesOmittedBlob(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	const want = "requested body\n"
	pin := initRepoWithFile(t, dir, "a.yaml", want)
	source := openHelper(t, dir).Storer
	commit, err := object.GetCommit(source, pin)
	assert.NoError(t, err)
	tree, err := commit.Tree()
	assert.NoError(t, err)
	body := tree.Entries[0].Hash
	caps := new(capability.List)
	caps.Set(capability.AllowReachableSHA1InWant)
	caps.Set(capability.Shallow)
	var partial, full bytes.Buffer
	_, err = packfile.NewEncoder(&partial, source, false).Encode([]plumbing.Hash{pin, tree.Hash}, 0)
	assert.NoError(t, err)
	_, err = packfile.NewEncoder(&full, source, false).Encode([]plumbing.Hash{pin, tree.Hash, body}, 0)
	assert.NoError(t, err)
	storageErr := errors.New("file object lookup failed")
	for _, tc := range []struct {
		name                string
		alreadyFull, cancel bool
		responsePins        []bool
		wantErr             error
	}{
		{name: "retry supplies blob", responsePins: []bool{false, true}},
		{name: "retry omits blob", responsePins: []bool{false, false}, wantErr: plumbing.ErrObjectNotFound},
		{name: "already full", alreadyFull: true, responsePins: []bool{false}, wantErr: plumbing.ErrObjectNotFound},
		{name: "canceled probe", cancel: true, responsePins: []bool{false}, wantErr: context.Canceled},
		{name: "probe storage error", responsePins: []bool{false}, wantErr: storageErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			client := &fetchPolicyTransport{
				capabilities: caps, missingPack: partial.Bytes(), pack: full.Bytes(), responsePins: tc.responsePins,
			}
			lower := memory.NewStorage()
			var upper storage.Storer = memory.NewStorage()
			hashes := []plumbing.Hash{body}
			var probed []plumbing.Hash
			if tc.cancel || errors.Is(tc.wantErr, storageErr) {
				hashes = append(hashes, fetchBlob(t, lower, "second body"))
				upper = &bodyProbeStorage{Storer: upper, has: func(hash plumbing.Hash) error {
					probed = append(probed, hash)
					if tc.cancel {
						cancel()
						return nil
					}
					return storageErr
				}}
			}
			s := selection{base: &resolution{
				Repo:   &git.Repository{Storer: lower},
				remote: &baseRemote{client: client, pin: pin, full: tc.alreadyFull},
			}}
			err := s.transferBodies(ctx, upper, hashes)
			assert.Equal(t, client.opened, len(tc.responsePins))
			assert.FatalIf(t, len(client.requests) != len(tc.responsePins),
				"requests = %d, want %d", len(client.requests), len(tc.responsePins))
			assert.Diff(t, client.requests[0].Wants, []plumbing.Hash{body})
			if len(tc.responsePins) == 2 {
				assert.Diff(t, client.requests[1].Wants, []plumbing.Hash{pin})
				assert.Equal(t, string(client.requests[1].Filter), "")
			}
			if tc.cancel || errors.Is(tc.wantErr, storageErr) {
				assert.Diff(t, probed, []plumbing.Hash{body})
			}
			if tc.wantErr != nil {
				assert.FatalIf(t, !errors.Is(err, tc.wantErr), "transfer returned %v, want %v", err, tc.wantErr)
				return
			}
			assert.NoError(t, err)
			blob, err := object.GetBlob(upper, body)
			assert.NoError(t, err)
			reader, err := blob.Reader()
			assert.NoError(t, err)
			data, err := io.ReadAll(reader)
			assert.NoError(t, errors.Join(err, reader.Close()))
			assert.Equal(t, string(data), want)
		})
	}
}

type bodyProbeStorage struct {
	storage.Storer

	has func(plumbing.Hash) error
}

func (s *bodyProbeStorage) HasEncodedObject(hash plumbing.Hash) error { return s.has(hash) }

func TestSelection_AcquireBodiesProbeErrors(t *testing.T) {
	t.Parallel()
	storageErr := errors.New("file object lookup failed")
	for _, tc := range []struct {
		name         string
		err          error
		missingFirst bool
	}{
		{name: "canceled probe", err: context.Canceled},
		{name: "storage error", err: storageErr},
		{name: "storage error after missing object", err: storageErr, missingFirst: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			root := t.TempDir()
			pin := initRepoWithFile(t, root, "one.yaml", "one")
			addOrigin(t, root, "file:///fixture")
			location, err := gitrepo.Locate(ctx, root, "")
			assert.NoError(t, err)
			directory, err := admitLocation(ctx, location, manifest.WorkScope{})
			assert.NoError(t, err)
			t.Cleanup(func() { _ = directory.Close() })
			var probed []plumbing.Hash
			var opened atomic.Int32
			lower := memory.NewStorage()
			first := plumbing.NewHash(strings.Repeat("1", 40))
			second := plumbing.NewHash(strings.Repeat("2", 40))
			repo := &git.Repository{Storer: &bodyProbeStorage{Storer: lower, has: func(hash plumbing.Hash) error {
				probed = append(probed, hash)
				if tc.missingFirst && hash == first {
					return plumbing.ErrObjectNotFound
				}
				if errors.Is(tc.err, context.Canceled) {
					cancel()
					return nil
				}
				return tc.err
			}}}
			s := selection{
				current: directory.Artifact().FS.(*gittree.FS),
				network: networktest.New(t),
				base:    &resolution{Repo: repo, Hash: pin},
				transports: sourcegit.Transports{"file": func(context.Context, sourcegit.TransportRequest) (
					sourcegit.Connection, error,
				) {
					opened.Add(1)
					return nil, errors.New("unexpected remote acquisition")
				}},
			}
			entries := map[string]object.TreeEntry{"one.yaml": {Hash: first}, "two.yaml": {Hash: second}}
			err = s.acquireBodies(ctx, entries, map[string]bool{"one.yaml": true, "two.yaml": true})
			assert.Equal(t, opened.Load(), 0)
			assert.FatalIf(t, !errors.Is(err, tc.err), "acquisition returned %v, want %v", err, tc.err)
			wantProbed := []plumbing.Hash{first}
			if tc.missingFirst {
				wantProbed = append(wantProbed, second)
			}
			assert.Diff(t, probed, wantProbed)
		})
	}
}

func TestWalkBaseTree_Guards(t *testing.T) {
	t.Parallel()
	storer := memory.NewStorage()
	body := fetchBlob(t, storer, "body")
	empty := &plumbing.MemoryObject{}
	assert.NoError(t, (&object.Tree{}).Encode(empty))
	child, err := storer.SetEncodedObject(empty)
	assert.NoError(t, err)
	tree := &object.Tree{Entries: []object.TreeEntry{
		{Name: "leaf", Hash: body, Mode: filemode.Regular},
		{Name: "nested", Hash: child, Mode: filemode.Dir},
	}}
	encoded := &plumbing.MemoryObject{}
	assert.NoError(t, tree.Encode(encoded))
	valid, err := storer.SetEncodedObject(encoded)
	assert.NoError(t, err)

	const invalidName = ".."
	invalidTree := &plumbing.MemoryObject{}
	invalidTree.SetType(plumbing.TreeObject)
	_, err = invalidTree.Write(append([]byte("100644 "+invalidName+"\x00"), body.Bytes()...))
	assert.NoError(t, err)
	invalid, err := storer.SetEncodedObject(invalidTree)
	assert.NoError(t, err)
	_, pathErr := (&gitindex.Index{}).Add(invalidName)
	pathCause := errors.Unwrap(pathErr)
	assert.FatalIf(t, pathCause == nil, "expected wrapped path validator error, got %v", pathErr)

	for _, tc := range []struct {
		name    string
		start   baseTreePath
		cancel  bool
		wantErr error
		visited []string
	}{
		{name: "invalid name", start: baseTreePath{hash: invalid}, wantErr: pathCause, visited: []string{""}},
		{
			name: "depth boundary", start: baseTreePath{hash: valid, depth: 1024},
			wantErr: object.ErrMaxTreeDepth, visited: []string{"", "leaf"},
		},
		{
			name: "canceled during walk", start: baseTreePath{hash: valid}, cancel: true,
			wantErr: context.Canceled, visited: []string{"", "leaf"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var visited []string
			err := walkBaseTree(
				ctx,
				storer,
				tc.start,
				func(name string, _ object.TreeEntry, _ plumbing.EncodedObject, _ []object.TreeEntry) error {
					visited = append(visited, name)
					if tc.cancel && name == "leaf" {
						cancel()
					}
					return nil
				},
			)
			assert.FatalIf(t, !errors.Is(err, tc.wantErr), "walk returned %v, want %v", err, tc.wantErr)
			assert.Diff(t, visited, tc.visited)
		})
	}
}

func TestSelection_AcquireBodiesCacheKeys(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	initRepoWithFile(t, root, "one.yaml", "one")
	writeAndCommit(t, root, "nested/child.yaml", "child")
	pin := writeAndCommit(t, root, "two.yaml", "two")
	origin := openHelper(t, root)
	commit, err := origin.CommitObject(pin)
	assert.NoError(t, err)
	tree, err := commit.Tree()
	assert.NoError(t, err)
	entries, _, err := treeEntries(t.Context(), origin.Storer, tree.Hash, nil)
	assert.NoError(t, err)
	partial := memory.NewStorage()
	assert.NoError(t, copyMetadata(t.Context(), origin.Storer, partial, pin))
	caps := new(capability.List)
	caps.Set(capability.AllowReachableSHA1InWant)
	client := &fetchPolicyTransport{capabilities: caps}
	client.upload = func() {
		var packed bytes.Buffer
		_, encodeErr := packfile.NewEncoder(&packed, origin.Storer, false).
			Encode(client.requests[len(client.requests)-1].Wants, 0)
		assert.NoError(t, encodeErr)
		client.pack = packed.Bytes()
	}
	repo := &git.Repository{Storer: partial}
	cacheRoot := t.TempDir()
	s := selection{
		repo: repo,
		base: &resolution{
			Hash: pin, Repo: repo,
			remote: &baseRemote{client: client, url: "file:///fixture", pin: pin},
		},
		owner: cachetest.New(t, cacheRoot, sourcecache.New),
	}
	assertBody := func(name string) {
		t.Helper()
		blob, readErr := s.base.Repo.BlobObject(entries[name].Hash)
		assert.NoError(t, readErr)
		reader, readErr := blob.Reader()
		assert.NoError(t, readErr)
		body, readErr := io.ReadAll(reader)
		assert.NoError(t, reader.Close())
		assert.NoError(t, readErr)
		assert.Equal(t, string(body), strings.TrimSuffix(name, ".yaml"))
	}
	for _, name := range []string{"one.yaml", "two.yaml", "one.yaml", "two.yaml"} {
		assert.NoError(t, s.acquireBodies(t.Context(), entries, map[string]bool{name: true}))
		assertBody(name)
	}
	assert.Equal(t, len(client.requests), 2)

	both := map[string]bool{"one.yaml": true, "two.yaml": true}
	assert.NoError(t, s.acquireBodies(t.Context(), entries, both))
	assert.Diff(t, client.requests[2].Wants, []plumbing.Hash{entries["one.yaml"].Hash})
	assertBody("one.yaml")
	assertBody("two.yaml")
	previous := s.base.backing.Root()
	two := entries["two.yaml"].Hash.String()
	assert.NoError(t, s.base.backing.Remove(filepath.Join("objects", two[:2], two[2:])))
	assertBody("one.yaml")
	err = s.base.Repo.Storer.HasEncodedObject(entries["two.yaml"].Hash)
	assert.Equal(t, errors.Is(err, plumbing.ErrObjectNotFound), true)

	assert.NoError(t, s.owner.Close())
	copyDir := filepath.Dir(previous)
	marker := filepath.Base(filepath.Dir(filepath.Dir(copyDir)))
	store, err := oci.New(filepath.Join(cacheRoot, "oci"))
	assert.NoError(t, err)
	assert.NoError(t, store.Untag(t.Context(), marker))
	s.owner = cachetest.New(t, cacheRoot, sourcecache.New)
	s.base.Repo = repo
	assert.NoError(t, s.acquireBodies(t.Context(), entries, both))
	assert.ErrorIf(t, s.base.backing.Root() == previous, "recovery reused the copy with a missing blob")
	assertBody("one.yaml")
	assertBody("two.yaml")

	previous = s.base.backing.Root()
	nested, err := tree.FindEntry("nested")
	assert.NoError(t, err)
	oid := nested.Hash.String()
	assert.NoError(t, s.base.backing.Remove(filepath.Join("objects", oid[:2], oid[2:])))
	damaged := filesystem.NewStorageWithOptions(s.base.backing, objectcache.NewObjectLRU(0), filesystem.Options{})
	err = copyMetadata(t.Context(), damaged, memory.NewStorage(), pin)
	assert.Equal(t, errors.Is(err, plumbing.ErrObjectNotFound), true)
	assert.NoError(t, damaged.Close())

	assert.NoError(t, s.owner.Close())
	store, err = oci.New(filepath.Join(cacheRoot, "oci"))
	assert.NoError(t, err)
	assert.NoError(t, store.Untag(t.Context(), marker))
	s.owner = cachetest.New(t, cacheRoot, sourcecache.New)
	s.base.Repo = repo
	assert.NoError(t, s.acquireBodies(t.Context(), entries, both))
	assert.ErrorIf(t, s.base.backing.Root() == previous, "recovery reused the copy with a missing nested tree")
	repaired := filesystem.NewStorageWithOptions(s.base.backing, objectcache.NewObjectLRU(0), filesystem.Options{})
	childTree, err := object.GetTree(repaired, nested.Hash)
	assert.NoError(t, errors.Join(err, repaired.Close()))
	child, err := childTree.FindEntry("child.yaml")
	assert.NoError(t, err)
	assert.Equal(t, child.Hash, entries["nested/child.yaml"].Hash)
	assertBody("one.yaml")
	assertBody("two.yaml")
}
