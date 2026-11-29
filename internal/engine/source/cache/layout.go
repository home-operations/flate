package cache

import (
	"io/fs"
	"path/filepath"
	"strings"

	"github.com/go-git/go-git/v6/plumbing"
	"github.com/google/uuid"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

const (
	ociDir  = "oci"
	ociLock = "oci.lock"
)

func indexPath() string { return ociDir + string(filepath.Separator) + ocispec.ImageIndexFile }

func blobDir() string { return ociDir + string(filepath.Separator) + ocispec.ImageBlobsDir }

func blobPath(d digest.Digest) string {
	return filepath.Join(blobDir(), d.Algorithm().String(), d.Encoded())
}

func acquirePath(id string) string { return filepath.Join(ociDir, "acquire-"+id) }

const gitStaging = "staging"

func gitCommitDir(acquisition string, commit plumbing.Hash) string {
	return acquisition + "/" + commit.String()
}

func gitStagingDir(acquisition string) string { return acquisition + "/" + gitStaging }

func generationPath(id string) string      { return filepath.Join(ociDir, "git", filepath.FromSlash(id)) }
func gitObjectsPath(path string) string    { return filepath.Join(path, "objects") }
func gitObjectDataPath(path string) string { return filepath.Join(gitObjectsPath(path), "objects") }
func gitWorktreePath(path string) string   { return filepath.Join(path, "worktree") }

func validGitAcquisition(id string) bool {
	return digest.Digest("sha256:"+id).Validate() == nil
}

func validGitRevision(revision string) bool {
	hash, ok := plumbing.FromHex(revision)
	return ok && hash.String() == revision
}

func validGitCopyName(name string) bool {
	id, err := uuid.Parse(name)
	return err == nil && id.String() == name
}

func isGitRevisionDir(entry fs.DirEntry) bool {
	return entry.IsDir() && (entry.Name() == gitStaging || validGitRevision(entry.Name()))
}

func isGitCopyDir(entry fs.DirEntry) bool {
	return entry.IsDir() && validGitCopyName(entry.Name())
}

type gitCopyID struct {
	acquisition string
	revision    string
}

func gitMarkerCopy(id string, desc *ocispec.Descriptor) (gitCopyID, bool) {
	acquisition, rest, ok := strings.Cut(id, "/")
	if !ok || !validGitAcquisition(acquisition) {
		return gitCopyID{}, false
	}
	revision, name, ok := strings.Cut(rest, "/")
	if !ok || !validGitRevision(revision) || !validGitCopyName(name) {
		return gitCopyID{}, false
	}
	if desc.Size != int64(len(id)) || desc.Digest != digest.FromString(id) {
		return gitCopyID{}, false
	}
	return gitCopyID{acquisition: acquisition, revision: revision}, true
}
