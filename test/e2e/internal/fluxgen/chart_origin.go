package fluxgen

import (
	"math/rand/v2"
	"net/url"
	"path"
	"strconv"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	"github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	"helm.sh/helm/v4/pkg/registry"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	orasregistry "oras.land/oras-go/v2/registry"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	chartVersionKey = "version"
	digestPrefix    = 12
	pinsPerOrigin   = 2
	chartOrigins    = 1 + 3*pinsPerOrigin
)

// ChartOrigin records the publisher, available revisions and requested chart pin.
type ChartOrigin struct {
	Source    manifest.NamedResource `json:"source"`
	Name      string                 `json:"name"`
	Versions  []string               `json:"versions"`
	Selected  int                    `json:"selected"`
	PinDigest bool                   `json:"pinDigest,omitempty"`
	Digest    string                 `json:"digest,omitempty"`
}

func chooseChart(rng *rand.Rand, origin uint64, consumer, peer *Owner) *ChartOrigin {
	if origin == 0 {
		return nil
	}
	ns := consumer.Namespace
	if rng.Uint64()&1 != 0 {
		ns = system
	}
	kinds := [...]string{
		sourcev1.HelmRepositoryKind,
		sourcev1.OCIRepositoryKind,
		sourcev1.GitRepositoryKind,
		manifest.KindExternalArtifact,
	}
	kind := kinds[(origin-1)/pinsPerOrigin]
	suffix := strconv.FormatUint(rng.Uint64(), 36)
	c := &ChartOrigin{
		Source: manifest.NamedResource{
			Group:     sourcev1.GroupVersion.Group,
			Kind:      kind,
			Name:      peer.Name + "-" + suffix,
			Namespace: ns,
		},
		Name:     consumer.Name + "-" + suffix,
		Selected: int((origin - 1) % pinsPerOrigin),
	}
	const semverBound = 100
	series := strconv.Itoa(rng.IntN(semverBound)+1) + "." + strconv.Itoa(rng.IntN(semverBound)) + "."
	start := rng.IntN(semverBound)
	if kind == sourcev1.OCIRepositoryKind || kind == manifest.KindExternalArtifact {
		c.PinDigest = c.Selected != 0
		c.Selected = 0
		c.Versions = []string{series + strconv.Itoa(start)}
	} else {
		c.Versions = []string{series + strconv.Itoa(start), series + strconv.Itoa(start+1)}
	}
	return c
}

func (c *ChartOrigin) host() string { return c.Source.Name + ".invalid" }

func (c *ChartOrigin) url() string {
	u := url.URL{Host: c.host(), Scheme: "https"}
	switch c.Source.Kind {
	case sourcev1.OCIRepositoryKind:
		u.Scheme, u.Path = registry.OCIScheme, c.Name
	case sourcev1.GitRepositoryKind:
		u.Scheme, u.Path = "git", c.Name+".git"
	}
	return u.String()
}

func (c *ChartOrigin) declaration(release *helmv2.HelmRelease) string {
	metadata := metav1.ObjectMeta{Name: c.Source.Name, Namespace: c.Source.Namespace}
	interval := metav1.Duration{Duration: time.Minute}
	version := c.Versions[c.Selected]
	switch c.Source.Kind {
	case sourcev1.HelmRepositoryKind:
		release.Spec.Chart.Spec.Version = version
		return manifesttest.Manifests(&sourcev1.HelmRepository{
			ObjectMeta: metadata, Spec: sourcev1.HelmRepositorySpec{URL: c.url(), Interval: interval},
		}, release)
	case sourcev1.OCIRepositoryKind:
		return manifesttest.Manifests(c.ociRepository(), release)
	default:
		git := gitRepository(c.Source, c.url(), &sourcev1.GitRepositoryRef{Tag: "v" + version})
		git.Spec.SparseCheckout = []string{release.Spec.Chart.Spec.Chart}
		return manifesttest.Manifests(git, release)
	}
}

func (c *ChartOrigin) serve(tb testing.TB, plan *testfixture.Generated, namespace string) {
	tb.Helper()
	switch c.Source.Kind {
	case sourcev1.HelmRepositoryKind:
		c.serveHTTP(tb, plan, namespace)
	case sourcev1.OCIRepositoryKind:
		version := c.Versions[c.Selected]
		ref := orasregistry.Reference{Registry: c.host(), Repository: c.Name, Reference: version}
		c.Digest = serveRegistry(tb, plan, ref, valueChart(c.Name, namespace, version, true)).Digest.String()
	case sourcev1.GitRepositoryKind:
		repo := c.Source.Name
		s := &plan.Schema
		s.Repositories = append(s.Repositories, testfixture.Repository{
			Name: repo, Directory: repo, Remotes: []testfixture.Remote{
				{Name: remoteName, URL: c.url()}, {Name: repo, URL: localGitRepository(c.Source).Spec.URL},
			},
		})
		var parent string
		for i, version := range c.Versions {
			tag := "v" + version
			overlay, dir := "", repo
			if parent != "" {
				overlay = tag
				base := path.Join("overlays", overlay)
				s.Overlays = append(s.Overlays, testfixture.Overlay{Name: overlay, Directory: base})
				dir = path.Join(base, repo)
			}
			writeChart(
				plan.Files,
				path.Join(dir, chartutil.ChartsDir, c.Name),
				valueChart(c.Name, namespace, version, true),
			)
			config := manifesttest.ConfigMap(c.Source.Namespace, c.Name, map[string]string{chartVersionKey: version})
			plan.Files[path.Join(dir, c.Name, c.Name+".yaml")] = manifesttest.YAML(config)
			plan.Files[path.Join(dir, c.Name, kustFile)] = manifesttest.Resources(c.Name + ".yaml")
			commit := syncCommit(tag, parent, overlay, i)
			commit.Repository = repo
			commit.Refs = []string{
				plumbing.NewTagReferenceName(tag).String(),
				plumbing.Main.String(),
			}
			s.Commits = append(s.Commits, commit)
			parent = tag
		}
	}
}

func (c *ChartOrigin) inventory(owner *Owner) map[string]any {
	source := c.Source
	version, chart := c.Versions[c.Selected], ""
	switch source.Kind {
	case sourcev1.HelmRepositoryKind:
		source.Kind, source.Name = sourcev1.HelmChartKind, owner.Namespace+"-"+owner.Name
		chart = c.Name
	case sourcev1.GitRepositoryKind:
		chart, version = path.Join(chartutil.ChartsDir, c.Name), "*"
	case manifest.KindExternalArtifact:
		version = ""
	case sourcev1.OCIRepositoryKind:
		if c.PinDigest {
			version = c.Digest
		}
	}
	id := manifest.NamedResource{Kind: helmv2.HelmReleaseKind, Name: owner.Name, Namespace: owner.Namespace}
	release := chartInventory(id, source, chart, version)
	release["releaseName"] = id.Name
	return release
}

func chartInventory(id, source manifest.NamedResource, chart, version string) map[string]any {
	release := cliSourceRef(id)
	release["chart"] = source.Namespace + "-" + source.Name + "/" + chart
	release[chartVersionKey] = version
	release["source"] = source.Name
	release[cliSourceRefKey] = cliSourceRef(source)
	return release
}

func (c *ChartOrigin) ociRepository() *sourcev1.OCIRepository {
	var ref *sourcev1.OCIRepositoryRef
	if c.PinDigest {
		ref = &sourcev1.OCIRepositoryRef{Digest: c.Digest}
	} else if len(c.Versions) > 0 {
		ref = &sourcev1.OCIRepositoryRef{Tag: c.Versions[c.Selected]}
	}
	return &sourcev1.OCIRepository{
		Name:      c.Source.Name,
		Namespace: c.Source.Namespace,
		Spec: sourcev1.OCIRepositorySpec{
			URL:       c.url(),
			Interval:  &metav1.Duration{Duration: time.Minute},
			Reference: ref,
		},
	}
}

func unavailableChart(id manifest.NamedResource, missing string) *sourcev1.OCIRepository {
	origin := ChartOrigin{Source: id, Name: id.Name}
	repo := origin.ociRepository()
	repo.Spec.CertSecretRef = &meta.LocalObjectReference{Name: missing}
	return repo
}
