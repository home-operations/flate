package fluxgen

import (
	"encoding/xml"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/fluxcd/pkg/apis/meta"
	"github.com/fluxcd/pkg/sourceignore"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/minio/minio-go/v7"
	"helm.sh/helm/v4/pkg/registry"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"oras.land/oras-go/v2/registry/remote/auth"
	"oras.land/oras-go/v2/registry/remote/credentials"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

// GenerateMachineSource varies the credential path independently of the published source content.
func GenerateMachineSource(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	const (
		docker = iota
		helm
		anonymous
		malformed
		profile
		cert
		proxy
		modes
	)
	mode := seed % modes
	kind := sourcev1.OCIRepositoryKind
	if mode >= profile {
		kind = sourcev1.BucketKind
	}
	r := newSourceRun(seed, kind)
	plan := r.plan
	s := &plan.Schema
	s.Commits = []testfixture.Commit{syncCommit(baseCommit, "", "", 0)}
	s.Case = syncCase()
	key := path.Join(repository, r.command.Entry, r.source.Name+".yaml")
	material := manifesttest.ConfigMap(r.peer.Namespace, r.peer.Name, map[string]string{providerValue: r.value})
	want := &CLIProperty{Documents: []map[string]any{r.peer.ownedDocument(tb, material)}}
	owner := fluxKustomization(&r.peer, r.remote)
	origin := ChartOrigin{Source: r.remote, Name: r.source.Name, Versions: []string{r.app.Name}}
	s.Source.Choices = manifesttest.JSON([]any{r.remote, r.peer, mode}).Raw
	if mode < profile {
		oci := origin.ociRepository()
		plan.Files[key] = manifesttest.Manifests(oci, owner)
		r.publishSource(tb, &origin, http.StatusOK)
		if mode == malformed {
			want = &CLIProperty{Code: 1, Stderr: r.blockedSource("", "machine credential acquisition failed")}
		}
		r.build(nil, "", want)
		r.registryStore(tb, &origin, mode != anonymous, mode == helm)
		if mode == malformed {
			file := path.Join(inputsDir, registry.CredentialsFileBasename)
			body := strings.TrimSpace(plan.Files[file])
			plan.Files[file] = body[:len(body)-1]
		}
		return plan, r.want
	}
	bucket := &sourcev1.Bucket{
		Name: r.remote.Name, Namespace: r.remote.Namespace,
		Spec: sourcev1.BucketSpec{
			BucketName: r.source.Name,
			Endpoint:   origin.url(),
			Interval:   metav1.Duration{Duration: time.Minute},
			Provider:   sourcev1.BucketProviderAmazon,
			Region:     r.app.Name,
		},
	}
	if mode == profile {
		name := r.app.Name + ".yaml"
		r.serveBucket(
			tb,
			bucket,
			map[string]string{
				path.Join(r.peer.Path, name):     manifesttest.YAML(material),
				path.Join(r.peer.Path, kustFile): manifesttest.Resources(name),
			},
		)
	} else {
		bucket.Spec.Provider = sourcev1.BucketProviderGeneric
		ref := &meta.LocalObjectReference{Name: r.source.Name}
		if mode == proxy {
			bucket.Spec.ProxySecretRef = ref
		} else {
			bucket.Spec.CertSecretRef = ref
		}
		want = &CLIProperty{
			Stderr: fmt.Sprintf(
				"\n  ⚠ warnings (1)\n    [%s] %s %s: secret %s not found\n",
				manifest.WarnSourceCredentialsUnavailable,
				r.remote.Kind,
				r.remote.NamespacedName(),
				r.source.NamespacedName(),
			),
		}
	}
	plan.Files[key] = manifesttest.Manifests(bucket, owner)
	step := r.build(nil, "", want)
	if mode != profile {
		step.Argv = append(step.Argv, "--allow-missing-kinds", manifest.KindSecret)
	}
	return plan, r.want
}

func (r *sourceRun) registryStore(tb testing.TB, origin *ChartOrigin, explicit, fallback bool) {
	tb.Helper()
	if explicit {
		filename := testutil.AnonymousRegistry(tb, origin.host())
		store, err := credentials.NewFileStore(filename)
		assert.NoError(tb, err)
		assert.NoError(
			tb,
			store.Put(tb.Context(), origin.host(), auth.Credential{Username: r.peer.Name, Password: r.value}),
		)
		body, err := os.ReadFile(filename)
		assert.NoError(tb, err)
		r.plan.Files[path.Join(inputsDir, registry.CredentialsFileBasename)] = string(body)
	}
	if fallback {
		// An entry for another host prevents ORAS from auto-detecting a machine credential helper.
		file := testutil.AnonymousRegistry(tb, r.source.Name+".invalid")
		other, err := os.ReadFile(file)
		assert.NoError(tb, err)
		r.plan.Files[path.Join(inputsDir, r.app.Name, path.Base(file))] = string(other)
		r.plan.Schema.Case.Env = map[string]string{
			"DOCKER_CONFIG":        "@@inputs@@/" + r.app.Name,
			"HELM_REGISTRY_CONFIG": syncRegistryConfig,
		}
	} else {
		r.configureRegistry()
	}
}

func (r *sourceRun) serveBucket(tb testing.TB, bucket *sourcev1.Bucket, files map[string]string) {
	tb.Helper()
	plan := r.plan
	profile := r.app.Name
	plan.Schema.Inputs = inputsDir
	plan.Schema.Case.Env = map[string]string{
		"AWS_PROFILE": profile, "AWS_EC2_METADATA_DISABLED": strconv.FormatBool(true),
		"AWS_SHARED_CREDENTIALS_FILE": "@@inputs@@/" + profile, "AWS_CONFIG_FILE": "@@inputs@@/" + r.peer.Name,
	}
	plan.Files[path.Join(inputsDir, profile)] = fmt.Sprintf(
		"[%s]\naws_access_key_id = %s\naws_secret_access_key = %s\n",
		profile,
		r.source.Name,
		r.value,
	)
	plan.Files[path.Join(inputsDir, r.peer.Name)] = fmt.Sprintf(
		"[profile %s]\nregion = %s\n",
		profile,
		bucket.Spec.Region,
	)
	endpoint, err := url.Parse(bucket.Spec.Endpoint)
	assert.NoError(tb, err)
	root := "/" + bucket.Spec.BucketName + "/"
	add := func(name, body string, status int) {
		filename := path.Join(inputsDir, bucket.Spec.BucketName, url.PathEscape(name))
		plan.Files[filename] = body
		plan.Schema.Transport = append(
			plan.Schema.Transport,
			testfixture.Response{
				Host:    endpoint.Host,
				Method:  http.MethodGet,
				Path:    root + name,
				Status:  status,
				Body:    filename,
				Headers: map[string]string{contentType: "application/xml"},
			},
		)
	}
	missing, err := xml.Marshal(
		minio.ErrorResponse{Code: "NoSuchKey", Key: sourceignore.IgnoreFile, BucketName: bucket.Spec.BucketName},
	)
	assert.NoError(tb, err)
	add(sourceignore.IgnoreFile, string(missing), http.StatusNotFound)
	var list strings.Builder
	enc := xml.NewEncoder(&list)
	start := xml.StartElement{Name: xml.Name{Local: "ListBucketResult"}}
	assert.NoError(tb, enc.EncodeToken(start))
	for _, key := range slices.Sorted(maps.Keys(files)) {
		file := path.Join(inputsDir, bucket.Spec.BucketName, key)
		plan.Files[file] = files[key]
		info := minio.ObjectInfo{
			Key:          key,
			Size:         int64(len(files[key])),
			ETag:         strconv.Quote(url.PathEscape(key)),
			LastModified: time.Unix(0, 0).UTC(),
		}
		// MinIO's decoded map fields do not support encoding/xml.
		entry := struct {
			minio.ObjectInfo

			UserMetadata, UserTags *string `xml:",omitempty"`
		}{ObjectInfo: info}
		assert.NoError(tb, enc.EncodeElement(entry, xml.StartElement{Name: xml.Name{Local: "Contents"}}))
		for _, method := range []string{http.MethodHead, http.MethodGet} {
			plan.Schema.Transport = append(
				plan.Schema.Transport,
				testfixture.Response{
					Host:   endpoint.Host,
					Method: method,
					Path:   root + key,
					Status: http.StatusOK,
					Body:   file,
					Headers: map[string]string{
						"ETag":          info.ETag,
						"Last-Modified": info.LastModified.Format(http.TimeFormat),
					},
				},
			)
		}
	}
	assert.NoError(tb, enc.EncodeToken(start.End()))
	assert.NoError(tb, enc.Close())
	query := url.Values{
		"delimiter":     {""},
		"encoding-type": {"url"},
		"fetch-owner":   {"true"},
		"list-type":     {"2"},
		"prefix":        {bucket.Spec.Prefix},
	}
	add("?"+query.Encode(), list.String(), http.StatusOK)
}
