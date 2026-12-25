package krusty

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/resmap"
	"sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/kustomize/kyaml/filesys"
	"sigs.k8s.io/kustomize/kyaml/openapi"
	"sigs.k8s.io/kustomize/kyaml/yaml"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

//nolint:paralleltest // Tests mutate the process-wide OpenAPI schema and scope memo.
func TestParseDoc_ScopeMemo(t *testing.T) {
	t.Run("no_load", func(t *testing.T) { parseDocScopeMemoNoLoad(t) })

	t.Run("dependency_preparation", func(t *testing.T) { parseDocScopeMemoDependencyPreparation(t) })
	t.Run("memo_miss", func(t *testing.T) { parseDocScopeMemoMemoMiss(t) })

	for _, workers := range []int{2, 4} {
		for _, tc := range []struct{ version, kind, namespace string }{
			{"v1", "ConfigMap", "apps"},
			{appsv1.SchemeGroupVersion.String(), "Deployment", "apps"},
			{admissionv1.SchemeGroupVersion.String(), "ValidatingAdmissionPolicy", ""},
			{admissionv1.SchemeGroupVersion.String(), "ValidatingAdmissionPolicyBinding", ""},
			{"v1", "NodeProxyOptions", ""},
			{"foreign.example/v1", "ClusterRole", "apps"},
			{rbacv1.SchemeGroupVersion.String(), "ClusterRole", ""},
			{rbacv1.GroupName + "/v999", "ClusterRole", "apps"},
			{"scope.example/v1", "ClusterCustom", "apps"},
		} {
			t.Run(
				fmt.Sprintf("%s/%s/workers%d", tc.version, tc.kind, workers),
				func(t *testing.T) { parseDocScopeMemoCase(t, &tc, &workers) },
			)
		}
	}
}

//nolint:paralleltest // Tests mutate the process-wide OpenAPI schema and scope memo.
func TestScopeBuildIsolation(t *testing.T) {
	fs := filesys.MakeFsInMemory()
	for _, dir := range []string{"/success", "/error"} {
		assert.NoError(t, fs.MkdirAll(dir))
		resource := "resource.yaml"
		if dir == "/error" {
			resource = "missing.yaml"
		}
		assert.NoError(
			t,
			fs.WriteFile(
				dir+"/kustomization.yaml",
				[]byte(
					manifesttest.YAML(
						types.Kustomization{
							Namespace: "build",
							Resources: []string{resource},
							OpenAPI:   map[string]string{"path": "schema.json"},
						},
					),
				),
			),
		)
		assert.NoError(
			t,
			fs.WriteFile(
				dir+"/resource.yaml",
				[]byte(
					manifesttest.Manifests(
						&metav1.PartialObjectMetadata{
							APIVersion: "scope.test.example/v1",
							Kind:       "ScopeCluster",
							Name:       "custom",
						},
					),
				),
			),
		)
		assert.NoError(
			t,
			fs.WriteFile(
				dir+"/schema.json",
				manifesttest.ClusterScopeSchema(
					metav1.GroupVersionKind{Group: "scope.test.example", Version: "v1", Kind: "ScopeCluster"},
				),
			),
		)
	}
	for _, state := range []string{"success", "error", "concurrent"} {
		t.Run(state, func(t *testing.T) {
			scopeBuildIsolationState(t, &state, fs)
		})
	}
}

//nolint:paralleltest // Tests mutate the process-wide OpenAPI schema and scope memo.
func TestScopeResolver_MissDoesNotResetSchema(t *testing.T) {
	meta := yaml.TypeMeta{APIVersion: "noreset.example/v1", Kind: "ClusterWidget"}
	namespaceScopes.Delete(meta)
	t.Cleanup(func() {
		openapi.ResetOpenAPI()
		namespaceScopes.Delete(meta)
	})

	BuildMutex.Lock()
	err := openapi.SetSchema(
		nil,
		manifesttest.ClusterScopeSchema(
			metav1.GroupVersionKind{Group: "noreset.example", Version: "v1", Kind: "ClusterWidget"},
		),
		true,
	)
	BuildMutex.Unlock()

	assert.NoError(t, err)
	scope := (scopeResolver{}).ResolveScope(meta)
	assert.Equal(t, scope.Namespaced, false)
}

func parseDocScopeMemoNoLoad(t *testing.T) {
	t.Helper()

	BuildMutex.Lock()
	root := openapi.Schema()
	loaded := len(root.Definitions)
	openapi.ResetOpenAPI()
	BuildMutex.Unlock()
	assert.FatalIf(t, loaded == 0, "%v", "builtin schema setup has no definitions")
	for _, tc := range []struct{ version, kind string }{
		{appsv1.SchemeGroupVersion.String(), "Deployment"},
		{"v1", "ConfigMap"},
		{rbacv1.SchemeGroupVersion.String(), "ClusterRole"},
		{"v1", "Namespace"},
		{apix.SchemeGroupVersion.String(), "CustomResourceDefinition"},
	} {
		key := yaml.TypeMeta{APIVersion: tc.version, Kind: tc.kind}
		namespaceScopes.Delete(key)
		(scopeResolver{}).ResolveScope(key)
		BuildMutex.Lock()
		if len(root.Definitions) != 0 {
			BuildMutex.Unlock()
			t.Errorf("cold scope lookup for %s loaded builtin definitions", key.Kind)
			return
		}
		BuildMutex.Unlock()
	}
}

func parseDocScopeMemoDependencyPreparation(t *testing.T) {
	t.Helper()

	for _, workers := range []int{2, 4} {
		for _, namespace := range []string{"", "authored"} {
			for _, fallback := range []string{"", "default"} {
				t.Run(
					fmt.Sprintf("workers%d/namespace=%s/default=%s", workers, namespace, fallback),
					func(t *testing.T) {
						parseDocScopeMemoDependencyPreparationCase(t, &namespace, &fallback, &workers)
					},
				)
			}
		}
	}
}

func parseDocScopeMemoMemoMiss(t *testing.T) {
	t.Helper()

	meta := yaml.TypeMeta{APIVersion: "unprepared.scope.example/v1", Kind: "NeverPrepared"}
	namespaceScopes.Delete(meta)
	rs := &manifest.ResourceSet{
		Namespace: "apps",
		DependsOn: []fluxopv1.Dependency{{APIVersion: meta.APIVersion, Kind: meta.Kind, Name: "missing"}},
	}
	BuildMutex.Lock()
	done := make(chan any, 1)
	go func() {
		defer func() { done <- recover() }()
		for range manifest.References(rs, manifest.ReferenceRelations) {
			t.Error("unprepared dependency yielded a reference")
		}
	}()
	select {
	case failure := <-done:
		BuildMutex.Unlock()
		assert.Equal(t, failure, any("manifest: ResourceSet dependency scope was not prepared"))
	case <-time.After(5 * time.Second):
		BuildMutex.Unlock()
		<-done
		t.Fatal("memo miss attempted cold scope resolution")
	}
	prepared := (scopeResolver{}).LookupScope(meta)
	assert.Equal(t, prepared.Found, false)
}

func parseDocScopeMemoCase(t *testing.T, tc *struct {
	version   string
	kind      string
	namespace string
}, workers *int,
) {
	t.Helper()

	meta := yaml.TypeMeta{APIVersion: tc.version, Kind: tc.kind}
	namespaceScopes.Delete(meta)
	for _, state := range []string{"cold", "warm"} {
		t.Run(state, func(t *testing.T) { parseDocScopeMemoCaseState(t, &workers, &tc, &state) })
	}
}

func parseDocScopeMemoDependencyPreparationCase(t *testing.T, namespace, fallback *string, workers *int) {
	t.Helper()

	meta := yaml.TypeMeta{APIVersion: "scope-preparation.example/v1", Kind: "FreshDependency"}
	cluster := yaml.TypeMeta{APIVersion: rbacv1.SchemeGroupVersion.String(), Kind: "ClusterRole"}
	namespaceScopes.Delete(meta)
	namespaceScopes.Delete(cluster)
	doc := manifesttest.Document(
		&fluxopv1.ResourceSet{
			Name:      "set",
			Namespace: (*namespace),
			Spec: fluxopv1.ResourceSetSpec{
				DependsOn: []fluxopv1.Dependency{
					{APIVersion: meta.APIVersion, Kind: meta.Kind, Name: "fresh", Namespace: "explicit"},
					{APIVersion: cluster.APIVersion, Kind: cluster.Kind, Name: "cluster", Namespace: "explicit"},
				},
			},
		},
	)
	parsed, err := manifest.ParseDoc(
		doc,
		manifest.ParseDocOptions{DefaultNamespace: (*fallback)},
	)
	obj := parsed.Object
	assert.NoError(t, err)
	wantNamespace := (*namespace)
	if wantNamespace == "" {
		wantNamespace = (*fallback)
	}
	assert.Equal(t, obj.Named().Namespace, wantNamespace)
	for _, key := range []yaml.TypeMeta{meta, cluster} {
		prepared := (scopeResolver{}).LookupScope(key)
		assert.Equal(t, prepared.Found, true)
	}
	BuildMutex.Lock()
	done := make(chan struct{})
	var wg sync.WaitGroup
	for range *workers {
		wg.Go(func() {
			for ref := range manifest.References(obj, manifest.ReferenceRelations) {
				want := ""
				if ref.Kind == meta.Kind {
					want = "explicit"
				}
				assert.Equal(t, ref.Namespace, want)
			}
		})
	}
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		BuildMutex.Unlock()
	case <-time.After(5 * time.Second):
		BuildMutex.Unlock()
		<-done
		t.Fatal("prepared dependency walk acquired the build mutex")
	}
}

func parseDocScopeMemoCaseState(t *testing.T, workers **int, tc **struct {
	version   string
	kind      string
	namespace string
}, state *string,
) {
	t.Helper()

	start, done := make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	for range *(*workers) {
		wg.Go(func() { parseDocScopeMemoCaseStateBody(start, &tc, &t) })
	}
	BuildMutex.Lock()
	if (*state) == "cold" {
		err := openapi.SetSchema(
			nil,
			manifesttest.ClusterScopeSchema(
				metav1.GroupVersionKind{Group: "scope.example", Version: "v1", Kind: "ClusterCustom"},
			),
			true,
		)
		assert.NoError(t, err)
	}
	close(start)
	go func() { wg.Wait(); close(done) }()
	parseDocScopeMemoCaseStateLoop(t, struct {
		state **string
		done  *chan struct{}
	}{state: &state, done: &done})
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		if (*state) == "warm" {
			BuildMutex.Unlock()
		}
		t.Fatal("scope lookup did not complete while the build mutex was held")
	}
	if (*state) == "warm" {
		BuildMutex.Unlock()
	}
}

func scopeBuildIsolationState(t *testing.T, state *string, fs filesys.FileSystem) {
	t.Helper()

	key := yaml.TypeMeta{APIVersion: "scope.test.example/v1", Kind: "ScopeCluster"}
	namespaceScopes.Delete(key)
	start, done := make(chan struct{}), make(chan struct{})
	started := make(chan struct{}, 2)
	var wg sync.WaitGroup
	BuildMutex.Lock()
	if (*state) == "concurrent" {
		for range 2 {
			wg.Go(func() {
				<-start
				started <- struct{}{}
				(scopeResolver{}).ResolveScope(key)
			})
		}
		close(start)
		for range 2 {
			<-started
		}
	}
	go func() { wg.Wait(); close(done) }()
	dir := "/success"
	if (*state) == "error" {
		dir = "/error"
	}
	rm, err := func() (resmap.ResMap, error) {
		defer BuildMutex.Unlock()
		return Build(fs, dir, false)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("scope workers did not finish after the custom build")
	}
	if (*state) == "error" {
		assert.FatalIf(
			t,
			err == nil || !strings.Contains(err.Error(), "missing.yaml"),
			"expected missing-resource error, got %v",
			err,
		)
	} else {
		assert.NoError(t, err)
		assert.Equal(t, len(rm.Resources()), 1)
		assert.Equal(t, rm.Resources()[0].GetNamespace(), "")
	}
	scope := (scopeResolver{}).ResolveScope(key)
	assert.Equal(t, scope.Namespaced, true)
}

func parseDocScopeMemoCaseStateBody(start chan struct{}, tc ***struct {
	version   string
	kind      string
	namespace string
}, t **testing.T,
) {
	(*t).Helper()

	<-start
	doc := manifesttest.Document(
		&metav1.PartialObjectMetadata{APIVersion: (*(*tc)).version, Kind: (*(*tc)).kind, Name: "scope"},
	)
	parsed2, err := manifest.ParseDoc(
		doc,
		manifest.ParseDocOptions{DefaultNamespace: "apps"},
	)
	obj, authoritative := parsed2.Object, parsed2.Document
	if err != nil {
		(*t).Errorf("manifest.ParseDoc: %v", err)
		return
	}
	assert.Equal((*t), obj.Named().Namespace, (*(*tc)).namespace)
	metadata := manifest.DocMetadata(authoritative)
	ns := metadata.Namespace
	assert.Equal((*t), ns, (*(*tc)).namespace)
	rs := &manifest.ResourceSet{Namespace: "apps"}
	rs.DependsOn = []fluxopv1.Dependency{
		{APIVersion: (*(*tc)).version, Kind: (*(*tc)).kind, Name: "scope"},
	}
	for ref := range manifest.References(rs, manifest.ReferenceRelations) {
		assert.Equal((*t), ref.Namespace, (*(*tc)).namespace)
	}
	for _, namespace := range []string{"", "authored"} {
		doc := manifesttest.Document(
			&metav1.PartialObjectMetadata{
				APIVersion: (*(*tc)).version,
				Kind:       (*(*tc)).kind,
				Name:       "authored",
				Namespace:  "authored",
			},
		)
		parsed3, err := manifest.ParseDoc(
			doc,
			manifest.ParseDocOptions{DefaultNamespace: namespace},
		)
		obj, changed := parsed3.Object, parsed3.Changed
		if err != nil {
			(*t).Error(err)
			return
		}
		assert.Equal((*t), obj.Named().Namespace, "authored")
		assert.Equal((*t), changed, false)
	}
}

func parseDocScopeMemoCaseStateLoop(t *testing.T, loopInputs struct {
	state **string
	done  *chan struct{}
},
) {
	t.Helper()

	if (*(*loopInputs.state)) == "cold" {
		select {
		case <-(*loopInputs.done):
			openapi.ResetOpenAPI()
			BuildMutex.Unlock()
			t.Fatal("cold scope lookup completed while the build mutex was held")
		case <-time.After(time.Second):
		}
		openapi.ResetOpenAPI()
		BuildMutex.Unlock()
	}
}
