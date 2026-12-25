package orchestrator

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func testSuppliedApplication(t *testing.T, kind string, restricted, covering bool) {
	t.Helper()
	root := t.TempDir()
	testutil.WriteManifests(t, root, "entry/literal.yaml", manifesttest.ConfigMap("apps", "literal", nil))
	path := "./elsewhere"
	if covering {
		path = "./entry"
	}
	body := manifesttest.YAML(manifesttest.Kustomization("apps", "supplied", path))
	if kind == "FluxInstance" {
		repo := testutil.GitInit(t, root)
		hash := testutil.GitCommitAll(t,
			repo,
			"entry",
			&git.CommitOptions{Author: &object.Signature{
				Name:  "t",
				Email: "t@e",
				When: time.Unix(0,
					0),
			}})
		if err := repo.Storer.SetReference(
			plumbing.NewHashReference(plumbing.NewBranchReferenceName("main"), hash),
		); err != nil {
			t.Fatal(err)
		}
		body = manifesttest.YAML(
			&fluxopv1.FluxInstance{
				Name:      "supplied",
				Namespace: "apps",
				Spec: fluxopv1.FluxInstanceSpec{
					Sync: &fluxopv1.Sync{
						Name: "self",
						Kind: sourcev1.GitRepositoryKind,
						URL:  "https://fixture.invalid/self",
						Ref:  "refs/heads/main",
						Path: path,
					},
				},
			},
		)
	}
	inputs, err := loader.LoadDocuments(t.Context(), strings.NewReader(body), "supply.yaml")
	if err != nil {
		t.Fatal(err)
	}
	tree := Tree{
		ID: manifest.TreeID{
			Cluster: ".",
			Side:    manifest.TreeHead,
		},
		Path: filepath.Join(root,
			"entry"),
		RepoRoot: root,
		SelfURLs: []string{"https://fixture.invalid/self"},
	}
	if restricted {
		tree.ExternalChanges = detectChanges(t, []string{"entry/literal.yaml"}, []string{"entry/literal.yaml"})
	}
	runs, err := renderTreesForTest(t.Context(), t, []Tree{tree}, Config{Concurrency: 2, Supply: inputs})
	if err != nil {
		t.Fatal(err)
	}
	assertSuppliedApplication(t, runs, inputs[0].Obj.Named(), covering)
}

func assertSuppliedApplication(t *testing.T, runs []Rendered, supplied manifest.NamedResource, covering bool) {
	t.Helper()
	assert.FatalIf(t, len(runs) != 1 || runs[0].Orchestrator == nil, "tree construction = %+v", runs)
	o, result := runs[0].Orchestrator, runs[0].Result
	assert.FatalIf(
		t,
		o.store.HasInventory(supplied) || o.store.GetArtifact(supplied, store.ArtifactContent) != nil,
		"supplied applier rendered",
	)
	if _, known := o.store.GetStatus(supplied); known {
		t.Fatal("supplied applier acquired status")
	}
	if covering {
		record, indexed := o.index.Lookup(supplied)
		if !indexed || record.Origin != manifest.SuppliedDeclaration || record.Declaration == nil {
			t.Fatalf("supplied application missing from discovery: indexed=%t record=%+v", indexed, record)
		}
		names := configMapNames(result)
		assert.FatalIf(
			t,
			len(names) != 1 || !names["literal"] || len(result.Manifests) != 1,
			"literal entry output = %v",
			names,
		)
		if !o.entryBinding.Producer.ReportHidden() || !o.store.HasInventory(o.entryBinding.Producer) ||
			len(result.Manifests) == 0 {
			t.Fatalf("literal root did not render: %+v", o.entryBinding)
		}
	} else if o.entryBinding.Producer == supplied || !o.entryBinding.Producer.ReportHidden() {
		t.Fatal("noncovering evidence qualified entry")
	}
	projectedResults0, projectionErrors0 := Select(runs,
		nil,
		[]manifest.NamedResource{{
			Group: manifest.FluxKustomizeDomain,
			Kind:  manifest.KindKustomization,
			Name:  "supplied",
		}},
		nil)
	selections, selectedErr, remainder := projectedResults0, projectionErrors0.Selected, projectionErrors0.Remaining
	if selectedErr == nil && remainder != nil {
		t.Fatal(remainder)
	}
	if len(selections) != 0 &&
		(len(selections[0].Objects) != 0 || selections[0].Counts[manifest.KindKustomization] != 0) {
		t.Fatal("explicit selector reported supplied applier")
	}
}
