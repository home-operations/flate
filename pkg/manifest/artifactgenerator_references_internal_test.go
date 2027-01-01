package manifest

import (
	"encoding/json"
	"slices"
	"testing"

	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"

	"github.com/google/go-cmp/cmp"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestCopiedDirectory_OnlyCompleteSubtrees(t *testing.T) {
	t.Parallel()
	const from = "@repo/inputs/bundle/**"
	const to = "@artifact/"
	for _, tc := range []struct {
		name, from, to, strategy, pattern string
		exclude, duplicate, emptyStrategy bool
		want                              string
	}{
		{name: "implicit overwrite", from: from, to: to, want: "inputs/bundle"},
		{name: "explicit overwrite", from: from, to: to, strategy: watcherv1.OverwriteStrategy, want: "inputs/bundle"},
		{name: "partial", from: "@repo/inputs/*/**", to: to},
		{name: "nonlocal", from: "@repo/../outside/**", to: to},
		{name: "another alias", from: "@other/inputs/bundle/**", to: to},
		{name: "relocated", from: from, to: "@artifact/nested/"},
		{name: "merge", from: from, to: to, strategy: watcherv1.MergeStrategy},
		{name: "empty strategy", from: from, to: to, emptyStrategy: true},
		{name: "exclusion", from: from, to: to, exclude: true},
		{name: "duplicate", from: from, to: to, duplicate: true},
		{name: "pattern", from: from, to: to, pattern: "@repo/{app}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			op := map[string]any{"from": tc.from, "to": tc.to}
			if tc.strategy != "" || tc.emptyStrategy {
				op["strategy"] = tc.strategy
			}
			if tc.exclude {
				op["exclude"] = []any{"private/**"}
			}
			output := map[string]any{"name": "bundle", "copy": []any{op}}
			artifacts := []any{output}
			if tc.duplicate {
				artifacts = append(artifacts, output)
			}
			raw := &RawObject{
				APIVersion: watcherv1.GroupVersion.String(), Kind: watcherv1.ArtifactGeneratorKind, Namespace: "apps",
				Spec: map[string]any{
					"sources":     []any{map[string]any{"alias": "repo", "kind": KindGitRepository, "name": "input"}},
					"pathPattern": tc.pattern, "artifacts": artifacts,
				},
			}
			target := NamedResource{Group: SourceDomain, Kind: KindExternalArtifact, Name: "bundle", Namespace: "apps"}
			copyFrom, ok := CopiedDirectory(raw, target)
			var want NamedResource
			if tc.want != "" {
				want = NamedResource{Group: SourceDomain, Kind: KindGitRepository, Namespace: "apps", Name: "input"}
			}
			assert.Equal(t, ok, tc.want != "")
			assert.Equal(t, copyFrom, EntryApplication{Source: want, Path: tc.want})
		})
	}
}

func TestReferences_ArtifactCopiedInputs(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, from, pattern, alias, inputs string
		want                               []string
	}{
		{name: "literal file", from: "@repo/payload/one/cm.yaml", want: []string{"payload/one/cm.yaml"}},
		{name: "literal directory", from: "@repo/payload/one", want: []string{"payload/one"}},
		{name: "recursive glob", from: "@repo/payload/one/**", want: []string{"payload/one"}},
		{name: "capture", from: "@repo/payload/{app}/**", want: []string{"payload"}},
		{name: "component glob", from: "@repo/payload/cm-?.yaml", want: []string{"payload"}},
		{name: "character class", from: "@repo/payload/[ab]/**", want: []string{"payload"}},
		{name: "root glob", from: "@repo/**", want: []string{"."}},
		{name: "root copy", from: "@repo/", want: []string{"."}},
		{name: "explicit root", from: "@repo/.", want: []string{"."}},
		{name: "root pattern", pattern: "@repo/", want: []string{"."}},
		{name: "root duplicate", from: "@repo/", pattern: "@repo/", want: []string{"."}},
		{name: "path pattern", pattern: "@repo/apps/{app}", want: []string{"apps"}},
		{name: "combined", from: "@repo/payload/one/**", pattern: "@repo/apps/{app}", want: []string{"apps", "payload/one"}},
		{name: "foreign alias", from: "@other/payload/**"},
		{name: "alias prefix", from: "@repository/payload/**"},
		{name: "destination alias", from: "@artifact/payload/**"},
		{name: "missing alias", from: "payload/**"},
		{name: "bare alias", from: "@repo"},
		{name: "empty file path", inputs: "@repo/", want: []string{"."}},
		{
			name: "declared artifact alias", alias: "artifact", from: "@artifact/payload/**",
			pattern: "@artifact/apps/{app}", inputs: "@artifact/staged.yaml", want: []string{"apps", "payload"},
		},
		{name: "revision only"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			alias := tc.alias
			if alias == "" {
				alias = "repo"
			}
			raw := &RawObject{
				APIVersion: watcherv1.GroupVersion.String(), Kind: watcherv1.ArtifactGeneratorKind, Namespace: "apps",
				Spec: map[string]any{
					"sources":     []any{map[string]any{"alias": alias, "kind": KindGitRepository, "name": "input"}},
					"pathPattern": tc.pattern,
					"artifacts": []any{map[string]any{
						"name": "bundle", "revision": "@" + alias, "originRevision": "@" + alias,
						"inputsFrom": tc.inputs,
						"copy": []any{
							map[string]any{
								"from":    tc.from,
								"to":      "@artifact/different",
								"exclude": []any{"**/ignored"},
							},
							map[string]any{"from": tc.from, "to": "@artifact/another"},
						},
					}},
				},
			}
			before := Fingerprint(raw)
			refs := slices.Collect(References(raw, ReferenceAll))
			want := []Reference{
				{
					Group:            SourceDomain,
					Kind:             KindGitRepository,
					Namespace:        "apps",
					Name:             "input",
					Use:              "artifact",
					Content:          true,
					Gate:             GateArtifacts,
					Artifact:         true,
					ArtifactOnly:     true,
					ArtifactStages:   GateArtifacts,
					NamespaceDefault: true,
					Files:            tc.want,
					Subtree:          len(tc.want) != 0,
				},
			}
			assert.Equal(t, cmp.Diff(want, refs, cmp.AllowUnexported(Reference{})), "")
			data, err := json.Marshal(refs) //nolint:musttag // Cache references use the exported Go field names.
			assert.NoError(t, err)
			var cached []Reference
			//nolint:musttag // Cache references use the exported Go field names.
			assert.NoError(t, json.Unmarshal(data, &cached))
			assert.Equal(t, len(cached), len(want))
			assert.Equal(t, cached[0].ReadsSourceTree(), true)
			assert.Equal(t, cached[0].BindsSource(), true)
			assert.Equal(t, Fingerprint(raw), before)
			calls := 0
			References(raw, ReferenceAll)(func(Reference) bool { calls++; return false })
			assert.Equal(t, calls, 1)
		})
	}
}
