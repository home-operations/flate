# Testdata

This directory holds fixtures used by `pkg/` unit tests and the `test/e2e/`
integration suite. Fixtures stay here while tests run in scenario packages beneath
`test/e2e/`, using one shared `test/e2e/internal/harness` package. Run all scenarios
with `go test -race ./test/e2e/...`.

| Package | Scenarios |
| --- | --- |
| `.` | ArtifactGenerator strategies, bootstrap inputs, partial failure and emitted changed-only diff |
| `sourceref` | Source references, pinned trees and discovery |
| `scope` | Selection, ownership, orphans, diff and change scope |
| `helm` | Helm listing, builds, diagnostics and stale values |
| `crds` | ResourceSet expansion and CRD availability |
| `substitution` | Substitution producers, data reading and inherited patches |
| `generated` | Generated Flux layouts, conflict warnings and changed-only work bounds |

Run the full generated Single and Pair catalogs with `FLATE_TEST_GENERATED_ALL=1 go test ./test/e2e/generated`.

## Layout

`artifact-redispatch/` reduces the ArtifactGenerator loop from `buroa/home-ops` at `efef17bfd5630ebaf6415ae9000b4e8f183a932a`.
A local Helm chart emits the FluxInstance that applies the generator's package.
The package adds the namespace to the generator declaration.
The generator uses the checkout as its GitRepository source.
It copies the captured app and a shared component into one ExternalArtifact.
The consumer renders the two ConfigMaps.
The test runs `build all` twice at concurrency 2, with a fresh cache each time.
It compares complete output, diagnostics, and exit status against expectations derived from the fixture manifests.

`rootless-aggregate/` covers the requested-path aggregate through `cli.Run`.
Its cases retain plain files, native transformations, authored builder authority, and incompatible package errors.
Each case compares complete streams and exit codes twice with two workers and one reused private cache.
The expectations retain the handwritten regression assertions and never derive from command output.

| Case | Behavior |
| --- | --- |
| `rootless-aggregate/plain-files` | Retain one uncovered plain manifest. |
| `rootless-aggregate/compatible-packages-and-plain-files` | Retain namespace, name, replacement, and plain-file output. |
| `rootless-aggregate/authored-builder-authority` | Let the authored builder exclude the unrelated package. |
| `rootless-aggregate/incompatible-packages` | Reject the aggregate with exit 1 and the `-p` diagnostic. |
| `rootless-aggregate/generator-only-package` | Include the complete generated ConfigMap and its plain sibling. |
| `rootless-aggregate/generator-only-package-diff` | Retain the generator literal edit and generated name change in changed-only output. |
| `rootless-aggregate/namespace-dependencies` | Resolve dependencies across namespace packages in build and changed-only output. |
| `rootless-aggregate/ancestor-bootstrap` | Retain sibling-target applications, their changed output, and complete blocked-input diagnostics. |
| `rootless-aggregate/ancestor-bootstrap-indexed-producer` | Retain the indexed producer and its reader when the enclosing application is blocked. The diff allows the missing input and shows the reader value change. |

`source-root/` covers an OCI tag whose published files come from a checkout subdirectory.
It compares complete streams and exit codes for the default root, the selected root, an unknown selector, and a missing directory.
The invalid registry reference keeps the default-root failure offline.

| Case | Behavior |
| --- | --- |
| `source-root/oci-tag` | Render a ConfigMap from the selected source directory. Report fatal input errors for an unknown selector or a missing directory. |

`default-diff-entry/dirty-head` covers a nested entry in a fork checkout with a filtered Git source.
The case builds and tests the workload by name. It compares the same edit against a committed base, explicit HEAD, and the implicit base.
All three diffs report the Git and OCI sources outside the checkout.

`diff-removed-kustomization/` removes an application from a parent package and leaves its sibling in place.
The cluster entry uses a Helm-installed FluxInstance and an unchanged prerequisite with a generated name.
The fixture reports the application Kustomization, HelmRelease, suspended OCIRepository, and ConfigMap.
It compares both directions with independent full builds and complete expected output.
Each direction runs twice with two workers and a fresh cache.

| Case | Behavior |
| --- | --- |
| `diff-removed-kustomization/remove` | Report all four removals when the head removes the application. |
| `diff-removed-kustomization/restore` | Report the same four objects as additions in the reverse direction. |

`resourceset-transitive-reach/` covers a ResourceSet applied by the Kustomization in `seed/sync.yaml`.
Issue #1716 edits `apps/demo/base/cm.yaml`, which the generated overlay imports.
Issue #1717 lists, tests, and builds the HelmRelease at the generated application's path.
The controls use a plain Kustomization, a top-level ResourceSet, or an edit inside the generated path.
Each run compares complete output and exit status at concurrency two.

| Case | Behavior |
| --- | --- |
| `resourceset-transitive-reach/generated-base` | Follow the generated Kustomization to the changed imported base. |
| `resourceset-transitive-reach/plain-base` | Report the same base edit through an authored Kustomization. |
| `resourceset-transitive-reach/top-base` | Report the same base edit when the ResourceSet starts at the entry. |
| `resourceset-transitive-reach/in-path` | Report an edit inside the generated Kustomization package. |
| `resourceset-transitive-reach/selector-sibling` | Report the base edit and omit the unchanged ConfigMap that uses two selected providers. |
| `resourceset-transitive-reach/generated-helm` | Find, build, and test the HelmRelease through the generated Kustomization. |
| `resourceset-transitive-reach/plain-helm` | Perform the same HelmRelease commands through an authored Kustomization. |
| `resourceset-transitive-reach/top-helm` | Perform the same HelmRelease commands when the ResourceSet starts at the entry. |
| `resourceset-transitive-reach/deep-provider-chain` | Run the ConfigMap-only build with two workers and caching disabled. Match the terminal ConfigMap after 40 selector-fed stages (#1029). |

`flux-source-membership/` reproduces the source file audit through `cli.Run`.
Each case compares stdout, stderr, and exit status with two workers.
The second run reuses the private cache from the first run.

| Case | Behavior |
| --- | --- |
| `flux-source-membership/specignore` | The owning GitRepository excludes `apps/a/` and the build renders ConfigMap `kept`. |
| `flux-source-membership/f7-include-ignored` | The build fails when the source excludes a file that Kustomize references by name. |
| `flux-source-membership/mini1` | A diff resolves the dependency declared under `crds/` and shows the ConfigMap edit. |
| `flux-source-membership/templates` | The same diff resolves the dependency from `templates/`. |
| `flux-source-membership/sourceignore` | The root `.sourceignore` excludes `apps/a/` and the build renders ConfigMap `kept`. |

`undeclared-entry-source/` reduces the TalosCluster report at `4e945b9`.
Three entry Kustomizations read sibling directories through an undeclared GitRepository.
A local Helm chart supplies a FluxInstance. An overlay removes its sync declaration for two cases.
Each case compares both output streams and the exit code twice with two workers.

| Case | Behavior |
| --- | --- |
| `undeclared-entry-source/implicit` | Infer the checkout and report the sync Kustomization declared by the reached FluxInstance. |
| `undeclared-entry-source/explicit` | Bind the checkout with `--source-root flux-system/cluster=.` and report the declared sync Kustomization. |
| `undeclared-entry-source/implicit-no-sync` | Infer the checkout and render all three entries. The chart supplies no sync declaration. |
| `undeclared-entry-source/explicit-no-sync` | Bind the checkout with `--source-root flux-system/cluster=.` and render all three entries. The chart supplies no sync declaration. |

`custom-bootstrap-source/` covers a checkout whose bootstrap GitRepository is named `fleet`.
The sync Kustomization targets the cluster directory.
The infrastructure Kustomization reads a sibling directory and renders ConfigMap `default/podinfo`.
The diff changes only `data.version` in that ConfigMap.
Each case compares complete output, diagnostics, and exit status twice with two workers.
The second replay reuses the private cache.
The expected streams follow the authored resources and the output format.

| Case | Behavior |
| --- | --- |
| `custom-bootstrap-source/narrow` | Build from the cluster directory with the custom source. |
| `custom-bootstrap-source/root` | Build the same tree from the checkout root. |
| `custom-bootstrap-source/canonical` | Build from the cluster directory with the canonical source name. |
| `custom-bootstrap-source/diff` | Report the version edit without an external-source warning on either snapshot. |
| `custom-bootstrap-source/explicit-plain-baseline` | Compare against a snapshot without Git metadata. The baseline source resolves through the working checkout origin. |
| `custom-bootstrap-source/explicit-distinct-origin-baseline` | Compare against a checkout with its own origin. The diff uses its working version, which differs from the committed version. |

`diff-root-runaway/diff-root-runaway` adapts the removed Kustomization fixture from `d70672ada`.
The checkout declares its own GitRepository. A local chart renders the bootstrap FluxInstance.
The parent patches `spec.wait` on both Kustomizations in the nested `media` package.
The root-wide diff uses two workers and compares all four removals with two full builds.
The first run starts with an empty cache. The second run reuses the cache.

`bootstrap-namespace-patch/` covers the nested ConfigMap change from issue #1626.
It compares the full ConfigMap builds in the parent and bootstrap layouts.
Only the ionfury case checks out the repository with a missing integration input.
The `bootstrap-local-artifact/` scenario covers the local ArtifactGenerator from the same issue.
Both scenarios run twice through `cli.Run` with two workers and a private cache.

| Case | Behavior |
| --- | --- |
| `bootstrap-namespace-patch/patched` | Show the complete nested ConfigMap diff after a Namespace patch. |
| `bootstrap-namespace-patch/unpatched` | Show the same diff without the patch. |
| `bootstrap-namespace-patch/parent-patched` | Select the parent builder that imports the bundles and the patched bootstrap. |
| `bootstrap-namespace-patch/parent-unpatched` | Select the same parent builder with an unpatched bootstrap. |
| `bootstrap-namespace-patch/no-parent-cluster` | Select the cluster directory when the patched bootstrap builder imports the bundles. |
| `bootstrap-namespace-patch/ionfury-integration` | Skip the unchanged integration entry in a scoped diff. Show the live version edit in the root diff and report the missing input in a direct integration build. |
| `bootstrap-source-declaration/mirror-url` | Render the checkout and OCI workloads. Report the source interval edit under its parent when the Git URL differs from the checkout remote. |
| `bootstrap-sibling-sources/ssh-origin` | Render each HelmRepository from its sibling cluster and the workload from a separate Git source. Render one edited workload in changed-only mode. |
| `bootstrap-local-artifact/local-generator` | Omit external source warnings before any change. Show the generated ConfigMap diff after an input change. |
| `namespace-patch-cross-namespace/namespace-patch-cross-namespace` | Retain the GitRepository input when a Namespace patch and a cross-namespace ordering dependency occur together. |
| `namespace-patch-cross-namespace/namespace-patch-cross-namespace-image` | Report the edited Sonarr image across a namespace dependency. |
| `sibling-secret-producer/sibling-secret-producer` | Warn when an ExternalSecret publishes a substitution input whose data is unavailable offline. |
| `sibling-secret-producer/sibling-secret-producer-image` | Report the edited Sonarr image when a sibling supplies the substitution input. |

The two original issue #1736 cases change only the Sonarr HelmRelease interval. Each uses two workers, disables disk caching, and resets the fixture state between replays. The full builds render Sonarr and Beta, and their images stay the same.
The companion cases also change the Sonarr image tag. Each compares both directions with full renders and reports only the destination Sonarr image.


`nested-namespace-patches/` covers issue #1721.
The committed repository uses origin `https://example.com/demo.git` and branch `main`.
Each case compares complete output and exit codes for `test all` and `build all` with two workers.
The witness and matching-patch commits also serve as each other's base for `diff all`.

| Case | Behavior |
| --- | --- |
| `nested-namespace-patches/witness` | Render two declarations whose namespace comes from the nested builder, despite an unmatched parent patch. Also run `test ks`. |
| `nested-namespace-patches/direct-namespace` | Render the same two declarations with explicit namespaces. |
| `nested-namespace-patches/no-parent-patch` | Render the same two declarations with the parent patch removed. |
| `nested-namespace-patches/matching-patch` | Render both declarations and keep the annotation on the Kustomization. |


`discovery-entry-reuse-nil-source/` covers issue #1588 through `cli.Run`.
Two committed cluster trees use origin `https://github.com/example/cluster.git`.
The offline external repository contains tags `6.5.0` and `6.5.1` with different Deployment images.
The existing file Git transport supplies both tags without network access.
Each case uses two workers and compares complete streams and exit codes twice.
The first sequence starts with a cold private cache.
The second sequence reuses that cache.
Each command in the reported sequence owns a separate private cache.
Expected streams follow the authored resources, Flux ownership rules, and formatter contract independently of command output.

| Case | Behavior |
| --- | --- |
| `discovery-entry-reuse-nil-source/reported` | A patched scan root and both root declarations retain forward and reverse diffs and a full current build. |
| `discovery-entry-reuse-nil-source/no-patches` | The layout without scan root patches retains both forward changes. |
| `discovery-entry-reuse-nil-source/no-root-declarations` | The patched layout without both root declarations retains both forward changes. |
| `discovery-entry-reuse-nil-source/missing-tag` | A valid source declaration with an absent tag retains the complete acquisition error and exit 1. |

`discovery-remote-source-walk/` covers issue #1583 through `cli.Run`.
The committed repository contains two clusters and one remote OCI source.
Only cluster A reaches the entry path.
Fixed transport responses deny acquisition or supply a deterministic source archive without network access.
The archive and working tree contain different ConfigMaps at `apps/b/cm.yaml`.
Each case compares complete stdout, stderr, and exit codes twice with two workers.
The second replay reuses its private caches.
Expected streams follow the authored documents and report format, independently of command output.
The build cases select ConfigMaps so that the shared identity has an exact output count.
The diff cases omit Flux declarations from output and retain complete failure diagnostics.

| Case | Behavior |
| --- | --- |
| `discovery-remote-source-walk/local-control` | The local source retains both producers and its ConfigMap without a remote reference. |
| `discovery-remote-source-walk/root` | Remote `./` never discovers cluster B. |
| `discovery-remote-source-walk/subpath` | Remote `./apps/b` never reads the local directory. |
| `discovery-remote-source-walk/neighbor` | Remote `./x` retains the base result. |
| `discovery-remote-source-walk/shared` | Cluster A emits one shared ConfigMap without a producer conflict. |
| `discovery-remote-source-walk/fetched` | A successful artifact supplies different bytes at the same relative path. |
| `discovery-remote-source-walk/fetched-root` | A successful root artifact never discovers working-tree cluster B. |
| `discovery-remote-source-walk/both-changed` | Full and changed-only diffs exclude cluster B when both clusters change. |
| `discovery-remote-source-walk/reference-added` | The current side adds the remote reference without admitting cluster B. |
| `discovery-remote-source-walk/reference-removed` | The original side retains the remote reference without admitting cluster B. |

`discovery-sparse-git/` compares both directions of a remote branch change.
The remote checkout selects `./app`. The later branch adds a Kustomization there.
Full and changed-only diffs show only the discovered ConfigMap.
Each case compares full fetch and filtered fetch against the same complete outcome.

| Case | Behavior |
| --- | --- |
| `discovery-sparse-git/added` | The current branch supplies the discovered ConfigMap. |
| `discovery-sparse-git/removed` | The original branch supplies the discovered ConfigMap. |

`dependency-report-all-inputs/` covers complete missing-input diagnostics for one Kustomization.
The committed bootstrap declares the root and apps consumers in `clusters/a/sync.yaml`.
The apps consumer requires `first-vars` and `second-vars` and renders `${A}` and `${B}`.
Healthy history supplies both ConfigMaps, and failing history removes both.
The full build requires two failed inputs and one blocked consumer.
Each case compares complete streams and exit code 1 across two replays with fresh caches and two workers.
The diff cases retain input changes and suppress the failed consumer output.
Each diff prints one suppression warning. All four invocations omit `--cache-dir`, so stderr omits the persistence notice.
Expected streams follow the authored resources and diagnostic format independently of command output.

| Case | Behavior |
| --- | --- |
| `dependency-report-all-inputs/full-build` | Report both missing inputs and their consumer. |
| `dependency-report-all-inputs/changed-only` | Retain both diagnostics after input removal. |
| `dependency-report-all-inputs/failed-current` | Report both inputs and suppress current consumer output. |
| `dependency-report-all-inputs/failed-orig` | Report both inputs and suppress original consumer output. |

`diff-generator-pairing/` covers issue #1560 through `cli.Run`.
The bare cases generate a ConfigMap or a synthetic Secret.
The Flux case generates both kinds and supplies them to a local Helm chart.
Each case retains an unchanged sibling.
Full and changed-only diffs use two workers and separate private caches.
Two replays compare complete streams and exit zero.
The second replay reuses the caches.
Expected streams follow authored documents and the upstream hash test.
The issue values retain the original image line.
The Flux expectation retains the real HelmRelease reference edits.

| Case | Behavior |
| --- | --- |
| `diff-generator-pairing/bare-configmap` | Pair a generated ConfigMap edit in native, JSON, and unified output (#1206). |
| `diff-generator-pairing/bare-secret` | Pair a synthetic Secret edit. |
| `diff-generator-pairing/flux` | Retain generated values, local Helm output, and real reference edits. |

`diff-env-generator-chain/` reduces the `ionfury/homelab` platform version edit.
The entry imports a package that generates the ConfigMap for the source kind.
The platform generator reads `../versions.env` and keeps its ConfigMap name.
A required substitution sets a ResourceSet input, which sets a HelmRelease value and the Deployment image tag.
The two Git commits differ by one line.

Both diff directions run twice with two workers and fresh caches.
Each replay compares complete streams and exit codes against authored expectations.
The harness also compares each diff with two independent full builds.

| Case | Behavior |
| --- | --- |
| `diff-env-generator-chain/forward` | Compare the head checkout with the base commit. |
| `diff-env-generator-chain/reverse` | Compare the base checkout with the head commit. |

`diff-substituted-generator/renames` covers issue #1715.
One Flux Kustomization generates ConfigMaps from a plain file and a file with a declared variable and a variable default.
Both files change a replica count. A synthetic Secret changes too.
Two unrelated ConfigMaps have hash-like name suffixes.
The full and changed-only diffs pair the three genuine renames and report the unrelated removal and addition separately.
Two runs per comparison reuse each private cache and compare complete stdout, stderr, and exit status.

`producer-moves/` covers diff output when a Flux object moves between producers.
A producer is the Flux object that emits a document.
The harness compares complete stdout, stderr, and exit codes through `cli.Run`.
Each case runs twice with two workers and a fresh private cache at the start of each replay.

| Case | Behavior |
| --- | --- |
| `producer-moves/resourceset` | Move the five podinfo kinds from ResourceSet `default/podinfo` to Kustomization `flux-system/podinfo`. The old reporting Kustomization is `flux-system/reporter`. |
| `producer-moves/kustomizations` | Show one producer move in native, JSON, and unified output (#1231). Compare both a full directory diff and a changed-only Git diff. |
| `producer-moves/content-edits` | Keep the Deployment replica count and unrelated label edits in both comparison modes. |
| `producer-moves/clusters` | Move the shared identity only in `main` and retain an independent addition in `other`. |
| `producer-moves/partial` | Keep the healthy move, the missing-path error, and the failing exit code. |
| `producer-moves/competing` | Keep the conflict warning, winning producer, and winning content with the conflict on the current side. |
| `producer-moves/competing-reverse` | Keep the same evidence with the conflict on the base side in changed-only mode. |

The Owner decision in `plans/diff-pair-by-identity/request.md` governs these expectation changes.

| Expectations | Reviewed change |
| --- | --- |
| `producer-moves/expect/` | Report each move once. Keep the spec and label edits, cluster boundaries, failures, and conflict warnings. |
| `entry-membership/expect/membership-namespace-namespace-{forward,reverse}-diff.stdout` | Pair `apps/reachable-cm` across the two producers. Keep both one-sided identities in each namespace. |
| `entry-membership/expect/selected-diff-owner-{added,removed,renamed}-{forward,reverse}-diff.stdout` | Report the new producer and preserve the ConfigMap value edit. Keep each distinct Kustomization declaration. |
| `entry-membership/expect/selected-diff-owner-winner-changed-{forward,reverse}-diff.stdout` | Report the winning occurrence of each identity. Keep the winning ConfigMap's value edit and the one-sided declaration. |
| `entry-packages-entry-prerequisite-{forward,reverse}/expect/*-diff.stdout` | Report the owner declaration once. Keep the dependency edit and changes to both ConfigMaps. |
| `scope-selection-ownership-cycle/expect/ownership-cycle-diff.stdout` | Keep one change for the ConfigMap that both paths reach. |
| `source-warnings/expect/bootstrap-submodule-aliases.stdout` | Keep one change for the ConfigMap from the two source aliases. Keep all three warnings. |

`duplicate-producers/` covers complete duplicate attribution through `cli.Run`.
Each aggregate lacks a parent `kustomization.yaml`, so rendering discovers its resources.
The healthy base emits three ConfigMaps from two directories and one loose file.
The failing revision makes all three producers define `ConfigMap default/shared`.
Every case requires exit code 1 and retains the original duplicate error.
Two serial replays compare complete streams with fresh caches and two workers.
The expected streams follow the authored inputs and output contract independently of command output.

| Case | Behavior |
| --- | --- |
| `duplicate-producers/mixed` | Name both directories and the loose file. |
| `duplicate-producers/files` | Name both loose files. |
| `duplicate-producers/changed-only` | Retain complete attribution when only changed resources render. |
| `duplicate-producers/failed-current` | Retain attribution and suppress the diff against three healthy original objects. |
| `duplicate-producers/failed-orig` | Retain attribution and suppress the diff against three healthy current objects. |

`substitution-selection/` preserves the three supplied reproductions for issue #1531.
The fixture harness creates both committed snapshots and both comparison directions.
Each case compares complete stdout, stderr, and exits twice with concurrency `2`.
The second replay reuses its private caches.
The expectations retain the reviewed literals from the original regression tests.
Case 1 follows Flux YAML conversion, so `x` becomes the number `1`.
Case 2 retains its ResourceSet and provider declarations.
Generated values, shared owner contexts, and label membership retain separate witnesses.
An optional absent ConfigMap leaves the child identity unknown during static resolution.
Rendering applies the default name, and both diff directions retain the changed output.

| Case | Behavior |
| --- | --- |
| `substitution-selection/case1-forward` | Compare complete builds and the forward diff for case1. |
| `substitution-selection/case1-reverse` | Compare complete builds and the reverse diff for case1. |
| `substitution-selection/case2-forward` | Compare complete builds and the forward diff for case2. |
| `substitution-selection/case2-reverse` | Compare complete builds and the reverse diff for case2. |
| `substitution-selection/case3-forward` | Compare complete builds and the forward diff for case3. |
| `substitution-selection/case3-reverse` | Compare complete builds and the reverse diff for case3. |
| `substitution-selection/identity-inline-forward` | Compare complete builds and the forward diff for identity-inline. |
| `substitution-selection/identity-inline-reverse` | Compare complete builds and the reverse diff for identity-inline. |
| `substitution-selection/identity-generated-forward` | Compare complete builds and the forward diff for identity-generated. |
| `substitution-selection/identity-generated-reverse` | Compare complete builds and the reverse diff for identity-generated. |
| `substitution-selection/identity-shared-forward` | Compare complete builds and the forward diff for identity-shared. |
| `substitution-selection/identity-shared-reverse` | Compare complete builds and the reverse diff for identity-shared. |
| `substitution-selection/identity-unknown-forward` | Render an unknown child identity through its owner and compare the forward diff. |
| `substitution-selection/identity-unknown-reverse` | Render an unknown child identity through its owner and compare the reverse diff. |
| `substitution-selection/label-forward` | Compare complete builds and the forward diff for label. |
| `substitution-selection/label-reverse` | Compare complete builds and the reverse diff for label. |

`unavailable-values/` covers absent, encrypted, and cluster-produced Helm values with a local chart.
Two runs compare complete output and exit codes with fresh caches and two workers.
Readable siblings, missing keys, kind permission, and supplied precedence retain explicit assertions.

| Case | Behavior |
| --- | --- |
| `unavailable-values/combined-secret` | combined secret. |
| `unavailable-values/combined-configmap` | combined configmap. |
| `unavailable-values/strict-encryption` | strict encryption. |
| `unavailable-values/wrong-kind-permission` | wrong kind permission. |
| `unavailable-values/supply` | supply. |
| `unavailable-values/configmap-supply` | configmap supply. |
| `unavailable-values/produced-allowed` | produced allowed. |
| `unavailable-values/produced-strict` | Cluster-produced Helm values render with an omission warning without permission. |
| `unavailable-values/missing-key-allowed` | missing key allowed. |
| `unavailable-values/missing-key-strict` | missing key strict. |
| `unavailable-values/missing-key-supply` | Supplied data fills a required missing key in a readable Secret without an omission warning. |
| `unavailable-values/requested-key-isolation` | Strict and permitted references omit the selected encrypted key and warn once. Supply resolves that key. Unrequested encrypted keys stay out of the report. |
| `unavailable-values/missing-secret` | One absent required Helm values Secret uses the dependency form. Build and test assert complete output and exit code 1. |
| `unavailable-values/encrypted-then-missing` | An encrypted reference before an absent Secret warns and preserves the missing-input report. Build and test assert complete output and exit code 1. |
| `unavailable-values/missing-then-encrypted` | An encrypted reference after an absent Secret warns and preserves the missing-input report. Build and test assert complete output and exit code 1. |
| `unavailable-values/two-missing-secrets` | Two absent required Helm values Secrets each get one failure in one run. Build and test assert complete output and exit code 1. |

`component-secret-producer/shared-file-ordered` and `component-secret-producer/shared-file-unordered` model a shared-file parent with and without `dependsOn`.
A native Component holds an ExternalSecret whose metadata and target names resolve through `${BUCKET}` substitution.
Two Kustomizations share that component with different values.
The package witness requires zero execution attempts and no output membership for the other owner.
`component-secret-producer/parent-context-ordered` and `component-secret-producer/parent-context-unordered` add parent namespace projection and inherited substitution of the target.
`component-secret-producer/inline-over-unresolved-name` selects only the consumer.
An unreadable parent input leaves the producer's ConfigMap name unknown.
The inherited inline name still identifies the Secret producer, so the consumer renders without `--allow-missing-kinds`.
`component-secret-producer/producer-absent` retains the required-Secret error without a producer.
`component-secret-producer/producer-absent-allowed` renders with matching permission and emits one unresolved warning.
The latter case includes `--allow-missing-kinds Secret`.

A local HelmRelease changes only its image tag between Git revisions.
Full, narrow, both changed-only snapshots, and the Git diff run twice with fresh memory caches and two workers.
The expected HelmRelease bytes follow the consumer declaration and Flux ownership labels.
The expected diff follows the local chart and its image values.
`component-secret-producer/removed-producer` and `component-secret-producer/removed-producer-reverse` retain side-specific missing-Secret errors after removal.
`component-secret-producer/renamed-producer` and `component-secret-producer/renamed-producer-reverse` retain those errors after a target rename.
These cases include reversed diff sides and shallow history.

`bootstrap-role/gitrepository`, `bootstrap-role/ocirepository`, and `bootstrap-role/bucket` cover issue #1529 in build, diff, and test.
`bootstrap-role/chart-only` covers a packaged-chart reference.
The chart-only case keeps an undeclared packaged chart unavailable.
`bootstrap-role/sync-oci` reduces the reported xunholy FluxInstance topology to one projected OCI source and four consumers.
The source is `flux-system/flux-system`, and the entry is `kubernetes/clusters/cluster-00`.
The artifact paths, including `./apps/overlays/cluster-00`, do not exist at the repository root.
An unavailable ResourceSet projects the FluxInstance.
The producer requires the absent FluxInstance CRD, a Kubernetes resource type definition.
Discovery retains the projected source without publishing its declaration.
No independent OCI declaration replaces the projection.
The source stays unavailable offline, and its consumers stay blocked.
The case covers full test, full build, changed-only build, and forward diff.
`bootstrap-role/sync-oci-reverse` reverses the same explicit Git revisions.
`bootstrap-role/sync-oci-added` and `bootstrap-role/sync-oci-removed` retain the producer and its consumers on only one side.
`bootstrap-role/sync-oci-direct` declares the FluxInstance directly. The source resolves to the checkout, where the same four workload paths are missing.
It covers full test, full build, changed-only build, and forward diff without an independent OCI declaration.
`bootstrap-role/sync-oci-direct-reverse` compares the same explicit revisions in reverse.
`bootstrap-role/issue-1706` renders a sibling workload from the repository root and the Flux directory.
`bootstrap-role/issue-1706-added` and `bootstrap-role/issue-1706-removed` compare a ConfigMap edit with the sync declaration on only one side.
Each invocation starts with an empty isolated cache and two workers.
Two runs use fresh caches and two workers.

| Case | Behavior |
| --- | --- |
| `declared-entry-source/matching-origin` | Render the edited ConfigMap from the checkout whose origin matches the GitRepository. No Git connection occurs. |
| `declared-entry-source/nested-declaration` | Render the edited ConfigMap from a nested source package. The checkout has a different origin, and no Git connection occurs. |
| `ready-entry-source/ancestor` | Test the generated GitRepository and its consumer from the ancestor path. Then apply an overlay that adds a ResourceSet and report its blocked status. |
| `produced-entry-source/direct` | Resolve the OCI source from a direct FluxInstance and report the missing workload paths. |
| `produced-entry-source/template` | Block the source consumers while the ResourceSet that wraps the FluxInstance waits for its prerequisite. |
| `produced-entry-source/chart` | Report the OCI source and missing workload paths while the ResourceSet with a HelmRelease template waits for its prerequisite. |
| `oci-bootstrap-ignore/spec-ignore` | Apply the OCI source's `spec.ignore` policy to the checkout and render only the kept ConfigMap. |
| `reference-roots/relative-grants` | Build the external package and its transitive reference through two relative directory grants. Discovery omits the unused Flux declaration. |
| `reference-roots-git-baseline/annotation-edit` | Compare the sibling resource's annotation using an explicit Git revision and automatic baseline selection. The test uses the same checkout path so both sides can resolve the granted sibling. |


`gitignored-working-tree/ignored-working-tree` keeps ignored untracked desktop files and Flux declarations out of local Git inputs.
Two replays compare complete full-selection, changed-only, and diff output with fresh caches and two workers.

The `gitignored-working-tree/tracked-executable-mode` case changes only a tracked manifest's executable bit against its commit.
The changed-only build prints the selected ConfigMap, and the YAML diff is empty.
The `gitignored-working-tree/tracked-generator-dotfile` case changes a tracked dotfile against its commit and reports the generated ConfigMap value.
Both cases run twice with two workers and disk caching disabled.

- `bootstrap-credentials/build-and-diff` compares complete build and diff output before and after a bootstrap source gains unavailable authentication and verification references.
  Both replays use two workers and fresh caches.

- `unclaimed-change/` - an offline Helm producer emits a Kustomization over unchanged content. A changed text file has no owner or reader. `TestE2E_UnclaimedPathWithoutHistory` requires empty changed-only output with separate cold caches.

- `simple/` - a hand-crafted minimal cluster used across the scenario packages.
  Exercises the Kustomization + HelmRelease pipeline end-to-end without any network
  access.
    - `cluster/` — Flux GitRepository, Kustomization, and HelmRelease objects.
    - `apps/` — kustomize-rendered ConfigMap + Namespace.
    - `charts/mychart/` — a tiny local Helm chart referenced via
      `sourceRef.kind: GitRepository`.

- `component-reach/` preserves shared Component changes and app-local changes through two namespaced consumers.

- `scope-orphans/` preserves namespace admission and orphan ownership.
  Its undiscovered-child case keeps one listed child and one unlisted declaration.
  Only the listed child renders.
  Its external-parent case never reads an unlisted child through unavailable remote content.

- `resourceset-documents/` - ResourceSet JSON and YAML admission through SDK and CLI output: incomplete identities, nonrecursive list items, directives, duplicates, retained ciphertext with complete SOPS AES256_GCM framing, authored and explicit namespaces, and one tracked child render.

ArtifactGenerator CLI fixtures are created in temporary repositories by
`test/e2e/artifactgenerator_test.go`. `AllStrategies` combines nested directory
copying, YAML merging and a local gzip tar archive, then compares two CLI runs.
`PartialFailure` publishes outputs A and B before output C fails and checks that
their consumers still render. `BootstrapInput` selects a static generator when
only its consumer declaration changes. `BuiltBootstrapInput` patches a generator
copy input and UID in a bare Kustomize entry, then checks consumed output and
deterministic bytes. `EmittedChangedOnlyDiff` renders the generator from
a Component, changes its selected copy input, and checks both changed-only build
and forward/reverse diff with shallow and absent history on opposite sides,
without selecting an unrelated consumer. Each case runs with
two workers and compares two equal CLI runs. Consumed-input successor scheduling
remains deferred to X2 and is not asserted by these fixtures.

Each managed Namespace case runs twice with two workers and reuses its cache.

- `artifact-managed-namespaces/artifact-generator--managed-render` renders a Kustomization that reads a generated ExternalArtifact and targets its Namespace. The full build includes the Namespace and ConfigMap. The targeted build includes the ConfigMap. An unresolvable account leaves the generated children identical.
- `artifact-managed-namespaces/artifact-generator--managed-namespace-target` targets a Kustomization that reads Git directly. A rejected generator reports a warning. The Kustomization also renders when no generator produces its Namespace.
- `artifact-managed-namespaces/artifact-generator--managed-metadata-forward` and `artifact-managed-namespaces/artifact-generator--managed-metadata-reverse` compare an edit outside the copied files in both directions.
- `artifact-managed-namespaces/artifact-generator--managed-rejected-metadata` compares the complete diagnostic and exit code 1 for a rejected label.
- `artifact-managed-namespaces/artifact-generator--managed-removal-prune-false` and `artifact-managed-namespaces/artifact-generator--managed-removal-prune-true` expect the same Namespace removal for both pruning values.

`TestE2E_ArtifactGeneratorChangedArtifactReach` uses three apps from one generator.
Each app reads a named artifact and renders a local Helm chart.
The test edits one app, a shared chart, or a file that the copy excludes.
It compares the complete CLI output and the work counted on each side.
Each invocation uses a fresh cache and two workers.

The `flux-instance-root/` fixture uses a local chart to emit a FluxInstance. It checks the generated root and its Plex patches in full and narrow builds. Its diff changes the Plex Kustomization timeout to two minutes.

The named case places the chart under a bootstrap Kustomization. It builds Plex by name from the repository and apps directories. It changes the chart patch and removes the FluxInstance to exercise receipt reuse. An unrelated Kustomization renders a separate ConfigMap in full builds.

The OCI case serves the generator chart archive from fixed registry responses. The chart sits outside the repository. The release values set the sync path to the apps directory and apply the strategy patch to Plex. Plex sits two directories below the sync path. The full build renders Plex and a disjoint sibling. Each named build prints only Plex. Each command has its own cache, which the second run reuses.

The descendant case requests `kubernetes/apps/media`. The FluxInstance sync root covers that directory. Two builds share one cache and show one sync root and the patched Plex HelmRelease. The sibling package stays outside the output.

The self-synced case reduces `szinn/k8s-homelab@6378b736` from issue #1770. An inline OCI chart from the same registry responses installs the FluxInstance from a HelmRelease inside its own sync folder. The FluxInstance patches every child Kustomization, and a root `.sourceignore` gives the generated sync GitRepository a different artifact than the checkout that admitted the installer. The diff requests the parent of the sync folder and edits one workload value. The release and installer cases edit the installer package instead: the retry interval that the FluxInstance patches into every child Kustomization, or the installer interval. The changed installer is then admitted as a declaration and not as a package operand. The spec.ignore case drops the root `.sourceignore` and filters the generated GitRepository through a FluxInstance `spec.ignore` patch.

The `flux-instance-authored-parent/` fixture requests a cluster directory without a Kustomize builder. The generated sync root publishes `cluster-apps` and the `cluster-info` ConfigMap. The authored parent uses the ConfigMap to substitute the child path and add a post-build value. The child renders one ConfigMap with that value. Both builds share one cache. The aggregate-values fixture also applies two chart edits. One settles on its third input. The other returns to its first input and reports `DependencyCycle`.

The `sync-overlap` case adds a nested cluster package that both the generated sync root and an authored Kustomization build. The HelmRelease and OCIRepository in that package are suspended so the case runs offline. Two builds require the generated root's full document and one conflict warning for each shared resource.

The `flux-instance-aggregate-values/` fixture requests a directory with one physical package. Its chart emits a sync root that patches the values of its own HelmRelease. The chart’s ConfigMap must contain the patched value. Both builds share one cache.

## Corpus entrypoint coverage

The corpus manifest lists 28 entrypoints across 13 repository records. Its header reports 11 repositories.
Each row names local fixture cases that exercise the layout features reachable from the entrypoint.
The fixture tests use local files and declared transport responses.

| Repository | Entrypoint | Reachable layout and offline coverage |
| --- | --- | --- |
| `buroa/home-ops` | `.` | Root discovery of generated app artifacts (`external-artifact-reach/root-diff`)<br>Helm-installed FluxInstance and its sync target (`flux-instance-root/named-oci`)<br>Shared components (`component-reach/component-change-propagates-to-all-consumers`)<br>Inline OCIRepository chart (`helm-oci/inline-oci-chart`) |
| `buroa/home-ops` | `kubernetes/apps` | Local bootstrap for generated artifacts (`bootstrap-local-artifact/local-generator`)<br>Helm-installed FluxInstance (`flux-instance-root/named-oci`)<br>Generated app artifacts and their consumers (`external-artifact-reach/generator-app`)<br>Shared components (`component-reach/component-change-propagates-to-all-consumers`)<br>Inline OCIRepository chart (`helm-oci/inline-oci-chart`) |
| `tyzbit/fleet-infra` | `.` | Multiple classic Git sync targets (`multi-cluster/shared-classic`)<br>Shared prerequisites and child consumers (`shared-dependency-chain/shared-dependency-chain`)<br>Separate Git source (`bootstrap-sibling-sources/ssh-origin`)<br>Missing substitution Secret permitted (`component-secret-producer/producer-absent-allowed`)<br>HelmRepository chart (`scope-orphans/namespace-terminal-replay`)<br>GitRepository chart (`helm-dependencies/source-siblings-build-diff`)<br>OCIRepository chartRef (`readiness-parity/source-republication`) |
| `tyzbit/fleet-infra` | `clusters/corpus/flux` | Classic Git bootstrap (`multi-cluster/classic-native`)<br>Shared prerequisites and child consumers (`shared-dependency-chain/shared-dependency-chain`)<br>Separate Git source (`bootstrap-sibling-sources/ssh-origin`)<br>Missing substitution Secret permitted (`component-secret-producer/producer-absent-allowed`)<br>HelmRepository chart (`scope-orphans/namespace-terminal-replay`)<br>GitRepository chart (`helm-dependencies/source-siblings-build-diff`) |
| `tyzbit/fleet-infra` | `clusters/dragon` | Classic Git bootstrap (`multi-cluster/classic-native`)<br>Separate Git source (`bootstrap-sibling-sources/ssh-origin`)<br>Missing substitution Secret permitted (`component-secret-producer/producer-absent-allowed`)<br>HelmRepository chart (`scope-orphans/namespace-terminal-replay`) |
| `tyzbit/fleet-infra` | `clusters/workbench/flux` | Classic Git bootstrap (`multi-cluster/classic-native`)<br>Shared prerequisites and child consumers (`shared-dependency-chain/shared-dependency-chain`)<br>Separate Git source (`bootstrap-sibling-sources/ssh-origin`)<br>Missing substitution Secret permitted (`component-secret-producer/producer-absent-allowed`)<br>HelmRepository chart (`scope-orphans/namespace-terminal-replay`)<br>GitRepository chart (`helm-dependencies/source-siblings-build-diff`)<br>OCIRepository chartRef (`readiness-parity/source-republication`) |
| `angelnu/k8s-gitops` | `.` | Multiple FluxInstance sync roots (`multi-cluster/shared-instance`)<br>Shared components (`component-reach/component-change-propagates-to-all-consumers`)<br>ResourceSet emits a HelmRelease (`resourceset-transitive-reach/generated-helm`)<br>Missing substitution Secret permitted (`component-secret-producer/producer-absent-allowed`)<br>HelmRepository chart (`scope-orphans/namespace-terminal-replay`)<br>OCIRepository chartRef (`readiness-parity/source-republication`) |
| `angelnu/k8s-gitops` | `clusters/prod` | Git-backed FluxInstance sync and descendant scope (`flux-instance-scoped-workloads/workloads`)<br>Shared components (`component-reach/component-change-propagates-to-all-consumers`)<br>ResourceSet emits a HelmRelease (`resourceset-transitive-reach/generated-helm`)<br>Missing substitution Secret permitted (`component-secret-producer/producer-absent-allowed`)<br>HelmRepository chart (`scope-orphans/namespace-terminal-replay`)<br>OCIRepository chartRef (`readiness-parity/source-republication`) |
| `angelnu/k8s-gitops` | `clusters/test` | Git-backed FluxInstance sync and descendant scope (`flux-instance-scoped-workloads/workloads`)<br>Shared components (`component-reach/component-change-propagates-to-all-consumers`)<br>ResourceSet emits a HelmRelease (`resourceset-transitive-reach/generated-helm`)<br>Missing substitution Secret permitted (`component-secret-producer/producer-absent-allowed`)<br>HelmRepository chart (`scope-orphans/namespace-terminal-replay`)<br>OCIRepository chartRef (`readiness-parity/source-republication`) |
| `xunholy/k8s-gitops` | `kubernetes/clusters/cluster-00` | ResourceSet projects an OCI-backed FluxInstance sync (`bootstrap-role/sync-oci`)<br>Checkout paths relative to an OCI artifact root (`source-root/oci-tag`)<br>Generated app artifacts and their consumers (`external-artifact-reach/generator-app`)<br>ResourceSet emits a HelmRelease (`resourceset-transitive-reach/generated-helm`)<br>ResourceSet input provider expands consumers (`external-artifact-reach/resourceset-provider-reach`)<br>Missing substitution Secret permitted (`component-secret-producer/producer-absent-allowed`)<br>HelmRepository chart (`scope-orphans/namespace-terminal-replay`)<br>OCIRepository chartRef (`readiness-parity/source-republication`) |
| `ionfury/homelab` | `.` | Mixed bootstrap sources and cluster partitions (`multi-cluster/root-partition`)<br>Checkout paths relative to an OCI artifact root (`source-root/oci-tag`)<br>ResourceSet emits a Kustomization that reads app files (`resourceset-transitive-reach/generated-base`)<br>ResourceSet emits a HelmRelease (`resourceset-transitive-reach/generated-helm`)<br>ResourceSet input provider expands consumers (`external-artifact-reach/resourceset-provider-reach`)<br>HelmRepository chart (`scope-orphans/namespace-terminal-replay`) |
| `ionfury/homelab` | `kubernetes/clusters/dev` | Classic Git bootstrap (`multi-cluster/classic-native`)<br>Workloads imported outside the entry (`external-artifact-reach/implicit-imported`)<br>ResourceSet emits a Kustomization that reads app files (`resourceset-transitive-reach/generated-base`)<br>ResourceSet emits a HelmRelease (`resourceset-transitive-reach/generated-helm`)<br>ResourceSet input provider expands consumers (`external-artifact-reach/resourceset-provider-reach`)<br>HelmRepository chart (`scope-orphans/namespace-terminal-replay`) |
| `ionfury/homelab` | `kubernetes/clusters/integration` | Checkout paths relative to an OCI artifact root (`source-root/oci-tag`)<br>Workloads imported outside the entry (`external-artifact-reach/implicit-imported`)<br>ResourceSet emits a HelmRelease (`resourceset-transitive-reach/generated-helm`)<br>ResourceSet input provider expands consumers (`external-artifact-reach/resourceset-provider-reach`)<br>HelmRepository chart (`scope-orphans/namespace-terminal-replay`) |
| `ionfury/homelab` | `kubernetes/clusters/live` | Checkout paths relative to an OCI artifact root (`source-root/oci-tag`)<br>Workloads imported outside the entry (`external-artifact-reach/implicit-imported`)<br>ResourceSet emits a Kustomization that reads app files (`resourceset-transitive-reach/generated-base`)<br>ResourceSet emits a HelmRelease (`resourceset-transitive-reach/generated-helm`)<br>ResourceSet input provider expands consumers (`external-artifact-reach/resourceset-provider-reach`)<br>HelmRepository chart (`scope-orphans/namespace-terminal-replay`) |
| `JJGadgets/Biohazard` | `kube/clusters/biohazard/flux` | Filtered self-applying Git source, dirty edit, and external Git and OCI diagnostics (`default-diff-entry/dirty-head`)<br>Workloads imported outside the entry (`external-artifact-reach/implicit-imported`)<br>HelmRepository chart (`scope-orphans/namespace-terminal-replay`)<br>OCIRepository chartRef (`readiness-parity/source-republication`) |
| `wrmilling/k3s-gitops` | `flux-system` | Classic Git sync to repository root (`source-bootstrap/source-ref--empty-path-matches-root-explicit`)<br>Separate Git source (`bootstrap-sibling-sources/ssh-origin`)<br>HelmRepository chart (`scope-orphans/namespace-terminal-replay`)<br>OCIRepository chartRef (`readiness-parity/source-republication`) |
| `jahanson/theshire` | `kubernetes/flux` | Workloads imported outside the entry (`external-artifact-reach/implicit-imported`)<br>External OCI controller manifests (`default-diff-entry/dirty-head`)<br>HelmRepository chart (`scope-orphans/namespace-terminal-replay`)<br>OCIRepository chartRef (`readiness-parity/source-republication`)<br>GitRepository chart (`helm-dependencies/source-siblings-build-diff`) |
| `m00nwtchr/homelab-cluster` | `kubernetes/flux/cluster` | ResourceSet emits a Kustomization that reads app files (`resourceset-transitive-reach/generated-base`)<br>ResourceSet input provider expands consumers (`external-artifact-reach/resourceset-provider-reach`)<br>Workloads imported outside the entry (`external-artifact-reach/implicit-imported`)<br>Unchanged ExternalSecret beside an edited workload (`resourceset-transitive-reach/unchanged-external-secret`)<br>OCIRepository chartRef (`readiness-parity/source-republication`)<br>Inline OCIRepository chart (`helm-oci/inline-oci-chart`)<br>HelmRepository chart (`scope-orphans/namespace-terminal-replay`)<br>GitRepository chart (`helm-dependencies/source-siblings-build-diff`)<br>Helm values schema error with healthy partial output (`helm-schema-failure/helm-schema-failure`) |
| `m00nwtchr/homelab-cluster` | `.` | ResourceSet emits a Kustomization that reads app files (`resourceset-transitive-reach/generated-base`)<br>ResourceSet input provider expands consumers (`external-artifact-reach/resourceset-provider-reach`)<br>Unchanged ExternalSecret beside an edited workload (`resourceset-transitive-reach/unchanged-external-secret`)<br>OCIRepository chartRef (`readiness-parity/source-republication`)<br>Inline OCIRepository chart (`helm-oci/inline-oci-chart`)<br>HelmRepository chart (`scope-orphans/namespace-terminal-replay`)<br>GitRepository chart (`helm-dependencies/source-siblings-build-diff`)<br>Helm values schema error with healthy partial output (`helm-schema-failure/helm-schema-failure`) |
| `joryirving/home-ops` | `kubernetes/clusters/main` | Helm-installed FluxInstance and its sync target (`flux-instance-root/named-oci`)<br>Shared components (`component-reach/component-change-propagates-to-all-consumers`)<br>Separate Git source (`bootstrap-sibling-sources/ssh-origin`)<br>OCIRepository chartRef (`readiness-parity/source-republication`) |
| `joryirving/home-ops` | `kubernetes/clusters/test` | Helm-installed FluxInstance and its sync target (`flux-instance-root/named-oci`)<br>Shared components (`component-reach/component-change-propagates-to-all-consumers`)<br>OCIRepository chartRef (`readiness-parity/source-republication`) |
| `joryirving/home-ops` | `kubernetes/clusters/utility` | Helm-installed FluxInstance and its sync target (`flux-instance-root/named-oci`)<br>Shared components (`component-reach/component-change-propagates-to-all-consumers`)<br>Missing substitution Secret permitted (`component-secret-producer/producer-absent-allowed`)<br>OCIRepository chartRef (`readiness-parity/source-republication`) |
| `joryirving/home-ops` | `.` | Multiple chart-installed sync roots (`multi-cluster/chart-sync`)<br>Shared components (`component-reach/component-change-propagates-to-all-consumers`)<br>Separate Git source (`bootstrap-sibling-sources/ssh-origin`)<br>Missing substitution Secret permitted (`component-secret-producer/producer-absent-allowed`)<br>OCIRepository chartRef (`readiness-parity/source-republication`) |
| `jfroy/flatops` | `kubernetes/cluster` | Helm-installed FluxInstance with values from a ConfigMap (`flux-instance-root/named-oci-valuesfrom`)<br>Workloads imported outside the entry (`external-artifact-reach/implicit-imported`)<br>Shared components (`component-reach/component-change-propagates-to-all-consumers`)<br>Missing substitution Secret permitted (`component-secret-producer/producer-absent-allowed`)<br>OCIRepository chartRef (`readiness-parity/source-republication`) |
| `onedr0p/home-ops` | `.` | Root discovery of generated app artifacts (`external-artifact-reach/root-diff`)<br>Helm-installed FluxInstance and its sync target (`flux-instance-root/named-oci`)<br>Shared components (`component-reach/component-change-propagates-to-all-consumers`)<br>Missing substitution Secret permitted (`component-secret-producer/producer-absent-allowed`)<br>Inline OCIRepository chart (`helm-oci/inline-oci-chart`) |
| `onedr0p/home-ops` | `kubernetes/apps` | Local bootstrap for generated artifacts (`bootstrap-local-artifact/local-generator`)<br>Helm-installed FluxInstance (`flux-instance-root/named-oci`)<br>Generated app artifacts and their consumers (`external-artifact-reach/generator-app`)<br>Shared components (`component-reach/component-change-propagates-to-all-consumers`)<br>Missing substitution Secret permitted (`component-secret-producer/producer-absent-allowed`)<br>Inline OCIRepository chart (`helm-oci/inline-oci-chart`) |
| `rcdailey/home-ops` | `.` | Git-backed FluxInstance sync and descendant scope (`flux-instance-scoped-workloads/workloads`)<br>Shared components (`component-reach/component-change-propagates-to-all-consumers`)<br>Missing substitution Secret permitted (`component-secret-producer/producer-absent-allowed`)<br>HelmRepository chart (`scope-orphans/namespace-terminal-replay`)<br>OCIRepository chartRef (`readiness-parity/source-republication`) |
| `rcdailey/home-ops` | `kubernetes/apps` | Git-backed FluxInstance sync and descendant scope (`flux-instance-scoped-workloads/workloads`)<br>Shared components (`component-reach/component-change-propagates-to-all-consumers`)<br>Missing substitution Secret permitted (`component-secret-producer/producer-absent-allowed`)<br>HelmRepository chart (`scope-orphans/namespace-terminal-replay`)<br>OCIRepository chartRef (`readiness-parity/source-republication`) |

The corpus passes `--allow-missing-kinds Secret` to each diff.
The `component-secret-producer/producer-absent-allowed` case covers a missing substitution Secret.
The `artifact-composition/sops-required-secret` case covers a missing Secret in a composed Git artifact.

The four regression cases run twice with two workers and a fresh cache at the start of each replay.
They compare complete stdout, stderr, and exit status for build, test, and both diff baselines.
The two baselines are a committed base revision and a dirty working tree against `HEAD`.

## Structural cluster partitioning

`cluster-partition/` retains three plain cluster packages from `joryirving/home-ops` at `7548eb35aed27a000d9c8bfc4a6f8a73b14661cd`.
Each package declares the same `flux-system/cluster-apps` Kustomization with its own application path and substitution.
Each FluxInstance declares a local sync application for its cluster directory.
The matching GitRepository and origin use `https://example.invalid/cluster.git` without a network request.
The workload ConfigMaps live outside the entry directories and retain distinct substituted markers.
An unrelated `.taskfiles/bootstrap/Taskfile.yaml` remains at the repository root without a root Kustomization.

`cluster-partition/root` compares the complete table, three cluster coordinates, application paths, workload output, and stderr.
`cluster-partition/explicit` selects each cluster with `-p` and requires only its own workload marker.
`cluster-partition/singleton` removes both sibling clusters and retains the existing singleton presentation.
`cluster-partition/renamed` moves the entries to `platform/{red,green,blue}` and changes their sync paths together.
The renamed output follows sorted structural coordinates and retains the original application paths.
Every case runs through `cli.Run` with two workers and compares two complete replays with fresh caches.
The expected JSON comes from the declared ConfigMaps and Flux ownership labels.
The expected tables come from the declared cluster coordinates and application paths.

## Independent render model

The tests in `internal/engine/orchestrator` build bounded before and after
fixtures in temporary directories. `FuzzRenderTrees_IndependentModel` uses the
byte decoder and compares the full and changed-only renders for both sides.
The first byte chooses a seed; the second chooses a feature variant, with its
high bit requesting directory comparison. Three-byte instructions compose
content, comment, rename, identity, namespace, path, suspension, unconsumed-file
and owner-removal edits. The `ff` prefix encodes the four metamorphic controls.
Unsupported combinations are counted. The decoder records replayable file and
producer operations, bounded to 12 producers, 48 files/documents, depth 4, three
namespaces, two sources, 4-KiB bodies and 24 operations. `0300` and `0301`
retain the optional-input directory and public committed-baseline witnesses.

Set `FLATE_E8_ARTIFACT_ROOT` to the build artifact directory to retain failing
bytes, readable worlds, operations, expected/actual identities and reproduction
argv. Diagnostic chart archives are rendered as hex. `TestRenderTrees_IndependentModel_Metamorphic`
checks disjoint growth, source renaming, reverse edits, equivalent placement and
two explicit successful replays. Fixture commits use go-git; no test subprocess
or shared generated fixture is required. The corpus includes pinned/alias and
second-source collisions with dirty-byte controls, local chart archives,
generators, components, ancestor-injected patches, owner/source/root/group moves,
ignore flips, empty output and unavailable data/CRDs. Shallow and missing-tree
controls assert baseline admission failure without claiming a completed render.

## Upstream attribution

flate's controller architecture and behavior follow the design of
[`flux-local`](https://github.com/allenporter/flux-local). The flate
`testdata/simple` corpus is intentionally minimal and was authored from
scratch for the Go port; the larger `flux-local/tests/testdata/*` clusters
remain available in upstream for reference.

The `composed-owner-removal-orphan` input preserves native fuzz witness
`392c59303030303030`. Its ownerless package is eligible for static discovery;
a suspended or replacement owner retains ownership. Static store inventory and
selected output remain distinct, including source coordinates.
The `last-owner-local-chart` witness removes the final Kustomization while
changing a local Helm chart template; it retains the source alias and exact
HelmRelease admission expectations.

## E8 memory workloads

Routine tests are offline and run without environment overrides. Large fixtures
require `FLATE_E8_SLOW=1`; their normal skips mean `not-run`, never memory passes.
Fixtures use temporary directories and go-git. No test launches a process.
`internal/testutil/sparsegit.go` is shared fixture/counter support, not an SDK API.

| Test | Ordinary control | Explicit slow workload |
| --- | --- | --- |
| `TestRender_MemorySharedOwner/local` | Two fresh render instances, one memory cache owner, two producers/20 objects, identical output and one fill of a shared owner payload | None |
| `TestRender_MemorySharedOwner/home_plex` | Not-run | Pinned local `FLATE_E8_HOME`, `kubernetes/apps`, two fresh full SDK renders followed by public `HelmRelease media/plex` selection, one memory owner; label SDK startup/output encoding separately from the CLI row |
| `TestAcquire_MemoryRetirement` | Memory and disk backing, eight 32-KiB source files; warm reuse, refresh with retained old payload, result release/owner close, and bounded reacquisition | Same lifecycle with 64 one-MiB source files; run separately at default GOGC with `GOMEMLIMIT=128MiB` and `256MiB` |
| `TestAutoResolve_SparseGitMemory` | `/routine`: 24 committed files and a 4-KiB unchanged blob | `/exact`: 12,000 committed files and an identical unchanged 256-MiB blob, one changed consumed input, then disjoint committed growth |
| `TestSelection_SparseGitBodies` | `/routine`: calibrated comparison primitives on the same small fixture | `/exact`: same phases with exactly 12,000 files/256 MiB |
| `TestGitView_SparseBodyReads` | `/routine`: calibrated fresh pool before tree walk/shape | `/exact`: same phases with exactly 12,000 files/256 MiB |
| `TestRender_MemorySparseGit` | `/routine`: actual public AutoResolve inputs into RenderTrees, exact producer admission/terminal/output and disjoint-growth invariance | `/sparse-git`: same checks with exactly 12,000 files/256 MiB; two explicit render invocations before/after disjoint untracked growth |
| `TestAutoResolve_SparseHistoricalBodyUnavailable` | Remove the known unchanged committed blob while retaining checkout bytes; public admission and baseline reads still succeed | This fault injection is distinct from the intact 256-MiB row |
| `TestDetect_SparseDirectoryBodies` | Separate bounded directory comparison: 25 files per side, one same-size edit, 25 regular body opens per side | No large directory comparison substitutes for Git identity evidence |
| `TestRender_MemoryContained` | Not-run | Exactly 1,000 producers (500 Kustomizations and 500 HelmReleases), 10,000 ConfigMaps with 1,024-byte data payloads, shared Kustomize input/local Helm chart, concurrency 16; checks complete unique object and terminal producer membership |

The sparse fixture streams a sparse on-disk zero file through go-git's
`filesystem.Storage.LazyWriter` and `plumbing.NewHasher`, then stages that blob
identity in the Git index. It never builds a 256-MiB Go buffer. Both commits have
exactly the requested file count and the same unrelated blob identity. Fixture
construction/commit validation and Go test startup are harness overhead, outside
render metrics; a collector measuring the entire test child must label that cost
rather than subtract it or call it product-only RSS.

Reader counters wrap encoded objects, counting `Reader` opens separately for
metadata, all blobs and the known large blob. The gittree test installs a fresh
pool factory before any walk/shape operation. A small consumed blob calibrates
the actual pool path; counters reset before walk, shape/list/stat and consumed
read. The baseline test calibrates a separate test-local repository, resets for
baseEntries, candidates, committed comparison and dirty comparison, and never
passes a wrapped Storer to `selectChanges`. The public baseline inputs retain
concrete `*gittree.FS` policy dispatch. These are separate observations: public
AutoResolve admission, checkout hashing, filterChanges and render/fetch Reader
opens are not spanned by those counters and remain explicit instrumentation gaps.
Integration checks sibling exclusion and exact completed output; it does not
invent body counts for those gaps. The missing-historical-blob case supplies
independent public-route evidence without claiming intact large-row metrics.

Retention samples release render/results and close owners before explicit GC.
The cache test also reports a held-payload snapshot with `runtime.KeepAlive`.
Heap samples are process-wide observations, not attributed payload retention or
peak RSS, and have no global-equality assertion. Memory reacquires once after
close; disk source reuse restores the final payload without a new producer fill.
Source archive reuse is separate from persistent render-cache eligibility.

Focused routine proof (race instrumentation is separate from RSS collection):

```fish
go test -race ./pkg/orchestrator ./internal/engine/baseline ./internal/engine/source/gittree ./internal/engine/source/cache ./internal/engine/change -run 'Memory|Sparse|LazyBaseReads' -count=1 -v
```

Exact synthetic fixture correctness, one fixture at a time without reducing
reconcile concurrency:

```fish
env FLATE_E8_SLOW=1 go test ./internal/engine/baseline ./internal/engine/source/gittree ./pkg/orchestrator -run 'TestAutoResolve_SparseGitMemory/exact|TestSelection_SparseGitBodies/exact|TestGitView_SparseBodyReads/exact|TestRender_MemorySparseGit/sparse-git|TestRender_MemoryContained' -count=1 -v -p=1 -parallel=1
env -u GOGC FLATE_E8_SLOW=1 GOMEMLIMIT=128MiB go test ./internal/engine/source/cache -run '^TestAcquire_MemoryRetirement$' -count=1 -v -parallel=1
env -u GOGC FLATE_E8_SLOW=1 GOMEMLIMIT=256MiB go test ./internal/engine/source/cache -run '^TestAcquire_MemoryRetirement$' -count=1 -v -parallel=1
```

For the corpus SDK row the collector must supply `FLATE_E8_HOME` as an absolute
local copy at the pin below, set `FLATE_E8_SLOW=1`, and invoke
`go test ./pkg/orchestrator -run '^TestRender_MemorySharedOwner/home_plex$' -count=1 -v`.
Missing input on that explicit invocation fails. Pin/source/chart validation and
network availability are recorded by the external collector; the SDK test does
not infer corpus identity from the path. The SDK workload explicitly matches the verified CLI defaults for Git depth,
retry policy, concurrency, bundled Kubernetes version, test/CRD/Secret omission
and unreadable-key admission. It sets `Config.DisableChartDigestTracking=true`, matching
the home-ops inventory; the ordinary SDK does not read CLI environment flags.

The external row IDs below describe measurement regimes, not collected results.
The inventory source is the installed pack's `assets/corpus/corpus-invocations.json`.
Current inventory pins: home-ops `d2a8c47f99f2614003f037e455b374e7b616edd0`,
angelnu `872f8a1baebedfdcce40c580b509e038d0242ec1`,
Biohazard `4e4bb6180d6417990dc5f195852730ed77a3142f`.
E8-5 must verify these and the historical absolute-target options before verdicts.

| ID | Executable argv after the resolved binary, cwd/input and cache regime | Authority |
| --- | --- | --- |
| MEM-3-COLD | `build hr plex -n media -p kubernetes/apps --log-level debug --no-progress`; cwd pinned home-ops; fresh child, no cache-dir; `FLATE_DISABLE_CHART_DIGEST_TRACKING=true` | CPU <=2 s, peak RSS <=250 MiB after exact workload eligibility |
| MEM-3-WARM | SDK test above; separately the MEM-3-COLD argv plus `--cache-dir` and the explicit absolute persistent directory, reused across fresh children | Approximately 100 MiB objective; report distance, no hard 100-MiB cap; never label a second default-memory process warm |
| MEM-B11-ANGELNU | `build all -p clusters/prod --log-level debug --no-progress --cache-dir` plus explicit absolute persistent directory; cwd pinned angelnu, warm reused directory | <=261 MiB target requires verified exact historical pin/options |
| MEM-B11-GC128 | `TestAcquire_MemoryRetirement` slow invocation above with `GOMEMLIMIT=128MiB`, plus B11 pinned source/all-render invocation under the same pressure; default GOGC | Soft runtime budget, report RSS/held and released heap/reacquisition; synthetic retirement does not stand in for corpus RSS |
| MEM-B11-GC256 | Same as GC128 with `GOMEMLIMIT=256MiB` | Same soft-budget authority |
| MEM-ALL-HOME | `build all -p kubernetes/apps --log-level debug --no-progress`; cwd pinned home-ops, default product concurrency, explicitly record cold/reused cache; inventory chart-digest environment override | Named resource evidence; this small tests-only lane has no extra comparative performance gate |
| MEM-ALL-BIO | `build all -p kube/clusters/biohazard/flux --log-level debug --no-progress`; cwd pinned Biohazard, default product concurrency, explicit cache regime | Same named-evidence obligation |
| MEM-SPARSE | Exact sparse invocations above; measure each clean uninstrumented test child separately and retain phase assertions, dimensions and setup overhead | No unrelated historical blob body on observed commit paths, no unrelated selected producer; uncovered phases remain gaps |
| MEM-CONTAINED | Exact `TestRender_MemoryContained` child, concurrency 16; clean test binary and delegated Linux cgroup, swap off | Proposed process peak 1 GiB/cgroup 2 GiB; report process/cgroup accounting separately; do not shrink fixture or silently promote proposal to gate |

Each collector row resolves concrete binary/test-binary argv arrays, cwd,
environment overrides, cache directory/regime and clean stamped identity.
Default GOGC means remove any inherited override; pressure rows override only
GOMEMLIMIT. SDK binaries carry their own startup cost and cannot be called clean
product CLI measurements. Persistent render-cache claims require an eligible
clean stamped product binary, independently of the unstamped hash-equality proof.
The collector records CPU user/system, peak RSS bytes (normalize platform units),
wall time, exit/signal, stdout digest, available work counts and missing counts,
provenance and calibration. Linux containment records effective memory/swap
limits, cgroup peak/events/OOM and teardown; macOS cannot satisfy that row.
External collector/containment delivery is prerequisite D1, owned by the pack.
`rusage.py` alone is insufficient. This lane does not install or patch a collector;
E8-5 must record missing delivery/coverage rather than treating these invocations
or test skips as measured passes.


## E8 synchronized liveness scenarios

These fixtures are generated under `t.TempDir()` and remain offline. Routine
variants run with bounded task concurrency 2 and 16. Store listeners record
immutable observations; consumers park outside callbacks. Scheduler assertions
read terminal state only after structural completion and task drain. Barriers
hold only the first `min(concurrency, runnableRoots)` active dispatch bodies.

| Family | Routine tests and ordering assertions |
| --- | --- |
| Shared DAG | `TestScheduler_BoundedDAG`, `TestDAG_BoundedPublications`: 160 producers, ten distinct ConfigMaps each, depth 64 and a 64-way diamond. Active body counts use deferred release, reach the bound and never exceed it. Exact producer/child membership, Ready status and drain are asserted. The orchestrator renders two explicit independent outputs and compares their bytes. |
| Publication and replay | `TestStore_AddListenerNoFlush_NoMissedConcurrentWrites` distinguishes pre-registration, overlapping and promised post-registration writes. `TestStore_ListenerSnapshots` captures dispatch under the existing shard lock, unlocks, changes registration and dispatches old/fresh snapshots. `TestRecordEmitted_ParkedSnapshotReplay` holds consumers across replacement and withdrawal, checks retained old objects/conditions and fresh replay/current membership. |
| Keep before visibility | `TestEmit_OwnershipPrecedesArrivals`, `TestFilter_AddExtendsKeepSetAtRuntime`, `TestDAG_KeepBeforeLateDataPublication`: selection precedes transformed child arrivals; the child is observed Blocked before late data release; the provider is selected, the sibling stays excluded, and the child finishes with the expected data and no stale identity. |
| Shared fetch cancellation | `TestAcquire_SharedWaiterCancellation` attaches two consumers to one blocked producer, cancels a waiter and completes the survivor with one fill. `TestRemoteInput_CancelQueuedGitBase` prevents canceled queued work/reacquisition. `TestAcquire_CancelStopsContextIgnoringProducer` and `TestRenderTrees_CancellationJoinsBeforeCacheClose` hold producer cleanup, then join before closing memory/disk owners and reject canceled post-close reacquisition. |
| Failure and panic | `TestScheduler_RegisteredDependencyGraphs`, `TestScheduler_RegisteredFailureRecovery`, `TestDAGDispatcher_RecoveredAndPrimaryFailures` cover cycles, missing dependencies, failed declaration replacement, released pins and exact failure/blocker membership. `TestService_PanicCountedAndRecovered`, `TestYieldSlot_PanicRestoresSlot`, `TestScheduler_RunDispatchPanic` prove counted panic and uncanceled completion. `TestFinalize_DispatchPanic` feeds the same poisoned service into finalization and requires an error. Existing `TestE2E_MissingLocalInputDiagnostics` verifies ordinary `cli.Run` failure translation. |

Exact large variants are `TestScheduler_ScaleDAG` and
`TestDAG_ScalePublications`. Each keeps 1,000 producers, 10,000 publications,
depth 64 and 64-way diamond fan-in at both task bounds; an ordinary test skip
is not a large-campaign pass. Run the large race campaign with:

```sh
env FLATE_E8_SLOW=1 mise exec -- go test -race ./internal/engine/schedule ./pkg/orchestrator -run '^(TestScheduler_ScaleDAG|TestDAG_ScalePublications)$' -count=1
```

E8-4 runs the routine package race proof. E8-5 owns the exact large race
campaign, full repository gates and the final candidate commit.

## Fixture scenarios

A scenario is a repository tree with declared edits and CLI invocations.
`internal/testutil/testfixture` owns all file copies, overlays, commits, inputs, and caches.
The end-to-end harness reads `scenario.json` and calls `cli.Run` for each invocation.
Tests use `harness.Open`, `Case.Want`, and two calls to `Case.Run`.
They compare each complete ordered result, including stdout, stderr, and the exit code.

The harness also compares each fixture diff with independent full builds of its two inputs.
Each probe starts from its own copy of the invocation's cache.
The JSON report must account for each changed document occurrence on the correct side and in the correct cluster.
Image diffs use full image lists for both inputs.

`scenario.json` rejects unknown fields.
Its `source` records the repository, full revision, original paths, and reductions.
`repositories` names independent Git stores and their relative disk directories.
`commits` lists fixed authors, timestamps, parents, overlays, and refs in order.
`overlays` supplies complete replacement files and declared operations, including registry binding.
`inputs` names supplied material outside the rendered repository.
`tokens` declares exact file sentinels that need runtime references before commit creation.
`files` assigns every file to named cases and states its purpose.
The schema guard rejects missing expectations, undeclared files, empty successful Kustomize packages, and file paths that a Go module zip rejects.

Each case declares initial `setup`, an optional working directory, environment values, a cache policy, and ordered `steps`.
Each step has a unique `id` and exactly one `edit` or `invoke`.
An edit names an overlay and never commits implicitly.
An invocation declares `argv`, optional environment values, optional cache selection, both expectation paths, and an integer exit code.
For an implicit diff baseline, `implicitBase` names the expected merge-base commit in the fixture.
`producerMoves` identifies fixture declarations that produce the same object on different sides.
`outOfScope` names a full-build occurrence outside the input pair's scope and gives its reason.
`probeSourceRoot` gives a local source alias for full probes when the fixture has no Git remotes.
`probeNamespaceIndependent` lets a full probe render a literal entry that the paired diff admits in any namespace.
`probeExits` gives the expected exit codes for the base and head full probes.
Both default to zero.
`probeClusters` names the base and head clusters when a full probe omits the name from a single-cluster payload.
`probeGeneratorPath` locates the Kustomize package before Flux substitutes values that affect the name hash.
Priming commands have the same complete expectations as other invocations.
A failed invocation still returns a result and does not suppress later steps.

The default cache and all named caches belong to the case and live outside its repositories.
`invoke.cache.name` selects a named cache for that invocation only.
`invoke.cache.reset` empties only the selected cache before the invocation.
No invocation gains `--cache-dir` implicitly.
`case.cache.repeat` must be `reset` or `reuse`.
Both policies restore repositories, inputs, refs, remotes, and dirty setup at the same paths before every replay.
`reset` also empties all case caches and the isolated home directory.
`reuse` retains them after the first replay.
Two complete replays must produce identical results.

Runtime tokens are `@@repo@@`, `@@baseline@@`, `@@inputs@@`, `@@cache@@`, and `@@commit:name@@`.
Expectations resolve tokens against the same reserved paths and declared commits.
Actual output keeps its absolute paths.
The materializer never expands `${VAR}` or Helm templates.

### Expected output and runtime token grammar

Reviewed `expect/*.stdout` and `expect/*.stderr` files define complete bytes, including final newlines.
No tool creates, regenerates, or accepts expectations from candidate output.
Derive manifests from Flux behavior and the authored inputs.
Derive ordering and diagnostics from the flate encoder contract.
Review replacement expectations as source changes.

Only actual streams from `test` invocations receive the following duration substitution.
This includes bare `test`, `test all`, `test ks`, and `test hr`.
Apply the grammar to stdout and stderr without moving bytes between them.
The source is `.gc/pack/assets/corpus/corpus-parity.sh`, function `normalize`, expression `durations`:

```text
^([[:space:]]*(✓|✗) [0-9]+ passed( · [0-9]+ (skipped|failed|blocked))*[[:space:]]+)([0-9]+h)?([0-9]+m)?[0-9]+(\.[0-9]+)?(ns|µs|us|ms|s|m|h)$
```

Match each line without consuming its newline.
Replace only the duration with `<DUR>` through the Go replacement `${1}<DUR>`.
Preserve indentation, counts, separators, glyphs, and final newlines.
Malformed durations and summaries without durations remain unchanged.
Build, diff, get, and help output remains unchanged.
Diagnostics, resource values, paths, timestamps, and retry-after values remain unchanged.
Expected files already contain `<DUR>` and receive no normalization.

The expectation resolver replaces `<CONCURRENCY_DEFAULT>` with the value from `cli.DefaultConcurrency()`.
The CLI uses the same function to set the flag default.
This token represents the host-dependent default in command help.
Actual help output remains unchanged.
The resolver preserves unknown angle-bracket tokens.
The harness tests this token beside the `<DUR>` grammar.

After fixture substitutions, the harness expands dependency tokens in both expected streams.
It replaces `<KUBE_VERSION_DEFAULT>` with `helm.BundledKubeVersion()`.
Write the `v` prefix and any quotes outside the token.
Keep explicit version overrides as literals.

The harness expands Chroma tokens after the Kubernetes version token.
It replaces `<CHROMA_CSS>` with both stylesheets from the diff highlighter.
It replaces `<CHROMA_LINE:[start,end,"line"]>` with the highlighted YAML line from the same highlighter.
The JSON array gives the first rune, the exclusive end rune, and the YAML text before HTML escaping.
Use `[0,0,"line"]` for a line without a changed word.
The harness reports malformed arrays, missing delimiters, and invalid rune ranges with the expectation path.

The expectation resolver selects the authored alternatives in `<PERSISTENCE:enabled|disabled>` from `cache.RenderPersistenceDisabledReason()`.
An empty reason selects `enabled`.
A nonempty reason selects `disabled`.
Each alternative can contain newlines or remain empty, but it cannot contain `|`, `<`, or `>`.

The resolver replaces `<PERSISTENCE_REASON>` before it selects an alternative.
This token contains the exact process reason from the cache owner.
Persistence alternatives cannot nest.

Expected stderr files state the complete notice, its position, and both warning counts.
An invocation that fails before notice creation keeps its ordinary expectation without a notice token.
Cases that share output but differ in notice eligibility use separate authored expectations.
The resolver reads no command, flag, environment variable, or actual output to select notice placement.
Actual stdout, stderr, and exit codes retain their complete comparisons.

### Isolation and transport

The harness clears inherited `FLATE_*`, proxy, and credential variables.
Each case owns its home directory, credentials, explicit caches, and OS cache.
Cleanup restores the environment, working directory, logging, and transports.
Declared HTTPS responses use `net.Pipe` without sockets or live endpoints.
The host list is closed, and cleanup joins connection workers.
The harness routes plain HTTP through a proxy whose name its resolver rejects.
Named hosts, non-loopback literal IP addresses, and HTTP redirects cannot reach a live endpoint off the machine.
Plain HTTP to localhost or a loopback IP remains outside this guarantee because upstream bypasses environment proxies for those addresses.
The loopback proof requires a failed connection without a fixture response.
Plain HTTP, DNS, credential helpers, AWS credential processes, and low-level transport proofs remain in package tests.
Native credential files contain synthetic values.
No end-to-end fixture launches a helper or a subprocess.

### U0 catalog

| Scenario / case | Behavior and commands | Cache regime |
| --- | --- | --- |
| `entry-root/literal-app` | `build ks app`: one complete ConfigMap with Flux ownership labels. | No disk persistence; reset on replay. |
| `entry-root/literal-app-cached` | The same render with an inline cache directory and authored persistence notices. | Default cache; reset on replay. |
| `entry-root/invalid-log-level` | A cached invocation rejects the log level before notice creation. | No render; reset on replay. |
| `entry-applicator/entry-application-rendered-fluxinstance` | FluxInstance application: prime twice, workload diff twice, warm interval diff twice, isolated interval diff twice, then path invalidation. If persistence is disabled, stderr prints the notice before the conflict warnings. | Default cache within a sequence; named `interval-cold`; reset on replay. |
| `entry-applicator/entry-application-rendered-kustomization` | Kustomization application: the same three edits and nine invocations. | Default cache within a sequence; named `interval-cold`; reset on replay. |
| `self-ref-patched-duplicate/patched` and `self-ref-patched-duplicate/control` | Build and test a self-referencing Kustomization with and without a parent patch. The build emits the labeled source and one labeled Kustomization. Each diff reports only the annotation change. | No disk persistence. The harness resets the cache on replay. |

Both scenarios are authored reductions of `buroa/home-ops` revision `380ca7bc59d0e58e8d85bfcaa54d8bb7057e5f70`.
The observed paths are `kubernetes/apps/media/plex/ks.yaml` and `kubernetes/apps/flux-system/flux-instance/app/helmrelease.yaml`.
The fixtures retain source references and application paths, with local charts and ConfigMaps replacing application payloads.
The unapplied sibling is an authored exclusion control with a real ConfigMap.
The alternate application is an authored invalidation control with a distinct ConfigMap.
FluxInstance Git sync uses the full ref `refs/heads/main`, as required by Flux's source reference contract.

The approved plan's literal stdout example omitted Flux ownership labels.
The owner ruling corrects that example: `metadata.labels` includes `kustomize.toolkit.fluxcd.io/name: app` and `kustomize.toolkit.fluxcd.io/namespace: default`.
The encoder sorts those keys before `metadata.name` and `metadata.namespace`.
The expectations include both labels and derive from Flux application behavior.

`TestRenderTrees_EntryApplicationIntervalReceipt` retains interval, workload, receipt reuse, admission, and exclusion proofs for both application forms.
Its chart invalidation case counts the named generator through rendering.
The implicit fixture places its exclusion control outside the entry subtree because Flux includes nested packages during implicit generation.
Both disk scenarios use explicit entries.
The application entry lists `source.yaml`, `generator.yaml`, `workload.yaml`, and `cm.yaml`, and excludes `unapplied`.
Path invalidation preserves these declarations and the literal layer.
`TestRenderTrees_ExplicitEntryIntervalSelection` uses this disk fixture for complete output, work counts, and two-run determinism.

The FluxInstance end-to-end sequence is active and compares complete output, including the alternate ConfigMap after application path invalidation.
The implicit Kustomization receipt case is active and covers warm application receipt reuse.
The explicit Kustomization warm selection case stays active with zero templates and one generator admission per side.
Every other assertion stays active, including every U2 witness.
`TestRender_EntryDeclarationQualifiesOpaqueApplier` retains qualification and receipt validity proofs.
Warm receipt evidence requires a clean VCS-stamped test build.
An unavailable persistence witness is not-run and does not satisfy the warm acceptance bar.

U1 through U9 retain their existing fixture helpers and unmigrated files until their assigned migrations.
The explicit allowlist lives in `test/e2e/internal/harness/migration_internal_test.go` and shrinks with each unit.
U0 does not replace other scenario data or package fixtures.

### U3 Helm catalog

The Helm render cases use authored reductions of the pinned toboshii HelmRelease topology.
The other scenarios record their observed repository, full revision, source paths, and authored reductions in `scenario.json`.
Expected manifests include Flux ownership labels.
Package OCI witnesses use `helm-oci/chart` and `helm-oci/repo`.
They retain selected and irrelevant layers, tag and digest tracking, credentials, and copy and extract operations.
The `simple` data remain for `scope/selection_test.go`, which U1 owns.
The stale-value and dependency cases use their shared scenarios after their last old callers migrate.

The three source-root values cases and both malformed-chart producer cases invoke the same build twice per sequence.
The second invocation reuses the populated default cache and compares the same complete expectations.
Both sequence replays start with empty caches.

| Scenario / case | Behavior | Cache regime |
| --- | --- | --- |
| `helm-render/named-release-ignores-unrelated-failure` | `build all -p <entry>` renders the ConfigMap and exits 1 for the unrelated Kustomization. `build hr demo -p <entry>` renders the same ConfigMap and exits 0 with empty stderr (#1039, fixed by #1052). | Disk cache disabled. Both commands run twice with two workers. |
| `helm-render/deterministic-template-helpers` | A named HelmRelease uses reverse-ordered dictionaries, seeded bcrypt and htpasswd, and a fixed clock (#1074, #1109, #1213). | Two builds use two workers and fresh memory caches. |
| `helm-schema-failure/helm-schema-failure` | Build, test, and diff report both invalid chart values in field order and exit 1 (#1348). Build and diff retain healthy output. | Two replays use two workers and reset the cache at the start of each replay. |
| `helm-render/post-render-recovers-panic` | A named build reports the recovered post-render panic and exits 1 (#1489). | Two builds use two workers and fresh memory caches. |
| `helm-render/post-render-patch` | A HelmRelease patch replaces the greeting in the chart ConfigMap. | Two builds use two workers and fresh memory caches. |
| `helm-render/buildhr-secret-excluded` | buildhr secret excluded. | Reuse within sequence; reset on replay. |
| `helm-render/buildhr-secret-included` | buildhr secret included. | Reuse within sequence; reset on replay. |
| `helm-render/malformed-chartcrd-omitted` | malformed chartcrd omitted. | Reuse within sequence; reset on replay. |
| `helm-render/malformed-chartcrd-included` | malformed chartcrd included. | Reuse within sequence; reset on replay. |
| `helm-render/malformed-chart-fails-producer-duplicate-keys` | malformed chart fails producer duplicate keys. | Reuse within sequence; reset on replay. |
| `helm-render/malformed-chart-fails-producer-typed-child` | malformed chart fails producer typed child. | Reuse within sequence; reset on replay. |
| `chart-inputs/helm-source-root-values-files-reported-strict` | helm source root values files reported strict. | Reuse within sequence; reset on replay. |
| `chart-inputs/helm-source-root-values-files-reported-ignore-missing` | helm source root values files reported ignore missing. | Reuse within sequence; reset on replay. |
| `chart-inputs/helm-source-root-values-files-outside-chart` | helm source root values files outside chart. | Reuse within sequence; reset on replay. |
| `chart-inputs/helm-source-root-values-files-changed-only-template-edit` | helm source root values files changed only template edit. | Reuse within sequence; reset on replay. |
| `chart-inputs/helm-source-root-values-files-changed-only-template-add` | helm source root values files changed only template add. | Reuse within sequence; reset on replay. |
| `chart-inputs/helm-source-root-values-files-changed-only-template-delete` | helm source root values files changed only template delete. | Reuse within sequence; reset on replay. |
| `chart-inputs/helm-source-root-values-files-changed-only-template-strict-delete` | helm source root values files changed only template strict delete. | Reuse within sequence; reset on replay. |
| `chart-inputs/helm-source-root-values-files-changed-only-chartref-edit` | helm source root values files changed only chartref edit. | Reuse within sequence; reset on replay. |
| `chart-inputs/helm-source-root-values-files-changed-only-chartref-add` | helm source root values files changed only chartref add. | Reuse within sequence; reset on replay. |
| `chart-inputs/helm-source-root-values-files-changed-only-chartref-delete` | helm source root values files changed only chartref delete. | Reuse within sequence; reset on replay. |
| `chart-inputs/helm-source-root-values-files-changed-only-chartref-strict-delete` | helm source root values files changed only chartref strict delete. | Reuse within sequence; reset on replay. |
| `chart-inputs/explicit-helmchart-reference` | A HelmRelease renders the ConfigMap unique to its HelmChart. | Two builds use two workers and fresh memory caches. |
| `helm-identity/gethr-yaml-exposes-projected-fields-target-namespace` | gethr yaml exposes projected fields target namespace. | Reuse within sequence; reset on replay. |
| `helm-identity/gethr-yaml-exposes-projected-fields-explicit-override` | gethr yaml exposes projected fields explicit override. | Reuse within sequence; reset on replay. |
| `helm-identity/helm-release-target-namespace-identity` | helm release target namespace identity. | Reuse within sequence; reset on replay. |
| `helm-documents/invalid-helm-list-included` | invalid helm list included. | Reuse within sequence; reset on replay. |
| `helm-documents/invalid-helm-list-excluded` | invalid helm list excluded. | Reuse within sequence; reset on replay. |
| `helm-documents/helm-list-member-diff-added` | helm list member diff added. | Reuse within sequence; reset on replay. |
| `helm-documents/helm-list-member-diff-removed` | helm list member diff removed. | Reuse within sequence; reset on replay. |
| `helm-values/unreadable-parent-does-not-fill-required-values-full` | unreadable parent does not fill required values full. | Reuse within sequence; reset on replay. |
| `helm-values/unreadable-parent-does-not-fill-required-values-changed-only` | unreadable parent does not fill required values changed only. | Reuse within sequence; reset on replay. |
| `helm-values/unreadable-parent-does-not-fill-required-values-diff-current` | unreadable parent does not fill required values diff current. | Reuse within sequence; reset on replay. |
| `helm-values/unreadable-parent-does-not-fill-required-values-diff-orig` | unreadable parent does not fill required values diff orig. | Reuse within sequence; reset on replay. |
| `helm-values/stale-values-warning` | stale values warning. | Reuse within sequence; reset on replay. |
| `helm-values/targetpath-inline-list-schema` | `build hr`: a local ConfigMap supplies the second inline bucket through `targetPath`. The chart schema requires both buckets. Complete output retains both entries and their surrounding fields. | Two cold replays at concurrency 2 reset all caches and the isolated home. |
| `helm-dependencies/changed-onlyhr-depends-on-unchanged-dep` | changed onlyhr depends on unchanged dep. | Reuse within sequence; reset on replay. |
| `helm-ordering-prerequisite/transformed-dependency` | Diff a HelmRelease value edit against its commit. The unchanged HelmRelease prerequisite has a name that comes from a ConfigMap substitution. | Disk cache disabled. |
| `helm-dependencies/changed-only-emitted-kustomization-path-templated` | changed only emitted kustomization path templated. | Reuse within sequence; reset on replay. |
| `helm-dependencies/changed-only-emitted-kustomization-path-templated-root` | changed only emitted kustomization path templated root. | Reuse within sequence; reset on replay. |
| `helm-dependencies/changed-only-emitted-kustomization-path-literal` | changed only emitted kustomization path literal. | Reuse within sequence; reset on replay. |
| `helm-dependencies/changed-only-emitted-kustomization-path-literal-root` | changed only emitted kustomization path literal root. | Reuse within sequence; reset on replay. |
| `helm-dependencies/changed-only-emitted-helmrelease-chart-templated` | A generated release reads its chart values and a sibling library. | Reset before each invocation. |
| `helm-dependencies/changed-only-mounted-helmrelease-chart-templated-values` | A Git chart values edit reaches a release from a mounted ResourceSet. Full builds compare both revisions before the changed-only diff. | Two cold replays at concurrency 2. Reset before each invocation. |
| `helm-dependencies/changed-only-mounted-helmrelease-chart-templated-template` | A Git chart template edit reaches a release from a mounted ResourceSet. Full builds compare both revisions before the changed-only diff. | Two cold replays at concurrency 2. Reset before each invocation. |
| `helm-dependencies/changed-only-mounted-helmrelease-chart-templated-library` | A local library template edit reaches a release from a mounted ResourceSet. Full builds compare both revisions before the changed-only diff. | Two cold replays at concurrency 2. Reset before each invocation. |
| `helm-dependencies/changed-only-mounted-helmrelease-chart-templated-unrelated` | An unrelated Git chart edit renders no release from the mounted ResourceSet. Full builds compare both revisions before the changed-only diff. | Two cold replays at concurrency 2. Reset before each invocation. |
| `helm-dependencies/changed-only-render-emitted-dependency` | changed only render emitted dependency. | Reuse within sequence; reset on replay. |
| `helm-dependencies/ready-expr--helm-release` | ready expr  helm release. | Reuse within sequence; reset on replay. |
| `helm-oci/helm-missingoci-source` | helm missingoci source. | Reuse within sequence; reset on replay. |
| `helm-oci/inline-oci-chart` | Render an inline chart from a loopback OCI registry. Both diff modes report different binary values of the same length. | Disabled. |
| `generated-artifact-helm-scope/generated-and-direct` | List both the HelmRelease in a generated ExternalArtifact and the release in the requested directory. | Disk cache disabled. |

### U6 ArtifactGenerator catalog

| Scenario / case | Behavior and commands | Cache regime |
| --- | --- | --- |
| `artifact-copy/artifact-generator--all-strategies` | `build all`: directory copy, YAML merge with a retained key, and archive extraction overwrite the copied payloads. | Two invocations share the default cache. Replays retain caches. |
| `artifact-copy/artifact-generator--partial-failure` | `build all`: outputs a and b publish once. Missing input c fails with exit 1 and blocks its consumer. | Two invocations share the default cache. Replays retain caches. |
| `artifact-generator-fields/artifact-generator--output-fields` | Render Sonarr with the shared component and omit the staged `cloudbuild.yaml` ConfigMap. Render the gateways in both namespaces. | Run the sequence twice with one shared cache and concurrency 2. |
| `artifact-generator-fields/artifact-generator--required-copy` | Require Sonarr's missing base. Compare the copy error and exit 1. | Run twice with one shared cache and concurrency 2. |
| `artifact-generator-fields/artifact-generator--inputs-forward` | Compare a source input edit outside every copied path. The artifact status changes and the app files stay the same. | Run twice with one shared cache and concurrency 2. |
| `artifact-generator-fields/artifact-generator--inputs-reverse` | Compare the same source input edit in reverse. | Run twice with one shared cache and concurrency 2. |
| `artifact-reach/artifact-generator--bootstrap-input` | `build all`: a missing source aliases the working tree. Both repositories pin identical copied inputs. A consumer-only edit still selects its static generator. | Full and changed-only builds share the default cache. Replays retain caches. |
| `artifact-reach/artifact-generator--emitted-changed-only-diff` | Changed-only `build all` and both directions of `diff all`: a component emits the generator. Its changed copy input reaches the consumer and excludes the unrelated workload. | Each invocation shares the default cache. Replays retain caches. |
| `artifact-reach/artifact-generator--input-source-changed-only` | Full builds resolve both pinned inputs. Changed-only builds and both diff directions cover independent directory baselines and committed baselines. | Each invocation shares the default cache. Replays retain caches. |
| `artifact-reach/artifact-generator--input-source-changed-only-reverse-committed` | `diff all`: the before checkout owns both commits and compares with the after commit. | The default cache survives both replays. |
| `artifact-reach/artifact-generator--copied-input` | Copied payload edit: full build, both diff commands, committed reverse inputs, and cache invalidation. | Each sequence runs twice at concurrency 2 and retains the cache. |
| `artifact-reach/artifact-generator--copied-whole-source` | One `@git/` copy without a pattern: full build and both diff commands in both directions. Directory comparisons use a shallow baseline. Committed comparisons retain both revisions. | Each sequence runs twice at concurrency 2. The first build resets the cache. Later commands reuse it before and after the payload reset. |
| `artifact-reach/artifact-generator--copied-whole-source-reverse-committed` | Both diff commands compare the whole-source before checkout against the after commit. | Two sequences retain the cache at concurrency 2. |
| `artifact-reach/artifact-generator--copied-renamed-destination` | Renamed artifact destination: both diffs retain the copied input relationship. | Each sequence runs twice at concurrency 2 and retains the cache. |
| `artifact-reach/artifact-generator--copied-unrelated-path` | An unrelated Git path matches the artifact destination name. Both diffs stay empty and report no external source. | Each sequence runs twice at concurrency 2 and retains the cache. |
| `artifact-reach/artifact-generator--copied-consumer-edit` | Consumer-only label edit: both sides execute the required generator. | Each sequence runs twice at concurrency 2 and retains the cache. |
| `artifact-reach/artifact-generator--copied-reverse-committed` | Reverse diff uses the committed after input from the before checkout. | Two replays retain the cache at concurrency 2. |
| `artifact-redispatch/artifact-generator--publication-converges` | `build all` renders the app and copied component ConfigMaps. Both runs compare complete streams and exit 0. | Each run starts with a fresh cache and uses two workers. |
| `artifact-convergence/artifact-generator--consumed-input-convergence` | `build all`: entry patches replace the raw generator input and UID. The final consumer and ExternalArtifact appear once with the current metadata. | Two invocations share the default cache. Replays retain caches. |

Except `artifact-redispatch/`, which reduces `buroa/home-ops` (see Layout), these scenarios are authored reductions of `xunholy/k8s-gitops` revision `2f2e6edc730457a3f45d7a73aad536afc683b5eb`.
The reference path is `kubernetes/apps/base/flux-system/artifact-generator/artifactgenerator.yaml`.
The reduction keeps the source, copy, artifact, and consumer relationships and replaces application payloads with local ConfigMaps.
Merge, extract, missing input, bootstrap, pinned history, and convergence are authored variants of the existing flate regression tests.
The unrelated workload is an exclusion control with a real ConfigMap.
The copied archive payload and merge target also exist before generation, so each source package builds independently.
The generator overwrites those payloads with the independently specified final values.
The component uses the standard `Kustomization` filename and renders through its owner package.

Flux source-watcher `v2.3.1` supplies the behavior authority through `ArtifactGeneratorReconciler.reconcile`, `fetchSources`, and `reconcileExternalArtifact`.
Its `mergeYAML` and `extractTarball` define the merge and extraction results.
Flux kustomize-controller `v1.10.1` supplies transformations and ownership labels through `KustomizationReconciler.build` and `apply`.
Flate supplies the offline aliases, changed-only selection, diff presentation, and failure diagnostics.
Expectation files specify complete bytes and exit codes independently of candidate output.

Every U6 sequence runs twice with concurrency 2.
The pinned-input case keeps separate Git stores for directory comparisons and selects both historical commits through the declared fixture transport.
Its committed reverse diff uses a separate declared checkout in the repository that owns both historical commits.
The emitted-generator case keeps a declared shallow boundary on the baseline repository.
The whole-source cases derive dedicated before, after, and baseline commits from the copied-input history.
Both repository declarations copy `@git/` to `@artifact/` once, without `pathPattern`, and retain the `./payload/one` consumer.
Their directory baseline marks `copied-baseline` as shallow history.
The reviewed copied-input expectations also describe the whole-source results because the consumer path, payload values, and ownership labels stay identical.
The package tests under `internal/engine/controllers/artifactgenerator` retain parser, archive, partial publication, and synchronized convergence proofs.
U6 removes both ArtifactGenerator files from the migration allowlist.
The shared CLI and fixture helpers remain for the unmigrated U1 through U5 and U7 consumers until U9 removes their last callers.

### ResourceSet and CRD scenarios

Within the requested scope, flate prints every object that a producer applies, with the producer's owner labels.
A ResourceSet can apply a Flux Kustomization or HelmRelease.
The declaration and its rendered workload are separate objects in build and diff output.

`resourceset` follows `angelnu/k8s-gitops` at `872f8a1baebedfdcce40c580b509e038d0242ec1`.
The source paths are `apps/paperless/app/resourceSet.yaml`.
Authored static tenant expansion and generated-data controls. Keep the static input/template topology; replace workloads with ConfigMaps.

`resourceset/resource-set-expands-into-child-kustomizations` covers resource set expands into child kustomizations.
Its declared commands are `get ks -o`, `build all -o`, `test all --path`.
`resourceset/resource-set-generated-data-all` covers resource set generated data all.
Its declared commands are `build ks app`.
`resourceset/resource-set-generated-data-only-explicit-skips` covers resource set generated data only explicit skips.
Its declared commands are `build ks app`.
`resourceset/resource-set-generated-data-only-implicit-skips` covers resource set generated data only implicit skips.
Its declared commands are `build ks app`.
`resourceset/resource-set-generated-data-defaults` covers resource set generated data defaults.
Its declared commands are `build ks app`.
`resourceset/resource-set-generated-data-skip-data` covers resource set generated data skip data.
Its declared commands are `build ks app`.
`resourceset/resource-set-generated-data-encrypted` covers resource set generated data encrypted.
Its declared commands are `build ks app`.

The artifact-provider CLI tests use these fixtures for repository state and edits. The Go tests compare selected output from full and changed-only runs.

| Case | Behavior |
| --- | --- |
| `artifact-provider-inputs/generated-artifact-values` | Edit the generated artifact's greeting and compare the ResourceSet ConfigMap, child Kustomization output, and diff. |
| `artifact-provider-inputs/namespace-label-removed` | Remove the namespace label used by the selector and compare full and changed-only build output. |
| `artifact-provider-inputs/namespace-label-added` | Add the namespace label used by the selector and compare full and changed-only build output. |

`resourceset-copyfrom/copy-and-checksum` copies one `flux-system` ConfigMap into two namespaces.
The build omits the missing copy data and warns once for the missing source.
It warns once for a deferred conversion that several checksums reference.
It drops the affected checksums, including an authored value, and writes the readable pod template checksum.
`resourceset-copyfrom/source-edit` changes only the shared ConfigMap outside the consumer's package.
The diff shows both copies and the new checksum.
`resourceset-copyfrom/source-removed` removes the source and reads the Static provider value to find the input on the base side.
`resourceset-copyfrom/named-missing-copy` selects the ResourceSet under Kustomization `app`.
The build omits the unavailable copy data and reports one warning for its source.
Each case runs twice with two workers and disk caching disabled.

`resourceset-tenants/tenant-declarations` uses the supplied `f8` source tree.
`build all` prints both tenant Kustomizations with the labels from `flux-system/tenants`.
It also prints both tenant Namespaces and their ConfigMaps with the substituted replica counts.

`resourceset-helm/applied-release` uses a local chart that renders a ConfigMap.
`build all` prints the HelmRelease applied by `flux-system/releases` and its chart workload.
The named release build prints its chart workload.
`diff all` reports the stamped HelmRelease as removed when the ResourceSet disappears and as added when the two trees switch sides.
Both trees retain the enclosing Kustomization.

`resourceset-documents` follows `billimek/k8s-gitops` at `127e039d8c739d748e20415dd3fdcaff91b4cb2d`.
The source paths are `kubernetes/kube-system/nfs-scalers/resourceset-nfs-scalers.yaml`.
Copy the static app input and templated output shape with two ConfigMaps in place of HPAs. Document, metadata and malformed-member variants are authored controls, not copied upstream content.

`resourceset-documents/resource-set-document-boundary` covers resource set document boundary.
Its declared commands are `build all -o`, `diff all -o`.
`resourceset-documents/controller-metadata-ownership` covers controller metadata ownership.
Its declared commands are `build all -o`.
`resourceset-documents/billimek-scalers` covers billimek scalers.
Its declared commands are `build all -o`.

`resourceset-provider` follows `xunholy/k8s-gitops` at `2f2e6edc730457a3f45d7a73aad536afc683b5eb`.
The source paths are `kubernetes/apps/base/preview-system/app/resourcesetinputprovider.yaml`.
Authored offline provider variant of the static fan-out. Keep the provider reference and replace the remote payload with two static tenant inputs.

`resourceset-provider/provider-warnings` covers provider warnings.
Its declared commands are `get ks -o`, `build all -o`, `test all --path`.

`crd-admission` follows `toboshii/home-ops` at `b16119e828316df78f73d378bf7c386bad9dac12`.
The source paths are `cluster/apps/database/cloudnative-pg/helm-release.yaml`, `cluster/apps/default/hajimari/helm-release.yaml`.
Authored CRD admission controls around the existing flux-operator ResourceSet. Retain suspended chart/source children. No upstream chart or CRD distribution is copied.

`crd-admission/missing-crds-strict-issue` covers missing crds strict issue.
Its declared commands are `test all --path`.
`crd-admission/resource-set-runtime-class-dependency` covers resource set runtime class dependency.
Its declared commands are `test all --path`.
`crd-admission/policy-reference-crd` covers policy reference crd.
Its declared commands are `test all --path`, `get hr -o`, `build all -o`.
`crd-admission/policy-reference-crd-opt-in` covers policy reference crd opt in.
Its declared commands are `test all --path`, `get hr -o`, `build all -o`.
`crd-admission/policy-strict-absent` covers policy strict absent.
Its declared commands are `test all --path`.
`crd-admission/policy-allowed-absent` covers policy allowed absent.
Its declared commands are `test all --path`, `get hr -o`, `build all -o`.
`crd-admission/policy-supplied-crd` covers policy supplied crd.
Its declared commands are `test all --path`, `get hr -o`, `build all -o`.
`crd-admission/policy-supplied-crd-opt-in` covers policy supplied crd opt in.
Its declared commands are `test all --path`, `get hr -o`, `build all -o`.
`crd-admission/policy-strict-absent-explicit-crd` covers policy strict absent explicit crd.
Its declared commands are `test all --path`.
`crd-admission/policy-allowed-absent-explicit-crd` covers policy allowed absent explicit crd.
Its declared commands are `test all --path`, `get hr -o`, `build all -o`.
`crd-admission/policy-missing-configmap` covers policy missing configmap.
Its declared commands are `test all --path`.
`crd-admission/policy-missing-secret` covers policy missing secret.
Its declared commands are `test all --path`.
`crd-admission/policy-missing-widget` covers policy missing widget.
Its declared commands are `test all --path`.
`crd-admission/policy-supplied-configmap` covers policy supplied configmap.
Its declared commands are `test all --path`, `get hr -o`, `build all -o`.
`crd-admission/missing-crds-environment` covers missing crds environment.
Its declared commands are `test all --path`.
`crd-admission/missing-crds-deterministic-warnings` covers missing crds deterministic warnings.
Its declared commands are `test all --path`, `build all -o`, `get hr -o`.
`crd-admission/missing-crds-diff-sides` covers missing crds diff sides.
Its declared commands are `diff all -o`.
`crd-admission/selection-strict-absent` covers selection strict absent.
Its declared commands are `get hr -o`.
`crd-admission/selection-allowed-absent` covers selection allowed absent.
Its declared commands are `get hr -o`, `build all -o`.
`crd-admission/selection-present` covers selection present.
Its declared commands are `get hr -o`, `build all -o`.
`crd-admission/selection-foreign-group` covers selection foreign group.
Its declared commands are `get hr -o`.

Each sequence runs twice at concurrency two or greater.
Cases restore their inputs and reset their isolated caches before each replay.
These cases omit `--cache-dir` and claim no disk render persistence.
Expected manifests follow Flux ownership and namespace rules.
Diagnostics and command selection follow flate policy.
The document sequence retains malformed lists, duplicate identities, child suppression, and both diff sides.
The orchestrator package proof reads the same materialized document scenario and retains its effective identity assertions.

`resourceset-provider/static-provider` covers static provider.
Its declared command is `build ks cluster-tenants`.

`resourceset-provider/selector-provider` covers selector provider.
Its declared command is `build ks cluster-tenants`.

`resourceset-provider/flatten-provider` covers flatten provider.
Its declared command is `build ks cluster-tenants`.

`resourceset-provider/permute-provider` covers permute provider.
Its declared command is `build ks cluster-tenants`.

`resourceset-provider/supplied-provider` covers supplied provider.
Its declared command is `build ks cluster-tenants`.

`resourceset-provider/oci-tags` covers oci tags.
Its declared command is `build ks cluster-tenants`.

`resourceset-provider/invalid-template` covers invalid template.
Its declared command is `build ks cluster-tenants`.

`resourceset-provider/invalid-selector` covers invalid selector.
Its declared command is `build ks cluster-tenants`.

## Substitution and dependency corpus

The U5 cases preserve substitution, supplied inputs, and dependencies. Expected documents follow Flux rendering and ownership rules. Selection and unreadable-data behavior follow flate policy. Each case compares complete streams and exit codes on two replays.

| Case | Behavior |
| --- | --- |
| `substitution-cache-inputs/strict-warm` | Run a default build, a strict build, and another default build against one cache. The strict build reports the unset variable, and the two default builds return identical bytes. |
| `substitution-cache-inputs/configmap-warm` | Edit and restore the supplied ConfigMap at the same path using one cache. Repeated values produce identical output. |
| `substitution-cache-inputs/secret-warm` | Edit and restore the supplied Secret at the same path using one cache. Repeated values produce identical output. |
| `substitution-cache-inputs/missing-chart-value` | Test both input failures with separate cold caches. A missing Secret blocks the Kustomization. A partial Secret lets the Kustomization pass and exposes the required chart value error. |

The `substitute-values/empty-postbuild*` fixtures cover the two empty forms of `spec.postBuild`.
Each runs `build all --path <entry> --concurrency 2 --no-progress --cache-dir=` with caching disabled.
Both replays must exit 0 with empty stderr and preserve `${X:=d}` in the ConfigMap.
PR #1072 restored this behavior after PR #1018 enabled default expansion with an empty map.

| Case | Preserved behavior |
| --- | --- |
| `substitute-cycles/substitution-producer-cycle-concurrency-1` | `TestE2E_SubstitutionProducerCycle/concurrency_1` |
| `substitute-cycles/substitution-producer-cycle-concurrency-2` | `TestE2E_SubstitutionProducerCycle/concurrency_2` |
| `substitute-cycles/substitution-producer-cycle-concurrency-8` | `TestE2E_SubstitutionProducerCycle/concurrency_8` |
| `substitute-cycles/substitution-cycle-downstream-concurrency-2` | `TestE2E_SubstitutionCycleDownstream/concurrency_2` |
| `substitute-cycles/substitution-cycle-downstream-concurrency-8` | `TestE2E_SubstitutionCycleDownstream/concurrency_8` |
| `substitute-cycles/dependency-cycle-warnings-build` | `TestE2E_DependencyCycleWarnings/build` |
| `substitute-cycles/dependency-cycle-warnings-test` | `TestE2E_DependencyCycleWarnings/test` |
| `dependency-readiness/depends-on-defaults--supplied-values-prefix-config` | `TestE2E_DependsOnDefaults_SuppliedValues/${PREFIX:-}config` |
| `dependency-readiness/depends-on-defaults--supplied-values-prefix-dev-config` | `TestE2E_DependsOnDefaults_SuppliedValues/${PREFIX:-dev-}config` |
| `dependency-readiness/depends-on-defaults--changed-only-build` | `TestE2E_DependsOnDefaults_ChangedOnly/build` |
| `dependency-readiness/depends-on-defaults--changed-only-diff` | `TestE2E_DependsOnDefaults_ChangedOnly/diff` |
| `dependency-readiness/depends-on-defaults--emitted-child-default-only` | `TestE2E_DependsOnDefaults_EmittedChild/default-only` |
| `dependency-readiness/depends-on-defaults--emitted-child-discovered-supplier` | `TestE2E_DependsOnDefaults_EmittedChild/discovered-supplier` |
| `dependency-readiness/depends-on-defaults--empty-name-fails` | `TestE2E_DependsOnDefaults_EmptyNameFails` |
| `dependency-readiness/ready-expr--kustomization` | `TestE2E_ReadyExpr_Kustomization` |
| `dependency-readiness/ready-expr--kustomization-build` | `TestE2E_ReadyExpr_Kustomization/build` |
| `dependency-readiness/ready-expr--kustomization-diff` | `TestE2E_ReadyExpr_Kustomization/diff` |
| `dependency-readiness/ready-expr--kustomization-test` | `TestE2E_ReadyExpr_Kustomization/test` |
| `dependency-readiness/ready-expr--emitted-indexed-false` | `TestE2E_ReadyExpr_EmittedIndexed/false` |
| `dependency-readiness/ready-expr--emitted-indexed-true` | `TestE2E_ReadyExpr_EmittedIndexed/true` |
| `dependency-readiness/depends-on-produced-source-interval` | `TestE2E_DependsOnProducedSource/interval` |
| `dependency-readiness/depends-on-produced-source-interval-build` | `TestE2E_DependsOnProducedSource/interval/build` |
| `dependency-readiness/depends-on-produced-source-interval-diff` | `TestE2E_DependsOnProducedSource/interval/diff` |
| `dependency-readiness/depends-on-produced-source-substitution` | `TestE2E_DependsOnProducedSource/substitution` |
| `dependency-readiness/depends-on-produced-source-substitution-build` | `TestE2E_DependsOnProducedSource/substitution/build` |
| `dependency-readiness/depends-on-produced-source-substitution-diff` | `TestE2E_DependsOnProducedSource/substitution/diff` |
| `dependency-readiness/depends-on-produced-target-interval` | `TestE2E_DependsOnProducedTarget/interval` |
| `dependency-readiness/depends-on-produced-target-interval-build` | `TestE2E_DependsOnProducedTarget/interval/build` |
| `dependency-readiness/depends-on-produced-target-interval-diff` | `TestE2E_DependsOnProducedTarget/interval/diff` |
| `dependency-readiness/depends-on-produced-target-substitution` | `TestE2E_DependsOnProducedTarget/substitution` |
| `dependency-readiness/depends-on-produced-target-substitution-build` | `TestE2E_DependsOnProducedTarget/substitution/build` |
| `dependency-readiness/depends-on-produced-target-substitution-diff` | `TestE2E_DependsOnProducedTarget/substitution/diff` |
| `supplied-inputs/data-reader--suppliedssh-on-both-diff-sides` | `TestE2E_DataReader_SuppliedSSHOnBothDiffSides` |
| `supplied-inputs/data-reader--string-data-precedence` | `TestE2E_DataReader_StringDataPrecedence` |
| `supplied-inputs/data-reader--supplied-source-produces-credential` | `TestE2E_DataReader_SuppliedSourceProducesCredential` |
| `supplied-inputs/data-reader--cluster-advisories-on-both-base-sides` | `TestE2E_DataReader_ClusterAdvisoriesOnBothBaseSides` |
| `substitute-values/empty-postbuild` | `TestE2E_EmptyPostBuild/empty-postbuild` |
| `substitute-values/empty-postbuild-substitute` | `TestE2E_EmptyPostBuild/empty-postbuild-substitute` |
| `substitute-values/required-missing-secret` | `TestE2E_SubstitutionRequiredMissing/required-missing-secret` |
| `substitute-values/warning-replay` | `TestE2E_SubstitutionRequiredMissing/warning-replay` |
| `substitute-values/required-missing-configmap` | `TestE2E_SubstitutionRequiredMissing/required-missing-configmap` |
| `substitute-values/parent-patches-propagate-to-children` | `TestE2E_ParentPatchesPropagateToChildren` |
| `substitute-values/substitute-disabled-annotation` | `TestE2E_SubstituteDisabledAnnotation` |
| `substitute-values/substitution-precedence-build` | `TestE2E_SubstitutionPrecedence/build` |
| `substitute-values/substitution-precedence-test` | `TestE2E_SubstitutionPrecedence/test` |
| `substitute-values/unapplied-package-patches-unapplied` | `TestE2E_UnappliedPackagePatches/unapplied` |
| `substitute-values/unapplied-package-patches-applied` | `TestE2E_UnappliedPackagePatches/applied` |
| `substitute-values/literal-kustomization-path-full-build` | `TestE2E_LiteralKustomizationPath/full-build` |
| `substitute-values/literal-kustomization-path-own-postbuild` | `TestE2E_LiteralKustomizationPath/own-postBuild` |
| `substitute-values/literal-kustomization-path-changed-only` | `TestE2E_LiteralKustomizationPath/changed-only` |
| `substitute-values/literal-kustomization-path-paired-diff` | `TestE2E_LiteralKustomizationPath/paired-diff` |
| `substitute-values/literal-kustomization-path-reverse-diff` | `TestE2E_LiteralKustomizationPath/reverse-diff` |
| `substitute-producers/bootstrap-generator-env-and-file-substitution` | `TestE2E_BootstrapGeneratorEnvAndFileSubstitution` |
| `substitute-producers/substitution-producer-rendering-configmap-full` | `TestE2E_SubstitutionProducerRendering/ConfigMap/full` |
| `substitute-producers/substitution-producer-rendering-configmap-direct` | `TestE2E_SubstitutionProducerRendering/ConfigMap/direct` |
| `substitute-producers/substitution-producer-rendering-configmap-inherited` | `TestE2E_SubstitutionProducerRendering/ConfigMap/inherited` |
| `substitute-producers/substitution-producer-rendering-configmap-env` | `TestE2E_SubstitutionProducerRendering/ConfigMap/env` |
| `substitute-producers/substitution-producer-rendering-configmap-path-orig` | `TestE2E_SubstitutionProducerRendering/ConfigMap/path-orig` |
| `substitute-producers/substitution-producer-rendering-configmap-diff` | `TestE2E_SubstitutionProducerRendering/ConfigMap/diff` |
| `substitute-producers/substitution-producer-rendering-secret-full` | `TestE2E_SubstitutionProducerRendering/Secret/full` |
| `substitute-producers/substitution-producer-rendering-secret-direct` | `TestE2E_SubstitutionProducerRendering/Secret/direct` |
| `substitute-producers/substitution-producer-rendering-secret-inherited` | `TestE2E_SubstitutionProducerRendering/Secret/inherited` |
| `substitute-producers/substitution-producer-transformed-namespace-configmap-full` | `TestE2E_SubstitutionProducerTransformedNamespace/ConfigMap/full` |
| `substitute-producers/substitution-producer-transformed-namespace-configmap-changed` | `TestE2E_SubstitutionProducerTransformedNamespace/ConfigMap/changed` |
| `substitute-producers/substitution-producer-transformed-namespace-secret-full` | `TestE2E_SubstitutionProducerTransformedNamespace/Secret/full` |
| `substitute-producers/substitution-producer-transformed-namespace-secret-changed` | `TestE2E_SubstitutionProducerTransformedNamespace/Secret/changed` |
| `substitute-sops/data-reader--generator-embedded-ciphertext-secretgenerator` | `TestE2E_DataReader_GeneratorEmbeddedCiphertext/secretGenerator` |
| `substitute-sops/data-reader--generator-embedded-ciphertext-configmapgenerator` | `TestE2E_DataReader_GeneratorEmbeddedCiphertext/configMapGenerator` |
| `substitute-sops/sops-unreadable-active-substitution` | `TestE2E_SOPSUnreadableActiveSubstitution` |
| `substitute-sops/sops-unreadable-empty-variable-set-default-inactive` | `TestE2E_SOPSUnreadableEmptyVariableSet/default_inactive` |
| `substitute-sops/sops-unreadable-empty-variable-set-default-skipped` | `TestE2E_SOPSUnreadableEmptyVariableSet/default_skipped` |
| `substitute-sops/sops-unreadable-empty-variable-set-active-inline` | `TestE2E_SOPSUnreadableEmptyVariableSet/active_inline` |
| `substitute-sops/sops-unreadable-empty-variable-set-active-readable` | `TestE2E_SOPSUnreadableEmptyVariableSet/active_readable` |
| `substitute-sops/sops-unreadable-empty-variable-set-always-empty` | `TestE2E_SOPSUnreadableEmptyVariableSet/always_empty` |
| `substitute-sops/sops-unreadable-empty-variable-set-strict-active` | `TestE2E_SOPSUnreadableEmptyVariableSet/strict_active` |
| `substitute-sops/sops-unreadable-empty-variable-set-resource-disabled` | `TestE2E_SOPSUnreadableEmptyVariableSet/resource_disabled` |
| `substitute-sops/sops-unreadable-empty-variable-set-dummy-supply` | `TestE2E_SOPSUnreadableEmptyVariableSet/dummy_supply` |
| `substitute-sops/sops-unreadable-empty-variable-set-mixed-emitted` | `TestE2E_SOPSUnreadableEmptyVariableSet/mixed_emitted` |
| `substitute-sops/sops-unreadable-empty-variable-set-mixed-skipped` | `TestE2E_SOPSUnreadableEmptyVariableSet/mixed_skipped` |
| `substitute-sops/sops-unreadable-empty-variable-set-no-postbuild` | `TestE2E_SOPSUnreadableEmptyVariableSet/no_postBuild` |
| `substitute-sops/sops-unreadable-diff-both-directions-ciphertext` | `TestE2E_SOPSUnreadableDiffBothDirections/ciphertext` |
| `substitute-sops/sops-unreadable-diff-both-directions-plaintext` | `TestE2E_SOPSUnreadableDiffBothDirections/plaintext` |
| `substitute-sops/sops-unreadable-diff-both-directions-metadata` | `TestE2E_SOPSUnreadableDiffBothDirections/metadata` |
| `substitute-sops/sops-output-scope` | Transformed identities, duplicate producers, indexed declarations, kind filters, namespaces, resource rows, images, and test rosters use final output membership. |
| `substitute-sops/sops-output-orphan` | Static orphan output retains warnings in full and changed-only builds. Excluded output retains the existing scan diagnostic. |
| `substitute-sops/sops-output-mixed` | Required mixed substitution retains readable siblings and all unavailable keys. Empty supplied data removes its key from consumer details. |
| `substitute-sops/sops-output-diff` | Native changed pairs retain both side warnings. Reversed, normalized, brief, and image-only comparisons use their own output membership. |
| `substitute-sops/sops-output-shallow` | Shallow history preserves transformed identities and warnings in full and changed-only builds. |
| `substitute-sops/sops-ciphertext-shallow-history` | Ciphertext-only edits preserve complete full and changed-only output across shallow history and repeated use of an explicit disk cache. |
| `substitute-sops/sops-committed-base-cache` | Two `build hr --base` calls use the same committed base, two workers, and one disk cache per replay. Both render only the reached release with `token: fallback` and report one warning for its encrypted key. |
| `substitute-sops/sops-output-absent-side` | Added and removed objects expose warnings only on their present comparison side. |
| `substitute-sops/sops-output-partial-failure` | A selected failure on both sides preserves strict errors and suppression. Healthy output retains its own encrypted warning causes. |
| `substitute-sops/sops-output-internal-namespace` | ResourceSet namespaces identify raw child output in build and changed comparisons. Producer namespaces, exclusions, and comparison sides remain separate. |
| `substitute-sops/sops-output-explicit-namespace` | An explicit child namespace takes precedence over the ResourceSet namespace without changing output bytes. |

`helm-dependencies/changed-onlyhr-depends-on-unchanged-dep` preserves the shared Helm dependency consumer, merged in U3. Its unchanged dependency producer remains skipped.

The supplied SSH corpus case compares both full builds and the supplied paired diff. The absent-agent branch stays in `internal/cli/TestRun_SuppliedSSHSnapshotOnBothDiffSides` with every original assertion. `internal/engine/source/git/TestFetcher_SSHAcquisitionsOnBothSides` also requires zero authenticated acquisitions for an absent agent. The native-agent proof uses real package-test sockets. The corpus uses only declared Git URLs and generated test keys.

The ancestor-patch cases follow `bjw-s-labs/home-ops` at `656b3515052fcdb0450ca56151809852e383200d`, `kubernetes/flux/cluster/ks.yaml`. They retain the parent patch and child ownership structure. Local ConfigMaps replace unrelated workloads. The dependency cases follow `truxnell/home-cluster` at `0f7b47a9fec9419a4c5d6b5c4a4ae219ad342c1c`, `kubernetes/hegira/apps/cert-manager/cert-manager/ks.yaml`. The readiness expressions, emitted sources, and negative variants are authored reductions.

The `required-missing-secret` and `required-missing-configmap` cases model `network/cloudflare-tunnel` with required absent `cloudflare-tunnel-id-secret` data.
Matching kind permission renders the Pod and emits one unresolved warning per snapshot.
No permission and wrong-kind permission retain the missing-input failure.
Both cases compare complete build and image-diff bytes, forward and reverse comparisons, changed-only output, and one-sided references.
The fixtures use two workers and retain caches across the two deterministic replays.

The authored Pod selects `offline` through its default and changes its image from `v1` to `v2`.
The source shape comes from the owner-reported onedr0p/home-ops commit `9f5aa16f3a` without fetching that repository.

The producer rendering and transformed-namespace cases retain their original invocations and add matching-permission invocations with the same output assertions.
The encrypted substitution cases retain inactive substitution, readable siblings, inline activation, and strict-mode failures under matching permission.
`component-secret-producer/producer-absent-allowed` now expects its declared HelmRelease and one unresolved warning.
The unpermitted absent-producer case still fails.
Removed and renamed producer comparisons render with permission in both directions.
Their additional invocations without permission retain the original missing-input and suppressed-diff assertions.
The removed-producer pair keeps the same HelmRelease bytes and expects an empty diff.
This pair also guards against treating an unresolved input as proof that execution can omit output.
All new expectations derive from declared manifests, substitution defaults, image tags, and diagnostic formatting.

Expected manifests use Flux `Generator.WriteFile` and `SecureBuild` from `github.com/fluxcd/pkg/kustomize`. Flux removes newlines from substitution values before expansion. Expected labels identify the applying Kustomization. Source admission, output selection, ciphertext removal, and diagnostic routing use flate policy. All expectations are source changes, never accepted CLI output.

## Command, format, and flag corpus

These authored controls follow the app and source shape in `bjw-s-labs/home-ops` at `656b3515052fcdb0450ca56151809852e383200d`.
The source path is `kubernetes/flux/cluster/ks.yaml`.
Local ConfigMaps and a tiny chart replace the workloads.
The image case adds tagged, digest, bare, and init-container references.
The Secret contains synthetic test data.

Expected objects follow Flux Kustomization ownership labels and Helm template behavior.
Expected presentation follows `internal/cli/output`, the command definitions in `internal/cli`, and Cobra help.
The cases compare complete streams and integer exit codes twice.
Each render uses concurrency 2 except the explicit zero and negative controls.
The default working-directory case omits `--path`.
Cases use isolated memory caches unless an invocation explicitly names a disk cache.
No case claims persisted render reuse.

The 17 filter cases replace `TestE2E_SkipKindsAppliesToKustomizationOutput` and delete its last fixture consumer.
In `cli-flags/help-and-version`, the `help-build-hr` step keeps the full help output comparison.
`TestNew_CommandInventory` and `TestNew_FlagInventory` cover command and flag metadata.
`TestRun_InvalidEnvFlag` covers invalid environment values and exit codes.
The CLI corpus still covers environment precedence and output rejection.
Private flag state, debug timestamps, TTY progress, DNS, profiles, and low-level transport proofs remain in their package tests.
The harness keeps its documented loopback exclusion.

The `folded-scalar/build` case reduces the ionfury/homelab platform health expression to a ConfigMap.
The Kustomization renders a folded string with a more-indented continuation.
The hand-authored literal block includes a blank line after `dyn(results).all(pod,`.
Two builds compare complete stdout, stderr, and exit codes with two workers and a fresh cache each time.

The `partial-snapshots/failed-source` case models tyzbit/fleet-infra at `87c199e34e96df4e475c5bb1a29b9aff035730e3`.
A missing ConfigMap blocks the parent Kustomization from publishing the chart source.
An independent Kustomization and a nested Kustomization each emit a HelmRelease.
Both release values change between commits.

The runner compares both full builds and the changed-only JSON diff.
Each full build emits the declarations without the chart output.
The diff reports both declaration changes and the failed input.
The fixture provides chart responses in memory.

| Case | Declared commands |
| --- | --- |
| `output-formats/build-commands` | `build -p @@repo@@/cluster --concurrency 2 --no-progress -o yaml`<br>`build all -p @@repo@@/cluster --concurrency 2 --no-progress -o json`<br>`build ks -p @@repo@@/cluster --concurrency 2 --no-progress -o yaml`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress -o json`<br>`build hr -p @@repo@@/cluster --concurrency 2 --no-progress -o yaml`<br>`build hr app -p @@repo@@/cluster --concurrency 2 --no-progress -o json`<br>`build kustomization app -p @@repo@@/cluster --concurrency 2 --no-progress -o yaml`<br>`build kustomizations app -p @@repo@@/cluster --concurrency 2 --no-progress -o json`<br>`build helmrelease app -p @@repo@@/cluster --concurrency 2 --no-progress -o yaml`<br>`build helmreleases app -p @@repo@@/cluster --concurrency 2 --no-progress -o json` |
| `output-formats/get-commands` | `get -p @@repo@@/cluster --concurrency 2 --no-progress -o table`<br>`get all -p @@repo@@/cluster --concurrency 2 --no-progress -o json`<br>`get ks -p @@repo@@/cluster --concurrency 2 --no-progress -o table`<br>`get ks app -p @@repo@@/cluster --concurrency 2 --no-progress -o yaml`<br>`get hr -p @@repo@@/cluster --concurrency 2 --no-progress -o table`<br>`get hr app -p @@repo@@/cluster --concurrency 2 --no-progress -o yaml`<br>`get kustomization app -p @@repo@@/cluster --concurrency 2 --no-progress -o json`<br>`get kustomizations app -p @@repo@@/cluster --concurrency 2 --no-progress -o name`<br>`get helmrelease app -p @@repo@@/cluster --concurrency 2 --no-progress -o json`<br>`get helmreleases app -p @@repo@@/cluster --concurrency 2 --no-progress -o name`<br>`get images -p @@repo@@/cluster --concurrency 2 --no-progress -o table`<br>`get images -p @@repo@@/cluster --concurrency 2 --no-progress -o yaml`<br>`get images -p @@repo@@/cluster --concurrency 2 --no-progress -o json`<br>`get images -p @@repo@@/cluster --concurrency 2 --no-progress -o name` |
| `output-formats/test-commands` | `test -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`test all -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`test ks -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`test ks app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`test hr -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`test hr app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`test kustomization app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`test kustomizations app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`test helmrelease app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`test helmreleases app -p @@repo@@/cluster --concurrency 2 --no-progress` |
| `output-formats/diff-commands` | `diff -p @@repo@@/cluster --concurrency 2 --no-progress -o human --base base`<br>`diff all -p @@repo@@/cluster --concurrency 2 --no-progress -o json --base base`<br>`diff ks -p @@repo@@/cluster --concurrency 2 --no-progress -o github --base base`<br>`diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress -o diff --base base`<br>`diff hr -p @@repo@@/cluster --concurrency 2 --no-progress -o gitlab --base base`<br>`diff hr app -p @@repo@@/cluster --concurrency 2 --no-progress -o gitea --base base`<br>`diff kustomization app -p @@repo@@/cluster --concurrency 2 --no-progress -o html --base base`<br>`diff kustomizations app -p @@repo@@/cluster --concurrency 2 --no-progress -o brief --base base`<br>`diff helmrelease app -p @@repo@@/cluster --concurrency 2 --no-progress -o human --base base`<br>`diff helmreleases app -p @@repo@@/cluster --concurrency 2 --no-progress -o json --base base` |
| `output-formats/diff-all-changes` | `diff all -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o human`<br>`diff all -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o github`<br>`diff all -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o diff`<br>`diff all -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o html`<br>`diff all -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o brief`<br>`diff all -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o gitlab`<br>`diff all -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o gitea`<br>`diff all -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o json` |
| `output-formats/diff-ks-changes` | `diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o human`<br>`CLICOLOR_FORCE=1 NO_COLOR= COLORTERM= TERM=xterm diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o human` (#1481)<br>`diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o github`<br>`diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o diff`<br>`diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o html`<br>`diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o brief`<br>`diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o gitlab`<br>`diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o gitea`<br>`diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o json` |
| `output-formats/diff-hr-changes` | `diff hr app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o human`<br>`diff hr app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o github`<br>`diff hr app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o diff`<br>`diff hr app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o html`<br>`diff hr app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o brief`<br>`diff hr app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o gitlab`<br>`diff hr app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o gitea`<br>`diff hr app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o json` |
| `output-formats/filter-defaults` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress` |
| `output-formats/filter-empty-skip` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --skip-kinds ` |
| `output-formats/filter-replacement-skip` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --skip-kinds ConfigMap` |
| `output-formats/filter-only-crds` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --only-kinds CustomResourceDefinition` |
| `output-formats/filter-only-secret` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --only-kinds Secret` |
| `output-formats/filter-only-multiple` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --only-kinds ConfigMap,Secret` |
| `output-formats/filter-empty-only` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --only-kinds ` |
| `output-formats/filter-exact-kind` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --only-kinds secret` |
| `output-formats/filter-exact-exclusion` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --skip-kinds secret,customresourcedefinition` |
| `output-formats/filter-env-empty-only` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress` |
| `output-formats/filter-argv-overrides-empty-env-skip` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --skip-kinds Secret,CustomResourceDefinition` |
| `output-formats/filter-explicit-skip-wins` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --skip-kinds Secret,CustomResourceDefinition --only-kinds CustomResourceDefinition` |
| `output-formats/filter-env-skip-wins` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --only-kinds CustomResourceDefinition` |
| `output-formats/filter-env-only` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress` |
| `output-formats/filter-env-empty-skip` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress` |
| `output-formats/filter-argv-overrides-env-skip` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --skip-kinds ` |
| `output-formats/filter-argv-empty-only-overrides-env` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --only-kinds ` |
| `output-formats/diff-images` | `diff images -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o name`<br>`diff images -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o yaml`<br>`diff images -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o json`<br>`diff images -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o name --include-removed`<br>`diff images -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o yaml --include-removed`<br>`diff images -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o json --include-removed` |
| `output-formats/env-include-removed` | `diff images -p @@repo@@/cluster --concurrency 2 --no-progress --base base` |
| `output-formats/include-removed-precedence` | `diff images -p @@repo@@/cluster --concurrency 2 --no-progress --base base --include-removed=false` |
| `output-formats/changed-only-build` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base base` |
| `output-formats/member-added` | `diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o diff`<br>`diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o json` |
| `output-formats/member-removed` | `diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base added -o diff`<br>`diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base added -o json` |
| `output-formats/suspended-current` | `diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o human`<br>`diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o json` |
| `output-formats/suspended-orig` | `diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base suspended -o human`<br>`diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base suspended -o json` |
| `output-formats/partial-failure` | `build all -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`test all -p @@repo@@/cluster --concurrency 2 --no-progress` |
| `output-formats/failed-current` | `diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o json` |
| `output-formats/failed-orig` | `diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base failed -o json` |
| `partial-snapshots/failed-source` | `build all --path @@baseline@@/cluster --no-progress --concurrency 2`<br>`build all --path @@repo@@/cluster --no-progress --concurrency 2`<br>`diff all --base base -o json --path @@repo@@/cluster --no-progress --concurrency 2` |
| `cli-flags/render-flags-1` | `build ks app --concurrency 2`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --concurrency 0`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --concurrency -1`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --log-level error`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --log-level info`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --log-level warn`<br>`build ks app -p @@repo@@/cluster --concurrency 2`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --git-depth 0`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --restrict-egress`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --strict-substitutions`<br>`build hr app -p @@repo@@/cluster --concurrency 2 --no-progress --enable-dns`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --disable-chart-digest-tracking`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --allow-missing-kinds Secret,ConfigMap`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --registry-config @@inputs@@/registry.json`<br>`build ks app --path @@repo@@/cluster --namespace apps --output yaml --concurrency 2 --no-progress` |
| `cli-flags/environment-bindings-2` | `build ks app --concurrency 2`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`build ks app -p @@repo@@/cluster --no-progress`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`build hr app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`build ks app -p @@repo@@/cluster --concurrency 2`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress` |
| `cli-flags/argv-precedence-3` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress -n apps`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --git-depth 0`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --concurrency 2`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --restrict-egress`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --strict-substitutions`<br>`build hr app -p @@repo@@/cluster --concurrency 2 --no-progress --enable-dns`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --disable-chart-digest-tracking`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --allow-missing-kinds Secret,ConfigMap`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --registry-config @@inputs@@/registry.json`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --no-progress`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --log-level warn`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress -o yaml` |
| `cli-flags/parser-errors-4` | `test -p @@repo@@/missing -o json`<br>`test all -p @@repo@@/missing -o json`<br>`test ks -p @@repo@@/missing -o json`<br>`test hr -p @@repo@@/missing -o json`<br>`build frobnicate`<br>`build ks app extra`<br>`get frobnicate`<br>`get ks app extra`<br>`test frobnicate`<br>`test ks app extra`<br>`diff frobnicate`<br>`diff ks app extra`<br>`frobnicate`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --log-level invalid`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`build ks app -p @@repo@@/missing --concurrency 2 --no-progress`<br>`build ks app -p @@repo@@/app/configmap.yaml --concurrency 2 --no-progress`<br>`build ks app -p  --concurrency 2 --no-progress`<br>`diff all -p @@repo@@/cluster --concurrency 2 --no-progress --base base -P @@repo@@/cluster`<br>`build all -o unsupported`<br>`build all -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`get all -o unsupported`<br>`get all -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`diff all -o unsupported`<br>`diff all -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`get ks missing -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`get hr missing -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`build ks missing -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`build hr missing -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`test ks missing -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`test hr missing -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`get ks -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`get all -l app=selected`<br>`list`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --allow-missing-kinds RuntimeClass`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress` |
| `cli-flags/help-and-version` | `build hr --help`<br>`--version`<br>`-v` |
| `cli-flags/render-flags-5` | `get ks -p @@repo@@/cluster --concurrency 2 --no-progress -o json -l app=selected`<br>`get ks -p @@repo@@/cluster --concurrency 2 --no-progress -o json --selector app=missing`<br>`get ks app -p @@repo@@/cluster --concurrency 2 --no-progress -o json -l app=missing`<br>`diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress -P @@baseline@@/cluster`<br>`build hr app -p @@repo@@/cluster --concurrency 2 --no-progress --kube-version 1.31.2`<br>`build hr app -p @@repo@@/cluster --concurrency 2 --no-progress -a fixture.example/v1` |
| `cli-flags/environment-bindings-6` | `get ks -p @@repo@@/cluster --concurrency 2 --no-progress -o json`<br>`diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`build hr app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`build hr app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress`<br>`cache gc` |
| `cli-flags/argv-precedence-7` | `get ks -p @@repo@@/cluster --concurrency 2 --no-progress -o json -l app=selected`<br>`diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --path-orig @@baseline@@/cluster`<br>`build hr app -p @@repo@@/cluster --concurrency 2 --no-progress --kube-version 1.31.2`<br>`build hr app -p @@repo@@/cluster --concurrency 2 --no-progress --api-versions fixture.example/v1`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --cache-dir ` |
| `cli-flags/parser-errors-8` | `diff ks missing -p @@repo@@/cluster --concurrency 2 --no-progress --base base`<br>`diff hr missing -p @@repo@@/cluster --concurrency 2 --no-progress --base base` |
| `cli-flags/environment-bindings-9` | `diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress -o json` |
| `cli-flags/argv-precedence-10` | `diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base base -o json` |
| `cli-flags/render-flags-11` | `diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base strip-base -o json --strip-attr fixture.example/change`<br>`diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base strip-base -o json --strip-field spec.replicas` |
| `cli-flags/environment-bindings-12` | `diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base strip-base -o json`<br>`diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base strip-base -o json` |
| `cli-flags/argv-precedence-13` | `diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base strip-base -o json --strip-attr fixture.example/change`<br>`diff ks app -p @@repo@@/cluster --concurrency 2 --no-progress --base strip-base -o json --strip-field spec.replicas` |
| `cli-flags/render-flags-14` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --supply @@inputs@@/first.yaml --supply @@inputs@@/second.yaml`<br>`build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --supply @@inputs@@/first.yaml --supply @@inputs@@/second.yaml --supply @@inputs@@/duplicate.yaml` |
| `cli-flags/environment-bindings-15` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress` |
| `cli-flags/argv-precedence-16` | `build ks app -p @@repo@@/cluster --concurrency 2 --no-progress --supply @@inputs@@/first.yaml --supply @@inputs@@/second.yaml` |
| `cli-flags/omitted-kustomization-path` | `get ks -p @@repo@@/cluster --concurrency 2 --no-progress -o table`<br>`get ks -p @@repo@@/cluster --concurrency 2 --no-progress -o yaml`<br>`get ks -p @@repo@@/cluster --concurrency 2 --no-progress -o json`<br>`get ks -p @@repo@@/cluster --concurrency 2 --no-progress -o name` |
| `cli-flags/restricted-local-source` | `build ks app -p @@repo@@/cluster --concurrency 2 --restrict-egress` |
| `cache-lifecycle/empty-cache` | `cache gc --cache-dir @@cache@@`<br>`cache gc --dry-run --max-age 0 --cache-dir @@cache@@`<br>`cache gc --cache-dir @@cache@@/absent`<br>`cache gc`<br>`cache gc --cache-dir @@cache@@ --max-age 0 --dry-run=false` |
| `cache-lifecycle/negative-age` | `cache gc --max-age=-1s --cache-dir @@cache@@` |
| `cache-lifecycle/missing-cache` | `cache gc` |

`get all` and bare `get` reject label selectors on this revision. The selector cases use `get ks`.
`--allow-missing-kinds` accepts Secret, ConfigMap, and CustomResourceDefinition. RuntimeClass remains an explicit rejection case.
The CLI has no `list` command. The corpus retains its exact rejection.

`internal/cli/TestRun_Get_Formats` stays in its package because `runClusterInputs` supplies SDK trees directly.
Its cluster-qualified streams and original assertions remain intact.
The CLI corpus claims only the single-tree forms accepted by `cli.Run`.
The private `decodeGetDocuments` helper remains for changed-only, partial-failure, empty-kind, and cluster tests.
`writeGetRelease`, `writeFixture`, and the old harness entry points retain other consumers until their owning units migrate.

### External file HelmRelease declarations

`external-file-helmrelease` preserves issue #1539 and the supplied local chart.
The parent layer references `../common/child.yaml`, which stays within the source repository.
The child exposes `payload/one/hr.yaml`, with current value `"2"` and baseline value `"1"`.

The five cases cover `test hr`, the named build, and `diff hr` with cold and warm caches.
Cold cases invoke the affected command first and reset their isolated caches on each replay.
Each warm case uses its own `@@cache@@` for its prime and all later steps.
Each warm command runs twice after the prime.
Every warm step sets `reset: false`, and both cases use the `reuse` replay policy.
The harness compares both complete streams and exit codes on two replays at concurrency 2.
Only the final test duration uses the documented `<DUR>` replacement.

Expected manifests follow the local chart and the Flux Helm metadata labels.
Expected test rows and human diffs follow the existing CLI output format.

`external-file-helmrelease/test-cold`: Test the HelmRelease before any broad render with an empty cache.

`external-file-helmrelease/build-cold`: Build the named HelmRelease first with an empty cache.

`external-file-helmrelease/diff-cold`: Compare the HelmRelease first with an empty cache.

`external-file-helmrelease/test-build-warm` uses `test all` to prime the cache and lists `HelmRelease default/demo` as passing.
It then tests the HelmRelease twice and builds it twice.

`external-file-helmrelease/diff-warm` uses `diff all` to prime the cache.
The prime changes the HelmRelease values and the rendered ConfigMap. The case then compares the HelmRelease twice.

The loader tests also use the authored current tree for structural closure and accepted input-cache replay.
The persistence proof requires a clean test binary with `-buildvcs=true`.

## Seed identity

`seed-identity/repo` contains two Flux Kustomizations that render HelmReleases with the same name.
Each package starts with an inline namespace transformer. Both releases use the same local chart.

`TestRun_SeedIdentityChangedDiff` compares complete diffs for six cases. It edits the shared chart
and the cluster B release under three namespace configurations. `TestRun_SeedIdentityNamedBuild`
uses the same tree for copied artifacts, narrow entries, and a patch that renames a release.
It also covers a Flux owner outside the selected path and a patch that changes the owner's namespace policy.

## Scope migration

`unclaimed-change/unclaimed-path-without-history` retains the authored fixture from flate revision `cf0821e638c7bcb146d6e5b784bef2509c1a1331`.
The fixture changes one unowned text file and keeps the chart and its emitted child unchanged.
Both invocations use `diff all --base HEAD -p @@repo@@/flux -o diff --no-progress --concurrency 2 --cache-dir @@cache@@`.
Each invocation owns a separate cold cache.
Both streams are empty, and the exit code is zero.
Two complete replays require the same result sequence.

An overlay operation can declare `symlink` with a `path` and a relative `target`.
The target stays inside a declared fixture tree and can be absent.
The materializer creates the link after restoration on every replay.
Disk fixture trees still reject undeclared symlinks.

An invocation can declare `transport` responses with the same host, method, and path fields as the scenario response table.
A response replaces that request's prior response from that invocation onward.
Each replay restores the scenario response table before its first invocation.
A response with `"error": "connection-reset"` returns a classified connection reset instead of an HTTP response.
Error responses omit the status, body, and headers.

`namespace-scope` preserves `TestE2E_NamespaceDiff` from flate revision `cf0821e638c7bcb146d6e5b784bef2509c1a1331`.
Each case keeps independent Git stores and changes the monitoring peer as an exclusion control.
The expected changes follow the selected namespace and both authored ConfigMaps.
The parent identity and labels follow the Flux Kustomization in `flux/selected.yaml`.
Every invocation uses two workers and a cache that resets between complete replays.

`namespace-scope/namespace-diff-changed` compares complete JSON changes, empty stderr, and exit zero.
Its invocation sequence is declared in `namespace-scope/scenario.json`.

`namespace-scope/namespace-diff-added` compares complete JSON changes, empty stderr, and exit zero.
Its invocation sequence is declared in `namespace-scope/scenario.json`.

`namespace-scope/namespace-diff-removed` compares complete JSON changes, empty stderr, and exit zero.
Its invocation sequence is declared in `namespace-scope/scenario.json`.

`namespace-scope/namespace-diff-renamed` compares complete JSON changes, empty stderr, and exit zero.
Its invocation sequence is declared in `namespace-scope/scenario.json`.

`namespace-scope/namespace-diff-deployment` and `namespace-scope/namespace-diff-custom-resource` retain changes from ordinary and custom resources.
Each change names its owning Kustomization and excludes the independently changed monitoring peer.
Two replays compare complete JSON bytes, empty stderr, and exit zero with two workers.
The expected objects follow the authored documents and Flux ownership labels.

`namespace-scope/namespace-diff-empty` compares complete JSON changes, empty stderr, and exit zero.
Its invocation sequence is declared in `namespace-scope/scenario.json`.

`component-reach/component-change-propagates-to-all-consumers` retains the authored fixture from flate revision `cf0821e638c7bcb146d6e5b784bef2509c1a1331`.
Its declared command compares independent current and baseline trees with two workers.
Both replays reset the owned cache and compare both full streams with exit zero.

`component-reach/non-shared-change-does-not-propagate` retains the authored fixture from flate revision `cf0821e638c7bcb146d6e5b784bef2509c1a1331`.
Its declared command compares independent current and baseline trees with two workers.
Both replays reset the owned cache and compare both full streams with exit zero.
The expected dyff paths, identities, values, and whitespace follow the reviewed `output-formats` presentation contract.

`RunWithWork` compares two unfiltered runs and records reconcile work.
Each implicit subtest compares `--namespace default` once. Each bound subtest compares `--namespace flux-system` once.

`scope-authority` preserves the authoritative parsing cases from flate revision `cf0821e638c7bcb146d6e5b784bef2509c1a1331`.
The expected objects come from the authored documents and the pinned Kustomize renderer.
Typed failure causes come from the pinned Flux API JSON decoder.
Every case keeps the healthy sibling and compares two full sequences with two workers and replay-reset caches.

`scope-authority/typed-release` declares complete build output, diagnostics, and exit status in `scope-authority/scenario.json`.

`scope-authority/typed-kustomization` declares complete build output, diagnostics, and exit status in `scope-authority/scenario.json`.

`scope-authority/generated-release` declares complete build output, diagnostics, and exit status in `scope-authority/scenario.json`.

`scope-authority/patch-created-release` declares complete build output, diagnostics, and exit status in `scope-authority/scenario.json`.

`scope-authority/required-syntax` declares complete build output, diagnostics, and exit status in `scope-authority/scenario.json`.

`scope-authority/repaired-raw-release` declares complete build output, diagnostics, and exit status in `scope-authority/scenario.json`.

`scope-authority/incidental-malformed-and-scalar` declares complete build output, diagnostics, and exit status in `scope-authority/scenario.json`.

A repository with `directory: ""` starts empty.
Declared overlays and commits supply its files through the existing materializer.
It needs no placeholder file.

The `cacheFailure` operation records attempted chart failures through the source cache API.
It declares `cache`, `repository`, `chart`, `version`, and `attempts`.
The attempt count must be between one and twelve.
The operation derives the same transport identity as the chart fetcher.
Synthetic timer receives advance the cache backoff without a real sleep.
The cache closes before the next CLI invocation.
CLI calls and transport workers stay outside the synthetic clock.
The terminal replay case keeps its primed chart and requires twelve attempted failures.
Its package proof reopens the CLI cache and requires a classified failure without another attempt.

The `noGit` setup operation names one declared repository.
The materializer removes only that repository's Git metadata after it restores the declared tree.
Replays repeat this operation and retain the repository files.

The catalog builds package states after setup and declared edits.
A successful package must emit at least one object.
A file use can declare `package: failure` for an intentional build failure with a named failing invocation.
A file use can declare `package: excluded` for an intentionally broken package that a named successful invocation excludes.
A Component declares `package: component` and its materialized `consumer` directory.
The catalog builds that consumer and requires it to read the declared Component file.
Historical source packages keep the same nonempty output requirement.
Partial overlays must pass in a declared materialized state.
Failure roles use only invocation results between adjacent edits.
Named symlink operations supply their synthetic paths to the catalog without requiring regular files at those paths.

### entry-membership

`entry-membership/classification-yaml`: classification yaml.

`entry-membership/classification-yml`: classification yml.

`entry-membership/classification-capitalized`: classification capitalized.

`entry-membership/classification-plain`: classification plain.

`entry-membership/classification-malformed`: classification malformed.

`entry-membership/classification-multiple`: classification multiple.

`entry-membership/classification-component`: classification component.

`entry-membership/selected-root`: selected root.

`entry-membership/selected-root-nested-owner`: selected root nested owner.

`entry-membership/spec-images` replaces the Deployment image name and tag through `spec.images`.

`entry-membership/helm-inflation-disabled` supplies a local chart and pins the generator error, empty stdout, and exit 1.
Each build runs twice with two workers and a fresh memory cache.

`entry-membership/selected-diff-referenced-patch`: selected diff referenced patch.

`entry-membership/selected-diff-resource-removed`: selected diff resource removed.

`entry-membership/selected-diff-resource-added`: selected diff resource added.

`entry-membership/selected-diff-list-member-added`: selected diff list member added.

`entry-membership/selected-diff-list-member-removed`: selected diff list member removed.

`entry-membership/selected-diff-declaration-removed`: selected diff declaration removed.

`entry-membership/selected-diff-declaration-added`: selected diff declaration added.

`entry-membership/selected-diff-excluded-sibling`: selected diff excluded sibling.

`entry-membership/selected-diff-plain-dependency`: selected diff plain dependency.

`entry-membership/selected-diff-owner-added-forward`: selected diff owner added forward.

`entry-membership/selected-diff-owner-added-reverse`: selected diff owner added reverse.

`entry-membership/selected-diff-owner-removed-forward`: selected diff owner removed forward.

`entry-membership/selected-diff-owner-removed-reverse`: selected diff owner removed reverse.

`entry-membership/selected-diff-owner-renamed-forward`: selected diff owner renamed forward.

`entry-membership/selected-diff-owner-renamed-reverse`: selected diff owner renamed reverse.

`entry-membership/selected-diff-owner-winner-changed-forward`: selected diff owner winner changed forward.

`entry-membership/selected-diff-owner-winner-changed-reverse`: selected diff owner winner changed reverse.

`entry-membership/named-missing-child-owner-added-forward`: named missing child owner added forward.

`entry-membership/named-missing-child-owner-added-reverse`: named missing child owner added reverse.

`entry-membership/named-missing-child-owner-removed-forward`: named missing child owner removed forward.

`entry-membership/named-missing-child-owner-renamed-forward`: named missing child owner renamed forward.

`entry-membership/named-missing-child-owner-renamed-reverse`: named missing child owner renamed reverse.

`entry-membership/named-missing-child-owner-renamed-nested-forward`: named missing child owner renamed nested forward.

`entry-membership/named-missing-child-owner-renamed-nested-reverse`: named missing child owner renamed nested reverse.

`entry-membership/disabled-nested-enabled`: disabled nested enabled.

`entry-membership/disabled-nested-absent`: disabled nested absent.

`entry-membership/disabled-nested-commented`: disabled nested commented.

`entry-membership/disabled-invalid-api-version`: disabled invalid api version.

`entry-membership/disabled-invalid-yaml-syntax`: disabled invalid yaml syntax.

`entry-membership/disabled-shared-active-target`: disabled shared active target.

`entry-membership/disabled-cross-package-inclusion`: disabled cross package inclusion.

`entry-membership/disabled-single-root`: disabled single root.

`entry-membership/disabled-single-scoped`: disabled single scoped.

`entry-membership/disabled-multi-root`: disabled multi root.

`entry-membership/disabled-multi-scoped`: disabled multi scoped.

`entry-membership/entry-self-ownership-selected-package`: entry self ownership selected package.

`entry-membership/entry-self-ownership-plain-entry-ancestor`: entry self ownership plain entry ancestor.

`entry-membership/entry-self-ownership-disabled-foreign-owner`: entry self ownership disabled foreign owner.

`entry-membership/disabled-diff-nested-remove`: disabled diff nested remove.

`entry-membership/disabled-diff-nested-restore`: disabled diff nested restore.

`entry-membership/disabled-diff-nested-payload`: disabled diff nested payload.

`entry-membership/disabled-diff-remove`: disabled diff remove.

`entry-membership/disabled-diff-restore`: disabled diff restore.

`entry-membership/membership-namespace-payload`: membership namespace payload.

`entry-membership/membership-namespace-namespace-forward`: membership namespace namespace forward.

`entry-membership/membership-namespace-namespace-reverse`: membership namespace namespace reverse.


### entry-packages

`entry-packages-entry-package-json-build/entry-package-json-build`: entry package json build.

`entry-packages-entry-package-json-diff/entry-package-json-diff`: entry package json diff.

`entry-packages-entry-package-failure-test/entry-package-failure-test`: entry package failure test.

`entry-packages-entry-package-failure-diff/entry-package-failure-diff`: entry package failure diff.

`entry-packages-entry-package-failure-diff-json/entry-package-failure-diff-json`: entry package failure diff json.

`entry-packages-discovery-package-one/discovery-package-one`: discovery package one.

`entry-packages-discovery-package-two/discovery-package-two`: discovery package two.

`entry-packages-root-layer-declarations/root-layer-declarations`: root layer declarations.

`entry-packages-literal-root-overlay-collision/literal-root-overlay-collision`: literal root overlay collision.

`entry-packages-literal-root-failure-build-all/literal-root-failure-build-all`: literal root failure build all.

`entry-packages-literal-root-failure-build-ks/literal-root-failure-build-ks`: literal root failure build ks.

`entry-packages-literal-root-failure-test-all/literal-root-failure-test-all`: literal root failure test all.

`entry-packages-literal-root-failure-test-ks/literal-root-failure-test-ks`: literal root failure test ks.

`entry-packages-entry-prerequisite-forward/entry-prerequisite-forward`: entry prerequisite forward.

`entry-packages-entry-prerequisite-reverse/entry-prerequisite-reverse`: entry prerequisite reverse.


### scope-namespaces

`scope-namespaces/child-bare`: child bare

`scope-namespaces/child-target`: child target

`scope-namespaces/child-authored`: child authored

`scope-namespaces/child-authored-insert01-remove0`: child authored insert01 remove0

`scope-namespaces/child-authored-insert01-remove1`: child authored insert01 remove1

`scope-namespaces/child-authored-insert10-remove0`: child authored insert10 remove0

`scope-namespaces/child-authored-insert10-remove1`: child authored insert10 remove1

`scope-namespaces/runtime-omitted`: runtime omitted

`scope-namespaces/runtime-explicit`: runtime explicit

`scope-namespaces/runtime-chart-value-forward`: runtime chart value forward

`scope-namespaces/runtime-chart-value-reverse`: runtime chart value reverse

`scope-namespaces/runtime-authored-namespace-forward`: runtime authored namespace forward

`scope-namespaces/runtime-authored-namespace-reverse`: runtime authored namespace reverse

`scope-namespaces/bootstrap-sibling-projection`: bootstrap sibling projection

`scope-namespaces/self-produced-transformer` lists one transformed child and builds its leaf once.


### scope-orphans

`scope-orphans/namespace-sibling`: namespace sibling

`scope-orphans/namespace-explicit`: namespace explicit

`scope-orphans/namespace-standalone`: namespace standalone

`scope-orphans/namespace-shared`: namespace shared

`scope-orphans/namespace-terminal-replay`: namespace terminal replay

`scope-orphans/shared-synthetic-chart`: Run the ConfigMap-only build with eight workers and a fresh cache.
Match both releases' ConfigMaps from the same synthetic HelmChart (#1075).

`scope-orphans/helm-self-replay`: Run the ConfigMap-only build with two workers and a fresh cache.
Match the shared values and the workload from a chart that emits its own HelmRelease (#1022).

`scope-orphans/namespace-failing-owner-2`: namespace failing owner 2

`scope-orphans/namespace-failing-owner-4`: namespace failing owner 4

`scope-orphans/parent-local`: parent local

`scope-orphans/parent-external`: parent external

`scope-orphans/excluded-siblings`: excluded siblings

`scope-orphans/undiscovered-kustomization`: undiscovered kustomization


### scope-malformed

`scope-malformed/owned-graph`: owned graph

`scope-malformed/shared-graph`: shared graph

`scope-malformed/owned-ad-hoc`: owned ad hoc

`scope-malformed/owned-ad-hoc-wide`: owned ad hoc wide

`scope-malformed/suspended-owner`: suspended owner

`scope-malformed/changed-unselected-owner` renders the two selected readers and skips the unchanged ordering prerequisite with a malformed child.

`scope-malformed/generated-owner`: generated owner

`scope-malformed/suspended-generated-owner`: suspended generated owner

`scope-malformed/external-source-owner`: external source owner

`scope-malformed/unowned-graph`: unowned graph

`scope-malformed/unowned-ad-hoc`: unowned ad hoc


### scope-malformed-transitions

`scope-malformed-transitions/malformed-to-valid`: malformed to valid

`scope-malformed-transitions/valid-to-malformed`: valid to malformed


### Offline render failures

| Case | Behavior |
| --- | --- |
| `offline-render-failure/substitution` | Test the Kustomization twice with an unreadable Secret and twice with a readable empty value. Reuse the same cache within each replay. |
| `offline-render-failure/helm` | Test the HelmRelease twice with an unreadable Secret and twice with a readable empty value. Reuse the same cache within each replay. |
| `offline-instance-generation/private-probe` | Render the narrower package despite an invalid patch on the generated sync. |
| `offline-instance-generation/requested-producer` | Report the invalid sync patch when the input path selects the producer. |
| `offline-skip-sync-source/source-refilter` | Keep the workload skipped after the Helm-installed FluxInstance replaces the source view. |


### scope-unowned

`scope-unowned/malformed`: malformed

`scope-unowned/unreadable`: unreadable


### scope-unreadable

`scope-unreadable/owned-independent-sibling`: owned independent sibling

`scope-unreadable/unowned-nested-census`: unowned nested census


### scope-inputs

`scope-inputs-escaped-implicit-shallow/escaped-implicit-shallow`: escaped implicit shallow.

`scope-inputs-escaped-implicit-deep/escaped-implicit-deep`: escaped implicit deep.

`scope-inputs-escaped-mixed/escaped-mixed`: escaped mixed.

`scope-inputs-escaped-explicit/escaped-explicit`: escaped explicit.

`scope-inputs-escaped-patch-only/escaped-patch-only`: escaped patch only.

`scope-inputs-input-lifecycle-add/input-lifecycle-add`: input lifecycle add.

`scope-inputs-input-lifecycle-delete/input-lifecycle-delete`: input lifecycle delete.

`scope-inputs-input-lifecycle-dangling/input-lifecycle-dangling`: input lifecycle dangling.

`scope-inputs-selected-input-builder/selected-input-builder`: selected input builder.

`scope-inputs-selected-input-patch/selected-input-patch`: selected input patch.

`scope-inputs-selected-input-unrelated/selected-input-unrelated`: selected input unrelated.

`scope-inputs-chart-input-template-committed/chart-input-template-committed`: chart input template committed.

`scope-inputs-chart-input-template-directories/chart-input-template-directories`: chart input template directories.

`scope-inputs-chart-input-template-added-directories/chart-input-template-added-directories`: chart input template added directories.

`scope-inputs-chart-input-template-added-committed/chart-input-template-added-committed`: chart input template added committed.

`scope-inputs-chart-input-template-deleted-directories/chart-input-template-deleted-directories`: chart input template deleted directories.

`scope-inputs-chart-input-template-deleted-committed/chart-input-template-deleted-committed`: chart input template deleted committed.

`scope-inputs-chart-input-default-values/chart-input-default-values`: chart input default values.

`scope-inputs-chart-input-packaged-subchart/chart-input-packaged-subchart`: chart input packaged subchart.

`scope-inputs-chart-input-root-chart/chart-input-root-chart`: chart input root chart.

`scope-inputs-chart-input-policy-admits-template/chart-input-policy-admits-template`: chart input policy admits template.

`scope-inputs-chart-input-policy-removes-template/chart-input-policy-removes-template`: chart input policy removes template.

`scope-inputs-chart-input-policy-created/chart-input-policy-created`: chart input policy created.

`scope-inputs-chart-input-policy-deleted/chart-input-policy-deleted`: chart input policy deleted.

`scope-inputs-chart-input-excluded-payload/chart-input-excluded-payload`: chart input excluded payload.

`scope-inputs-chart-input-unchanged/chart-input-unchanged`: chart input unchanged.

`scope-inputs-chart-input-remote-chart-excludes-local-payload/chart-input-remote-chart-excludes-local-payload`: chart input remote chart excludes local payload.

`scope-inputs-chart-changed-directories/chart-changed-directories`: chart changed directories.

`scope-inputs-chart-changed-directories-invalid/chart-changed-directories-invalid`: chart changed directories invalid.

`scope-inputs-chart-changed-committed/chart-changed-committed`: chart changed committed.

`scope-inputs-chart-changed-committed-invalid/chart-changed-committed-invalid`: chart changed committed invalid.

`scope-inputs-optional-changed-directory/optional-changed-directory`: optional changed directory.

`scope-inputs-optional-changed-committed/optional-changed-committed`: optional changed committed.

`scope-inputs-optional-sides-appear/optional-sides-appear`: optional sides appear.
`scope-inputs-optional-sides-appear/optional-sides-appear-committed` compares the unchanged consumer against a commit with the opposite optional input state.

`scope-inputs-optional-sides-remove/optional-sides-remove`: optional sides remove.
`scope-inputs-optional-sides-remove/optional-sides-remove-committed` compares the unchanged consumer against a commit with the opposite optional input state.

`scope-inputs-optional-sides-projected-appear/optional-sides-projected-appear`: optional sides projected appear.

`scope-inputs-optional-sides-projected-remove/optional-sides-projected-remove`: optional sides projected remove.

`scope-inputs-optional-sides-required-removal/optional-sides-required-removal`: optional sides required removal.

`scope-inputs-cross-source-optional-removal/cross-source-optional-removal`: Identical bootstrap trees consume different selected supplier histories.

`scope-inputs-ignored-required-all/ignored-required-all`: ignored required all.

`scope-inputs-ignored-required-all-reverse/ignored-required-all-reverse`: ignored required all reverse.

`scope-inputs-ignored-required-named/ignored-required-named`: ignored required named.

`scope-inputs-ignored-required-named-reverse/ignored-required-named-reverse`: ignored required named reverse.


### readiness-parity

These cases run through `cli.Run` with two tasks and disabled caches. Each
case repeats from the same repository state and compares complete results.

- `readiness-parity/source-republication` changes the values of a HelmRelease and the interval
  of its producer. The fixture transport serves a fixed OCI chart for both
  snapshots. The full build and each changed-only command include the Deployment.
- `readiness-parity/kustomization-rename` renames the target of an authored `dependsOn` edge.
  The full build, changed-only diff, and named diff report the old name.
- `readiness-parity/helmrelease-rename` puts the target and reader in separate Kustomizations.
  A nested Kustomization sets the reader namespace. Both diff directions report the missing HelmRelease.
- `readiness-parity/helmrelease-rename-replacement` copies the dependency name from a ConfigMap.
- `readiness-parity/helmrelease-rename-component` applies the same replacement in a component.
- `readiness-parity/helmrelease-rename-suspended` renames the target of an unchanged suspended HelmRelease.
  The full build and changed-only diff succeed with empty stderr.
- `readiness-parity/helmrelease-rename-prefix` prefixes the reader name.
- `readiness-parity/helmrelease-rename-prefix-configured` prefixes the name and keeps a custom name reference.
- `readiness-parity/helmrelease-rename-patch` patches the reader labels.
- `readiness-parity/helmrelease-rename-patch-configured` patches the labels and keeps a custom name reference.
- `readiness-parity/helmrelease-rename-patch-dependency` adds the ordering dependency in an unchanged patch.
- `readiness-parity/helmrelease-rename-patch-dependency-rename` adds the dependency and renames the reader.
- `readiness-parity/helmrelease-rename-patch-dependency-descendant` adds the dependency to a reader in a child directory.
- `readiness-parity/helmrelease-rename-patch-dependency-selector` matches a label that an earlier patch adds.
- `readiness-parity/helmrelease-rename-patch-dependency-strategic` deletes one dependency with a strategic merge patch.
  The other reader still reports the missing target in both diff directions.
- `readiness-parity/helmrelease-rename-patch-reader-kind` changes a ConfigMap into a reader with a JSON patch.
- `readiness-parity/helmrelease-rename-patch-target` renames the effective target with a patch and leaves its resource file in place.
- `readiness-parity/helmrelease-rename-substitute-inline` renames the target through an inline Flux value.
- `readiness-parity/helmrelease-rename-substitute-replacement` uses Flux string replacement to rename the target.
- `readiness-parity/helmrelease-rename-substitute-from` changes only the referenced ConfigMap outside the target package.
  All three substitution cases keep the reader patch and report missing `web/db` in all three modes.
- `readiness-parity/helmrelease-rename-patch-target-and-producer` also renames the target's producer and keeps its package path.
- `readiness-parity/helmrelease-required-base-failure` reports a base patch failure and keeps the head output.
- `readiness-parity/helmrelease-rename-flux-patch` adds the edge through Flux `spec.patches`.
- `readiness-parity/kustomization-rename-patch-reader` adds an ordering edge to a Kustomization through a patch.
- `readiness-parity/helmrelease-rename-patched-configmap` keeps the patched package limited to ConfigMaps.
- `readiness-parity/helmrelease-rename-expression` reads generated ConfigMap names from two separate producers.
- `readiness-parity/transitive-failure` changes the annotation of a shared PVC template.
  Both PVCs remain blocked by the same missing prerequisite.
  The named build reports that prerequisite through the intermediate declaration.

The ordering matrix changes a dependency target while its reader stays the same.
The full build, diff, and changed-only build report the missing target and its blocked reader.
The diff names the snapshot that owns the failure.

| Input | Case |
| --- | --- |
| Flux `spec.namePrefix` | `readiness-parity/ordering-name-prefix` |
| Flux `spec.nameSuffix` | `readiness-parity/ordering-name-suffix` |
| Flux `spec.targetNamespace` | `readiness-parity/ordering-target-namespace` |
| Flux `spec.patches` | `readiness-parity/ordering-flux-patch` |
| Flux `spec.components`, sibling path | `readiness-parity/ordering-relative-component` |
| Flux `spec.components`, nested component | `readiness-parity/ordering-nested-component` |
| Kustomize `replacements` | `readiness-parity/ordering-replacement` |
| Flux `spec.postBuild.substitute` | `helmrelease-rename-substitute-inline` |
| Flux `spec.postBuild.substituteFrom` | `helmrelease-rename-substitute-from` |
| Flux `spec.path` through `..` | `readiness-parity/ordering-parent-path` |

The relative component and package fixtures use a local transformer with a patched configuration.
The loader keeps the unresolved root because it cannot list every input from that configuration.
The `readiness-parity/ordering-relative-unrelated` and `readiness-parity/ordering-parent-unrelated` cases edit the reader outside the producer's roots.
They require a successful diff and changed-only build with complete output.

### scope-selection

`scope-selection-cache-implicit-unchanged-external/cache-implicit-unchanged-external`: cache implicit unchanged external.

`scope-selection-cache-implicit-changed-external/cache-implicit-changed-external`: cache implicit changed external.

`scope-selection-cache-implicit-suspended-current-external/cache-implicit-suspended-current-external`: cache implicit suspended current external.

`scope-selection-cache-implicit-suspended-orig-external/cache-implicit-suspended-orig-external`: cache implicit suspended orig external.

`scope-selection-cache-self-unchanged-external/cache-self-unchanged-external`: cache self unchanged external.

`scope-selection-cache-self-changed-external/cache-self-changed-external`: cache self changed external.

`scope-selection-cache-self-changed-relative/cache-self-changed-relative`: cache self changed relative.

`scope-selection-cache-self-changed-absolute/cache-self-changed-absolute`: cache self changed absolute.

`scope-selection-cache-self-suspended-current-external/cache-self-suspended-current-external`: cache self suspended current external.

`scope-selection-cache-self-suspended-orig-external/cache-self-suspended-orig-external`: cache self suspended orig external.

`scope-selection-baseline-explicit-base/baseline-explicit-base`: baseline explicit base.

`scope-selection-baseline-self-ref/baseline-self-ref`: baseline self ref.

`scope-selection-committed-membership-delete/committed-membership-delete`: committed membership delete.

`scope-selection-committed-membership-rename/committed-membership-rename`: committed membership rename.

`scope-selection-images-no-git-baseline/images-no-git-baseline`: images no git baseline.

`scope-selection-get-projected-kustomization/get-projected-kustomization`: get projected kustomization.

`scope-selection-missing-local-resource/missing-local-resource`: missing local resource.

`scope-selection-missing-local-chart/missing-local-chart`: missing local chart.

`scope-selection-auxiliary-supplied/auxiliary-supplied`: auxiliary supplied.

`scope-selection-auxiliary-allow-configmap/auxiliary-allow-configmap`: auxiliary allow configmap.

`scope-selection-auxiliary-allow-secret/auxiliary-allow-secret`: auxiliary allow secret.

`scope-selection-same-directory-failure/same-directory-failure`: same directory failure.

`scope-selection-ownership-cycle/ownership-cycle`: ownership cycle.

`scope-selection-bootstrap-template-error/bootstrap-template-error`: bootstrap template error.

`scope-selection-external-wide-source/external-wide-source`: external wide source.

`scope-selection-secret-material-username-required/secret-material-username-required`: secret material username required.

`scope-selection-secret-material-username-allowed/secret-material-username-allowed`: secret material username allowed.

`scope-selection-secret-material-password-required/secret-material-password-required`: secret material password required.

`scope-selection-secret-material-password-allowed/secret-material-password-allowed`: secret material password allowed.


### multi-cluster

`multi-cluster/root-partition`: Repository-root discovery uses three explicit bootstrap roots and retains colliding Flux and workload identities, exact cluster framing, and named selection; each selected path has its own complete output.

`multi-cluster/filtered-bootstrap`: Two clusters apply different source filters to the same checkout. Their bootstrap declarations sit in native packages below the sync paths. The root build includes both bootstrap inventories. The root and scoped diffs report the changed ConfigMap and Namespace. The root keeps the unchanged cluster separate.

`multi-cluster/filtered-workload-only`: Edit only the main cluster ConfigMap. Compare the complete root and scoped diff output. The sibling cluster reports no changes.

`multi-cluster/filtered-sync-builder` and `multi-cluster/filtered-sync-builder-reverse`: Add a builder at the main cluster sync path on one revision. Compare both full builds and both diff directions at the repository root and the sync path. The ConfigMap and Namespace exchange their complete old and new documents.

`multi-cluster/chart-sync`: A local Helm chart emits a FluxInstance in each of two sibling cluster paths. Root build and test keep the two copies of `cluster-info` and `cluster-apps` in their own clusters. The root diff contains one cluster's edit and leaves the other cluster unchanged.

`multi-cluster/chart-sync-overlap`: The authored `flux-instance` Kustomization and the generated `flux-system` Kustomization apply the same nested package. Both builds require one copy of each disputed resource, with the generated root's owner label and one warning naming both producers.

`multi-cluster/one-sided-diff`: The diff removes the utility cluster and the reverse diff adds it. Both show only the main cluster change and leave the test cluster unchanged. Independent selected entries establish the payloads.

Each fixture entry includes a FluxInstance that names its own path and repository URL.
Both current and baseline trees retain this bootstrap evidence.
The build-all expectation adds these three authored FluxInstance manifests.
Every existing manifest, cluster boundary, label, removal, and named-selection expectation remains unchanged.
These expected manifests come from the fixture definitions, not renderer output.


### CLI membership and selection oracles

The CLI membership tests compare changed-only results with independent full builds. The fixture catalog supplies repository trees, edits, and Git histories. The Go tests compare producer identities, rendered documents, suppression counts, and cold or warm results.

| Case | Coverage |
| --- | --- |
| `substitution-membership/indexed-winner` | Edit the winning ConfigMap when two files declare the same resource. |
| `substitution-membership/indexed-loser` | Edit the losing ConfigMap when two files declare the same resource. |
| `substitution-membership/indexed-document` | Edit the generator source alias alongside an unchanged substitution input. |
| `substitution-membership/namespace-siblings` | Edit the selected ConfigMap beside sibling objects. |
| `substitution-membership/standalone-secret` | Edit a Secret outside a Kustomize package. |
| `substitution-membership/secret-siblings` | Edit two Secret inputs in one YAML file. |
| `substitution-membership/graph-owned-secret` | Edit the Secret that an application owns. |
| `substitution-membership/bare-encrypted-input` | Edit ciphertext with a supplied value for the bare Secret. |
| `substitution-membership/omitted-encrypted-input` | Change an encrypted Secret that its package omits. |
| `substitution-membership/graph-directory` | Edit the payload of a child imported by directory. |
| `substitution-membership/graph-direct-file` | Edit the payload of a child imported directly. |
| `substitution-membership/graph-explicit-namespace` | Edit the payload of a child with an explicit namespace. |
| `substitution-membership/omitted-mixed-file` | Edit a child and a HelmRelease in a file its package omits. |
| `substitution-membership/addition` | Add the optional ConfigMap. |
| `substitution-membership/deletion` | Remove the optional ConfigMap. |
| `substitution-membership/file-move` | Rename a file without changing its ConfigMap. |
| `substitution-membership/namespace-move` | Move the optional input to another namespace. |
| `substitution-membership/same-identity-different-producers` | Edit the input that both producers read for the same output identity. |
| `substitution-membership/preexisting-producer` | Edit a loose Secret that a producer already claims. |
| `substitution-membership/unavailable-orig` | Remove the required Secret from the original snapshot. |
| `substitution-membership/unavailable-current` | Remove the required Secret from the current snapshot. |
| `substitution-membership/required-input-across-scope` | Edit a cross-namespace input and then make it invalid. |
| `substitution-membership/addition-git` | Compare the addition against the committed baseline. |
| `substitution-membership/deletion-git` | Compare the deletion against the committed baseline. |
| `substitution-membership/file-move-git` | Compare the file-move against the committed baseline. |
| `substitution-membership/namespace-move-git` | Compare the namespace-move against the committed baseline. |
| `selection-oracle/annotation-edit` | Edit the output annotation for two different producers. |
| `selection-revision-oracle/independent-tags` | Resolve the same tag to distinct payloads in two separate Git stores. |

The unreadable-input control reuses the bare encrypted Secret case without supplied data. The omitted Secret and mixed YAML packages each include one unchanged ConfigMap so the membership checks still exercise exclusion without empty packages.

## Source-backed scope layout companions

These positive cases record the external repository layouts required by U1.
The other migrated regressions retain their `home-operations/flate` behavior lineage.
Each scenario records its source revision, original paths, reductions, and authored additions.
Fetched source bodies and hashes remain build artifacts.

`entry-membership-layout/pinned-disabled-declaration` uses `tyzbit/fleet-infra` at `87c199e34e96df4e475c5bb1a29b9aff035730e3`.
It retains `clusters/corpus/_disabled/project-zomboid/ks.yaml` and its application target.
A Namespace controls entry admission while the application is excluded.
The declared sequence includes, excludes, and restores the application.
Each invocation compares complete JSON output, diagnostics, and exit zero.

`orphan-membership/pinned-namespaced-static-root` uses the same source declaration and target paths.
Its selected directory gives the namespaced declaration no owning Kustomize package.
This authored offline variant requires the complete ConfigMap and its original owner identity.
Stderr is empty, and the exit code is zero.

`namespace-scope-layout/pinned-application-namespaces` uses `JJGadgets/Biohazard` at `4e4bb6180d6417990dc5f195852730ed77a3142f`.
It retains the actual and atuin declarations under `kube/deploy/apps`.
Their application paths, namespaces, target namespaces, and common labels remain.
Each namespace selection compares its complete ConfigMap, empty stderr, and exit zero.

`input-boundary/pinned-runner-escaped-input` uses `jfroy/flatops` at `a2e1cbf6cae6742b624ea66db20ce064f9a2f014`.
It retains both producers in `kubernetes/apps/actions-runner-system/arc/ks.yaml` and their dependency.
An authored ancestor generator makes a consumed input change visible.
The complete JSON diff changes only runner settings and retains the unchanged controller as an exclusion control.
Stderr is empty, and the exit code is zero.

`component-reach-layout/pinned-backup-component` uses `bjw-s-labs/home-ops` at `656b3515052fcdb0450ca56151809852e383200d`.
It retains the cluster-to-apps relationship and the Hermes Component edge, `../../../../components/kopiur/backup`.
The referenced source file declares a Component.
An authored peer consumes the same Component in `ai-peer`.
One Component edit produces exactly two JSON changes and leaves both application controls unchanged.
Stderr is empty, and the exit code is zero.

Every case uses two workers, declared caches, and two complete replays through `testScopeCase`.
Each reduction lists the omitted dependencies and authored variants in its source metadata.

## Source and credential corpus

The source cases retain tag, commit, semver, mutable HEAD, and dirty-file controls. Each case compares complete CLI results twice.

The six late-source cases compare both build and diff with two and eight workers. The four followed-source cases compare one, two, and eight workers. Each worker count uses the same complete expectations.

The source layout follows `wrmilling/k3s-gitops` at `dca29749e04b073f6463fdda490a74822594ed15`, with `flux-system/gotk-sync.yaml` as its topology reference. The regression manifests are authored reductions.

The declared `submodule` operation adds a gitlink at a root path in a named commit. The operation changes that commit token. A following `ref` operation selects the changed commit without changing the worktree.

The Git package retains HEAD, index, status, and file-byte observations. Low-level transport, authentication, helper processes, and cache identity remain package-level proofs. The identical-spec source-store case is active and compares both builds and their diff through separate object stores.

| Case | Behavior | Cache policy |
| --- | --- | --- |
| `source-pins/nonhead-renders-preserve-checkout-tag` | nonhead renders preserve checkout tag | Reset on replay. |
| `source-pins/nonhead-renders-preserve-checkout-semver` | nonhead renders preserve checkout semver | Reset on replay. |
| `source-pins/nonhead-renders-preserve-checkout-head` | nonhead renders preserve checkout head | Reset on replay. |
| `source-pins/nonhead-renders-preserve-checkout-no-ref` | nonhead renders preserve checkout no ref | Reset on replay. |
| `source-pins/nonhead-renders-preserve-checkout-commit` | nonhead renders preserve checkout commit | Reset on replay. |
| `source-pins/stable-pin-ignores-dirty-content` | stable pin ignores dirty content | Reset on replay. |
| `source-pins/source-ref--nonhead-tag` | source ref  nonhead tag | Reset on replay. |
| `source-pins/pinned-diff--base-and-current-refs` | pinned diff  base and current refs | Reset on replay. |
| `source-pins/source-ref--pinned-followed-source-inherits-namespace-clusters-explicit` | source ref  pinned followed source inherits namespace clusters explicit | Reset on replay. |
| `source-pins/source-ref--pinned-followed-source-inherits-namespace-clusters-omitted` | source ref  pinned followed source inherits namespace clusters omitted | Reset on replay. |
| `source-pins/source-ref--pinned-followed-source-inherits-namespace-sub-explicit` | source ref  pinned followed source inherits namespace sub explicit | Reset on replay. |
| `source-pins/source-ref--pinned-followed-source-inherits-namespace-sub-omitted` | source ref  pinned followed source inherits namespace sub omitted | Reset on replay. |
| `source-pins/source-ref--pinned-tree-replaces-held-consumer-removed` | source ref  pinned tree replaces held consumer removed | Reset on replay. |
| `source-pins/source-ref--pinned-tree-replaces-held-consumer-replaced` | source ref  pinned tree replaces held consumer replaced | Reset on replay. |
| `source-pins/source-ref--pinned-tree-replaces-held-consumer-different-name` | source ref  pinned tree replaces held consumer different name | Reset on replay. |
| `source-pins/source-ref--pinned-tree-replaces-held-consumer-different-path` | source ref  pinned tree replaces held consumer different path | Reset on replay. |
| `source-pins/source-ref--pinned-tree-replaces-held-consumer-different-source-ref` | source ref  pinned tree replaces held consumer different source ref | Reset on replay. |
| `source-pins/source-ref--pinned-root-preserves-source` | source ref  pinned root preserves source | Reset on replay. |
| `source-pins/source-ref--pinned-path-renders-deleted-kustomization` | source ref  pinned path renders deleted kustomization | Reset on replay. |
| `source-pins/source-ref--patched-stub-kustomization-keeps-parent-path` | source ref  patched stub kustomization keeps parent path | Reset on replay. |
| `source-pins/source-ref--pinned-source-discovered-after-consumer-apps-first-flux-system` | source ref  pinned source discovered after consumer apps first flux system | Reset on replay. |
| `source-pins/source-ref--pinned-source-discovered-after-consumer-apps-first-cluster` | source ref  pinned source discovered after consumer apps first cluster | Reset on replay. |
| `source-pins/source-ref--pinned-source-discovered-after-consumer-sources-first-flux-system` | source ref  pinned source discovered after consumer sources first flux system | Reset on replay. |
| `source-pins/source-ref--pinned-source-discovered-after-consumer-sources-first-cluster` | source ref  pinned source discovered after consumer sources first cluster | Reset on replay. |
| `source-pins/source-ref--pinned-source-discovered-after-consumer-unpinned-no-ref` | source ref  pinned source discovered after consumer unpinned no ref | Reset on replay. |
| `source-pins/source-ref--pinned-source-discovered-after-consumer-unpinned-non-matching` | source ref  pinned source discovered after consumer unpinned non matching | Reset on replay. |
| `source-pins/source-ref--pinned-path-owns-working-tree-releases` | source ref  pinned path owns working tree releases | Reset on replay. |
| `source-pins/source-ref--pinned-path-ignores-added-discovery-objects` | source ref  pinned path ignores added discovery objects | Reset on replay. |
| `source-bootstrap/source-ref--empty-path-matches-root-explicit` | source ref  empty path matches root explicit | Reset on replay. |
| `source-bootstrap/source-ref--empty-path-matches-root-omitted` | source ref  empty path matches root omitted | Reset on replay. |
| `source-bootstrap/source-ref--missing-non-git-ocirepository` | source ref  missing non git ocirepository | Reset on replay. |
| `source-bootstrap/source-ref--missing-non-git-helmrepository` | source ref  missing non git helmrepository | Reset on replay. |
| `source-bootstrap/source-ref--missing-non-git-bucket` | source ref  missing non git bucket | Reset on replay. |
| `source-ignore/source-ref--ignore-negation-omitted` | source ref  ignore negation omitted | Reset on replay. |
| `source-ignore/source-ref--ignore-negation-explicit` | source ref  ignore negation explicit | Reset on replay. |
| `source-ignore/source-ref--ignore-negation-excluded` | source ref  ignore negation excluded | Reset on replay. |
| `source-warnings/source-warnings-aliases-build` | source warnings aliases build | Reset on replay. |
| `source-warnings/source-warnings-aliases-test` | source warnings aliases test | Reset on replay. |
| `source-warnings/source-warnings-aliases-get` | source warnings aliases get | Reset on replay. |
| `source-warnings/source-warnings--bootstrap-submodule-aliases` | source warnings  bootstrap submodule aliases | Reset on replay. |
| `source-warnings/source-warnings-unavailable-ref-build` | source warnings unavailable ref build | Reset on replay. |
| `source-warnings/source-warnings-unavailable-ref-test` | source warnings unavailable ref test | Reset on replay. |
| `source-warnings/source-warnings-unavailable-ref-get` | source warnings unavailable ref get | Reset on replay. |
| `source-diff-pins/source-ref--path-orig-uses-own-object-store-different-spec` | source ref  path orig uses own object store different spec | Reset on replay. |
| `source-diff-pins/source-ref--path-orig-uses-own-object-store-identical-spec` | source ref  path orig uses own object store identical spec | Reset on replay. |
| `source-diff-pins/pinned-diff--substitute-from-producer` | pinned diff  substitute from producer | Reset on replay. |
| `source-diff-pins/pinned-diff--deleted-substitute-from-producer` | pinned diff  deleted substitute from producer | Reset on replay. |
| `source-diff-pins/pinned-diff--dirty-transitive-substitute-from` | pinned diff  dirty transitive substitute from | Reset on replay. |
| `source-diff-pins/pinned-diff--generator-inputs-secret-env` | pinned diff  generator inputs secret env | Reset on replay. |
| `source-diff-pins/pinned-diff--generator-inputs-configmap-file` | pinned diff  generator inputs configmap file | Reset on replay. |
| `source-diff-pins/pinned-diff--escaped-patch-input` | pinned diff  escaped patch input | Reset on replay. |
| `source-diff-pins/supplied-git-repository` | supplied git repository | Reset on replay. |
| `source-diff-pins/pinned-diff--root-pin` | pinned diff  root pin | Reset on replay. |
| `substitute-sops/bootstrap-generator-sops-substitution` | bootstrap generator sops substitution | Reset on replay. |
| `substitute-sops/generator-sops-document-hash` | generator sops document hash | Reset on replay. |
| `source-membership/discovery-index--scoped-raw-file-fallback` | discovery index  scoped raw file fallback | Reset on replay. |
| `source-membership/discovery-index--changed-only-file-backed-producers-plain` | discovery index  changed only file backed producers plain | Reset on replay. |
| `source-membership/discovery-index--changed-only-file-backed-producers-list` | discovery index  changed only file backed producers list | Reset on replay. |
| `artifact-reach/discovery-index--changed-only-generator-inputs-secret-env` | discovery index  changed only generator inputs secret env | Reset on replay. |
| `artifact-reach/discovery-index--changed-only-generator-inputs-configmap-file` | discovery index  changed only generator inputs configmap file | Reset on replay. |
| `manifest-failures/loader-incidental-parse-failure-sibling` | loader incidental parse failure sibling | Reset on replay. |
| `manifest-failures/loader-incidental-parse-failure-component` | loader incidental parse failure component | Reset on replay. |
| `manifest-failures/kustomization-parse-failure` | kustomization parse failure | Reset on replay. |
| `artifact-copy/bootstrap-generator-failure-isolation-missing` | bootstrap generator failure isolation missing | Reset on replay. |
| `artifact-copy/bootstrap-generator-failure-isolation-outside` | bootstrap generator failure isolation outside | Reset on replay. |
| `chart-inputs/source-ref--last-owner-local-chart` | source ref  last owner local chart | Reset on replay. |
| `source-errors/oci-missing-tag` | Missing OCI tag, cold and warm with one explicit cache. | Reset on replay. |
| `source-errors/oci-transport` | Controlled OCI connection reset. | Reset on replay. |
| `source-errors/oci-changed-consumer-diff` | Changed consumer reaches failure on each diff side. | Reset on replay. |
| `source-errors/source-ref--held-error-across-namespaces-external-source` | source ref  held error across namespaces external source | Reset on replay. |
| `source-errors/source-ref--held-error-across-namespaces-working-tree-source` | source ref  held error across namespaces working tree source | Reset on replay. |
| `source-errors/source-ref--held-error-survives-namespace-inheritance-explicit-source-namespace` | source ref  held error survives namespace inheritance explicit source namespace | Reset on replay. |
| `source-errors/source-ref--held-error-survives-namespace-inheritance-implicit-source-namespace` | source ref  held error survives namespace inheritance implicit source namespace | Reset on replay. |
| `source-errors/source-ref--held-error-survives-namespace-inheritance-pinned-inherited-namespace` | source ref  held error survives namespace inheritance pinned inherited namespace | Reset on replay. |
| `source-errors/source-ref--held-error-survives-namespace-inheritance-external-source-in-other-inherited-namespace` | source ref  held error survives namespace inheritance external source in other inherited namespace | Reset on replay. |
| `source-errors/source-ref--held-error-survives-namespace-inheritance-pinned-namespace-free-source` | source ref  held error survives namespace inheritance pinned namespace free source | Reset on replay. |
| `source-errors/source-ref--held-error-retained-by-empty-path` | source ref  held error retained by empty path | Reset on replay. |
| `source-errors/source-ref--held-error-scope-oci` | source ref  held error scope oci | Reset on replay. |
| `source-errors/source-ref--held-error-scope-bootstrap` | source ref  held error scope bootstrap | Reset on replay. |
| `source-errors/source-ref--held-error-scope-resolved-unavailable-tag` | source ref  held error scope resolved unavailable tag | Reset on replay. |
| `source-errors/source-ref--held-error-scope-non-matching-url` | source ref  held error scope non matching url | Reset on replay. |
| `source-errors/source-ref--held-error-scope-two-held` | source ref  held error scope two held | Reset on replay. |
| `source-errors/source-ref--held-error-scope-two-held-path-order` | source ref  held error scope two held path order | Reset on replay. |
| `machine-auth/docker-native-store` | docker native store | Reset on replay. |
| `machine-auth/helm-native-store` | helm native store | Reset on replay. |
| `machine-auth/anonymous-registry` | anonymous registry | Reset on replay. |
| `machine-auth/malformed-native-registry-store` | malformed native registry store | Reset on replay. |
| `machine-auth/aws-native-profile` | aws native profile | Reset on replay. |
| `machine-auth/missing-certificate` | missing certificate | Reset on replay. |
| `machine-auth/missing-proxy` | missing proxy | Reset on replay. |
| `remote-inputs/git-source` | git source | Reset on replay. |
| `remote-inputs/remote-base-unrelated-symlink` | An unused root link leaves both remote bases renderable. An edit changes only the local ConfigMap in the diff. A cache hit returns the same output. | Reset on replay. |
| `cache-lifecycle/source-prime-and-warm` | Prime a source cache, then reuse the same cache for the warm render and replay. | Reuse on replay. |
| `source-errors/source-ref--held-error-scope-non-decode-error` | The loader package distinguishes a read error from a decode error. Unsupported readers remain not-run. | Package-only permission proof. |

### Withheld source emission

`withheld-source-emission/reported` reduces a chart bump from issue #1774.
A Kustomization with `commonMetadata`, `targetNamespace` and an unreadable `substituteFrom` Secret emits an OCIRepository and the HelmRelease that reads it.
The Kustomization substitutes the source URL, so only the emitted declaration has a parseable URL.
The head commit changes only the source tag.
The store withholds the file declaration until the Kustomization emits the source.
The substituted reference is invalid, which keeps the fetch offline.
Both snapshots report the fetch failure of the emitted declaration, never a missing dependency or the unsubstituted URL.
The same Kustomization emits a GitRepository for the fixture's own remote.
Discovery supplies that source from the working tree, so its file declaration stays in use and the run completes.
The case asserts complete output twice with reset caches.

## GitRepository artifact link omissions

`remote-base-artifact-links/` replays six cases from the Flux controller comparison.
The local Git fixture transport supplies the source from a separate repository.
The source commits contain links that Flux omits when it creates an artifact.
The fixture removes the links from the source working tree so the catalog sees the extracted layout.
The Git ref still contains the links that flate must omit.
Each case compares complete stdout, stderr, and exit status through `cli.Run` with two workers.
The first run starts with a cold cache. The second run reuses the same cache.

| Case | Behavior |
| --- | --- |
| `remote-base-artifact-links/alternate-resources` | Build the child resource package from its alternate control. Fail when the parent generator reads the omitted control link. |
| `remote-base-artifact-links/alternate-generators` | Build the child generator package from its alternate control. Fail when the parent generator reads the omitted control link. |
| `remote-base-artifact-links/parent-resource` | Report the omitted child control link as a missing parent resource. |
| `remote-base-artifact-links/child-resource` | Report the omitted child input link as a missing resource. |
| `remote-base-artifact-links/child-generator` | Report the omitted child input link as a missing generator input. |
| `remote-base-artifact-links/alternate-control-generators` | Render ConfigMap `child` with `key: value`, both ownership labels, and the generator origin `child/cm.yaml`. |

## Reach precision

`reach-precision/` replaces the finite inputs of `TestRenderTrees_Reach` through `internal/testutil/testfixture.Materialize`.
The original application names, namespaces, paths, self URLs, and expected work identities remain fixed.
The source is the authored `testdata/e6-reach` corpus at flate revision `d53d49455876634fcc92802c60763ec54f17b0bc`.
Its reductions group excluded declarations and replace empty packages with application resources from two pinned repositories.
Plex reductions use `buroa/home-ops@380ca7bc59d0e58e8d85bfcaa54d8bb7057e5f70`.
CRD reductions use `jfroy/flatops@a2e1cbf6cae6742b624ea66db20ce064f9a2f014`.
Each catalog entry records its source path and application purpose.
Native resources retain workloads, routing, storage, policy, or monitoring specifications.
Workload reductions retain the actual application image.
Configuration reductions retain an actual chart configuration subtree in `data.values.yaml`.
Five packages use pinned release manifests or chart files referenced by those repositories.
Their catalog entries include the release URL or chart layer digest.
The CRD reductions retain PodMonitor selection and endpoint fields, and the MCPGroup description field.
No secret material is retained.
Database ResourceSets contain connection objects and disable reconciliation as exclusion controls.
The Plex and global releases retain their OCI chart sources.
A declared materializer operation binds both sides to one local TLS registry.
The remaining releases retain their bootstrap Git chart sources.
No live external endpoint serves these cases.

The SDK suite runs independent full base and head renders before two cold diff requests.
Both requests use concurrency 2, fresh memory caches, and no persisted render history.
The suite compares complete selected output on both sides against independent full-render projections.
It retains exact admissions, engine owners, completion and failure counts, tree identities, and failure identities.
Exactly seven NFS_MUSIC users change.

The lifetime proof remains in `test/reach`, outside the CLI catalog.
It requires cleared weak references after two GC cycles and retains the original heap bound.
The CRD case retains 187 admissions and two physical Kustomize builds.
The global case retains 130 admissions, 62 Kustomize builds, 56 successful Helm owners, and 63 joint templates.
The other cases retain their complete original identity sets and counts.
`TestRenderTrees_ReachScale` retains the original Plex topology outside the finite catalog.
It generates empty unsuspended sibling packages from the fixed identity catalog before both independent full renders and both cold requests.
The finite Plex controls contain meaningful suspended siblings instead.
Both proofs retain 82 admissions, ten Kustomize builds per side, and ten joint templates.
CRD siblings remain nonempty and unsuspended, with 187 admissions and two builders.
The independent full-render oracle also remains in that package.
Stage and unused-variable package proofs remain in `pkg/orchestrator/stage_precision_internal_test.go`.

| Case | Declared edit | Consumer |
| --- | --- | --- |
| `reach-precision/global-configmap` | `global-configmap` overlay | `TestRenderTrees_Reach` SDK proof, outside the e2e catalog |
| `reach-precision/crd` | `crd` overlay | `TestRenderTrees_Reach` SDK proof, outside the e2e catalog |
| `reach-precision/plex-timeout` | `plex-timeout` overlay | `TestRenderTrees_Reach` SDK proof, outside the e2e catalog |
| `reach-precision/kopiur-component` | `kopiur-component` overlay | `TestRenderTrees_Reach` SDK proof, outside the e2e catalog |
| `reach-precision/shared-component` | `shared-component` overlay | `TestRenderTrees_Reach` SDK proof, outside the e2e catalog |
| `reach-precision/generator` | `generator` overlay | `TestRenderTrees_Reach` SDK proof, outside the e2e catalog |
| `reach-precision/interval` | `interval` overlay | `TestRenderTrees_Reach` SDK proof, outside the e2e catalog |
| `reach-precision/rename` | `rename` overlay | `TestRenderTrees_Reach` SDK proof, outside the e2e catalog |

`reach-precision-scope/` contains the three CLI cases and their small repository.
Each case copies only its current and base trees.
The Plex workload consumes NFS_MUSIC, and a nonempty sibling exposes accidental selection.
Every invocation declares complete stdout, stderr, and exit status.
Each sequence repeats twice with concurrency 2 and a reset cache between replays.
The expected workload documents come from the declared ConfigMap and Flux ownership labels.
The metadata-only and unused-variable differences have empty expected output.

| Case | Behavior | Consumer |
| --- | --- | --- |
| `reach-precision-scope/consumed-variable` | Both builds retain complete workload output. The unfiltered diff shows the changed settings and Plex value while excluding the unrelated sibling. | `TestE2E_ReachPrecision/consumed-variable` |
| `reach-precision-scope/unused-variable` | An unused variable produces an empty workload diff. | `TestE2E_ReachPrecision/unused-variable` |
| `reach-precision-scope/metadata-only` | A reconciliation interval produces an empty workload diff. | `TestE2E_ReachPrecision/metadata-only` |

The SDK-only `registry` setup operation declares a chart directory, source files, and an exact URL sentinel.
The materializer starts one local TLS registry and binds both source files to its URL.
Restore reuses that URL while it restores both repositories.
`TestFixture_RegistryReplay` proves source agreement, replay stability, and chart-layer serving.
CLI cases do not declare this operation and retain the socket-free harness boundary.
The catalog also builds states for SDK cases that contain only declared edits.
Components use consumers within the same materialized repository when repositories share one source directory.

`dependency-namespaces/corrected` resolves both dependency fields through parent document substitution.
`dependency-namespaces/missing` reports the absent substituted target and blocks child output.
`dependency-namespaces/escaped` keeps the escaped namespace literal and reports that missing target.
`TestE2E_DependencyNamespaces` compares two complete harness replays with concurrency 2.
The fixture uses no network service and disables persistent caching.
Expected output follows the declared ConfigMap and its Flux ownership labels.
Expected diagnostics follow the missing target identity and the report formatter.

## Absent dependency demand

`absent-dependency-demand-transition/witness` adds a ResourceSet that waits for the dependent's failed Ready condition.
It publishes a ConfigMap and a second reader of the missing Kustomization.
The full and changed-only renders compare complete output, diagnostics, and exit codes.

`absent-dependency-demand-transition/control` keeps the dependent's ordering edge and the missing-target diagnostic.
Both cases repeat with fresh caches and use two render workers.

`absent-dependency-demand-transition/readiness-condition` changes the reader's payload and removes a transitive prerequisite.
The reader's ordering expression requires Ready=False and the missing dependency name from the unchanged Kustomization.
The test compares both output streams and the exit code twice with two workers and persistent caching disabled.

## Parent-rendered declarations

`rendered-declaration-path` retains issue #1537: a parent patch supplies the child path.
Both diff commands show the ConfigMap change, and the Kustomization test reports three passes.

`rendered-declaration-identity` retains issue #1540: a parent supplies the child namespace.
The comment-only change produces an empty diff and terminates.

`rendered-declaration-site` retains issue #1541: two sites patch one shared child.
The site-b entry renders only its tree and reports the changed ConfigMap.

Each scenario includes a control with the transformation in the raw declaration.
The tests compare complete stdout, stderr, and exit codes against authored expectations.
They compare the witness and control, then repeat both sequences with empty caches.

`rendered-declaration-helm` retains the #1539 local chart witness across the parent resource boundary.
The narrow commands require one successful HelmRelease, its rendered ConfigMap, and the value change from `1` to `2`.

`rendered-declaration-helm/witness` cover the commands described above.

`rendered-declaration-identity/witness`, `rendered-declaration-identity/control` cover the commands described above.

`rendered-declaration-path/witness`, `rendered-declaration-path/control` cover the commands described above.

`rendered-declaration-site/witness`, `rendered-declaration-site/control` cover the commands described above.

`declaration-readiness-secret/`, `declaration-readiness-prediction/`, and `declaration-readiness-source/` preserve declaration authority and diagnostic scope.
The secret cases use a synthetic encrypted component under a ResourceSet-emitted Kustomization.
The prediction cases keep a ResourceSet diagnostic after its native entry fails.
Both shapes run with and without missing-Secret permission.
The source case reduces jfroy with a namespace transformer and a parent that requires preparation.
It keeps the blocked coredns row without fetching or rendering its child.
Every case compares complete build and test output twice with fresh caches and two workers.

| Case | Behavior |
| --- | --- |
| `declaration-readiness-secret/secret` | Private unreadable Secret blocks its consumer without a warning. |
| `declaration-readiness-secret/secret-allowed` | Matching permission renders the child, and satisfied encrypted input remains silent. |
| `declaration-readiness-prediction/prediction` | Failed entry retains its predicted ResourceSet blocker. |
| `declaration-readiness-prediction/prediction-allowed` | Secret permission retains the required ConfigMap blocker. |
| `declaration-readiness-source/source` | Blocked source retains its diagnostic row without child output. |

`declaration-readiness-secret/secret-supplied` retains encrypted input authority from an explicit supply.
Its satisfied reference emits no warning.

`declaration-readiness-frontier/` limits diagnostic membership at blocked publication boundaries.
The emitted case excludes children of an unpublished Kustomization.
The native case retains a passing peer after entry failure and excludes the blocked parent's children.
Both cases compare complete test and build output twice with fresh caches and two workers.

| Case | Behavior |
| --- | --- |
| `declaration-readiness-frontier/frontier-emitted` | A blocked emitted Kustomization does not admit its predicted children. |
| `declaration-readiness-frontier/frontier-native` | A failed native entry retains its passing peer and direct blockers. |
| `declaration-readiness-frontier/frontier-source` | A blocked Kustomization leaves its OCIRepository in the test and build diagnostics. |


## GitRepository artifact composition

| Case | Behavior |
| --- | --- |
| `artifact-composition/independent-diff` | Each diff side uses its own input ref. |
| `artifact-composition/sops` | Only includes supply the encrypted file and its warning. |
| `artifact-composition/include-added` | Adding an include changes completed content. |
| `artifact-composition/include-removed` | Removing an include removes copied content. |
| `artifact-composition/include-destination` | Destination edits change completed content. |
| `artifact-composition/include-reordered` | Authored order determines the winning file. |
| `artifact-composition/shallow-authored-pin` | Shallow history retains the selected input pin. |
| `artifact-composition/nested-includes` | Input changes propagate through nested includes. |
| `artifact-composition/filtered-input-change` | Final filtering removes copied content. |
| `artifact-composition/remote-branch-history` | Remote branch history follows existing resolution. |
| `artifact-composition/missing-historical-input` | A missing historical declaration fails each diff route. |
| `artifact-composition/sops-required-secret` | Missing Secret allowance and required failure keep their existing behavior. |
| `artifact-composition/composed-entry` | Entry preparation reads completed source content. |
| `artifact-composition/directory-conflict` | Placement into an existing directory fails. |
| `artifact-composition/outside-copied-path` | Unselected input edits keep rendered consumer bytes equal. |

`artifact-composition` supplies the shared `kubernetes/components/cnpg-common` layout.
The base contains `db-default-values.yaml` and the component declaration.
Only explicit file placement supplies `backup-values.yaml` from the included repository.
All repository URLs use the fixture transport without a network service.
Commands use concurrency 2 and memory caches.
Each CLI test compares complete stdout, stderr, and exit status on two runs.
The expectations follow authored documents, Flux labels, origin annotations, and report formatting.
No script accepts actual output as an expectation.

The SOPS fixture contains inert encrypted text without a key or usable secret.
It preserves ciphertext in the printed Secret and projects `VALUE` as empty without a reference warning.
Both required and permitted consumers render when the declaration exists.
Its variants retain ciphertext-only changes and failure when the include supplies no declaration.
The separate directory case rejects placement into the existing nonempty component directory.

The diff cases cover both `--base` and `--path-orig`.
They retain independent input refs, include addition, removal, destination changes, order changes, shallow authored pins, and nested inputs.
Other cases cover filtered input, an edit outside the copied path, remote branch history, missing historical declarations, and a subdirectory entry.
A separate consumer exposes accidental execution or output selection.
SDK tests assert admission, execution membership, completed coordinates, and unchanged original files and modes.
Persistent history is unnecessary for these cold CLI cases.

The encrypted-input expectations retain authored ciphertext. An accepted read of an unreadable input reports a warning for that request.
The `substitute-sops` cases compare both raw ciphertext diff directions and preserve the consumer projection as empty.
The strict known-key case now succeeds because a known unreadable variable is defined as empty.
The `artifact-composition` case uses `sops-changed.stdout` after its authored ciphertext edit.
These expectations are authored source changes, independent of actual test output.

The normalization-only ciphertext diff uses a separate complete expectation.
Image and kind filters retain empty output.

`multi-cluster/shared-instance` and `multi-cluster/shared-classic` use two nested sync targets. Each cluster applies one shared application through its own source. The cases compare the root build, each selected path, and independent edits from the same Git base. The FluxInstance case compares ancestor and direct sync builds, with complete expectations for each path. A shared workload change appears in both clusters.

`multi-cluster/shared-instance-refs` gives two sibling clusters the same generated GitRepository and different local refs. The shared applications refer to that source from outside both cluster paths. The repository root and each explicit path preserve the cluster marker and source ref.

`multi-cluster/classic-native` adds a builder at the classic sync target. The root and selected builds retain the same output, and the diff stays empty. `multi-cluster/classic-generated-values` changes a component that uses values generated by the sync target.

`multi-cluster/instance-subpackage` places the FluxInstance in a native package below its sync target. Both builds include the marker. `multi-cluster/instance-subpackage-values` modifies values that the generated sync patches into a child application.

`multi-cluster/authored-parent` checks that two bootstrap targets referenced by one authored parent retain separate cluster output. `multi-cluster/shared-member` checks that shared application ownership preserves the other cluster and its private payload.

### Supplied and SOPS Secret collision

`diff-supply-sops-hang/reported` retains the nested Flux Kustomizations from issue #1597.
Two commits change one Helm value.
The local chart reads fake Secret data through `valuesKey` and `targetPath`.
The matching supplied Secret fills the encrypted key.

`diff-supply-sops-hang/no-supply`, `diff-supply-sops-hang/unchanged`, and `diff-supply-sops-hang/no-parent` remove one trigger each.
`diff-supply-sops-hang/build` covers unrestricted rendering.
`diff-supply-sops-hang/reversed` exchanges the snapshots and asserts the inverse change.
Every case asserts complete output and an explicit exit status twice with reset caches.
The harness reserves half the remaining test lifetime for cancellation and cleanup.
A fired guard fails the test after the CLI terminates.

The `helm-dependencies/source-siblings-*` cases model two sibling charts from the same Git artifact.
The build and diff case changes only the server template and uses a cold diff cache.
The escape and missing cases require release failure with the referenced path.
The vendored case moves both children under the parent and retains the complete output.
Each case compares complete stdout, stderr, and exit status twice through `cli.Run`.
The fixtures require no public network.

The symlink case starts with a link to an existing sibling chart. Build and diff report a missing dependency.
The case then points the link into the separate baseline repository. Build reports the same missing dependency.

| Case | Behavior |
| --- | --- |
| `helm-dependencies/source-siblings-build-diff` | Both sibling charts render, and a server template edit appears in the diff. |
| `emitted-chart-switch/emitted-chart-source-switch` | A Kustomization emits the same HelmRelease against distinct chart sources. The obsolete source points to a missing local Git repository on the current side. The committed diff exits 0 with the new chart value and empty stderr. The full current render reports the missing source. |
| `helm-dependencies/source-siblings-escape` | A local dependency outside the artifact fails. |
| `helm-dependencies/source-siblings-missing` | A missing sibling fails and names its path. |
| `helm-dependencies/source-siblings-vendored` | Vendored children retain complete output bytes. |
| `helm-dependencies/source-siblings-symlink-escape` | Both internal and escaping symlinks fail as missing dependencies. |

The `entry-unknown-projection/` fixture covers the replacement overlay from issue #1557. It checks the projected Kustomization name, namespace, target namespace, and workload diff. It repeats the case with an explicit parent.

| Case | Behavior |
| --- | --- |
| `flux-instance-root/patch-chain` | Apply the generated root patches in full and narrow builds, then compare the Plex timeout edit. |
| `flux-instance-root/named` | Build Plex through its generated root at repository and apps scope, before and after the patch changes or the generator stops. |
| `flux-instance-root/named-oci` | Apply the Plex patch from the OCI generator in full and named builds. Keep the sibling out of named output. |
| `flux-instance-root/named-oci-valuesfrom` | Compare the full and named Plex HelmRelease when a ConfigMap supplies the sync path. Each build uses a separate cold cache. |
| `flux-instance-root/changed-only-authored-crds` | The generated root's patch makes the authored CRD edit a no-op. |
| `flux-instance-root/changed-only-interval` | The interval edit reports only the Plex Kustomization under the generated root. |
| `flux-instance-root/changed-only-self-synced` | The changed-only diff converges after the generated sync source replaces the checkout that admitted the installer. It reports only the workload edit and exits 0. |
| `flux-instance-root/changed-only-self-synced-release` | The changed-only diff converges after the release value edit. It reports the retry interval in the HelmRelease, the FluxInstance, the generated sync Kustomization and both child Kustomizations, and exits 0. |
| `flux-instance-root/changed-only-self-synced-installer` | The changed-only diff converges after the installer interval edit. It reports only that interval and exits 0. |
| `flux-instance-root/changed-only-self-synced-spec-ignore` | The changed-only diff converges when a FluxInstance `spec.ignore` patch filters the generated sync source. It reports only the workload edit and exits 0. |
| `flux-instance-root/named-restore` | Compare both named renders after the generator returns. |
| `flux-instance-root/descendant` | Build a requested descendant twice through its generated sync root. Keep the sibling outside the output. |
| `flux-instance-ancestor/ancestor` | Render the sync root at the repository root. Preserve standalone output at both narrow paths. |
| `flux-instance-ancestor/separate` | Apply the patch from the separate instance package only when the request reaches it. |
| `flux-instance-scoped-workloads/workloads` | Build the sync path, its media descendant, and two generator-only packages. Require root output for the reached package and standalone output for the disconnected package. Compare the media edits, addition, and removal. Exclude sibling changes from the descendant output. |
| `flux-instance-authored-parent/authored-parent` | Use the generated root to supply an authored parent and its substitution inputs. |
| `flux-instance-authored-parent/sync-overlap` | Print each shared resource once with the generated root's owner labels and one conflict warning. |
| `flux-instance-aggregate-values/generator-values` | Exercise chart omission, convergence, and a repeated render key in the generated root feedback. |
| `entry-unknown-projection/rootless` | List the transformed child and compare its workload when the requested path has no builder. |
| `entry-unknown-projection/real-parent` | List the physical parent and make the same workload comparison. |

The `self-synced-flux-instance/` fixture covers issues #1712 and #1806. It follows the installer and sync layout from `rcdailey/home-ops@160d87b0`.

| Case | Behavior |
| --- | --- |
| `self-synced-flux-instance/sync-folder` | Render the installer, generated sync, and a sibling workload from the sync folder. The instance lives in the installer target package. The workload package includes its own declaration. |
| `self-synced-flux-instance/detached-root` | Render the same cluster from the repository root at a detached HEAD. The origin matches the generated GitRepository URL. |
| `self-synced-flux-instance/authored-entry` | Add an authored package at the sync folder that lists the installer and workload packages. The workload declaration is a member of two packages that set different namespaces. Test from the sync folder and build from the repository root. Both finish with the namespaced installer and workload. The authored entry and the generated sync both apply the folder, so the installer and the workload each get one `ConflictingProducers` warning. |
| `self-synced-flux-instance/authored-entry-diff` | Compare an interval edit in the workload declaration under the authored package. |
| `self-synced-flux-instance/unlisted-declaration` | Test the authored package after the workload package stops listing its own declaration. The entry does not wait for the installer it declares. |
| `self-synced-flux-instance/nested-installer` | Move the instance declaration into an installer package outside the sync folder. The authored package lists only the installer. Test from the sync folder and build from the repository root. Both finish, because the entry does not wait for the instance that its installer applies. The installer and the workload each get one `ConflictingProducers` warning. |
| `self-synced-flux-instance/shared-component` | Edit a Component outside the generated sync path, shared by the network namespace package and the echo application. Diff the sync folder and repository root. Named selections keep only the requested workload. Based on phycoforce’s reproduction in #1804. |

The `patched-self-sync-entry/` fixture tests and diffs a ConfigMap value edit after a root package transforms a self-synced installation (#1862).

| Case | Behavior |
| --- | --- |
| `patched-self-sync-entry/source-reference` | Supply the installer and workload source references through a root patch. |
| `patched-self-sync-entry/application-label` | Add a label to the app Kustomization through a root patch and supply both source references inline. |

The generated chart fixture and its two output pairs come from hatemosphere's PR #1640 at `561b07b52e995f1b76200921c88b20aafbfb93bd`.
The related CLI tests also edit only the library, edit a source-root values file, and compare charts that read generated artifacts.
An unrelated chart edit causes zero Helm calls.

The `external-artifact-reach/` cases run through the shared fixture harness.
Each debug replay starts with a fresh cache and compares attempts and cache service by tree, owner, and phase.
The ResourceSet case generates a namespace Kustomization from an inline input.
The namespace includes independent Alpha and Beta Kustomizations.
A change in Alpha reaches its reader on both snapshots.
Beta and the separate provider-backed ExternalSecret remain outside the comparison.
The implicit entry case uses the `fixture-min3` subroot layout.
The `apps/default` builder imports the component at `components/c`.
The test edits that component and an unread sibling in separate runs.

The imported shared cases use an ArtifactGenerator that copies the app and shared packages.
Two consumers read the shared package through `../shared` in the generated artifact.
The outside-copy and unread-copy edits cause zero consumer renders.
Each case starts from the committed fixture on `main` with a matching Git origin and a fresh cache.

The removed import CLI test reduces the Biohazard entry layout.
The test compares full builds and the changed-only diff after it removes an app import.
The diff includes the substituted ExternalSecret and the ConfigMap from the app's own render.
The native entry still renders for discovery on both sides.

| Case | Behavior |
| --- | --- |
| `external-artifact-reach/resourceset-reach` | Edit Alpha and leave Beta and the provider-backed ResourceSet outside the render. |
| `external-artifact-reach/resourceset-provider-reach` | Edit only the input of a Kustomization whose kind a ResourceSet provider selects. |
| `external-artifact-reach/generator-app` | Edit one app and render its artifact readers on both sides. |
| `external-artifact-reach/generator-shared` | Edit shared chart content and reach all three apps. |
| `external-artifact-reach/generator-excluded` | Edit an excluded file and leave every artifact reader outside the work. |
| `external-artifact-reach/generator-component` | Edit a sibling component and render its artifact reader once per side. |
| `external-artifact-reach/imported-shared` | Edit the imported ConfigMap. Build each of its two artifact consumers once per snapshot. |
| `external-artifact-reach/imported-shared-outside` | Edit a tracked file outside the entry and both copy patterns. Show an empty diff and no artifact consumer builds. |
| `external-artifact-reach/imported-shared-unread` | Edit a copied file that no consumer reads. Show an empty diff and zero artifact consumer builds. |
| `external-artifact-reach/root-diff` | Edit Alpha with duplicate Namespaces in separate packages. The generated Flux sync root patches Alpha, which builds once per snapshot. |
| `external-artifact-reach/root-diff-sync-default` | Compare the full build through the `flux-system` sync source. Filter the build to both app ConfigMaps. Edit Alpha and expect only its ConfigMap change. |
| `external-artifact-reach/root-diff-sync-custom` | Compare the full build through the `k8s-homeops` sync source. Expect the same filtered app output and Alpha diff as the default case. |
| `external-artifact-reach/implicit-imported` | Edit an imported component outside the scan path. |
| `external-artifact-reach/implicit-unread` | Edit an unread sibling and report zero builds. |
| `external-artifact-reach/bound-entry-imported` | Edit a Provider that the generated sync entry imports from outside its path. |
| `external-artifact-reach/bound-entry-imported-root` | Report the same Provider edit from the repository root. |
| `external-artifact-reach/bound-entry-unread` | Edit an unread sibling of that Provider and report an empty diff. |
| `external-artifact-reach/removed-import` | Compare the full builds and report only accepted removals. |
| `external-artifact-reach/external-chart-directory` | Load the generated archive under `app/`. Render the vendored library and the version with the generated digest prefix. |
| `external-artifact-reach/external-chart-root` | Change only the copy destination. Reject `Chart.yaml` at the artifact root. |
| `external-artifact-reach/external-chart-template-diff` | Edit only the parent template. Show the new value and version in the changed-only diff. |
| `external-artifact-reach/chart-library-only` | Edit only the generated release's library dependency. |
| `external-artifact-reach/chart-root-values` | Edit a values file at the source root. |
| `external-artifact-reach/chart-generated-source` | Edit values copied into the artifact that supplies the chart. |
| `external-artifact-reach/chart-error` | Reject invalid chart metadata inside the chart directory of the generated archive. |
| `external-artifact-reach/kustomize-error` | Report the malformed YAML file within the generated artifact. |
| `external-artifact-reach/chart-unrelated` | Leave Helm work empty after an unrelated local chart edit. |
| `external-artifact-reach/chart-unrelated-in-generated-source` | Leave Helm work empty after another generated artifact changes. |

For each sync-name case, the fixture compares both output streams and the exit code for every command.
Each case runs twice with two workers and disables the disk cache.

### Producer preparation after a comment edit

`issue-1680-advance-loop/comment-edit` retains the layout from issue #1680.
The root Kustomization reads a ConfigMap that it renders through a namespace transformation.
The child Kustomization renders a HelmRelease backed by a chart in the same Git tree.
The harness commits the original files and edits only a comment under the child.
Full and changed-only test and build commands produce the same results.
Both comparisons against the pristine files produce an empty diff.

`admission-parity/` covers declarations and inputs that full and restricted renders reach.
Each case compares complete stdout, stderr, and exit codes twice at concurrency 2.
Each invocation uses a separate cache, and each replay starts with empty caches.
The harness compares each diff with independent full builds of both snapshots.

| Case | Behavior |
| --- | --- |
| `admission-parity/entry-generated-input` | An entry with no Flux sync Kustomization supplies a generated ConfigMap. The app keeps the substituted value when a second field changes. |
| `admission-parity/emitted-ordering-target` | A ResourceSet emits the app's ordering prerequisite. An entry comment yields an empty diff. An app edit after the comment yields a value change. |
| `admission-parity/ordering-outside-path` | A narrow build waits for a dependency in a sibling directory. The full build shows the dependency's ConfigMap. The narrow build shows the app output. The narrow diff reports only the app edit. |
| `admission-parity/unchanged-entry` | A full build renders the healthy workload and reports the missing substitution in the failing one. A fresh-cache diff for an entry comment makes zero attempts for either workload on either side. |
