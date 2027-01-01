# Generate test inputs that expose flate regressions

Start with the [test commands](testing.md) and [seed replay instructions](#share-generation-and-replay). The [named selection example](#named-selection-with-an-externalartifact-producer) pairs a corrected defect with its control. [Fault checks](#source-and-release-fault-checks) deliberately change one implementation detail to verify the tests. [Campaign results](#offline-repository-campaign) record sample sizes and limits.

The test suite will generate every fixture. Generate repository layouts, relationships, edits, histories, CLI commands and flags, and expected results from reproducible models. Each family checks a behavior that flate owns, such as deciding which producer consumes a value or which workload a change reaches. A failure reports enough information to recreate the inputs and reduce the case.

This replaces the earlier goal of creating a recipe for every authored case. The input migration produced a shared materializer and preserved many existing assertions. It also recreated many fixed cases. Use the original cases to learn which contracts need a test. Cases that check the same contract can share one generator. Keep fixed seeds for reduced regressions and mandatory edges. A fixed seed selects choices from a reusable model and lets the test compute the expected result.

Fix every confirmed production defect exposed by the generator. Limit production changes to those fixes. Keep SDK APIs, CLI flags and dependencies unchanged. For each cause, retain a regression that reproduces the defect before the fix and verify the same input and its control after the fix. The findings and measurements below describe the pre-fix build unless explicitly marked as a post-fix result.

Run end-to-end tests offline through `cli.Run`. An offline fixture may deliberately contain a missing source or malformed object. Describe that fault in the model and keep ordinary generated cases valid for the pathway under test.

## What a family tests

A family models a small part of a repository that has a known expected result. Give each family a finite grammar with bounds on topology, supported relationships, edits, and commands. It first chooses legal relationships, such as a Kustomization reading a same-namespace ConfigMap or a HelmRelease consuming values from another producer. It changes one input or relationship and derives the expected result from those choices.

- Enumerate combinations when the useful state space is small. Give historically risky interactions a mandatory case. For larger spaces, start with a fresh random seed and bound the number of samples. Vary topology and input state where they affect behavior. Names and filenames can improve replay coverage when identity or path handling is the subject.
- Compose features along the same dependency when the test is about their interaction. Place a decoy along a different path to show that the change stops at the right boundary. Cover required and optional cases where both are legal, then name intentional invalid states separately.
- Check expected identities, producers, values, failure scope, or suppression from the model. A full render and a changed-only render from flate can agree even when both miss the same input. Keep that comparison where it helps, alongside an assertion that can detect their shared error.
- Generate commands from a typed description of the operation. Select compatible flags and arguments from the model, including targets, comparison modes, selectors, formats, and cache state. Name invalid combinations with their expected failure. Derive outcomes for the command and flags together.
- Bound the number of objects, files, depth, edits, and invocations. Vary worker count when concurrency is the subject. Keep default runs small and each seed deterministic. Use native Go fuzz targets to explore additional legal choices where the same model and assertions can act as the fuzz target. Report the budget and results of expanded runs.

For example, a ConfigMap family can generate readers with the same name in different namespaces. It can add, delete, rename, move, or edit the ConfigMap for one reader. The model knows the value in each namespace before and after the edit. It can predict the exact producer and payload of each change, and require a same-name reader in an unrelated namespace to stay quiet. A byte-identical file rename produces no changes.

## Share generation and replay

On the macOS verification host, the full race and coverage runs used `env TMPDIR=/private/tmp` before `go test`. The default temporary path produced `/var` versus `/private/var` mismatches and a Unix socket path too long to bind, also reproduced at `b421e6918b5c`. The expanded history check used the same short directory.

Run the generated CLI suites with `go test -race -count=1 ./test/e2e/...`. The root package checks entry assembly. Packages below it share the same repository model for composition, membership, selection, ordering, CRDs, substitution, output, releases and source acquisition.

Keep repository generation in the [E2E test package](../test/e2e/internal/fluxgen). Use upstream Flux, Kubernetes, Helm, and Kustomize types for manifests and settings. Derive legal references from the chosen graph, then serialize or render with the upstream libraries. Ordinary package tests use deterministic typed inputs without importing the E2E generator. Change fields before serialization, including Git pins, namespaces, chart dependencies and patches. Keep literal text where syntax or exact bytes are the contract, such as YAML document boundaries, aliases, explicit tags, malformed input, template expressions and diff output.

Use [testfixture](../internal/testutil/testfixture/fixture.go) to materialize plans. It handles working copies, commits, edits, local transports, and caches. Keep the external SDK consumer a separate compilation. The host supplies its input without adding internal imports to the consumer. Avoid copying a static input tree into Go when the model can generate it.

Exploratory E2E tests draw a fresh seed on each run. `RunSeeds` walks consecutive seeds to visit every required choice once. Setting `FLATE_TEST_SEED` selects one seed for that sweep. In `Generated` and `GeneratedArtifactValues`, the seed draws the graph around each required combination. Use the [row selector](testing.md#replay-a-generated-case) to isolate one combination.

The harness logs the family, recipe version, seed, resolved choices, CLI arguments and comparison route, plus revision metadata when the binary contains it. Use `-v` to see successful runs. Replay the printed command on the matching revision. Preserve the complete `-run` selector because `FLATE_TEST_SEED` also enables exploratory siblings in some families. For example, `env FLATE_TEST_SEED=321 go test -race -count=1 ./test/e2e -run '^TestE2E_EntryAssembly$/^321$'` selects one repository. `FLATE_TEST_GENERATED_ALL=1` expands the Single and Pair catalogs independently of seed selection.

Routine fuzz seeds use Go's corpus selectors. During active fuzzing, use the command that Go prints after it saves the minimized input. Keep the seed and choices for a reduced regression and check that the same conditions remain reachable when changing the generator.

## Preserve contracts across generated inputs

The [coverage index](testing.md#coverage-index) maps the original 228 repository roots, 987 cases and 2,218 CLI invocations at `b421e6918b5c` to the generated tests. It also records the original 447 nonzero exits, 270 edit steps and 2,912 reviewed output files. The authored roots, stored output and disk loader are gone. Each generated repository carries a single ordered plan with explicit exits. The harness runs the plan twice and checks the entire result sequence for deterministic output before verifying the independently predicted outcome.

The [workload guide](testing.md#memory-sparse-checkouts-and-scheduling) records the offline memory, scheduling and sparse Git checks, including the distinction between a synthetic checkout and an external performance measurement.

For each family, record the original witnesses, the behavior they cover, the applicable branches and interactions, and the new assertion that protects each behavior. Include one short replay command and the evidence that the assertion rejects a relevant fault. Multiple original cases can point to the same assertion. Mark gaps and their owners so removing a file cannot look like completing coverage.

Keep complete stdout, stderr, and explicit exit codes where the text itself is the contract. This includes CLI diagnostics, formats, and empty output. Derive expected text from independently specified rules and the fixture's facts. A semantic assertion can replace a stream when the contract is about rendered objects and the assertion protects the same observable behavior. Never create or accept expectations from candidate output. Retain reviewed streams and vectors during migration until an independent assertion replaces them. Generate charts, archives, and registry content from ordered inputs with controlled metadata. Generate malformed inputs with a deliberate fault at a known position, then check the exact failure where it is a contract.

Run each replacement against the original expected result or an independent model. Replay the historical defect where a known bad revision is available. Otherwise apply a small, scoped mutation to the production behavior in a separate build and record which assertion fails. Run the same seed on the unmodified code. Keep a reduced specific regression where the family cannot yet preserve its condition. After review, remove redundant cases, unused input files, and superseded helpers together.

## Coverage and delivery

| Family                                 | Generate and assert                                                                                                                                                                                                                                                                                                                    |
| -------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| ConfigMap membership                   | Addition, deletion, byte-identical rename, namespace move, and value edit. Include required and optional references where compatible, direct and emitted readers, unchanged same-name decoys, and directory and dirty Git comparisons. Reuse a namespace move at the engine boundary.                                                  |
| Generated controllers and values       | Link inputs and consumers through the same graph. Cover Helm values, substitution, ResourceSet selectors and providers, ArtifactGenerator outputs, and ExternalArtifact joins. Assert result identities and producers, availability, precedence, and edited values. Keep distinct unreadable, empty, supplied, and malformed controls. |
| Entry, selection, and partial failures | Generate self-synced FluxInstance layouts with root patches, nested ownership, cross-namespace selection, producer conflicts and moves, and filtered paths. Assert exact changed membership, unaffected workloads, suppressed scope, and relevant failures. Replay #1862 against the version before the fix.                           |
| Kustomize and CLI contracts            | Vary topology that affects components, patches, namespaces, CRD admission, and ignore rules. Retain exact CLI formats and diagnostics. Use independent documents for output behavior.                                                                                                                                                  |
| Sources, history, and caches           | Generate local Git histories, refs and pins, shallow and sparse histories, submodules, missing content, and directory and dirty comparisons. Use local peers for Helm and OCI. Assert selection, ancestry, filtering, digest, transport and cache behavior. Keep intentional transport and credential failures local.                  |
| Package, SDK, and workload fixtures    | Preserve external API behavior, parser and wire vectors, race coverage, scheduling with explicit synchronization, cache ownership, benchmarks, and memory workloads. A skipped workload does not establish equivalent coverage.                                                                                                        |

### Current GitHub regressions

The December 30 review found seven open defect reports. The SARIF request and Renovate dashboard add no regression case. The results below cover focused local replays. Issue status reflects the review date.

| Issue at review                                                       | Replay and control                                                                                                                                                                                                                                                                                                                                                                                       |
| --------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [#1886](https://github.com/home-operations/flate/issues/1886) open    | With a FluxInstance sync, `test all --base` lost an unchanged HelmRelease prerequisite on `origin/main` (`2a4b7c26`) and the remote draft (`4e3041b1`). The local fix validates the indexed declaration against the source view captured during admission. `ClusterOrdering/instance-ordering` now reports three passes and skips only the unchanged prerequisite's Kustomization.                       |
| [#1884](https://github.com/home-operations/flate/issues/1884) open    | `ClusterOrdering/isolated` at `1884` built both clusters but the diff reported a missing HelmRelease prerequisite on both sides and exited 1. Selection now checks the indexed declaration against the filtered source view. Only the dependent release and its ConfigMap changed. Both snapshots retained the unchanged peer's `PathConfig` warning. The unfiltered and single-cluster controls passed. |
| [#1877](https://github.com/home-operations/flate/issues/1877) open    | `HelmValues` seeds `5` and `11` pass a direct or parenthesized `.Values.config.service` path to `tpl`. The chart rendered the supplied value but reported it as stale. Build and test now omit that warning for both a templated default and a templated override. A literal override restores it. Dynamic lookups and `ChartValuesFiles` are outside this fix.                                          |
| [#1872](https://github.com/home-operations/flate/issues/1872) open    | `HistorySelection` seed `16` exposed sibling ConfigMaps in the installer's directory. Discovery now treats the nested installer and its owning sync as one entry route. Both builds retain the HelmRelease-owned FluxInstance. Only the sync root includes the edited sibling and reports its change against `HEAD`. The installer diff is empty.                                                        |
| [#1871](https://github.com/home-operations/flate/issues/1871) open    | `SourceFilter` seed `1` passed without a disk cache. Simulating Windows paths made the first cached `test all` exit 1 with a Git acquisition directory read error. Slash-separated generation paths passed the empty and populated cache checks and `TestGit_ReadsDiskGenerationDirectories`. Both test binaries cross-compiled for Windows amd64. Native Windows execution remains unverified.          |
| [#1870](https://github.com/home-operations/flate/issues/1870) open, A | A provider chain returned empty output when `.gitignore` combined with `.sourceignore` or patched `spec.ignore`. Replay `5709845886452217219` for the two files or `14278155610555796237` for the patch. Corrected builds emit the expected ConfigMaps and FluxInstance and retain two `ConflictingProducers` warnings for the ResourceSet and provider.                                                 |
| #1870, B                                                              | An inline ResourceSet without an entry `kustomization.yaml` also lost both objects. Replay `14278155610555796232` for the inline installer and `14278155610555796235` for a direct Kustomization. Both three-owner graphs now render a ConfigMap and FluxInstance without warnings. [PR #1873](https://github.com/home-operations/flate/pull/1873) addresses only A.                                     |
| [#1865](https://github.com/home-operations/flate/issues/1865) open    | With a Go overlay of `discovery/cluster_roots.go` and `cluster_routes.go` from `2a4b7c26`, `sourceref/RegistryEntry` seed `13` hit the test cutoff in `build all`. The OCI root without a self-applying Git Kustomization (seed `6`) passed. Both passed under `-race` with the material-based route key from `4e3041b1`. Seed `13` verified the remote ConfigMap and the local interval diff.           |
| [#1862](https://github.com/home-operations/flate/issues/1862) closed  | `generated/GeneratedPatchedSelfSync` at seeds `1860–1863` checks the installer source patch and label control. See [historical replay](#resourceset-publication-and-patched-entry-replay).                                                                                                                                                                                                               |
| [#1836](https://github.com/home-operations/flate/issues/1836) closed  | With a Go overlay of `image/image.go` from `7d906bf6`, `output/OutputFormats` seed `30` caught `get images` returning the bare name without the repository and version. With the fix from `5ecf553d`, inventory and both directions of the tag diff passed under `-race`. An annotation-only edit left the image list unchanged.                                                                         |
| [#1831](https://github.com/home-operations/flate/issues/1831) closed  | Engine test `TestRenderTrees_RemoteInstaller` covers both installer kinds, local output and absence of remote state in the store. There is no seeded CLI replay.                                                                                                                                                                                                                                         |

`InstallerChain` draws a graph of 3–8 owners per seed. A fresh sweep uses consecutive seeds to cover every combination of the three ignore rules. The seed also selects the installer declaration, nested children, ordering dependencies and links to the bootstrap source or a local Git alias. Each graph predicts the ConfigMaps and FluxInstance. Graphs with extra children also check a build filtered to one of those kinds. A 128-seed generator probe found 98 distinct graph shapes. Two fresh sweeps passed under `-race -cpu=2`.

At `5709845886452217219` one replay could report `EmptyScan` while the other rendered both objects. During republication the installer could temporarily resolve its own Git source to a different mount. `TestAdmission_ProvisionalBootstrapKeepsCheckout` reproduced that timing window deterministically. Discovery now keeps the admitted checkout when the provisional source preserves its files. `TestAdmission_ReachedBootstrapReusesMembers` checks different file sets of equal size and an installer from another source.

Each `ClusterOrdering` seed runs a build and diff for the isolated, unfiltered and single-cluster layouts. The fourth layout checks `test all --base` after editing only the dependent release's values. The harness executes each plan twice.

Use these selectors for the corrected code. For #1865 and #1836, repeat with the [Go overlay procedure](#seeded-fault-checks) using the revisions above under `internal/engine`.

```fish
env FLATE_TEST_SEED=10876222919930564606 go test -race -cpu=2 -count=1 ./test/e2e/scope -run '^TestE2E_ClusterOrdering$/^instance-ordering$'
env FLATE_TEST_SEED=1884 go test -race -count=1 ./test/e2e/scope -run '^TestE2E_ClusterOrdering$'
for seed in 5 11
    env FLATE_TEST_SEED=$seed go test -race -count=1 ./test/e2e/helm -run "^TestE2E_HelmValues\$/^$seed\$"
end
env FLATE_TEST_SEED=16 go test -race -count=1 ./test/e2e/scope -run '^TestE2E_HistorySelection$/^16$'
env FLATE_TEST_SEED=1 go test -race -count=1 ./test/e2e/sourceref -run '^TestE2E_SourceFilter$/^1$'
go test -race -count=1 ./internal/engine/source/cache -run '^TestGit_ReadsDiskGenerationDirectories$'
for seed in 5709845886452217219 14278155610555796237 14278155610555796232 14278155610555796235
    env FLATE_TEST_SEED=$seed go test -race -cpu=2 -count=1 ./test/e2e -run "^TestE2E_InstallerChain\$/^$seed\$"
end
go test -race -count=1 ./internal/engine/discovery -run '^TestAdmission_(ProvisionalBootstrapKeepsCheckout|ReachedBootstrapReusesMembers)$'
for seed in 13 6
    env FLATE_TEST_SEED=$seed go test -race -count=1 ./test/e2e/sourceref -run "^TestE2E_RegistryEntry\$/^$seed\$"
end
env FLATE_TEST_SEED=30 go test -race -count=1 ./test/e2e/output -run '^TestE2E_OutputFormats$/^30$'
```

The #1871 overlay simulated a Windows join in `internal/engine/source/cache/layout.go` by replacing slashes with backslashes in `generationPath`. It wrapped the filesystem in `hasGitCopies` to reject backslashes in `ReadDir` with `fs.ErrInvalid`. The passing overlay retained that rejection and used the corrected `generationPath`. To repeat the separate compilation check, run

```fish
set out (mktemp -d)
env CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go test -c -o "$out" ./internal/engine/source/cache ./test/e2e/sourceref
```

### Shared repository and cache checks

The repository graph connects a producer to a consumer in another Kustomization package. It can include nested declarations, an ExternalArtifact, a cross-namespace dependency, a component and a patch. Composed builds predict both snapshots, named `get` checks the Kustomization's source and path, and kind filtering varies independently. The model covers JSON and YAML.

| Family and seeds                            | Contract and fault evidence                                                                                                                                                                                                                                                                                                                  |
| ------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ConfigMapMembership`                       | Fourteen layouts replace eight copies. Both baseline routes vary tenant count, edit target, values and reader placement. Fuzz uses the same identity and value model. Ignoring generated values broke both full builds and both diffs at `1010`.                                                                                             |
| `ComposedRepositories`                      | Nine seeds cross three data edges with committed, dirty and directory comparisons. Five more cover remote chart origins. Entry points include standalone, root Kustomization and FluxInstance. Ignoring Helm values broke seed `1`.                                                                                                          |
| Helm charts                                 | Sources include a local chart, HelmRepository, OCIRepository, GitRepository and ExternalArtifact. Remote cases also check HelmRelease inventory and effective source. Seeds `4` and `7` check producer data and pinned versions against two archives and an index served in memory over HTTPS. Choosing the newest broke both builds at `4`. |
| OCI `10`, `13`                              | Tag and digest selection predict the manifest-derived version suffix. Inverting `--disable-chart-digest-tracking` broke three builds on each seed.                                                                                                                                                                                           |
| Git `16`, `19`                              | Distinct commits, filtered commit and exact chart metadata requests, cold and warm full-history branch reads and cache reuse across replays. Branch-tip ConfigMap data and owner labels are independent of the tag. Resolving the tag to the tip broke both transfer witnesses and version checks at `16`.                                   |
| `GeneratedCLI` and composed cache lifecycle | Four cases cover empty and absent cache, dry run, flag over environment precedence, negative age and missing cache root. Both streams and exit status caught reversed dry-run behavior at `9`.                                                                                                                                               |

### Changed workloads in composed repositories

`TestE2E_ComposedChanges` checks full builds, named inventory and forward JSON diff together. It predicts complete Deployment and ConfigMap changes, enclosing owners for ResourceSet outputs and unchanged unrelated workloads. It excludes edits to provider declarations and Kustomization patch targets following renames. Ordinary inventory checks retain all fourteen compositions.

The fresh `value` control changes one published value with a declared dependency and checkout packages. All 74 seeds passed (0 through 65, 70, 71, 72, 78, 16390740446048199247, 6018027440687170962, 12128749746850680178 and 18446744073709551615). The counts for committed, directory and dirty Git comparisons were 9/7/10 for substitution, 8/8/9 for Helm and 8/7/8 for ResourceSets. An isolated change withholding ConfigMaps from `diff.prepared.changes` failed all six controls at 0, 1, 2, 14, 28 and 35. The tests reported the missing old and new objects.

Pinned runs also exercise the seed's original edit. The same 28 seeds ran for each row below (1, 2, 7, 8, 9, 14, 15, 21, 22, 23, 28, 29, 35, 38, 42, 43, 44, 50, 51, 56, 57, 58, 63, 64, 65, 70, 71 and 72). Counts show passing cases before the selection repairs.

| Probe                                                 | Substitution | Helm | ResourceSet |
| ----------------------------------------------------- | ------------ | ---- | ----------- |
| `inferred` uses the original dependency graph         | 8/8          | 5/8  | 6/12        |
| `declared` adds an explicit dependency                | 8/8          | 5/8  | 7/12        |
| `checkout` also reads both packages directly from Git | 8/8          | 8/8  | 10/12       |

Before the fixes, the first two probes missed chart output at 1, 22 and 70 and ResourceSet output at 2, 8, 23, 44 and 65. With checkout packages, 8 and 23 instead reported an unchanged ResourceSet and both its sibling ConfigMaps as added or removed. Full builds retained those objects. Selection now requests the declaration parent for a late reader and checks generated package contents for consumers of changed inputs. Each of those eight seeds and 92 passed all four comparisons under the race detector. These focused results cover the failures above, not the entire 28-seed table.

```fish
for seed in 1 2 8 22 23 44 65 70 92
    env FLATE_TEST_SEED=$seed go test -race -count=1 ./test/e2e/generated -run '^TestE2E_ComposedChanges$'
end
```

### Helm release selection and identity

`TestE2E_ReleaseIdentity` covers `seed-identity` and its three CLI checks. A fresh seed now spans 57 controls varying package depth and order, patch placement and cache order. Predictions cover chart values, owner labels, lookup, renamed siblings, copied artifacts and membership on both sides. Debug checks count package visits and forbid an extra FIFO render. In the original 50-control trial, seeds 0–199 passed. Disabling FIFO detection failed only seed 43 among seven ordering controls. Replay with
`env FLATE_TEST_SEED=43 go test -race -count=1 ./test/e2e/scope -run '^TestE2E_ReleaseIdentity$/^43$'`.

`ReleaseScope` checks inferred and explicit names, changed namespaces and both diff directions. Seeds `0`, `1` mix direct and path-pattern releases. Seeds `2`, `3` put two owners under a Git-backed parent and compare full builds with changed-only declarations and workloads.

| Issue                                                         | Reproduction                                                                                                                                                                                | Historical result                                                                                                                   |
| ------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| [#1752](https://github.com/home-operations/flate/issues/1752) | Composed `22` uses one ExternalArtifact for the release and another for a chart below a top-level directory. With digest tracking disabled the model can predict the version independently. | Both snapshots missed Chart.yaml on `f781c135`. Both matched version, payload and labels on `09a9ce51`.                             |
| [#1771](https://github.com/home-operations/flate/issues/1771) | `ReleaseScope` `0` and composed `22` checked listing and testing. Named builds already passed.                                                                                              | From `5ecf553d` to `3c6699ab` the first case went from the direct release alone to both releases. The second went from zero to one. |

```fish
go test -race -count=1 ./test/e2e/generated -run '^TestE2E_(ComposedRepositories|ReleaseScope)$'
```

Changed-only `build hr` previously dropped the ConfigMap in the edited release's target namespace for the two artifact layouts. The reader now checks the generated package for eligible releases. The same case compares `build all` and `build hr` with the ConfigMap filter. All four controls and seed 4 passed under the race detector.

```fish
env FLATE_TEST_SEED=4 go test -race -count=1 ./test/e2e/generated -run '^TestE2E_ReleaseScope$'
```

### Explicit namespace on an emitted generator

A component emits an ArtifactGenerator with an edited copy source. Setting its namespace explicitly to the parent's target namespace preserved full builds and diffs but lost the reader's ConfigMap in changed-only directory and committed builds. Head-only comparison now obtains the previous source when its producer still owes materialization. Without that change, explicit seed 8 failed while inherited seed 5 passed. Both now pass under the race detector, as do all other copy layouts.

```fish
for seed in 5 8
    env FLATE_TEST_SEED=$seed go test -race -count=1 ./test/e2e/sourceref -run '^TestE2E_ArtifactHistory$'
end
```

### Self-managed entry traversal

Two colocated Kustomizations share a local GitRepository. One applies their directory. The other owns a ConfigMap in a sibling package (`10`) or one level deeper (`1`, `13`). The sibling control checks both owners, labels and payload. The overlapping layout applies the enclosing checkout and still expects its ConfigMap.

In a pre-fix replay of issue #1865, six distinct occurrences produced 1,368 completed routes in 4,096 visits. Equal source material had separate Go pointers. Discovery now keys routes by material identity and keeps distinct mutable filesystems and revisions separate. For nested anchors on the same source, it renders the containing target and preserves the cluster ID. The regular fuzz corpus includes sibling and overlapping layouts. Run `go test -race -count=1 ./test/e2e/generated -run '^FuzzSelfManagedEntry$'`.

### Source filtering and bootstrap credentials

| Suite                     | Seeds and checks                                                                                                                                                                                                                                            | Mutation or independent evidence                                                                                                          |
| ------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| `TestE2E_SourceFilter`    | `0–2` check Git tag ignore exceptions at root and below it, then whole-package exclusion. `3` checks an OCI bootstrap with two working-tree ConfigMaps.                                                                                                     | Altering ignore rules broke all four.                                                                                                     |
| `TestE2E_SourceAuthority` | `0` compares builds and diffs across missing authentication and verification references. `1–3` cover duplicate aliases, unavailable ref and skipped submodule.                                                                                              | Omitting a warning broke each of `1–3`.                                                                                                   |
| `TestE2E_SourceEntry`     | `0–1` compare named and full builds with explicit and omitted paths, nested owner and substitution. `2–3` put a local chart beside missing OCIRepository or HelmRepository in both directory orders. `4` resolves a Bucket locally across an interval edit. | Check blocked releases, suppressed diffs and ConfigMap on both sides. Discovery separately checks parent, source path and file ownership. |

### Remote Git and OCI discovery

Source suites draw consecutive seeds over each layout. Pin one with `FLATE_TEST_SEED`. For example, `env FLATE_TEST_SEED=43 go test -race -count=1 ./test/e2e/sourceref -run '^TestE2E_CheckoutPin$/^43$'` replays a tag at HEAD with a dirty checkout.

| Suite                                                                                                         | Inputs and checks                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| ------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `TestE2E_SparseEntry`                                                                                         | Add or remove a Kustomization on a second remote branch. Full and changed-only output must identify exactly its ConfigMap. Replace Git with a sparse peer on replay and check filtered and exact-blob requests. The reference cache requires fresh snapshots.                                                                                                                                                                                                                |
| `TestE2E_RemoteInputs`                                                                                        | `0` selected branch, `1` two linked bases and local edit, `2–6` omitted link as control, child or generator input, `7` alternate control and generator origin, `8` supplied GitRepository and second repository missing from transport. Private tests count loads and compare cached revision and contents with a local commit.                                                                                                                                              |
| `TestE2E_RegistryEntry` (#1583)                                                                               | Neighboring clusters with local, rejected, same-path, absent and shared identities (`0–4`), OCI archives (`5–6`), unchanged, added or removed remote references (`7–9`), warm missing tag (`10`), cold resets on both replays because persisted failures omit URLs (`11`), and suppression in both directions after switching to Git (`12`). Reversing the diff, admitting the neighbor, dropping origin or naming the wrong input each failed.                              |
| `TestE2E_HeldSource`, `TestE2E_HeldPair`                                                                      | A late source supersedes a malformed checkout. Independent readers still report their failures.                                                                                                                                                                                                                                                                                                                                                                              |
| `TestE2E_MachineSource`, `TestE2E_SyncSkip`                                                                   | Synthetic Docker, Helm and cloud settings, anonymous and malformed inputs, absent certificate or proxy material. A chart-installed sync source must leave four passing entries, a skipped reader and the exact unreadable Secret warning.                                                                                                                                                                                                                                    |
| `TestE2E_CheckoutPin`, `TestE2E_DelayedPin`, `TestE2E_InheritedPin`, `TestE2E_PinnedChild`, `TestE2E_RootPin` | Tag, range, commit and unbound checkouts, skipped submodules, publisher order, inherited namespaces, reader replacement/deletion and child discovery. Root pins compare entry and repository scope in both directions for self-managed tag changes and objects outside the tag.                                                                                                                                                                                              |
| `TestE2E_PinInputs`                                                                                           | Equal tags across stores with equal or different specs (`0–1`), outside patch against directory and HEAD (`2`), reader edits, local removal, intermediate ConfigMap and generated inputs (`3–7`), Secret environment or ConfigMap files (`8–9`). Independent siblings stay unchanged.                                                                                                                                                                                        |
| `TestE2E_GitInclude`                                                                                          | Local and upstream histories with component and separate reader. Check filtered and exact blob reads at two commits (`0`), include add/remove/move/order/pin/nesting (`1–6`), ignored and unrelated inputs, mutable history, missing historical declaration, supplied entry and collision (`7–12`), ciphertext changes and missing Secret policy (`13–14`). Private checks cover accepted reads, shallow bases, admission before pruning, ownership and unchanged checkouts. |
| `TestE2E_ArtifactHistory`                                                                                     | Copied package, full tree, destination rename, unrelated change (`0–3`), reader, component generator, static consumer or tag edit (`4–7`), explicit generator namespace (`8`). Compare full and changed builds, named Kustomizations, both directory and commit directions, cache reuse and unaffected work. `CheckoutPin` checks the exact commit.                                                                                                                          |
| `TestE2E_ChartReads`, `TestE2E_ChartArchive`                                                                  | Entry or mounted ResourceSet and artifact-backed charts with edited values, templates, libraries, settings or neighbors. Check complete output, both sides' Helm attempts and cache counts, zero work for unread neighbors, archive layout, version fingerprint and distinct chart/Kustomize errors.                                                                                                                                                                         |
| `TestE2E_ChartDependencies`, `TestE2E_HelmChildren`                                                           | Sibling and vendored dependencies, missing or escaping paths, symlinks, literal or templated paths, static and owned releases, emitted prerequisites, unchanged test status and desired values in readiness expressions.                                                                                                                                                                                                                                                     |
| `TestE2E_ArtifactReads`                                                                                       | Edits through copied packages, shared charts, components, implicit entries and ResourceSet children. Check exact changes, all consumers per side, acquisition, evaluation and cache work.                                                                                                                                                                                                                                                                                    |
| `TestE2E_EntryReads`                                                                                          | Remove a substituted import or install FluxInstance through Helm values. Check both sync names, shared component scope and idle siblings. Duplicate Namespace declarations require five Kustomize builds across both snapshots and at most one installer render. Seeds `7–8` use a Secret producer, `9–10` a shared cross-namespace dependency and patched Namespace. Dropping image deltas broke both directions at `8` and `10`. Interval controls passed.                 |

### Private render work

`go test -race -count=1 ./test/reach` compares independent full renders with two cold changed-only runs across eight typed repositories. Both snapshots share the local TLS chart service for OCI. Lifetime checks require collected weak references and bounded retained heap.

| Edit                          | Admitted owners and measured work                                                                                                              |
| ----------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| Global                        | 130 owners, 62 packages per side, 63 joint templates for 56 successful releases. Seven consumers change and four missing-Secret releases fail. |
| CRD                           | 187 owners and two packages.                                                                                                                   |
| Interval or timeout           | 82 owners, ten packages per side and ten joint templates. Inactive siblings hold workloads. The scale test activates empty siblings.           |
| Component                     | Eight or seventeen owners.                                                                                                                     |
| Generator file edit or rename | One package per side and one shared template.                                                                                                  |

Moving one base Kustomize attribution from `workload/app-000` to `unrelated/app-000` preserved totals but broke owner checks even when both identities were admitted (CRD). Unrelated OCI and global controls passed.

### Source and release fault checks

Each `go test -overlay` changed one production file. The same inputs and expectations passed unmodified. Names omit `TestE2E_`.

| Mutation                                                                 | Suite and seed                                                                                         | Rejected behavior                                                     |
| ------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------- |
| `localResolver.resolve` uses working tree for pinned Git                 | `CheckoutPin`, `DelayedPin`, `InheritedPin`, `PinnedChild`, `RootPin`, `PinInputs` 0                   | Dirty files or missing children replaced tagged output                |
| `resolveRefHash` uses default branch                                     | `SparseEntry` 0, 1 and `RemoteInputs` 0, 8                                                             | Wrong output including supplied GitRepository                         |
| `sourceignore.Matcher.Match` always false                                | `SourceFilter` 0, 2, 3                                                                                 | Ignored Git/OCI files admitted                                        |
| Suppress bootstrap alias warnings                                        | `SourceAuthority`, `HeldPair` 1 and `HeldSource` 3, 4                                                  | Missing alias diagnostic                                              |
| OCI `pickLayer` rejects single layers                                    | `MachineSource`, `RegistryRelease` 0, 1 and `RegistryEntry` 5, 6                                       | Synthetic acquisitions failed                                         |
| Bypass `entrySourceObject` withholding                                   | `RegistryRelease` 3                                                                                    | Both sides parsed literal substitution, losing emitted registry error |
| Omit `values.Result.inputWarning` per key                                | `SyncSkip`, `RegistryRelease` 3                                                                        | Unreadable Secret diagnostic missing                                  |
| Skip `generatorPublication.generatedDocument` owner labels               | `ArtifactCopies`, `ArtifactNamespace`, `ArtifactPaths`, `ArtifactProvider` 0                           | Incorrect artifact labels                                             |
| Skip `base.PrepareDocuments` in `parseRendered`                          | `HelmDocuments`, `HelmValues`, `ChartInputs`, `ReleaseHistory`, `RegistryRelease`, `ReleaseIdentity` 0 | Incorrect Helm documents                                              |
| Omit `newCacheGCCmd` dry-run prefix                                      | `GeneratedCLI` 3                                                                                       | Cache summary bytes changed                                           |
| Reverse `source.execution.compose` includes or use source as destination | `GitInclude` 4 and 3                                                                                   | Wrong winner at shared path, renamed input unreadable                 |
| Copy recursively to original path                                        | `ArtifactHistory` 2                                                                                    | Renamed package failed, same-path 0 passed                            |
| Ignore generator files and environment references                        | `PinInputs` 8, 9                                                                                       | Reader and diff missing                                               |
| Discard expanded `valuesFrom`                                            | `GeneratedArtifactValues` 1, 2, 3, 12, 18, 50                                                          | Full builds lost predicted value                                      |
| Skip missing dependency capture in `chartinput.Describe`                 | `ChartDependencies` 0 and `ChartReads` 0, 7                                                            | Sibling app and library reads failed. Vendored 1, 12 passed           |
| Keep untracked `helm.revisionChartVersion`                               | `ChartArchive` 0 and `ChartReads` 11, 13                                                               | Fingerprint suffix missing. Git control 0 passed                      |
| Skip final ArtifactGenerator path match                                  | `ArtifactReads` 0, 1, 2 and `EntryReads` 6                                                             | Application artifact unavailable                                      |
| Ignore native Kustomize components                                       | `ArtifactReads` 7 and `EntryReads` 1, 2                                                                | Diff lost component. Unread controls 8, 3 passed                      |
| Ignore native resource imports                                           | `ArtifactReads` 4, 5 and `EntryReads` 0                                                                | Shared diff, source work or removals changed. Outside-copy 6 passed   |
| Ignore Flux components or ResourceSet children                           | `ArtifactReads` 3 or 9, 10 respectively                                                                | Edited ConfigMap missing                                              |
| Always derive sync name from namespace                                   | `EntryReads` 5                                                                                         | Wrong sync identity. Default 4 passed                                 |
| Omit unavailable substitution warning                                    | `EntryReads` 0                                                                                         | Missing import diagnostic lost                                        |

### Artifact publication

| Suite                       | Seeds and assertions                                                                                                                                                                                                                                                                             |
| --------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `TestE2E_ArtifactCopies`    | ConfigMaps in a directory, merge patch and gzip archive. `0–1` cover direct declaration and package patch changing input and UID. `2` preserves sibling outputs after the last fails. `3–4` keep the other package when a generator input is absent or outside the tree.                         |
| `TestE2E_ArtifactNamespace` | Managed namespaces, pruning on and off, label rejection and service accounts. At `4` a direct Git reader survives producer rejection and reports the unrelated failure.                                                                                                                          |
| `TestE2E_ArtifactPaths`     | `0–1` vary tenants and reverse an `inputsFrom` edit. Check captured labels, shared component, optional copies, every export and exact diff. `2` needs a missing base. `3` converges when Helm emits a FluxInstance applying the generator's own package and component.                           |
| `TestE2E_ArtifactProvider`  | `0` changes an export matched by captured and common labels. Check ExternalArtifact, ResourceSet ConfigMap, child Kustomization, substituted ConfigMap and diff parents. `1–2` toggle a namespace label while two generators still match another namespace. Compare full and changed-only bytes. |

Changing expected inputs, labels, retained keys or payloads, or making a required copy optional, broke all twelve controls across the first three suites. Freezing an export or changing only its selector broke the provider checks.

### Repeated reconciliation when a chart writes its own input

Seed `9` publishes a HelmRelease and a sibling `valuesFrom` ConfigMap. When the chart emitted a competing ConfigMap with the same identity, the release subscribed to its own publication even though the Kustomization supplied the visible input. A pre-fix observer counted 32 release dispatches. The distinct-input control completed.

The store now tracks the winning object for this read. Changing the release's losing contribution preserves the read and replacing the winner invalidates it. Restoring the prior capture code failed the first check in `TestProductions_CompetingReader`. The regular corpus checks both identities, the rendered values and the competing-producer warning. Run `go test -race -count=1 ./test/e2e/helm -run '^FuzzValueInputs$'`.

### Helm documents and values

| Suite                     | Seed coverage and independent checks                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| ------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `TestE2E_HelmDocuments`   | `0–2` bidirectional list membership, malformed items and Secret filtering. `3–5` post-render patch, panic recovery and helper output (sorted keys, clock, duration, hash shape, user prefix and distinct calls). Private tests repeat renders and measure cost. `6–9` duplicate keys, invalid typed children on cold and warm caches, truncated CRD and an unrelated failure beside a selected release.                                                                                                                                             |
| `TestE2E_HelmValues`      | `0` healthy sibling and ordered schema errors in build, test, committed and dirty diff. `1` indexed `targetPath`, `2` unused versus opaque input, `3` substituted prerequisite, `4` missing parent Secret, required chart values and suppression on each side.                                                                                                                                                                                                                                                                                      |
| `TestE2E_ChartInputs`     | Inline Git chart and explicit cross-namespace HelmChart. `0–7` edit, add or remove source-relative values including a required file. Check changed ownership and idle sibling. `8–13` repeat reads inside and outside the chart. `14` removes the last owner during a two-way chart edit.                                                                                                                                                                                                                                                           |
| `TestE2E_ReleaseHistory`  | `0` (#1539) parent imports child through a sibling file. Test, build and diff cold and primed caches. `1`, `3` switch emitted release between Git repositories in dirty and committed edits. Check both scoped versions, stale tag and working release on the new side.                                                                                                                                                                                                                                                                             |
| `TestE2E_RegistryRelease` | `0–1` anonymous inline OCI tag and digest, equal-length binary values with distinct hashes in both Git modes. `2` unresolved bootstrap revision, healthy sibling and both owners. `3` (#1774) emitted OCIRepository tag under common metadata, namespace transform and URL substitution. Only that parented change appears. Both snapshots keep the unreadable Secret warning, emitted registry error and available local GitRepository. `6–10` check suspended release version precedence across tag, range, digest, inline and explicit versions. |
| `GenerateLocalChart`      | Complete builds and diff bytes for root chart, packaged subchart, template edits, defaults, ignore rules and unchanged controls. After deletion, changed-only build, inventory and test must reject the invalid survivor against both a directory and a commit. Private tests verify selected work and cache reuse.                                                                                                                                                                                                                                 |

Changing predicted warnings, patched output, helper values, document numbers, schema errors, target values, dependency changes, suppression totals, file values, revision, digest or owner removal broke the corresponding checks. Local chart seeds 0–129 passed. Omitting Helm's ignore file broke only `6–9` of the 15 mandatory cases.

```fish
go test -race -count=1 ./test/e2e/helm ./internal/engine/orchestrator -run '^Test(E2E_LocalChart|RenderTrees_(ScopeInputCorpus|CacheReuse))$'
```

### Unchanged images after a provider interval edit

Three Kustomizations arrange releases using one chart image. The last patches its release's chart reference and reads settings from the middle release. Only a reconcile interval changes. The control edits the middle HelmRelease, `owner-interval` its Kustomization. With the same chart, templates and tag, `get images` must list the image and `diff images --base HEAD` return `[]`. `FuzzRegistryRelease` varies the seed and target.

Before the fix, the owner edit intermittently reported an added image at 49 and 82. In a failing replay, one side treated a provisional OCIRepository as the effective package declaration. That marked the source and its three unchanged releases as changed on that side. Initial comparison now uses the prepared declaration when the provisional object lacks authority. `TestAdmission_ComparePreparedPackageDeclaration` failed deterministically before the fix and now passes, including its incoming-declaration control. Both interval edits passed at 49 and 82 under the race detector. `TestRun_DiffImages_OwnedOCIRepository` separately checks request count.

```fish
for seed in 49 82
    env FLATE_TEST_SEED=$seed go test -race -count=1 ./test/e2e/helm -run '^TestE2E_RegistryRelease$'
end
```

### CLI options, parser errors and inventory

`TestE2E_GeneratedCLI` samples 22 consecutive layouts for `cli-flags` using generated owners, producers and selectors. Each run rejects retired flags on all four groups and all 13 malformed environment bindings. Independent pflag types determine exact option errors, including the CLI prefix, empty stdout and exit 1. Retired environment names are ignored and both profiling variables stay active.

| Surface               | Evidence                                                                                                                                                                                                                                                                                                                                                            |
| --------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Parsing and help      | Exercise missing names and namespaces, output formats, help routes and Helm Kubernetes version/API visibility via flags and environment. Compare heading, hidden bindings and full usage bytes using Cobra's default formatter. `TestNew_CommandInventory` and `TestNew_FlagInventory` check registrations, aliases, descriptions, defaults and environment labels. |
| Faults                | Seed `0` caught an accepted removed flag, missing option prefix and changed “Available Commands”. Seed `11` caught omission of `info`. At `12` an extra help heading failed at byte 0 and an inherited `build hr --help` usage line at byte 21 despite passing inventories. Seed `12` and all 22 fresh layouts passed under race.                                   |
| `TestE2E_CLIBindings` | Six seeds cross flag, environment and override with repeated ConfigMaps and Secrets. Check winning values, removed keys, filtered Deployment fields, commit and directory comparisons, restricted local Git, immutable inputs and omitted, root and nested inventory paths. Replacing `./` with `.` broke `0`. Disabling annotation stripping broke `1`.            |

`FuzzCLIProperties` varies both families. Replay `env FLATE_TEST_SEED=12 go test -race -count=1 ./test/e2e/output -run '^TestE2E_GeneratedCLI$/^12$'`.

### Command and diff presentation

`TestE2E_OutputFormats` uses 42 layouts for `output-formats` and the CLI style checks. The first 30 cover eight diff formats for Kustomizations, HelmReleases and combined inventory, package addition both ways, suspension and a missing path. Shared checks include images, flag precedence, group defaults, lists, bare commands and aliases, changed-only results, healthy siblings, partial failures, both exits and suppression counts. `FuzzCLIProperties` operation 11 varies them.

| Contract                       | Evidence                                                                                                                                                                                                                                                                                                                                                             |
| ------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Exact streams and status twice | Typed documents, upstream dyff and difflib. For HTML the reviewed `internal/engine/diff/templates/diff.html.tmpl` supplies static markup, CSS and JavaScript. Predict all dynamic fields, use Chroma for both stylesheets and escaped tokens, verify cell markup independently and compare complete bytes. Static-only asset edits are unpinned.                     |
| Presentation                   | Seeds 0–89 passed. An extra left-cell space and a missing word marker each broke `10`, missing escaping broke `9` and disabling forced color broke `1`.                                                                                                                                                                                                              |
| HTML ordering                  | All 42 v3 layouts passed under race. The full-byte check shares a template with the CLI, so both accepted swapped columns at `10` and a missing producer move at `35`. Independent section, attribution and cell-order checks rejected both altered templates and passed both originals.                                                                             |
| Producer moves `35–41`         | All formats (#1231), edits, either conflict winner, partial failure, separate clusters and five kinds moving from nested ResourceSet to Kustomization. CLI extension kinds vary. SDK expects Certificate, HTTPRoute, ListenerSet, OCIRepository and HelmRelease. All 70 samples passed. Omitting the JSON producer change broke `36` against both directory and Git. |

Replay `env FLATE_TEST_SEED=10 go test -race -count=1 ./test/e2e/output -run '^TestE2E_OutputFormats$/^10$'`.

### Dependency failures and surviving declarations

`TestE2E_DependencyReport` adds or removes two ConfigMaps from a self-managed entry. Check both substituted keys on the healthy reader, failed and blocked counts, complete surviving build and two-way Git diff. With a blocked HelmRepository parent, nested and independent Kustomizations still emit two changed releases. Check both changes and all three suppressed owners with their chains. The generated chart version supplies both index and archives.

Run `go test -race -count=1 ./test/e2e/output -run '^TestE2E_DependencyReport$'`. Seeds 0–38 passed. Incrementing suppression totals broke all three roles at 2420623300634349008–2420623300634349010. `FuzzCLIProperties` operation 12 explores the same edges.

### Selection, cache state and Git history

`GenerateSelection` predicts ConfigMaps and producer labels in distinct namespaces. Seed `0` changes an annotation while retaining UID and data. Seed `1` resolves identical tags to different values in two stores with identical checkouts. Check both endpoints across unscoped, namespace and named diffs. One named diff and two named listings reuse the unscoped cache. Both seeds passed. Dropping annotations broke `0`, resolving tags to tip broke both builds and diffs at `1`.

```fish
go test -race -count=1 ./test/e2e/scope -run '^TestE2E_Selection$'
```

`TestE2E_Selection` partitions three FluxInstance roots with one Kustomization identity, distinct directories and substitutions. It checks the complete root table, paths, grouped builds, removal of two siblings and movement of all sync roots. In native packages, changing one file and removing a cluster leaves the unaffected cluster visible in both directions. All 40 samples across five layouts passed. Replacing the selected cluster with `.` failed at byte 11.

A FluxInstance generates a one-minute GitRepository beside an explicit one with matching identity, URL and ref. When their intervals also matched, the store retained the equal declaration and discovery continued to compare against a separate pointer. A pre-fix observer counted 32 source constructions before dispatch. Construction now binds to the store's retained declaration. Both the one-minute and ten-minute cases pass the same named inventory and output checks.

```fish
env FLATE_TEST_SEED=15 go test -race -count=1 ./test/e2e/scope -run '^TestE2E_Selection$/^(15|same-interval)$'
```

`GenerateHistorySelection` covers ten in-tree cache variants, baseline and committed membership pairs, projected inventory, both suspension directions and exact suppression reasons.

| Seeds            | History and expected scope                                                                                                                                                                                                                                                                                                                         |
| ---------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `1`, `7`         | HEAD and commit baselines. Repeat `7` cold, warm externally and with both relative and absolute in-tree caches.                                                                                                                                                                                                                                    |
| `12`, `13`, `19` | Removing Git metadata requires full rejection and empty stdout. The other two omit the entry builder.                                                                                                                                                                                                                                              |
| `14`, `15`       | Filtered fork checkout with self-applying entry. Named build and test precede commit, HEAD and automatic comparisons with external Git/OCI consumers on both sides. At `15` an unclaimed sibling beside a chart-emitted Kustomization gives empty diffs with two cold caches.                                                                      |
| `16–18`          | Remove/restore an app under a Helm-installed FluxInstance with unchanged sibling and prefixed prerequisite. JSON includes Kustomization, HelmRelease, suspended OCIRepository, ConfigMap, parents and payloads. At `18` remove from root against HEAD's parent with explicit GitRepository, check two conflicts on both snapshots and reuse cache. |
| `20`             | Direct named build with short flags, inline cache directory and invalid log level rejected before persistence setup.                                                                                                                                                                                                                               |

#### Root selection after removing one resource from a package

Seed `18` removes one child Kustomization from the parent's `resources` list, retaining its sibling. The changed-only root diff disagreed with independent full builds at both 2 and 8 workers. The disputed ConfigMap in recipe version 3 is `team-23vcg4r6x27o1/a9fn-00`.

| Seed 18 subtest      | Additional deletion                                          | Expected and verified removals |           Before fix |
| -------------------- | ------------------------------------------------------------ | -----------------------------: | -------------------: |
| `18`                 | Child declaration and payload directory                      |                              4 |                    4 |
| `delete-payload`     | Only the file containing the release and suspended source    |                              4 |                    4 |
| `recipe-only`        | None                                                         |                              4 | 3, missing ConfigMap |
| `delete-declaration` | Only the child declaration, leaving the release as an orphan |                              3 |   4, extra ConfigMap |

With only the recipe edit, admission read the inactive release and rendered the ConfigMap on both sides. With its owner deleted, the unchanged release instead became an orphan. The reader walk stopped before it reached the removed owner, skipping the orphan. Admission now respects inactive packages and the comparison follows the parent when the same source-qualified declaration becomes unowned. Omitting either fix reproduced only its corresponding failure.

All four cases passed under race for seeds `18`, `43`, `68` and `93`. Replay one by appending `/^recipe-only$` inside the selector. `FuzzCLIProperties` includes all four cleanup choices.

```fish
env FLATE_TEST_SEED=18 go test -race -count=1 -timeout=45s ./test/e2e/scope -run '^TestE2E_HistorySelection$'
```

Replacing a pinned base with HEAD failed committed delete and rename cases `4`, `5`, `10` and `11`. Each selects a namespaced owner beside a namesake and two untracked files.

```fish
go test -race -count=1 ./test/e2e/scope -run '^TestE2E_HistorySelection$'
```

`GenerateInputScope` compares additions and removals both ways. Directory and commit routes check complete changed builds and unified diffs for loose optional inputs. Other layouts include projected siblings with an unaffected reader in another namespace, tagged suppliers and required documents removed directly or through `.krmignore`. Check failure and suppression with and without a named target. Seeds 0–79 passed. Skipping optional references broke exactly 0, 1, 2, 5, 6 and 7 among ten controls.

```fish
go test -race -count=1 ./test/e2e/scope -run '^TestE2E_InputScope$'
```

### Clustered inventories

`TestE2E_Selection` `17–24` covered mixed Kustomizations and releases, image lists, every get alias, empty namespaces, suspended and absent kinds across 48 samples. Substituting the release namespace for its target broke JSON. `TestCollectSelected_ChangedOnly` checks post-render namespace selection on a wide head-only render. Editing one release interval includes only that cluster's release. Editing its sibling alone includes neither release.

Seed `21` edits a sibling ConfigMap and removes an unrelated Kustomization. Full inventory lists both releases in their declaration namespace and neither in the installation target. For `unchanged-release`, the release's own output decision was false. Previously the selected parent nevertheless put one release in `get all`, while `get hr` and `get all -n` showed zero. Changed-only inventory now uses the child's decision. All three commands omit the unchanged release and include it when the control adds a trailing blank line to its declaration.

```fish
env FLATE_TEST_SEED=21 go test -race -count=1 ./test/e2e/scope -run '^TestE2E_Selection$/^21$'
env FLATE_TEST_SEED=21 go test -race -count=1 ./test/e2e/scope -run '^TestE2E_Selection$/^unchanged-release$'
```

| Selection seeds  | Contract and evidence                                                                                                                                                                                                                                                            |
| ---------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `12–13`, `25–36` | Three roots, one-sided changes, report formats, names, partial failures, shared, private and supplied inputs. A blocked cluster requires suppression and independent proof of the withheld object. A missing cluster differs. Dropping the removal marker broke `35` at byte 47. |
| `37–45`          | Classic and FluxInstance roots, components, substitutions, two roots under one parent and shared apps at distinct Git refs. All 90 samples passed. Replacing a cluster identity with `.` broke `43`.                                                                             |
| `46–49`          | Different filters on one checkout, chart-installed sync roots, two-way builder switch and overlapping declarations. Merging roots broke all four. Suppressing conflict details broke `49`.                                                                                       |
| `50–54`          | Named, namespace, label, missing and blocked selections. Dropping the selector broke `54`.                                                                                                                                                                                       |
| `55–59`          | Direct and descendant dependencies, missing parent input and healthy substitution beside a failed sibling. Changing the required-owner diagnostic broke `57`.                                                                                                                    |
| `60–61`          | Same-name foreign objects and broken peers surround one selected Helm chart. Switching the reference changes the expected failure, blocked rows and suppression. Both states passed 28 race samples. Changing the blocked-owner diagnostic broke `61`.                           |

### Kustomize inputs

| Family                         | Seeds and checks                                                                                                                                                                                                                                                                                                             | Fault evidence                                                                                                                                                            |
| ------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `TestE2E_InputCoverage` `3–7`  | Edit a shared component or local resource under two namespaces. Contrast consumed variable, unused key and interval edit. Fifty samples passed.                                                                                                                                                                              | Omitting component discovery lost both namespace changes at `3`. Dropping a supplied value broke the full build at `5`.                                                   |
| `TestE2E_InputCoverage` `8–11` | Edit files behind ConfigMap and Secret generators in separate checkouts and commits. Use Kustomize hashes to predict rewritten HelmRelease references and chart output. Separate post-build substitution from a hash-like name. With persistence, require warm reuse on both sides. Forty samples passed.                    | Disabling generated-name pairing lost three original identities on both routes at `11`.                                                                                   |
| `GenerateKustomizeInputs`      | Eleven roots. At `3`, `30`, `0`, `15`, change an unrelated file then an external resource at varying depths or beside a sibling. Compare commit and directory routes. `27` edits the referenced patch. `4`, `13`, `1` add, remove or leave a dangling patch. `2`, `8`, `5` change standalone suffix, patch or excluded file. | Complete JSON builds, difflib unified diffs and exact diagnostics caught omitted `yieldPatches` at `1`, `8` and `27`, including an erroneous success for a missing patch. |

```fish
go test -race -count=1 ./test/e2e/scope -run '^TestE2E_KustomizeInputs$'
```

### Entry packages

| `TestE2E_EntryReads` seeds | Expected output and work                                                                                                                                                                                                                                                                                                                |
| -------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `11–12`                    | Helm emits a Kustomization or FluxInstance. Two builds and two workload diffs exclude an unapplied sibling. Compare two warm and two isolated interval diffs. Only moving the app exposes the alternate ConfigMap. An absent sync path broke `12`. `TestRenderTrees_ExplicitEntryIntervalSelection` checks admission and render counts. |
| `13–14`                    | A chart patches its own values through the sync root. Two builds agree, two changes converge, repeating a key fails and retains the last ConfigMap. Omitting FluxInstance restores the original. Rejecting a third distinct key broke convergence. `14` checks parent patch, namespace and substitutions in child path and workload.    |
| `15–18` (#1712, #1806)     | Detached checkout and sync path agree on installer and workload. When both apply the directory expect one warning per shared declaration. Vary interval, omitted self-declaration and installer outside sync.                                                                                                                           |
| `19` (#1804)               | Editing a shared external Component changes two objects in both wide diffs, one for a named consumer and none for an unrelated workload.                                                                                                                                                                                                |
| `20–23`                    | Generated sync patches override a declared CRD setting. Generator edits, withdrawal and restoration change HelmRelease policy and chart output at repository and app scope. Timeout and interval edits remain visible. Cold and reused descendant builds exclude siblings.                                                              |
| `24–27`                    | Local OCI sync path inline or via ConfigMap. Check remediation bytes in full and named builds. Self-sync replacement (#1770) yields one workload edit under either ignore rule. Retry interval propagates through FluxInstance and sync to both Kustomizations. Installer interval changes only that declaration.                       |

`TestE2E_Selection` `49` separates an active chart from a suspended HelmRelease and OCI source. The generated sync wins three conflicts including a custom resource. The test skips both suspended objects and the diff suppresses the release twice.

`TestE2E_SyncProjection` compares omitted and explicit sync names. The operator defaults both generated declarations to the namespace. With the default a separate patch applies only at repository scope. Descendant output distinguishes included and disconnected generators, excludes a misleading sibling origin and shows two image edits, a generated setting, deletion and addition.

`env FLATE_TEST_SEED=14 go test -race -count=1 ./test/e2e -run '^TestE2E_SyncProjection$'` runs both names. Before the fix the patched custom root waited on a synthetic owner. At `15` the custom descendant omitted its sync Kustomization and reported six conflicts. Exact coordinate reads now recover the FluxInstance. Only a generated entry may acquire the matching full checkout alias before its installer publishes. The explicit source in `ReleaseIdentity` seed `5922159814952666565` stays blocked on its failed owner. Seeds `13–15`, `30–31`, `143` and `303` passed under race, including the unpatched control. Both custom failures are in `FuzzSyncProjection`. A connection to #1862 remains unproven.

`TestE2E_EntryAssembly` `6–7` check namespace replacement with and without a physical parent (#1557), `8` generated substitution, `9` an external ordering prerequisite, `11` an emitted ResourceSet target. The first two-owner model applies a replacement then adds a root. `TestE2E_CheckoutMembership` checks every current object before selecting the owner of a file edit, mode change or dotfile. Unchanged packages publish distinct data.

Version 2 spans `0–13` and `0–17` respectively. The last assembly layout and last three checkout layouts use 4–7 owners and a seed-selected target. Fresh race runs and seeds `0`, `195`, `321`, `447` passed in both suites. Removing the last document from multi-object builds broke all eight probes. Seed `0` uses two owners. At `321`, editing `app-00` among five caught an omitted unchanged `app-02`.

`env FLATE_TEST_SEED=321 go test -race -count=1 -p=1 ./test/e2e ./test/e2e/sourceref -run '^TestE2E_(EntryAssembly|CheckoutMembership)$/^321$'`

A comment-only edit under an unchanged timeout patch should leave both packages idle even though full builds report a missing variable. Renaming the GitRepository and its references at the same URL used to make changed-only retry the failing package on both sides. Pending emissions lacked the source used to key the comparison. Admission now uses the matching indexed parent's source. Both declaration layouts pass with exit 0, empty diff and neither package attempted.

`env FLATE_TEST_SEED=10 go test -race -count=1 ./test/e2e -run '^TestE2E_EntryAssembly$'` runs the default control and the `alias` subtest. Use seed `12` to separate the files. Both aliases are in `FuzzEntryAssembly`. Seeds `10`, `12`, `26` and `192` passed under race.

`GenerateEntryPackages` covers 152 layouts. Its initial 56 passed seeds 0–559 and a fresh race run. Neighboring and layered owners vary working directory, missing inputs, prerequisites and collisions in explicit and discovered packages. Check three collision paths, changed-only output and three withheld healthy objects if either Git revision fails. Omitting attribution broke exactly three collision layouts.

Membership varies disabled and suspended children, competing owners, nesting, namespaces, images, charts and owner transitions. Exact documents on each side and JSON producer changes caught removal of that change in all three single-owner transitions. The last two commands replay rename and activation.

```fish
env FLATE_TEST_SEED=9 go test -race -count=1 ./test/e2e -run '^TestE2E_EntryPackages$/^9$'
env FLATE_TEST_SEED=27 go test -race -count=1 ./test/e2e -run '^TestE2E_EntryPackages$/^27$'
env FLATE_TEST_SEED=55 go test -race -count=1 ./test/e2e -run '^TestE2E_EntryPackages$/^55$'
```

| Additional entry seeds | Contract and evidence                                                                                                                                                                                                                                                                                                                                                                                                              |
| ---------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `56–60`                | Generated names, paths and contents model tyzbit/fleet-infra's underscore directory and static roots, JJGadgets/Biohazard's namespace labels, jfroy/flatops' external input and bjw-s-labs/home-ops' shared Component. The 61-layout model passed seeds 0–121 and fresh race.                                                                                                                                                      |
| `61–96`                | Failing and suspended owners, generated inputs, parent and child projection, runtime namespaces, chart cache failures, orphaned declarations and missing children.                                                                                                                                                                                                                                                                 |
| `97–106`               | Thirteen scope-selection roots. `97–100` missing resources or charts, identical roots and failing ResourceSet beside a failed Kustomization. `101–102` encrypted usernames/passwords under strict and permissive policies. `103–104` supply or allow one input among two failed releases across named, namespace and full scope. `105–106` overlapping owners and an external path beside a local workload. All ten cycles passed. |

Replay with `env FLATE_TEST_SEED=103 go test -race -count=1 ./test/e2e -run '^TestE2E_EntryPackages$/^103$'`. Omitting the requirement from the values warning failed seed 103. Changing the unreadable-credential category failed seed 101. Shortening the identical-root path warning failed seed 99.

| Entry seeds | Expected behavior and mutations                                                                                                                                                                                                                                    |
| ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `107–120`   | Malformed, generated, patched and repaired intervals, broken links, scalars, incidental parse failures and malformed native Kustomization. Keep the healthy sibling's complete output, failed owner and exit. Removing ConfigMaps broke `107` at byte 16.          |
| `121–124`   | Compare applied and direct child paths (`121`, #1537), inherited namespace (`122`, #1540), two sites (`123`, #1541) and local release through a parent (`124`, #1539). Omitting the applied declaration broke `123` at byte 226.                                   |
| `125–131`   | `125–128` compare direct and nested namespaces with matched, unmatched or absent parent patch (#1721) in both Git directions. `129–131` distinguish resolved, missing and escaped dependency namespaces.                                                           |
| `132–142`   | `132–137` compare partial reports, moved and suppressed releases, side and namespace attribution. `138–142` cover links in Git and directory snapshots, unreadable ignore file and directory alias.                                                                |
| `143–149`   | `143–148` cover normal and debug failure rows, source filters on either side and malformed optional input on a ResourceSet-emitted release. `149` gates siblings. Before JSON reporting, both admission rejections and both standalone streams must match exactly. |
| `150–151`   | Only the file under the new path changes. Both `diff all` and `diff ks` must show the ConfigMap edit when a native Kustomize patch (`150`) or a Flux patch (`151`) replaces the child’s `spec.path` (#1891).                                                       |

**Fixed in discovery.** Without a native entry file, flate builds a temporary Kustomization over the files admitted by the GitRepository. Applying `spec.ignore` again to that temporary package hid the edited ConfigMap. Seed `147` now includes the former `nonmatching-filter` check in its ordinary run. Both the absent builder and a real unrelated file must leave the edit visible. Deleting or explicitly excluding the ConfigMap must remove it. Seeds `145` and `146` still reject an excluded real entry file on the affected side.

The original discovery code at `b421e6918b5c` reported a removal at byte 142 of the v3 comparison. Admission now reuses the exact planned view when the source declaration still matches. All five comparisons passed twice under race with the fix.

```fish
env FLATE_TEST_SEED=147 go test -race -count=1 ./test/e2e -run '^TestE2E_EntryPackages$/^147$'
```

### Offline repository campaign

The December 24 working tree on `b421e6918b5c` used the declared/inferred producer pair, kyaml JSON conversion and ResourceSet publication model v2. Each plan checked modeled outputs and ran twice at concurrency 2 and 8. All 4,400 plans and file maps had distinct hashes after removing seed provenance.

| Family                        | Input plans | Structural groups | CLI calls including replay | Unexpected results |
| ----------------------------- | ----------: | ----------------: | -------------------------: | -----------------: |
| Composed, inferred producer   |       1,200 |             1,067 |                      8,560 |                 61 |
| Composed, declared producer   |       1,200 |             1,067 |                      8,560 |                  0 |
| CLI                           |       1,000 |                56 |                     14,000 |                  0 |
| Valid ResourceSet publication |       1,000 |                30 |                      3,336 |                  0 |

The seed was `uint64(i)*0x9e3779b97f4a7c15 + 0xface0ff` with unsigned wraparound. Composed used indices 0–1,199, CLI 10,000–10,999 and ResourceSet 20,000–21,333. ResourceSet used empty payloads and excluded deliberately invalid operators and functions (`seed % 4 == 3`). CLI matched all 5,004 expected nonzero exits.

Structural groups tracked owner edges, chart roles and provider choices, CLI namespace/role partitions, or ResourceSet publication and tenant choices. They ignored names, payloads, commands and edits. Named Kustomization inventory failed on 24 substitution, 21 Helm values and 16 ResourceSet inputs. Selecting the consumer exposed 51 discrepancies and selecting its parent exposed 10. Every counterpart with the provider dependency passed.

```fish
env FLATE_TEST_SEED=6269817707218851151 go test -count=1 ./test/e2e/output -run '^TestE2E_GeneratedCLI$/^6269817707218851151$'
env FLATE_TEST_SEED=5493606159788361140 go test -count=1 ./test/e2e/generated -run '^TestE2E_ResourceSetPublication$/^5493606159788361140$'
env FLATE_TEST_SEED=12128749746850680178 go test -count=1 ./test/e2e/generated -run '^TestE2E_FreshRepository$'
```

### Mixed repository campaign

The 78-suite counts in the mixed, expanded and version 3 campaigns describe historical snapshots. Those runs preceded the addition of `InstallerChain` and `ClusterOrdering`. Their [focused replays](#current-github-regressions) are recorded separately.

Both mixed campaigns used recipe version 2 on working trees based on `b421e6918b5c`. The first preceded cache-policy simplification. Each ran an expanded catalog (37 Single, 25 Pair), followed by two fresh sweeps, with at most two offline package binaries and no race detector. Four unobserved controls matched each campaign's observed seed, options, comparison route, step count and outcome.

| Across three sweeps                                       |        Single-case cutover |        After CLI migration |
| --------------------------------------------------------- | -------------------------: | -------------------------: |
| Suites / fresh suites / packages                          |                77 / 71 / 9 |                78 / 72 / 9 |
| Passing replay pairs / planned CLI steps                  |             2,881 / 10,757 |             3,088 / 11,467 |
| Distinct nonempty file maps / files / bytes               | 2,783 / 34,715 / 8,034,785 | 2,990 / 37,286 / 8,523,424 |
| Structural signatures / flag and environment combinations |                1,006 / 203 |                1,060 / 211 |
| Comparable same-layout positions in 63 suites             |                        859 |                        927 |
| Positions varying structure / command / either            |            221 / 133 / 304 |            240 / 110 / 307 |
| Pinned arms passing / exposing discrepancies              |                    35 / 36 |                    48 / 43 |

File-map hashes cover sorted relative paths and contents, excluding host paths, provenance, commands and cache state. Signatures count files, depth, commits, overlays and selected kind/relationship fields. They omit identities and values. Both samples ranged from 1–232 files, 1–3 repositories and 0–5 commits. In each, 93 of 94 explicit graphs differed in owner/role arrangement, spanning 3–38 owners, 15 features, six edits and three comparison modes. Maximum placements rose from six to seven. At cutover 73 suites varied structurally. Git tags or chart values could change without changing a signature.

The original 71 separate pinned probes expose these behaviors. The subsequent campaign retained every one of their pass/fail outcomes.

| Failing arms | Failing condition and control                                                                                                                                                                                                                                                                                                                                                                                                                              |
| -----------: | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
|           12 | Declared/inferred workload diffs at 1, 2, 8, 23 and 70 misreported endpoints. Checkout also reported unchanged ResourceSets at 8 and 23. The value-edit controls passed. [Composed changes](#changed-workloads-in-composed-repositories)                                                                                                                                                                                                                   |
|            5 | Artifact-value seeds 0, 5 and 6 omitted chart output. Provider 4 omitted an edited ConfigMap and 11 added its unchanged partner. Ordinary controls passed. [Chart values](#chart-values-through-an-externalartifact) and [providers](#resourceset-publication-and-patched-entry-replay)                                                                                                                                                                    |
|            4 | History 18 lost or added a ConfigMap after a recipe-only or declaration-only deletion. Stable readers 9 and 10 lost a release. Payload removal and edited-reader controls passed. [History](#selection-cache-state-and-git-history) and [readers](#missing-secret-producer-with-an-unchanged-reader)                                                                                                                                                       |
|            6 | Inferred named inventory exited 1 in three full and three changed-workload probes. Declaring the edge passed. [Producer selection](#named-selection-with-an-externalartifact-producer)                                                                                                                                                                                                                                                                     |
|            5 | Aliases 10/12 failed the diff. Custom sync 14 failed the root build and 15 omitted a descendant. An unchanged release dropped from selection 21. Default names and an edited release passed. [Entry packages](#entry-packages) and [inventory](#clustered-inventories)                                                                                                                                                                                     |
|            4 | Under-parent reader 1014, self-managed overlap 10, chart overlap 9 and matching intervals 15 reached ten-second guards in twenty-second tests. Sibling, distinct-input or different-interval controls passed. [Reader placement](#placement-of-an-emitted-reader), [self-managed entry](#self-managed-entry-traversal), [chart inputs](#repeated-reconciliation-when-a-chart-writes-its-own-input) and [intervals](#selection-cache-state-and-git-history) |

### Native fuzz campaign

The historical campaign below predates `FuzzInstallerChain`. [Recipe version 4](#recipe-version-4-verification) records its corpus replay and active fuzz run separately.

Each target ran alone with `-run '^$' -fuzztime 30s -parallel 2 -fuzzminimizetime 15s` and its exact `-fuzz` selector. The first two passes used the cutover snapshot. The guarded pass reused Go's coverage cache. The version 2 refresh and the corrected version 3 each started with an empty fuzz coverage cache. Each cell gives executions / seconds from the coordinator, including repeated inputs.

| Target after `Fuzz`    |  Initial |  Guarded |  Refresh | Fixed v3 | Earlier inputs and paired controls                                                                                                                                                              |
| ---------------------- | -------: | -------: | -------: | -------: | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| ConfigMapMembership    |    9 / 3 |   13 / 4 |  78 / 32 | 131 / 30 | Cutover seed 1012 exposed an omitted loose-input expectation. The corrected model passed the refresh budget. [Reader placement](#placement-of-an-emitted-reader)                                |
| ComposedRepositories   |   20 / 4 |   20 / 5 |   29 / 7 | 156 / 30 | Inferred seed 2 omitted a ResourceSet output and checkout passed. At 92, checkout and both workload-diff arms included an unchanged ResourceSet. Value edit and full inferred inventory passed. |
| EntryAssembly          |   29 / 4 |  96 / 12 |    2 / 1 | 278 / 30 | Aliases 192, 26 and 10 exited 1 on the second step. Ordinary paths passed.                                                                                                                      |
| SyncProjection         |   63 / 8 |   43 / 6 |  76 / 10 | 263 / 30 | Custom names 143 and 303 omitted a descendant from the second build. Ordinary names passed.                                                                                                     |
| ComponentProducer      |    3 / 4 |    4 / 1 |    6 / 2 | 128 / 30 | The stable reader omitted a release at 9. At 1 the diff returned 0 instead of 1. Edited-reader controls passed.                                                                                 |
| SelfManagedEntry       |   9 / 32 |  11 / 11 |  16 / 11 | 728 / 30 | Overlapping checkouts at 1 and 3 reached the guard. Siblings passed.                                                                                                                            |
| ValueInputs            |   7 / 32 |  12 / 11 |   5 / 11 | 615 / 30 | The overlapping chart input at 9 reached the guard. Its distinct-input control passed.                                                                                                          |
| PatchedSelfSync        |  49 / 31 |  24 / 32 |  18 / 31 |  16 / 31 | Reached each budget.                                                                                                                                                                            |
| ResourceSetPublication |  37 / 31 | 644 / 32 | 412 / 32 | 559 / 31 | Reached each budget.                                                                                                                                                                            |
| CLIProperties          | 163 / 31 | 199 / 30 | 231 / 30 | 262 / 30 | Reached each budget.                                                                                                                                                                            |
| RegistryRelease        |          |          |   43 / 3 | 492 / 30 | Owner-interval seed 82 reported an unchanged image. Its release-interval control passed. [Owned OCI image edits](#unchanged-images-after-a-provider-interval-edit)                              |

Initially, SelfManagedEntry and ValueInputs returned success with no completions between seconds 18 and 32. Their one-minute input limit exceeded the coordinator budget. With a ten-second limit for workers lacking a test deadline, known overlap seeds 10 and 9 explicitly failed at 10.17s and 10.12s. All ten ordinary cutover seed suites passed with a one-minute input cap and package deadline. All five initial and seven guarded saved inputs reproduced. Even with a guard, a coordinator can stop outstanding inputs at budget. Refresh membership recorded no additional executions from seconds 24 to 32.

Four refresh targets reached budget and seven saved an input. Each saved input ran again with a 24-second package deadline. Six failed again. Registry seed 82 passed its saved-input replay and both CLI arms, after the fuzzer had reported the unchanged image. Seed 49 independently exposed this intermittent error. Full reads returned the same workloads at both revisions. [Image comparison](#unchanged-images-after-a-provider-interval-edit)

The following commands replay these checks without a fuzz corpus. For the refresh, the additional ordinary/alternate pairs are EntryAssembly (10/alias), SyncProjection (303/custom), ComponentProducer (1/stable-reader) and SelfManagedEntry (sibling/overlap at 3).

```fish
env FLATE_TEST_SEED=2 go test -count=1 ./test/e2e/generated -run '^TestE2E_ComposedChanges$/^(checkout|inferred)$'
env FLATE_TEST_SEED=192 go test -count=1 ./test/e2e -run '^TestE2E_EntryAssembly$/^(192|alias)$'
env FLATE_TEST_SEED=26 go test -count=1 ./test/e2e -run '^TestE2E_EntryAssembly$/^(26|alias)$'
env FLATE_TEST_SEED=143 go test -count=1 ./test/e2e -run '^TestE2E_SyncProjection$/^(143|custom)$'
env FLATE_TEST_SEED=9 go test -count=1 ./test/e2e/substitution -run '^TestE2E_ComponentProducer$/^(9|stable-reader)$'
env FLATE_TEST_SEED=1 go test -count=1 -timeout=14s ./test/e2e/generated -run '^TestE2E_SelfManagedEntry$/^(sibling|overlap)$'
env FLATE_TEST_SEED=9 go test -count=1 -timeout=14s ./test/e2e/helm -run '^TestE2E_ValueInputs$/^(9|overlap)$'
env FLATE_TEST_SEED=92 go test -count=1 ./test/e2e/generated -run '^TestE2E_ComposedChanges$/^(value|checkout|declared|inferred)$'
env FLATE_TEST_SEED=82 go test -race -count=1 ./test/e2e/helm -run '^TestE2E_RegistryRelease$/^(82|owner-interval)$'
```

### Expanded campaign after the CLI migration

The December 25 UTC refresh used 699 source files. The SHA-256 of the sorted path and content-hash inventory was `80498490ad8601d8994f25325683c30e347ae4964627c7677187fe9846e5da5b`. The snapshot, observer, binaries, caches and fuzz corpora lived outside the checkout. Module resolution was offline.

| Round                             | Suites in snapshot | Input plans | Planned CLI calls before replay | Unexpected results |
| --------------------------------- | -----------------: | ----------: | ------------------------------: | -----------------: |
| Fixed and fresh, expanded catalog |                 78 |       1,118 |                           4,209 |                  0 |
| First fresh repeat                |                 72 |         985 |                           3,627 |                  0 |
| Second fresh repeat               |                 72 |         985 |                           3,631 |                  0 |

All selected cases completed both replay passes. The observer excluded zero fixture files. Plans contained 1–24 CLI calls. Each of 91 additional pinned selectors ran exactly one case with a twenty-second deadline. Seven of the 43 discrepancies reached the input guard. At 147 the ordinary filter passed and the unmatched variant differed at byte 134. Both interval arms at 49 passed in this run. For directory comparisons at 978, both under-parent variants timed out and both siblings passed, with optional and required references. All four directory arms at 1012 passed.

A supplemental binary exercised the shared CLI argument builder introduced after the snapshot. All 62 expanded Single/Pair histories, six artifact-values cases and six ResourceSet provider cases passed (74 plans, 408 CLI calls). Every seed, file-map hash, structural signature, step count and replay outcome matched the frozen run. Artifact-values 0, 5 and 6 and provider 4 and 11 retained the same five discrepancies on identical file maps. These supplemental results are outside the round totals.

### Version 3 before production fixes

Version 3 draws owner and workload names, package paths and edited resource depth independently of graph placement and edit selection. The 699-file source inventory was `02ba1c6fe89967bdbe786a61b5be6fb17b1ea5d36ee3fcda0beb7cdfa64196d1`. To recover the exact earlier file map, run its selector and seed against the archived version 2 source identified above. Four unobserved controls matched their observed counterparts.

| Round                             | Suites in snapshot | Replay pairs | Planned CLI calls before replay |
| --------------------------------- | -----------------: | -----------: | ------------------------------: |
| Expanded catalog with fresh seeds |                 78 |        1,118 |                           4,203 |
| First fresh repeat                |                 72 |          985 |                           3,637 |
| Second fresh repeat               |                 72 |          985 |                           3,644 |

All 27 package runs passed. The 3,088 replay pairs used 2,990 distinct nonempty file maps with 37,356 files and 8,665,296 bytes. They covered 1,079 structural signatures and 210 flag/environment combinations. Of 927 comparable same-layout positions across 63 suites, 244 varied structurally, 130 varied their command and 325 varied either. The 94 explicit owner graphs covered 93 arrangements, 3–38 owners, all 15 features and six edits. No selected case skipped and the observer excluded zero fixture files.

All 91 additional pinned selectors executed their intended case. Forty-eight passed and 43 exposed discrepancies, including seven input deadlines. Of 182 further selectors, 173 passed. The nine remaining cases reproduced the workload diffs at 22, 44 and 65 with both dependency choices, custom sync at 30 and 31, and inferred named inventory at 12128749746850680178. Each selector ran one case.

Two isolated changes to the generated input confirmed the projection failures. Selecting HelmRelease output in the changed-only build failed the direct-release cases at 0 and 1 and passed the controls at 2 and 3. Writing the inherited namespace explicitly on the ArtifactGenerator at 5 lost its changed-only ConfigMap. All five original controls passed.

### Version 3 after production fixes

The 699-file source inventory was `b37b4dcaeaaa9a7fa0a1f4f0df03e48032828ae24526afc92196eb8c7f71aaec`. Four uninstrumented controls agreed with the observer on seed, mode, route and step count. All 92 pinned selectors ran their intended case and passed, including EntryPackages 145–147.

| Round                             | Suites in snapshot | Replay pairs | Planned CLI calls before replay |
| --------------------------------- | -----------------: | -----------: | ------------------------------: |
| Expanded catalog with fresh seeds |                 78 |        1,127 |                           4,265 |
| First fresh repeat                |                 72 |          989 |                           3,670 |
| Second fresh repeat               |                 72 |          989 |                           3,669 |

All 3,105 pairs passed with zero skips, timeouts or excluded fixture files. Their 3,003 distinct file maps held 37,710 files and 8,764,662 bytes across 1,065 structural signatures and 210 flag/environment combinations. Of 866 comparable same-layout positions in 62 suites, 222 varied structurally, 127 varied their command and 307 varied either. The 102 explicit graphs contained 101 owner/role arrangements, 3–38 owners, all 15 features and six edits.

All 319 additional selectors passed, each executing one expected case. These comprised 38 documented directions, 120 workload/value comparisons and 161 controls. The current generator passed both inferred and declared inventory for every one of the 61 failing seeds in the December 24 sample. The single-argument corpus files for 38 and 145 predate the current fuzz signature. Those seeds passed both inventories and all four current comparison routes. Both release- and owner-interval edits at 49 and 82 reported no image change. All five equivalent-input checks from the prior round and their five original controls passed.

All 11 native targets reached budget with 3,628 coordinator executions and zero saved failures. PatchedSelfSync recorded no additional completions during a 12-second interval and ResourceSetPublication during a 10-second interval. Outstanding inputs can be cancelled at budget. The 15 distinct current-signature corpus files from three earlier snapshots passed direct replay under a 24-second package deadline, including RegistryRelease 82. [Per-target counts](#native-fuzz-campaign)

The final 699-file inventory after the pending-artifact and allocation fixes was `7de4be7fd31f127e970ccd1e4391f089deb8a4024a56cd34fc78c26e53f66a91`. All 203 pinned plans ran both passes, with 782 planned CLI calls before replay. The checks included all 61 earlier inferred-producer seeds with their declared controls, all four comparisons at nine composed seeds, both entry-work controls and all eight reader placement, reference and baseline combinations at each of 978 and 1014. At seed 8 the departing provider's ConfigMap was present only in the base diff, as expected. Two native sessions reused the coverage cache with two workers for 30 seconds each. ComposedRepositories recorded 164 executions and ConfigMapMembership recorded 134, with no saved failures.

### Substitution membership

`TestE2E_ReaderCache` `4–6` checks complete YAML, warnings and status for file-backed ConfigMaps. A namespaced overlay serves a selected reader while another owner fails on the raw input. Editing only the reader selects it alone. Also editing its List input selects both owners. Omitting the second result broke `6`.

Moving only the namespace must render origin and destination, leave an unrelated owner idle and expose fallback content at the source. Suppressing exact input matches lost destination owner and payload on directory and dirty Git baselines.

`go test -race -count=1 ./internal/engine/orchestrator -run '^TestRenderTrees_SubstitutionMembership$'`

`TestE2E_Substitution` covers `substitution-membership` and five CLI tests. Seeds `0–255` passed. Omitting referenced variables broke seven sampled value checks. Accepting invalid names broke full and scoped checks at `6`.

| Seeds                     | Expected behavior                                                                                                                                                       |
| ------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `112`, `159`, `61`, `129` | Winning and shadowed ConfigMap edits, two build copies with only the winning diff, multi-document siblings.                                                             |
| `35`, `5`, `20`, `29`     | Standalone, sibling, package-owned and externally produced Secret inputs.                                                                                               |
| `3`, `28`, `8`            | Unreadable, supplied and excluded encrypted inputs.                                                                                                                     |
| `77`, `9`, `2`, `1`       | Child included by directory, file or explicit namespace versus omission of a mixed file.                                                                                |
| `4`, `11`, `13`, `6`      | Unchanged input after disabled alias edit, required input removed on either side, cross-namespace HelmRelease edit then invalid variable with two suppressed producers. |

```fish
env FLATE_TEST_SEED=6 go test -race -count=1 ./test/e2e/generated -run '^TestE2E_Substitution$/^6$'
```

### Imported and shared substitution data

| Suite                                                              | Inputs and assertions                                                                                                                                                                                                                                               | Evidence                                                                                                                                                                                                                              |
| ------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ReaderCache` `7–8`                                                | Kustomization and HelmRelease with required values. An unreadable Secret skips the failing resource with a reason. Readable empty data makes it fatal. Repeat both on one cache.                                                                                    | Dropping the unreadable-input label broke `8`.                                                                                                                                                                                        |
| `TestE2E_VariableReads` `3`, `24`, `25` and `TestE2E_SourceSupply` | `stringData`, two application field collisions, shared masked values on both sides, ConfigMap-only local history and advisory.                                                                                                                                      | Transport remains in `TestFetcher_SSHAcquisitionsOnBothSides` and `TestRun_SuppliedSSHSnapshotOnBothDiffSides`.                                                                                                                       |
| `TestE2E_DependencyInputs` `0–1`                                   | Compare full and changed builds, tests and two diffs. A builder comment changes reach alone (#1680). A shared prerequisite feeds multiple consumers beside an unrelated package.                                                                                    | Moving imported settings into the owner's package broke stale support and first refresh in `TestAdvance_RepeatedProducerPreparation`. Skipping merges beside inline values broke 12 shared inputs, leaving 12 comment controls green. |
| `DependencyInputs` `2–13`                                          | Literal dependency names despite defaults (`2–6`), readiness after namespace and value changes in direct and emitted Kustomizations (`7–9`), generated Git source or ordering target (`10–13`). Intervals affect declarations, substitutions also affect workloads. | Omitting `spec.dependsOn` turned failures into successes at `2`, `4`, `8`.                                                                                                                                                            |

`env FLATE_TEST_SEED=1 go test -race -count=1 ./test/e2e/substitution -run '^TestE2E_DependencyInputs$'`

`TestE2E_DeclarationFrontier` `0` compares denied, permitted and supplied Secret reads beside unpublished grandchildren, blocked OCI and missing ConfigMap controls. Before adding ordering roles, ignoring missing-kind policy broke only 0, 6, 12 and 18 of 24. Seeds 6 and 8 propagate a failed condition through a ResourceSet publisher and changed reader. Removing the condition message from CEL broke exactly 6, 8, 15, 17, 24 and 26 of 27. Controls 7, 16 and 25 retained missing-target errors.

`env FLATE_TEST_SEED=0 go test -race -count=1 ./test/e2e/scope -run '^TestE2E_DeclarationFrontier$'`

### Changed dependency identities

`TestE2E_Ordering` varies target name, namespace, edit site, path, configuration and fan-out. Release inputs (`0–15`) include selectors, generated CEL names, strategic deletion, unreadable base patches and suspended or unrelated controls. Flux and native package edits move Kustomization targets (`16–27`) with incomplete-coverage warnings for transformed imports. At `28` blocked readers share an edited PVC. `TestE2E_RegistryRelease/4` checks OCI republication after release values and enclosing package edits.

Ignoring HelmRelease dependencies produced false success at 0, 4 and 7. Altering the waiter's absent reason broke suppression at 28. Replay with
`env FLATE_TEST_SEED=28 go test -race -count=1 ./test/e2e/layouts -run '^TestE2E_Ordering$'`.

### Missing Secret producer with an unchanged reader

Seed `9` replaces an ExternalSecret with a ConfigMap. With a stable reader, strict `diff ks` used to exit 0 and miss the base HelmRelease. Restoration at `10` missed the current release. Change detection now considers a generated input without its own file when its producer appears or disappears. Seeds 1, 9 and 10 passed under the race detector with stable and edited readers. The strict failure exits 1 and suppresses the misleading removal. With `--allow-missing-kinds Secret`, both builds emit the same release and the empty diff carries the expected warnings.

```fish
env FLATE_TEST_SEED=9 go test -race -count=1 ./test/e2e/substitution -run '^TestE2E_ComponentProducer$/^9$'
env FLATE_TEST_SEED=9 go test -race -count=1 ./test/e2e/substitution -run '^TestE2E_ComponentProducer$/^stable-reader$'
env FLATE_TEST_SEED=10 go test -race -count=1 ./test/e2e/substitution -run '^TestE2E_ComponentProducer$/^stable-reader$'
```

### Placement of an emitted reader

ConfigMap membership version 2 renames files while preserving their contents. The seeds exposed a fixture expectation and a separate production bug.

| Seed   | Observation                                                                                                                                                                                                                                                                                                                          |
| ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `1012` | Model error. Targets under their declarations do not qualify as separate cluster roots. Aggregate `build all` includes three loose inputs alongside three substituted outputs. After correction both placements and policies pass. `FuzzConfigMapMembership` covers optional and required readers on directory and dirty Git routes. |
| `978`  | Before the fix the directory diff reached the guard under the parent with either an optional or required reference. Both policies now pass directory and dirty Git diffs in both placements.                                                                                                                                         |
| `1014` | Full builds agreed before the fix. Parent placement reached the deadline on both diff routes. The sibling control and the corrected parent placement both return empty diffs.                                                                                                                                                        |

With one unrelated ConfigMap, both placements gave three child declarations and three substituted objects in `build ks`. Only under the parent did `build all` add the three inputs and unrelated object. A qualifying owner in that directory made both commands return the original six plus its workload and no loose objects. All 16 combinations of command, owner, placement and depth held on both sides.

At `1014` the pre-fix observer recorded 512 construction rounds after both sides accepted admission. A registered reader borrowed productions from the mutable discovery index. The next index build overwrote its prior evidence, so comparing identical file contents triggered preparation again. The store now snapshots borrowed evidence during construction and reuses the immutable slice after the index freezes. `TestProductions_IndependentInputCaptures` replaces an indexed owner and confirms that the earlier read retains its original owner. Restoring the prior capture code failed that assertion.

```fish
go test -race -count=1 ./test/e2e/generated -run '^FuzzConfigMapMembership$'
env FLATE_TEST_SEED=978 go test -race -count=1 ./test/e2e/generated -run '^TestE2E_ConfigMapMembership$/^file-move$/^(sibling|under-parent)(-required)?$/^(directory|dirty)$'
```

### Checkout sources and relative grants

`TestE2E_CheckoutSource` uses 18 consecutive seeds and compares complete build and diff streams across dirty and independent baselines. Run `env FLATE_TEST_SEED=1 go test -race -count=1 ./test/e2e -run '^TestE2E_CheckoutSource$'` with seeds 0 through 13 for the grant and patch checks.

| Seeds           | Scope and evidence                                                                                                                                                                                                                                                                                                                    |
| --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `0–7`           | Source roots and named or nested declarations. `1` compares a sibling via remote revision and automatic base, keeping the reference checkout beside it. Omitting directory grants in `ParseSourceRoots` broke only `0–1`. Rejecting non-default checkouts in `classifyCheckout` broke `2–5`. Both preserved canonical controls `6–7`. |
| `8–13`          | Nested ConfigMap changes with and without matching Namespace patch. `13` checks three scoped warnings, active sibling delta and missing environment file. Removing a patched import broke 13, 27 and 41 in the original 14-layout model. The other 39 passed.                                                                         |
| `14–16` (#1588) | Patched entry changes source tag and remote Deployment image in both directions. A missing tag retains four declarations, blocks the consumer and fails build. Remove the entry patch or omit root declarations to isolate them.                                                                                                      |
| `17`            | Sibling identities and SSH URLs match an HTTPS origin. A second repository uses the same sync path. Keep both HelmRepositories and select only the edited workload.                                                                                                                                                                   |

### ResourceSet publication and patched entry replay

`GenerateResourceSets` and `ResourceSetProviders` predict tenant identities, data, parent labels and filters for provider references, selectors, supplied values, malformed templates and selectors, and offline OCI tags.

| Probe                                                       | Expected and observed results                                                                                                                                                                                                                                                                                                                                                                    |
| ----------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| #1234                                                       | Build `./cmd/flate` at `14c8cc57` and `9e33c3b2`. Use the same generated repository, command and environment. At `1` the earlier binary retained the ResourceSet and two ServiceAccounts but lost both ConfigMaps. At `9`, `FLATE_ONLY_KINDS=ConfigMap,Secret` returned nothing instead of two of each. Explicit skipping at `17` passed both. Fixed and current binaries matched all documents. |
| `go test -overlay` in `prepareOutput` after `ParseChildren` | Removing ConfigMaps and Secrets from `children.Visible` broke `1`, `9` and preserved `17`. Deduplicating `manifest.DocIdentity` broke `65` at byte 2578 and preserved `69`, `77`. All six passed unchanged.                                                                                                                                                                                      |
| #1862                                                       | Replace three discovery files touched by `1663a2fb` with `90cd40f4` versions. Both sides failed entry resolution at `1860–1863` across root and nested packages with source patches or label patches and inline references. Current CLI reports five owners, exact text and only the edited ConfigMap under its JSON parent. Neither diff includes the changed unlisted sibling.                 |

```fish
for seed in 1 9 17 65 69 77
    env FLATE_TEST_SEED=$seed go test -race -count=1 ./test/e2e/generated -run '^TestE2E_ResourceSetPublication$'
end
go test -race -count=1 ./test/e2e -run '^FuzzPatchedSelfSync$'
```

Full builds matched both models before the fixes. At `4` a supplied static edit lost the target-namespace ConfigMap from the named diff. At `11` a selector edit added an unchanged partner ConfigMap to the unscoped diff. Selection now admits a changed child of the requested parent and can check the opposite provider's labels when a selector loses a match. Both seeds pass under the race detector.

```fish
for seed in 4 11
    env FLATE_TEST_SEED=$seed go test -race -count=1 ./test/e2e/generated -run "^TestE2E_ResourceSetProviderReach\$/^$seed\$"
end
```

### Named selection with an ExternalArtifact producer

Before the fix, both full builds matched the predicted resources and values but named `get ks` reported a missing input and exited 1.

| Seed                   | Required input                                 |
| ---------------------- | ---------------------------------------------- |
| `6018027440687170962`  | ConfigMap read by postBuild substitution       |
| `16390740446048199247` | ConfigMap read by HelmRelease valuesFrom       |
| `38`                   | ResourceSetInputProvider read by a ResourceSet |

```fish
for seed in 6018027440687170962 16390740446048199247 38
    env FLATE_TEST_SEED=$seed go test -race -count=1 ./test/e2e/generated -run '^TestE2E_FreshRepository$'
end
```

Two same-namespace Kustomizations suffice. One publishes the ExternalArtifact input and the other reads it directly or through a child. A local chart reproduced the values failure with named `get hr` and `build hr`. Unscoped inventory, selecting the publisher, reading Git directly or moving the artifact to the consumer passed.

Every run now checks both graphs. `declared` adds one `dependsOn` edge. `inferred` reaches a required publisher across the artifact boundary. Both passed the listed seeds under the race detector. `TestAdmission_RequiredInputFromGeneratedPackage` also rejects optional, ordering-only, other-namespace and unrelated checkout candidates.

```fish
env FLATE_TEST_SEED=6018027440687170962 go test -race -count=1 ./test/e2e/generated -run '^TestE2E_FreshRepository$/^declared$'
env FLATE_TEST_SEED=6018027440687170962 go test -race -count=1 ./test/e2e/generated -run '^TestE2E_FreshRepository$/^inferred$'
```

### Chart values through an ExternalArtifact

At `fluxgen.ArtifactValues` seed `6`, a Kustomization supplies a ConfigMap to a release owned by another Kustomization reading an ExternalArtifact. Full builds differ in chart value. Diff previously exited zero with only the ConfigMap edit. Committed and dirty cases `0`, `5` also missed chart output. The generated package check now reaches the chart reader. The original nine seeds passed under the race detector. `TestSpec_ArtifactValuesReach` limits allowed work on both sides at seed 0 to the publisher, the consumer and its release.

The first fix also rebuilt a sibling whose release used only inline values. `TestE2E_EntryReads` seed `7725531509533305754`, reduced to `6`, measured six Kustomize builds. Checking concrete references in plain generated packages restored the expected five for both seeds. `TestEntryFrontier_ChangedInputs` distinguishes matching references, wrong names and namespaces, inline values and an unreadable package.

Both cold diffs in `BenchmarkWorkCLI/large-tree` built the unrelated `apps/workload-005` before its artifact was available. Deferring the check for an indexed reader restored the expected 124 consumers in both committed and dirty comparisons. Applying that rule to unpublished readers dropped the removed tenant ConfigMap from the base in both diff passes at `FuzzComposedRepositories/seed#14` (8, true). After construction, an unpublished reader still needs admission to reach its parent. That replay and `TestAdmission_GeneratedReaderAwaitsArtifact` now pass under the race detector.

In recipe version 4, each `GeneratedArtifactValues` command below runs all 12 [comparison and ownership combinations](testing.md#replay-a-generated-case) for one seed.

```fish
env FLATE_TEST_SEED=6 go test -race -count=1 ./test/e2e/sourceref -run '^TestE2E_EntryReads$'
for seed in 0 5 6
    env FLATE_TEST_SEED=$seed go test -race -count=1 ./test/e2e/generated -run '^TestE2E_GeneratedArtifactValues$'
end
```

### CI replay after the version 3 campaign

| Witness                                                                                                           | Failure and correction                                                                                                                                                                                                                                                                                                                          |
| ----------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `SuppliedChart` at `6186813656763482284` and `6186813656763482287`                                                | Kustomization comparisons included HelmRelease `StaleValues` warnings. Selection now filters these warnings by requested kind in comparisons. `TestProject_StaleValuesWarningScope` keeps the single-render control.                                                                                                                            |
| `Selection` at `8802677342274327969`                                                                              | A partial cache restore lost cluster membership. The loader now retains more complete documents from the bootstrap scan. `TestRestoreFrameFiles_PreservesBootstrapCensus` also checks that a revision change invalidates those documents.                                                                                                       |
| `ProducerRead` at `9484374602628742096`, `9484374602628742099`, `17501704452206258072` and `17501704452206258075` | Changed-only builds included declarations from an unchanged entry needed to reach a reader. Selection now filters them only when projecting output. `TestSelect_EntryDocuments/proof-only_batch` caught an earlier fix that also discarded the underlying evidence. `TestProject_ChangedEntryDeclarations` checks an edited entry as a control. |
| `ChartReads` and `EntryReads` at the seeds below                                                                  | The generator expected cold work but stamped builds could reuse the preceding renders. It now resets the cache before measuring cold work. `TestGenerate_ColdDiffWork` checks the reset and the expected Helm and Kustomize counts.                                                                                                             |

At `4e3041b1`, all 18 local replays from CI run `52743048978` passed with VCS stamping and the race detector. The focused run retained no separate log. The full local race and coverage log recorded 70 passing packages and 15 packages without tests.

```fish
env FLATE_TEST_SEED=8802677342274327969 go test -buildvcs=true -race -count=1 -timeout=20m ./test/e2e/scope -run '^TestE2E_Selection$/^8802677342274327969$'
env FLATE_TEST_SEED=9069386350218294856 go test -buildvcs=true -race -count=1 -timeout=20m ./test/e2e/sourceref -run '^TestE2E_EntryReads$/^9069386350218294856$'
for seed in 9484374602628742096 9484374602628742099 17501704452206258072 17501704452206258075
    env FLATE_TEST_SEED=$seed go test -buildvcs=true -race -count=1 -timeout=20m ./test/e2e/substitution -run "^TestE2E_ProducerRead\$/^$seed\$"
end
for suffix in 26 27 28 30 31 32 33 35 36 37 38 40
    set seed 30428444210644247$suffix
    env FLATE_TEST_SEED=$seed go test -buildvcs=true -race -count=1 -timeout=20m ./test/e2e/helm -run "^TestE2E_ChartReads\$/^$seed\$"
end
```

### Seeded fault checks

At working-tree revision `4e3041b1`, six exact replays passed under the race detector and failed with one production mutation each. Each pair logged identical fixture choices and CLI arguments. All sibling controls passed both ways. The source fingerprints below are the Git blob IDs of the original files. Each matched its blob at `4e3041b1`.

- `DefinitionAdmission/0` removed `o.emitMissingCRDWarnings(missing)` from `warnMissingCRDs` in `internal/engine/orchestrator/finalize.go` (`aa586a66f5c275deaf66a54af34fa82cddd979cb`). The exact stderr assertion caught empty output where five allowed commands expected `MissingCRD` for `helmreleases.helm.toolkit.fluxcd.io`. The strict and flag-override tests still reported one passed and one blocked. `DefinitionAdmission/3` supplies the CRD through an owner.
- `MissingChartInput/0` changed only the warning `Subject` in `pendingAcquisitionError.complete` in `internal/engine/controllers/base/acquisition.go` (`f5e6706a671ee802a323680c15ba49647c1ca558`) from `manifest.DiagnosticFor(obj.Named(), obj)` to `manifest.DiagnosticFor(obj.Named(), nil)`. Exact stderr assertions for build, get, test and diff caught the generated OCIRepository identity in place of the HelmRelease. The missing proxy Secret detail, skipped status and exit codes matched. `SourceSupply/0` covers a successful source acquisition.
- `SubstitutionCycle/1` replaced `count--` in `BlockedCount` in `internal/engine/selection/result.go` (`1ccfb2ec154cac0453bb4fa35828949eeef21916`) with `count -= 1 + len(r.Causes[root])`. The exact stderr check expected `2 failed · 1 blocked` and got `2 failed` with both two and eight workers. Both cycle rows, the downstream `blocks` line and exit 1 matched. `SubstitutionCycle/0` has the cycle alone.
- `SubstitutedMembers/13` changed `selectedObjects` in `internal/engine/resourceset/inputs.go` (`cc32261fabcd6dc261d86f27a142526a557b7103`). Before iterating objects, the overlay deep-copied the selector for `manifest.KindResourceSetInputProvider` when its sole match expression used `metav1.LabelSelectorOpNotIn`, set the copy's `MatchExpressions` to `nil`, and reassigned `compiled.matcher, _ = id.Matcher(selector)`. The baseline still matched. The head document assertion found an extra ConfigMap `team-3fwupr6z9pxpd/a16ow-01`, and the exact diff assertion expected a 408-byte deletion but got an empty stream. `SubstitutedMembers/11` has a local provider that matches on both sides.
- `DataPublication/6` added `if slices.Contains(b.onlyKinds, manifest.KindConfigMap) { c.namespace = "" }` immediately before `runSelected` in `buildCmd` in `internal/cli/build.go` (`5aff47b9585a5af92de982b879faa1679df933ec`). The unscoped build still produced both modeled ConfigMaps. The namespace-scoped document assertion expected one and found an extra ConfigMap owned by ResourceSet `a66h-01`. `DataPublication/7` has one explicit owner.
- `SourceBindings/0` changed `if len(found) != 1` in `ValidateSourceRoots` in `internal/engine/discovery/source_roots.go` (`864b00ddfa8777da2197fc5ab693da48c5ff1b72`) to `if len(found) != 1 && !(len(found) == 0 && len(matches) > 1)`. The exit assertion for `build-2` expected 1 and got 0. The build still emitted the valid checkout's ConfigMap and omitted the unmatched-selector error. `SourceBindings/1` covers an explicit checkout grant.

Use each command as written for the passing replay. For the failing replay, copy the specified source file outside the checkout, apply the described edit, then add `-overlay=/absolute/path/to/probe.json` before the package argument. The overlay JSON `Replace` map takes the absolute source path as the key and absolute copy path as the value. Use the same overlay for the sibling command.

```fish
env TMPDIR=/private/tmp FLATE_TEST_SEED=0 go test -race -count=1 -v ./test/e2e/crds -run '^TestE2E_DefinitionAdmission$/^0$'
env TMPDIR=/private/tmp FLATE_TEST_SEED=3 go test -race -count=1 -v ./test/e2e/crds -run '^TestE2E_DefinitionAdmission$/^3$'
env TMPDIR=/private/tmp FLATE_TEST_SEED=0 go test -race -count=1 -v ./test/e2e/sourceref -run '^TestE2E_MissingChartInput$/^0$'
env TMPDIR=/private/tmp FLATE_TEST_SEED=0 go test -race -count=1 -v ./test/e2e/sourceref -run '^TestE2E_SourceSupply$/^0$'
env TMPDIR=/private/tmp FLATE_TEST_SEED=1 go test -race -count=1 -v ./test/e2e/substitution -run '^TestE2E_SubstitutionCycle$/^1$'
env TMPDIR=/private/tmp FLATE_TEST_SEED=0 go test -race -count=1 -v ./test/e2e/substitution -run '^TestE2E_SubstitutionCycle$/^0$'
env TMPDIR=/private/tmp FLATE_TEST_SEED=13 go test -race -count=1 -v ./test/e2e/substitution -run '^TestE2E_SubstitutedMembers$/^13$'
env TMPDIR=/private/tmp FLATE_TEST_SEED=11 go test -race -count=1 -v ./test/e2e/substitution -run '^TestE2E_SubstitutedMembers$/^11$'
env TMPDIR=/private/tmp FLATE_TEST_SEED=6 go test -race -count=1 -v ./test/e2e/substitution -run '^TestE2E_DataPublication$/^6$'
env TMPDIR=/private/tmp FLATE_TEST_SEED=7 go test -race -count=1 -v ./test/e2e/substitution -run '^TestE2E_DataPublication$/^7$'
env TMPDIR=/private/tmp FLATE_TEST_SEED=0 go test -race -count=1 -v ./test/e2e -run '^TestE2E_SourceBindings$/^0$'
env TMPDIR=/private/tmp FLATE_TEST_SEED=1 go test -race -count=1 -v ./test/e2e -run '^TestE2E_SourceBindings$/^1$'
```

Five more race checks at `e3551e60` used isolated Go overlays. Removing the supplied-data precedence warning broke `VariableReads/2` and `SourceSupply/0`. Omitting the current side of a suppressed diff broke `SourceEntry/2`. Bypassing the kind filter made `GeneratedCLIFilters/329` emit 639 bytes instead of empty stdout. Skipping Helm owner labels broke both builds in `HelmChildren/4`. All five passed without the overlays. Their respective controls (`3`, `1`, `0`, `689`, `0`) passed both ways.

### Recipe version 4 verification

The full local race run with coverage included the [#1886 regression](#current-github-regressions) and passed all 85 packages, including 11 under `test/e2e`. Go reported 34 skipped tests or subtests outside those 11 packages. Both CLI runs also passed on the exact #1886 replay at seed `10876222919930564606`.

All 168 corpus cases across 14 native Go fuzz targets passed under the race detector. A separate active `FuzzInstallerChain` run started from seed `5709845886452217219`. With two workers and a 45-second budget, Go recorded 156 executions and retained 133 distinct new seeds without a failure.

Two E2E campaigns preceded the #1886 test addition. The expanded catalog drew seed `7187067968079029010` and passed all 37 Single and 25 Pair rows. Across 125 fresh `TestE2E_InstallerChain` sweeps, 1,000 repositories used 1,000 distinct seeds, 125 per ignore policy. No failures or races were reported.

The build, lint, deadcode, module tidy, Go fix and diff checks passed. `govulncheck ./...` reported no vulnerabilities. All 2,070 Go files, `go.mod` and `go.sum` were unchanged throughout final verification.

### Unchanged named child in a scoped diff

At `e3551e60`, expanded `Generated/Pair/11` seed `16109348839140446731` reproduced a selection defect on both replays. With no edits in the dirty Git comparison, `diff ks a83y-07 --namespace apps-83y` exited 1 because selection skipped the owner of a child whose identity needed no transformation. Named diffs now request the owner's publication before resolving the child. The pinned regression expects exit 0 and no changes. `Selection/58` and `Selection/59` still reject the child when the parent is suspended or blocked by a missing prerequisite, respectively.

```fish
go test -race -count=1 ./test/e2e/generated -run '^TestE2E_UnchangedNamedChild$'
for seed in 58 59
    env FLATE_TEST_SEED=$seed go test -race -count=1 ./test/e2e/scope -run "^TestE2E_Selection\$/^$seed\$"
end
```

### Performance verification

`COUNT=10` matched 497 benchmark cases across 27 packages with ten samples per side. Median allocations per operation rose in 132 cases, 115 significantly. Median time rose by more than 5% in 52 cases, 49 significantly. In total, 151 cases had a significant increase in at least one flagged metric. `benchstat` reports per-comparison p-values without adjustment for multiple comparisons.

| Flagged metric                  | Total | Confirmed production cost | Fixture only | Unchanged-source noise | Unresolved |
| ------------------------------- | ----: | ------------------------: | -----------: | ---------------------: | ---------: |
| Significant allocation increase |   115 |                        47 |           29 |                      0 |         39 |
| Median time increase above 5%   |    52 |                         1 |           23 |                     14 |         14 |

One case can contribute both metrics. Of 167 flags reviewed, 53 remain unresolved. These include 34 heap-sampling measurements without a direct control and 19 inconclusive comparisons. The other 17 allocation increases lacked statistical significance and appear only in the raw counts.

With the original fixtures, allocations per operation in `WorkCLI/large-tree/committed-diff/cold` rose 6.31% for `allocations` (p = 0.001) and 2.95% for `peak` (p = 0.029). Every other measured allocation increase in the original-input controls was at most 0.215%. `FilterResolve_LargeRepo` took 5.67% longer (p < 0.001). Reusing the loader's document cache mutated frozen state. A private clone preserved that state but increased allocations further. Both experiments stayed outside production code.

The apparent 13.8× speedup in `WorkCLI/acquisition/oci-simultaneous/cold/allocations` came from anonymous registry setup. With that setup on both sides, `benchstat` found no significant timing difference (p = 0.190). After macOS exhausted loopback ports, each of the two affected OCI cases used two replacement batches of five candidate samples.

**The user explicitly accepted the performance tradeoff for PR #1868 on 2026-12-30.** This satisfies the performance gate for this PR only. Acceptance covers the 5.67% slowdown in `FilterResolve_LargeRepo`, the 6.31% and 2.95% allocation increases in the large-tree `allocations` and `peak` cases, the smaller measured allocation increases and all 53 unresolved flags. The measured regressions remain and the causes of those 53 flags are still unresolved.

The local benchmark report at `/private/tmp/flate-pr1868-bench.v0xfEeKW/final/adjudication/summary.md` predates acceptance. Its companion `classification.tsv` records the evidence for each flag.

### Completion checks

Completion requires zero authored fixture trees and scenario definitions, zero fixture snapshots and reviewed stream files, and zero Go recipes that only recreate old fixture contents. Every original behavior needs a passing independent test and a replay selector. Each exploratory family needs a measured budget and evidence that it detects at least one relevant fault. Run the focused reproductions, full race suite, lint, and the repository checks for touched benchmark packages. Report new flate defects separately from deliberate faults used to test the assertions.

```fish
go test -race -count=1 ./test/e2e/generated -run '^TestE2E_ConfigMapMembership$'
go test ./test/e2e/generated -run '^$' -fuzz '^FuzzConfigMapMembership$' -fuzztime 30s -parallel 2
go test -race -count=1 ./test/e2e/generated -run '^TestE2E_ComposedRepositories$'
go test ./test/e2e/generated -run '^$' -fuzz '^FuzzComposedRepositories$' -fuzztime 30s -parallel 2
go test -race -count=1 ./test/e2e/generated -run '^TestE2E_GeneratedArtifactValues$'
go test ./test/e2e -run '^$' -fuzz '^FuzzInstallerChain$' -fuzztime 45s -parallel 2
env FLATE_TEST_GENERATED_ALL=1 go test -race -count=1 ./test/e2e/...
```
