# Unified CREATE and MERGE row-sourced relationship endpoint resolution (#1420)

Owner: `mutation::preflight::tests::relationship_endpoints_*` (`hawdb-executor`); `executor::tests::staged_mutations` (`hawdb`); `api::tests::load_csv` (`hawdb`, default and `test-support`)
Lane: `//crates/executor:hawdb_executor_unit_tests` (exclusive, in `//crates/executor:hawdb_executor_tests`); `//:hawdb_unit_general_tests`; `//:hawdb_unit_test_support_tests` (existing checked owners)
Replay: `cargo test --locked -p hawdb-executor --lib mutation::preflight::tests::relationship_endpoints_`; `cargo test --locked -p hawdb --lib executor::tests::staged_mutations`; `cargo test --locked -p hawdb --features test-support --lib api::tests::load_csv`; `bazel test --//:compression_test_support=true //crates/executor:hawdb_executor_tests`

Protects the unified row-sourced relationship endpoint resolver
(`crates/executor/src/mutation/endpoints.rs`,
[#1420](https://github.com/nowledge-co/hawdb/issues/1420)) shared by
`CreateRelationshipsBetweenMatches` (`LOAD CSV` and `UNWIND`) and
`MergeRelationshipsBetweenMatches` (`UNWIND`) before the database write guard
is acquired.

## Purpose & Failure Modes

- **Pattern resolution and index selection**: resolves each distinct
  `(Option<LabelId>, sorted property names)` pattern once per statement,
  including unlabelled endpoints (all-labels projected scan, kept distinct from
  an empty-named catalog label) and property-free endpoints (`None` and
  `And([])`). Uses declared scalar property indexes on resident stores across
  any indexed column in a labelled pattern, falling back to subsequent indexed
  columns or a projected scan when an index declines non-scalar values or the
  store is out of core.
- **Filter canonicalization and idempotency**: flattens nested
  `PropertyFilter::And` conjunctions, deduplicates repeated equalities, detects
  contradictory equalities, `Or([])`, and `NULL` equality without scanning,
  skips unknown-label rows without scanning or charging the peer label, keeps
  non-equality filters unkeyed, and makes repeated resolution calls a no-op.
- **Unified ledger and limit prechecks**: charges endpoint maps, scans, and
  retained per-row id copies (`StagedMutations::charged_bytes()`) to the shared
  statement `QueryMemoryLedger` (`query_memory_bytes`), bounds per-key scan
  retention by `max_affected_rows`, and checks fan-out and `max_operations` in
  commit order before rewriting any row (cumulative `max_operations` for
  `CREATE`, per-row `max_operations` for idempotent `MERGE`). Preserves peer
  ids on empty-pair rows whenever prior unkeyed rows or parallel `MERGE` edges
  could cause commit-time `max_mutation_affected_rows` enforcement to differ.
- **End-to-end equivalence and write-guard isolation**: verifies identical
  results and error behavior against unresolved per-row scans across
  duplicates, misses, wrong-type rows, `NULL` endpoints, `MERGE ... RETURN`,
  cancellation, explicit transactions with earlier pending nodes, and
  `OutOfCore` stores, while proving zero per-row label scans under the write
  guard via `matched_node_label_scans_for_test`.

## Scope & Execution Notes

- `hawdb-executor` (`mutation::preflight::tests::relationship_endpoints_*`):
  default-feature unit tests over in-memory `RecordingStore` fixtures (up to
  3,000 nodes / 5,000 rows), including `CREATE` and `MERGE` parity, secondary
  index selection, conjunction flattening, `max_operations` distinction,
  bounded scan memory, unkeyed exactness guards, and parallel-edge upper bounds.
- `hawdb` (`executor::tests::staged_mutations`): default-feature `GraphStore`
  equivalence tests, including the 3,000-node / 3,005-row comparison oracle,
  unlabelled and property-free patterns for `CREATE` and `MERGE`, shared
  statement-ledger charging on `MERGE`, tight-limit parallel-edge equivalence,
  and secondary/fallback indexed columns.
- `hawdb` (`api::tests::load_csv`): default-feature end-to-end `Database` and
  `OutOfCore` tests (including `MERGE ... RETURN` with unknown labels and
  `NULL` endpoints), plus `test-support`-gated write-guard scan-counter guards
  in `//:hawdb_unit_test_support_tests`.
- `//crates/executor:hawdb_executor_unit_tests` keeps its existing `exclusive`
  tag, checked profile, and default deadline. No new execution lane, feature
  matrix, build profile, or timeout is introduced.
