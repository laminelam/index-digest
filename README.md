# Hierarchical Index Digest (HID) for OpenSearch

Hierarchical Index Digest (HID) provides incremental integrity verification for
OpenSearch indices. It builds a hierarchical hash tree (Merkle-style) over
documents ordered by an externally supplied monotonic version field (default
`version_ts`), seals immutable external-version windows as data ages, and lets
a comparison API detect and **localize** divergence between two indices — down
to the exact leaf bucket — in O(log n) probes instead of a full scan.

RFC: [opensearch-project/OpenSearch#20889](https://github.com/opensearch-project/OpenSearch/issues/20889)

## How it works

- Every document carries an external version field: a **monotonically
  increasing long** assigned by the producer (never by OpenSearch). The
  default field name is `version_ts`. Updates get a fresh, higher external
  version.
- Documents are bucketed by `bucketId = (externalVersion >> level) << level`.
  Leaves live at `min_level` (default 10 → 1024 versions per leaf), parents
  reduce up to `max_level` (default 20 → ~1M versions per top window).
- A background scanner **seals** whole top windows once the observed version
  frontier has moved `guard_windows` (default 1) windows past them. Sealed
  digests are immutable: new data only ever lands in newer windows, so
  steady-state work is proportional to *new* data, not index size.
- Trees are sparse (only non-empty buckets exist) and are stored per shard
  copy in the hidden system index `.index_digest`.
- **Deletes** are captured from the engine's tombstones as durable *delete
  events* on the same version axis, folded into leaf digests, so a delete
  missed by one side surfaces as ordinary, localizable divergence.

## Producer contract

1. The configured external version field, default `version_ts`, is a
   non-negative long, monotonically increasing across all writes the producer
   emits. Generating it from a **hybrid logical clock** is strongly
   recommended: it keeps the sequence monotonic across producer failover and
   clock skew.
2. **Deletes must carry the next version** on the same axis, via external
   versioning — this is the only channel a delete can carry the ordering
   value:

   ```
   DELETE /my-index/_doc/X?version=<new external version>&version_type=external
   ```

3. The field must be mapped as `long` (indexed + doc values, the defaults).

Contract violations are detected, not silently absorbed: a write or delete
below the sealed watermark triggers a logged reseal of only the affected
window(s) of that shard copy's tree (`reason=late_write` /
`reason=late_delete_event`). If an arrival predates the tree's original starting
window, the copy rebuilds under a new generation to include that earlier coverage.

## Supported comparison modes

- **Primary vs primary** (`scan_mode: primary_only`, the default): fully
  supported under live traffic. This is the production configuration.
- **Replica comparisons** (document-replication indices only): supported when
  **all writes — including deletes — are quiesced** and one scan tick has
  completed per copy after quiescing. Once the global checkpoint catches up,
  no operation can roll back and replica trees converge to the primary's.
  Comparison covers data **up to the sealed watermark**; the final
  `guard_windows` + open window of version-space remain unverified while the
  frontier is stalled.
  Under live traffic, replica comparisons are **advisory only**: transient
  divergence near the frontier (replication lag vs. seal timing) is expected.
- **Segment-replication and remote-store replicas are never scanned**: their
  replication engine does not satisfy the plugin's checkpoint contract.
  Primaries of such indices are scanned normally.

## Self-healing behavior

The tool's rule is: *report honestly, heal automatically, never lie silently.*

- **Late writes / late deletes** (below the sealed watermark): detected the
  tick they arrive; only the window(s) they fall in are resealed, folding
  them at their proper buckets. An arrival before the original coverage start
  requires a rebuild rather than a single-window reseal.
- **Seal-timing shadows**: two clusters seal the same window at slightly
  different moments around a replicated delete; the resulting artifact is
  detected by `_compare`, which enqueues an automatic **reseal** of just that
  window on both sides (non-destructive request docs; the owning scanners
  execute them next tick). Timing artifacts dissolve; real divergence
  survives the reseal and is reported without re-request loops (10-minute
  cooldown). Set `plugins.index_digest.auto_reseal: false` to make `_compare`
  strictly read-only.
- **Config/format changes, history gaps, system-index loss**: the affected
  copy resets and rebuilds. Delete events are retained permanently and are
  re-folded on rebuild while the system index survives. Deleting that index
  also deletes its retained events; already-purged tombstones cannot be recovered.
- Scan ticks fire at **UTC wall-clock boundaries** on every node, so
  independent clusters seal within NTP skew of each other, shrinking
  seal-timing exposure from minutes to seconds.

## REST API

| Endpoint | Purpose |
|---|---|
| `GET /_plugins/_index_digest/{index}/_tree?shard_id=&allocation_id=&root_level=&root_bucket=&depth=` | Inspect a subtree of one copy's hash tree |
| `GET /_plugins/_index_digest/_compare?left_index=&right_index=` | Discover and compare matching primary shards of two indices |
| `GET /_plugins/_index_digest/_compare?left_index=&left_shard_id=&left_allocation_id=&right_...&root_level=&max_mismatches=` | Compare two copies' trees up to the common sealed watermark; drills down to the differing leaf buckets |
| `POST /_plugins/_index_digest/_run_once` | Trigger one synchronous scan of all allowlisted local shard copies |
| `GET /_plugins/_index_digest/_status` | Scheduler status |

`_compare` reports `comparable`, `equal`, per-bucket `mismatches` with
reasons (`missing_left` / `missing_right` / `digest_mismatch` /
`metadata_mismatch`), each side's watermark, levels, format version and
`last_seen_epoch_millis`, plus `reseal_requested_windows` when auto-heal
was triggered.

### Consistent tree publication

Both comparison modes read published trees, not arbitrary bucket documents.
The scanner writes a window's nodes under a fresh immutable generation, then
conditionally publishes its root and per-level node counts. Only after that
publication succeeds does it conditionally advance progress. Empty top windows
have an explicit publication; their leaf trees remain sparse.

Within one cluster, both sides share one primary-shard point-in-time (PIT) view of their progress,
window publications, pending repairs, and descendants. Reads validate contiguous
coverage and the system index UUID. Drill-down uses the selected immutable node generations and verifies
their counts. Missing history, incomplete searches, a replaced store, or pending
repairs in the compared range return `comparable: false, equal: false`, not an
empty-tree match. A failed repair stays pending, and completing an older request
cannot clear a newer request for the same window.

Reseals are limited to four attempts per shard copy per tick, including failures.
A failed request stays pending and gets a persisted retry time one minute later.
Eligible requests are ordered by retry time, then window ID, so failed early
windows do not repeatedly block older waiting repairs. Retry deferrals are
conditional on the request's version and cannot delay a newer invalidation.
Unsealed windows are excluded before the queue's lookup limit; they cannot hide
ready repairs. Requests preceding the tree's coverage are checked independently
of the retry queue, so deferral cannot hide history that needs rebuilding.
The delay survives scanner restarts; a pending retry still prevents comparisons
from reporting equality in its range. Existing requests without retry metadata
remain eligible, and the additive mapping update does not rebuild digest trees.

Comparisons page with `search_after` in batches of 512 records and merge ordered
root streams instead of collecting the full history. More than 10,000 publications
or descendants are supported, including histories dominated by empty windows.
Exact totals are collected on the first page of each query only. Page lengths,
ordering, shard success, store UUID, generation, and descendant
counts are checked; missing/partial pages and expired PITs fail closed with
`incomplete_publication_read`. A failed read never opens a replacement PIT
mid-comparison. Missing indices report `digest_store_changed`; authentication,
authorization, cancellation, and programming errors propagate as errors, not
successful HTTP responses containing an incomplete verdict.

PITs are closed on success, failure, and cancellation. HTTP disconnection and
thread interruption are checked while consuming records and before fetching a
page; an already running search completes or fails before cleanup. Each PIT has
a two-minute keep-alive, renewed by searches. If explicit cleanup fails, a warning
is logged and the PIT expires. `plugins.index_digest.max_concurrent_digest_requests` limits
queued or running `_compare` and `_tree` requests per node (default `4`, minimum `1`);
excess requests return HTTP 429. The setting is dynamic: lowering it lets admitted
requests finish and rejects new requests until usage falls below the new limit.
Whole-index comparisons process shard pairs sequentially, with one shared PIT per
pair. This is a per-node
limit, not a cluster-wide reservation. Cluster PIT limits still apply, and long pauses
may require retrying the entire comparison. There is no persisted-format change.

Per-shard-pair read memory is bounded by page size, tree depth, and the mismatch
budget, rather than historical window count. This is a record-count bound, not a byte limit;
OpenSearch search/circuit-breaker limits still apply. PITs retain Lucene segments
for the lifetime of the comparison. Contiguous publication validation is performed
in the publication iterator, within the requested range; `_tree` does not validate
unrelated history. Total comparison latency still grows with retained
history. See [pagination benchmarks](docs/pagination-benchmark.md) for reproduction
steps and measurement scope.

Progress format **4** enables this publication protocol; the leaf hash encoding
remains V3. Existing progress rebuilds under a new generation on the next scan.
During rebuilding, comparisons cover only the common newly sealed range.

### Cross-cluster extension boundary

Cross-cluster comparison is not implemented yet. The comparison algorithm accepts
two independent `IndexDigestDiffer.BucketReader` views; it does not depend on a
shared PIT or matching store UUIDs. PIT sharing belongs to the local publication
store and remains an optimization for same-cluster comparisons.

A future cross-cluster coordinator can supply one reader per cluster, each with
its own pinned session. Each side must validate its own store UUID, generations,
publication completeness, and pending repairs throughout pagination. UUIDs and
generation tokens are local identities, not values to match between clusters.
Both readers must be closed on success, failure, or cancellation, including when
opening the second side fails.

The coordinator must check compatible digest formats, bucket configuration, and
shard/routing layout, then compare only the common sealed external-version range.
Separate snapshots do not establish a globally synchronized instant or prove that
all writes have arrived. Remote discovery, authenticated transport, cluster-qualified
copy identities, per-side admission limits, and routing reseal requests back to
their owning clusters remain part of that future feature, not this pagination change.

### Whole-index comparison

```http
GET /_plugins/_index_digest/_compare?left_index=events-east&right_index=events-west&max_mismatches=100&include_digest=false
```

With no shard/allocation selectors, `_compare` discovers primary copies from
one cluster-state snapshot and compares shard 0 with shard 0, shard 1 with
shard 1, and so on. Both indices must be concrete, open indices in the same
cluster, with matching primary shard counts, `number_of_routing_shards`, and
`routing_partition_size`. Aliases and wildcard expressions are not accepted.
Producers must also use the same document routing values on both sides;
matching index settings cannot establish that contract. Differently
partitioned indices require a separate comparison design.

The response has `mode: "index"`, `copy_selection: "primary"`, summary fields
`comparable`, `equal`, `truncated`, `mismatch_count`, `shard_count`,
`divergent_shards`, and `unavailable_shards`, plus an ordered `shards` array.
Each entry identifies the shard and selected allocation IDs. Its `comparison`
contains the existing copy-level response, including divergent leaf buckets,
coverage watermarks, and any automatic reseal requests.

- `equal: true` means all shard pairs were comparable and equal within their
  respective common sealed ranges. The `comparison_scope` is explicitly
  `common_sealed_windows_per_shard`; it does not certify unsealed tails or a
  single atomic snapshot of the entire index. Inspect each pair's coverage
  and `last_seen_epoch_millis` before relying on the result.
- Missing progress, incompatible digest configurations, or no common sealed
  range make that shard non-comparable, never equal. Unavailable primaries
  produce `primary_unavailable`; replicas are not silently substituted.
  Primary allocations, primary terms, and index UUIDs are checked again before returning;
  replaced copies produce `primary_changed` and must be retried.
- `max_mismatches` (default 100, maximum 1000) is a **request-wide** budget.
  Shard pairs run sequentially. After the budget is consumed, remaining
  pairs report `mismatch_limit_reached`, and `truncated` is true. The
  `unavailable_shards` count includes all non-comparable or skipped pairs;
  inspect their reasons to distinguish missing coverage from budget limits.
- Scanning is not triggered automatically. Enable scanning for both indices
  and let their trees build first. Auto-reseal behavior is unchanged and can
  be disabled with `plugins.index_digest.auto_reseal: false`.

To diagnose a specific primary or replica, supply **all four** selectors:
`left_shard_id`, `left_allocation_id`, `right_shard_id`, and
`right_allocation_id`. This retains the existing explicit-copy response and
replica comparison restrictions. Partial selector sets are rejected.

## Settings (`plugins.index_digest.*`)

| Setting | Default | Notes |
|---|---|---|
| `enabled` | `true` | dynamic |
| `indices` | `[]` | allowlist of index name patterns; empty = scan nothing |
| `scan_interval` | `30s` | dynamic, min `1s`; ticks align to UTC boundaries |
| `scan_mode` | `primary_only` | `all_copies` / `selected_copies` log a replica-semantics warning |
| `min_level` / `max_level` | `10` / `20` | fixed node settings; changes trigger rebuild |
| `guard_windows` | `1` | extra windows held back before sealing (reorder tolerance) |
| `max_top_buckets_per_run` | `1` | windows sealed per tick per copy |
| `max_concurrent_digest_requests` | `4` | dynamic, min `1`; queued/running `_compare` and `_tree` requests per node |
| `auto_reseal` | `true` | dynamic; `false` makes `_compare` strictly read-only |

## Known limitations

- Content is not hashed: two documents with the same `(_id, externalVersion)`
  but different bodies are indistinguishable. The contract is that the
  external version changes whenever content changes.
- Reseals and rebuilds recompute from live data plus retained delete events;
  resets should be paired across mirrors being compared.
- The scanner never forces a refresh. It harvests and seals only up to what
  the shard's last refresh made visible, so with `refresh_interval: -1` the
  tree lags until the operator refreshes or a flush occurs.
- Comparison requires both trees in the same cluster's `.index_digest`
  (cross-cluster comparison needs an external fetch step — future work).
- Indices with document-level security filtering (DLS/FLS) must not be
  scanned: reader wrappers would distort digests.
- Stale trees of relocated-away allocations are not yet cleaned up
  automatically.
- Replaced and abandoned node generations are retained so in-flight reads and
  delayed writes cannot interfere. Reseals and rebuilds therefore consume extra
  disk space; automatic generation cleanup is not implemented yet.
- Comparison reads are paged; the `_tree` inspection response remains capped at
  10,000 bucket documents and reports `tree_read_limit` on overflow. Same-UUID
  snapshot-restore detection remains a follow-up.
- Refresh responses are checked before opening a PIT. A stronger freshness barrier
  for scanner invalidations across primary promotion/relocation remains a follow-up
  requiring an operation-level design and multi-node tests; PIT consistency alone
  does not establish that freshness guarantee. This limitation predates pagination.
- Descendant queries currently read a whole level within each selected window.
  Batching windows, restricting drill-down to bucket ranges, and explicit client
  timeouts for blocking storage calls remain follow-ups.

## Build & test

```
./gradlew build          # compile + unit tests
./gradlew integTest      # end-to-end suite against a test cluster
./gradlew yamlRestTest   # REST-spec tests
./gradlew run            # local cluster with the plugin, for manual testing
```

With a matching OpenSearch Security plugin ZIP, run the protected-store test:

```sh
./gradlew securityIntegTest -Dsecurity.plugin=/absolute/path/opensearch-security.zip
```

This opt-in task uses temporary transport certificates and the artifact's public
demo `admin` account on a local test cluster. It verifies that direct searches
cannot see protected store documents while plugin-subject comparison and inspection work, and that no PITs
remain afterward. It is not a deployment configuration.

The plugin's additional-permissions resource grants only PIT deletion on
`.index_digest`; it does not grant access to other indices or all PITs.

The integration suite doubles as a demo script: deterministic digests across
segment layouts, divergence localization, missed-delete detection via
tombstone events, late-write rebaselining, and shadow auto-reseal
convergence all run against a real cluster.

## License

Apache License, Version 2.0.
