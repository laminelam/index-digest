# Digest comparison pagination

## Scope

`DigestPaginationIT` seeds deterministic published trees in a real OpenSearch
cluster. The scanner is disabled; fixture construction is outside the measured
comparison. The tests exercise the plugin's REST endpoint, including PIT
creation, coverage validation, root/descendant reads, and PIT deletion.

- Sparse: 10,003 (or a configurable larger number of) publications per side,
  with only the final window nonempty.
- Dense: 16,384 leaves and their complete binary hierarchy per side. Comparing
  at leaf level forces pagination within a single published node generation.
- Separate assertions check late divergence, top-down localization,
  mismatch-budget truncation, pending repairs, and no leaked PITs.

The benchmark is opt-in; normal tests assert correctness without latency or
heap thresholds. One untimed warm-up precedes five measured equal comparisons
per shape. JVM heap-in-use is sampled through the nodes stats API between 25 ms waits.

## Reproduce

Use the project's supported JDK and Gradle wrapper:

```sh
./gradlew integTest --tests '*DigestPaginationIT' \
  -Dtests.digest.benchmark=true --rerun-tasks

./gradlew integTest --tests '*DigestPaginationIT' \
  -Dtests.digest.benchmark=true -Dtests.digest.windows=100003 --rerun-tasks

./gradlew integTest --tests '*DigestPaginationIT.testSparseSizeSeries' \
  -Dtests.digest.benchmark=true -Dtests.digest.series=true -Dtests.seed=A915A5BCBE08B1BE
```

Results are logged as `digest benchmark` records in
`build/test-results/integTest/TEST-org.opensearch.indexdigest.persistence.DigestPaginationIT.xml`.
Each record includes latency, baseline heap, sampled peak heap, and ending heap.
Sampled peaks can miss shorter allocation bursts. These are whole-node heap
occupancies, including indexing/merge/search infrastructure and garbage not yet
collected, not isolated comparison allocations or retained-heap measurements.
OpenSearch's JVM statistics are cached (one second by default), so polling every
25 ms does not provide 25 ms heap resolution, especially for subsecond compares.

When reporting results, include the JDK vendor and version, OpenSearch version,
host specifications, shard and replica counts, heap size, and test seed. Report
all measured samples and medians, excluding warm-up.

## A/B Method

The size series uses 25,000, 50,000, 100,003, and 200,003 windows per side in
that order, each with one nonempty final window. Both variants use the same test
seed, fixtures, page size, shared PIT, streaming validation, and warm-up policy.
Variant A temporarily uses `trackTotalHits(true)` on every page; variant B uses
`trackTotalHits(total < 0)`. Each variant starts a fresh test cluster. Only this
counting expression differs in the production code used by the two runs.

The timing-free `DigestReadFailureTests.testComparisonSearchCountAndFirstPageTotals`
regression separately captures actual requests. It checks one shared PIT, named
store searches, exact totals only on first pages, and the expected page count.

## Resource bounds

The reader uses 512-hit pages per active iterator. Comparison merges two
ordered streams; it does not retain a list or map of all historical roots or
publications. Descendants are read one window/generation at a time, validating
the published count before accepting a complete read. Tree depth and the
mismatch budget bound recursive state and output. The bound is in records,
not bytes; source size, server search memory, circuit breakers, and concurrent
requests still matter.

Each shard pair shares one primary PIT, with a two-minute idle keep-alive renewed
by searches. Both sides' progress and store UUIDs are checked before it is opened.
The dynamic `plugins.index_digest.max_concurrent_digest_requests` setting bounds queued/running
`_compare` or `_tree` requests per node (default four, minimum one), with HTTP
429 for excess requests. Shard pairs are processed sequentially.
Long reads retain Lucene segments; expired or lost contexts fail closed, rather
than reopening against a newer view. Explicit close is attempted on every exit.

Coverage validation is a single pass through publication metadata in the selected
range. Exact totals are requested on each query's first page only. A request-capture
test checks `ceil(N / 512) + 2` searches per side for an equal sparse comparison
(the two additional queries read progress and pending repairs).
Latency is not logarithmic in the length of retained history.
Low-root-level comparison and divergent dense windows may require many queries;
drill-down currently revalidates a selected generation's complete level for each
requested subrange. Cross-node load, failover, and long-running merge pressure
need separate soak/production measurements.
