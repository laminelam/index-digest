/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.persistence;

import org.opensearch.client.Request;
import org.opensearch.client.Response;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.indexdigest.bucket.BucketMath;
import org.opensearch.indexdigest.bucket.BucketReducer;
import org.opensearch.indexdigest.model.BucketDoc;
import org.opensearch.indexdigest.model.ProgressDoc;
import org.opensearch.indexdigest.model.ResealRequestDoc;
import org.opensearch.indexdigest.model.ShardCopyKey;
import org.opensearch.test.rest.OpenSearchRestTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Large, deterministic publications exercise the real PIT reader without thousands of scanner ticks. */
public class DigestPaginationIT extends OpenSearchRestTestCase {
    private static final String INDEX = IndexDigestSystemIndex.INDEX_NAME;
    private static final String WARNING = "this request accesses system indices: [.index_digest], "
            + "but in a future major version, direct access to system indices will be prevented by default";
    private final BucketReducer reducer = new BucketReducer(BucketMath.INSTANCE);
    private String storeUuid;

    public void testSparsePublicationsBeyondTenThousandAndLateDivergence() throws IOException {
        initializeStore();
        ShardCopyKey left = createSource("paged-sparse-left");
        ShardCopyKey right = createSource("paged-sparse-right");
        int windows = Integer.getInteger("tests.digest.windows", 10_003);
        assertTrue(windows > 10_000);
        long lastWindow = (windows - 1) * 2L;
        ProgressDoc leftProgress = progress(left, 1, windows);
        ProgressDoc rightProgress = progress(right, 1, windows);
        for (var entry : Map.of(left, leftProgress, right, rightProgress).entrySet()) {
            writeSparseHistory(entry.getKey(), entry.getValue(), windows);
        }
        refreshStore();
        Map<String, Object> equal = benchmarkCompare("sparse", windows, "paged-sparse-left", "paged-sparse-right", 1);
        assertEquals(Boolean.TRUE, equal.get("equal"));
        assertNoOpenPits();

        BulkWriter replacement = new BulkWriter();
        publish(replacement, right, rightProgress, lastWindow, "resealed",
                sparseNodes(right, lastWindow, "bb"));
        replacement.flush();
        refreshStore();
        Map<String, Object> different = compare("paged-sparse-left", "paged-sparse-right", 1, 1);
        assertEquals(Boolean.FALSE, different.get("equal"));
        Map<String, Object> comparison = firstComparison(different);
        assertEquals(1, list(comparison, "mismatches").size());
        assertEquals(lastWindow, ((Number) map(list(comparison, "mismatches").get(0)).get("bucket_id")).longValue());
        assertEquals(Boolean.FALSE, comparison.get("truncated"));

        ResealRequestDoc pending = ResealRequestDoc.pending(right.indexUUID, 0, right.allocationId, lastWindow, 1);
        BulkWriter repair = new BulkWriter();
        repair.add(pending.id, pending.toSource());
        repair.flush();
        refreshStore();
        Map<String, Object> blocked = compare("paged-sparse-left", "paged-sparse-right", 1, 1);
        assertEquals(Boolean.FALSE, blocked.get("comparable"));
        assertEquals("pending_reseal", firstComparison(blocked).get("reason"));
        assertNoOpenPits();
    }

    public void testSparseSizeSeries() throws IOException {
        assumeTrue("opt-in size series", org.opensearch.common.Booleans.parseBoolean(System.getProperty("tests.digest.series", "false")));
        for (int windows : new int[] { 25_000, 50_000, 100_003, 200_003 }) {
            initializeStore();
            String leftName = "benchmark-left-" + windows;
            String rightName = "benchmark-right-" + windows;
            for (String name : List.of(leftName, rightName)) {
                ShardCopyKey key = createSource(name);
                writeSparseHistory(key, progress(key, 1, windows), windows);
            }
            refreshStore();
            assertEquals(Boolean.TRUE, benchmarkCompare("sparse", windows, leftName, rightName, 1).get("equal"));
            assertNoOpenPits();
        }
    }

    private void writeSparseHistory(ShardCopyKey key, ProgressDoc progress, int windows) throws IOException {
        BulkWriter bulk = new BulkWriter();
        for (int w = 0; w < windows; w++) {
            long window = w * 2L;
            List<BucketDoc> nodes = w == windows - 1 ? sparseNodes(key, window, "aa") : List.of();
            publish(bulk, key, progress, window, "nodes-" + w, nodes);
        }
        bulk.add(progress.id, progress.toSource());
        bulk.flush();
    }

    public void testDescendantsBeyondTenThousandAndMismatchBudget() throws IOException {
        initializeStore();
        ShardCopyKey left = createSource("paged-dense-left");
        ShardCopyKey right = createSource("paged-dense-right");
        int level = 14;
        for (ShardCopyKey key : List.of(left, right)) {
            List<BucketDoc> nodes = denseNodes(key, level, false);
            ProgressDoc progress = progress(key, level, 1);
            BulkWriter bulk = new BulkWriter();
            publish(bulk, key, progress, 0, "original", nodes);
            bulk.add(progress.id, progress.toSource());
            bulk.flush();
        }
        refreshStore();
        assertEquals(Boolean.TRUE, benchmarkCompare("dense", 1 << level, "paged-dense-left", "paged-dense-right", 0).get("equal"));
        assertNoOpenPits();

        BulkWriter reseal = new BulkWriter();
        publish(reseal, right, progress(right, level, 1), 0, "replacement", denseNodes(right, level, true));
        reseal.flush();
        refreshStore();
        Map<String, Object> limited = firstComparison(compare("paged-dense-left", "paged-dense-right", 0, 1));
        assertEquals(Boolean.FALSE, limited.get("equal"));
        assertEquals(Boolean.TRUE, limited.get("truncated"));
        assertEquals(10_000L, ((Number) map(list(limited, "mismatches").get(0)).get("bucket_id")).longValue());
        Map<String, Object> localized = firstComparison(compare("paged-dense-left", "paged-dense-right", level, 100));
        assertEquals(2, list(localized, "mismatches").size());
        assertEquals(Boolean.FALSE, localized.get("truncated"));
        assertNoOpenPits();
    }

    private List<BucketDoc> sparseNodes(ShardCopyKey key, long window, String digest) {
        BucketDoc leaf = leaf(key, window, digest);
        return List.of(leaf, reducer.reduce(key, 1, window, List.of(leaf), window + 2));
    }

    public void testMoreThanOnePageOfNonEmptyWindowsBelowTopLevel() throws IOException {
        initializeStore();
        ShardCopyKey left = createSource("paged-many-left");
        ShardCopyKey right = createSource("paged-many-right");
        int windows = DigestReadSession.PAGE_SIZE + 3;
        for (ShardCopyKey key : List.of(left, right)) {
            ProgressDoc progress = progress(key, 1, windows);
            BulkWriter bulk = new BulkWriter();
            for (int w = 0; w < windows; w++) publish(bulk, key, progress, w * 2L, "nodes-" + w, sparseNodes(key, w * 2L, "aa"));
            bulk.add(progress.id, progress.toSource());
            bulk.flush();
        }
        refreshStore();
        assertEquals(Boolean.TRUE, compare("paged-many-left", "paged-many-right", 0, 1).get("equal"));
        long last = (windows - 1) * 2L;
        BulkWriter replacement = new BulkWriter();
        publish(replacement, right, progress(right, 1, windows), last, "changed", sparseNodes(right, last, "bb"));
        replacement.flush();
        refreshStore();
        Map<String, Object> difference = firstComparison(compare("paged-many-left", "paged-many-right", 0, 1));
        assertEquals(Boolean.FALSE, difference.get("equal"));
        assertEquals(last, ((Number) map(list(difference, "mismatches").get(0)).get("bucket_id")).longValue());
        assertNoOpenPits();
    }

    private List<BucketDoc> denseNodes(ShardCopyKey key, int maxLevel, boolean divergent) {
        List<BucketDoc> current = new ArrayList<>();
        for (int i = 0; i < (1 << maxLevel); i++) {
            current.add(leaf(key, i, divergent && (i == 10_000 || i == 10_001) ? "bb" : "aa"));
        }
        List<BucketDoc> all = new ArrayList<>(current);
        for (int level = 1; level <= maxLevel; level++) {
            List<BucketDoc> parents = new ArrayList<>();
            for (int i = 0; i < current.size(); i += 2) {
                parents.add(reducer.reduce(key, level, current.get(i).bucketId,
                        current.subList(i, i + 2), 1L << maxLevel));
            }
            all.addAll(parents);
            current = parents;
        }
        return all;
    }

    private BucketDoc leaf(ShardCopyKey key, long bucket, String digest) {
        return new BucketDoc("leaf-" + key.indexUUID + "-" + bucket, key.indexUUID, 0, key.allocationId,
                0, bucket, true, bucket, bucket + 1, digest, 1, 0, bucket + 1);
    }

    private ProgressDoc progress(ShardCopyKey key, int maxLevel, int windows) {
        return ProgressDoc.initialForShardCopy(key, 1, 0, maxLevel, 4)
                .advance(1, windows * (1L << maxLevel) - 1)
                .withStorage(new ProgressDoc.StorageState(storeUuid, "epoch", 0, -2, 0));
    }

    private void publish(BulkWriter bulk, ShardCopyKey key, ProgressDoc progress, long window,
                         String generation, List<BucketDoc> nodes) throws IOException {
        for (BucketDoc node : nodes) {
            Map<String, Object> source = node.toSource();
            source.put("node_generation", generation);
            bulk.add(node.id + ":" + generation, source);
        }
        bulk.add(WindowPublication.id(progress, window), WindowPublication.create(progress, window, generation, nodes).toSource(key));
    }

    private void initializeStore() throws IOException {
        Request settings = new Request("PUT", "/_cluster/settings");
        settings.setJsonEntity("{\"persistent\":{\"plugins.index_digest.enabled\":false,\"plugins.index_digest.auto_reseal\":false}}");
        client().performRequest(settings);
        if (perform(new Request("HEAD", "/" + INDEX)).getStatusLine().getStatusCode() == 200) {
            perform(new Request("DELETE", "/" + INDEX));
        }
        Request create = new Request("PUT", "/" + INDEX);
        try (var mapping = IndexDigestIndexDao.systemIndexMapping()) {
            create.setJsonEntity("{\"settings\":{\"number_of_shards\":1,\"number_of_replicas\":0},\"mappings\":"
                    + BytesReference.bytes(mapping).utf8ToString() + "}");
        }
        perform(create);
        storeUuid = indexUuid(INDEX);
    }

    private ShardCopyKey createSource(String index) throws IOException {
        Request create = new Request("PUT", "/" + index);
        create.setJsonEntity("{\"settings\":{\"number_of_shards\":1,\"number_of_replicas\":0}}");
        client().performRequest(create);
        Map<String, Object> state = entityAsMap(client().performRequest(new Request("GET", "/_cluster/state/routing_table/" + index)));
        Map<String, Object> shards = map(map(map(map(state.get("routing_table")).get("indices")).get(index)).get("shards"));
        Map<String, Object> copy = map(((List<?>) shards.get("0")).get(0));
        return new ShardCopyKey(indexUuid(index), 0, (String) map(copy.get("allocation_id")).get("id"));
    }

    private String indexUuid(String index) throws IOException {
        Map<String, Object> body = entityAsMap(perform(new Request("GET", "/" + index + "/_settings")));
        return (String) map(map(map(body.get(index)).get("settings")).get("index")).get("uuid");
    }

    private Map<String, Object> compare(String left, String right, int rootLevel, int budget) throws IOException {
        Request request = new Request("GET", "/_plugins/_index_digest/_compare");
        request.addParameter("left_index", left);
        request.addParameter("right_index", right);
        request.addParameter("root_level", Integer.toString(rootLevel));
        request.addParameter("max_mismatches", Integer.toString(budget));
        return entityAsMap(client().performRequest(request));
    }

    private void refreshStore() throws IOException {
        perform(new Request("POST", "/" + INDEX + "/_refresh"));
    }

    /** Opt-in whole-node heap sampling; not an isolated allocation or retained-heap measurement. */
    private Map<String, Object> benchmarkCompare(String shape, int records, String left, String right, int level) throws IOException {
        if (org.opensearch.common.Booleans.parseBoolean(System.getProperty("tests.digest.benchmark", "false")) == false) {
            return compare(left, right, level, 100);
        }
        Map<String, Object> result = null;
        assertEquals(Boolean.TRUE, compare(left, right, level, 100).get("equal")); // Untimed warm-up.
        try (var executor = java.util.concurrent.Executors.newSingleThreadExecutor()) {
            for (int run = 0; run < 5; run++) {
                long before = heapUsed();
                long peak = before;
                long start = System.nanoTime();
                var comparison = executor.submit(() -> compare(left, right, level, 100));
                while (true) {
                    try {
                        result = comparison.get(25, java.util.concurrent.TimeUnit.MILLISECONDS);
                        break;
                    } catch (java.util.concurrent.TimeoutException e) {
                        peak = Math.max(peak, heapUsed());
                    }
                }
                long elapsed = (System.nanoTime() - start) / 1_000_000;
                long after = heapUsed();
                logger.info("digest benchmark shape={} records_per_side={} run={} latency_ms={} heap_before_bytes={} "
                                + "sampled_heap_peak_bytes={} heap_after_bytes={}",
                        shape, records, run, elapsed, before, Math.max(peak, after), after);
                assertEquals(Boolean.TRUE, result.get("equal"));
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(e);
        } catch (java.util.concurrent.ExecutionException e) {
            throw new IOException(e.getCause());
        }
        return result;
    }

    private long heapUsed() throws IOException {
        Request stats = new Request("GET", "/_nodes/_local/stats/jvm");
        stats.addParameter("filter_path", "nodes.*.jvm.mem.heap_used_in_bytes");
        Map<String, Object> nodes = map(entityAsMap(client().performRequest(stats)).get("nodes"));
        Map<String, Object> node = map(nodes.values().iterator().next());
        return ((Number) map(map(node.get("jvm")).get("mem")).get("heap_used_in_bytes")).longValue();
    }

    private void assertNoOpenPits() throws IOException {
        Map<String, Object> pits = entityAsMap(perform(new Request("GET", "/_search/point_in_time/_all")));
        assertTrue(pits.toString(), list(pits, "pits").isEmpty());
    }

    private Response perform(Request request) throws IOException {
        var options = request.getOptions().toBuilder();
        options.setWarningsHandler(warnings -> warnings.stream().anyMatch(warning -> WARNING.equals(warning) == false));
        request.setOptions(options);
        return client().performRequest(request);
    }

    private static Map<String, Object> firstComparison(Map<String, Object> result) {
        return map(map(list(result, "shards").get(0)).get("comparison"));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> map(Object value) { return (Map<String, Object>) value; }

    @SuppressWarnings("unchecked")
    private static List<Object> list(Map<String, Object> value, String field) { return (List<Object>) value.get(field); }

    private static String json(Map<String, Object> source) throws IOException {
        try (var builder = XContentFactory.jsonBuilder()) {
            return BytesReference.bytes(builder.map(source)).utf8ToString();
        }
    }

    private final class BulkWriter {
        private final StringBuilder body = new StringBuilder();
        private int count;

        void add(String id, Map<String, Object> source) throws IOException {
            body.append(json(Map.of("index", Map.of("_index", INDEX, "_id", id)))).append('\n');
            body.append(json(source)).append('\n');
            if (++count == 512) flush();
        }

        void flush() throws IOException {
            if (count == 0) return;
            Request bulk = new Request("POST", "/_bulk");
            bulk.setJsonEntity(body.toString());
            assertEquals(Boolean.FALSE, entityAsMap(perform(bulk)).get("errors"));
            body.setLength(0);
            count = 0;
        }
    }
}
