/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest;

import org.opensearch.client.Request;
import org.opensearch.client.Response;
import org.opensearch.client.ResponseException;
import org.opensearch.indexdigest.model.ResealRequestDoc;
import org.opensearch.indexdigest.persistence.IndexDigestIds;
import org.opensearch.test.rest.OpenSearchRestTestCase;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * End-to-end flow against a real cluster with the plugin installed:
 * index versioned docs, scan, inspect the tree, compare two indices,
 * inject divergence, and assert the compare localizes it to the exact
 * leaf bucket.
 *
 * Level geometry (node defaults): min_level=10 (leaf span 1024),
 * max_level=20 (top window span 1,048,576), guard_windows=1. A frontier
 * doc in window 3 therefore seals windows 0 and 1.
 */
public class IndexDigestIT extends OpenSearchRestTestCase {

    private static final long WINDOW = 1L << 20;
    private static final long LEAF = 1L << 10;
    private static final long FRONTIER_VERSION = 3 * WINDOW + 7;
    private static final String SYSTEM_INDEX_ACCESS_WARNING = "this request accesses system indices: [.index_digest], "
            + "but in a future major version, direct access to system indices will be prevented by default";

    public void testWholeIndexComparisonDiscoversAllPrimaryShards() throws IOException {
        String left = "index-digest-whole-equal-a";
        String right = "index-digest-whole-equal-b";
        configurePlugin(left, right);
        createVersionedIndex(left, 2, null);
        createVersionedIndex(right, 2, null);
        for (int shard = 0; shard < 2; shard++) {
            String routing = routingForShard(left, shard);
            for (String index : List.of(left, right)) {
                indexRoutedDoc(index, "shared-" + shard, 1000, routing);
                indexRoutedDoc(index, "frontier-" + shard, FRONTIER_VERSION, routing);
            }
        }
        refresh(left);
        refresh(right);
        runOnce();

        Map<String, Object> result = compareIndices(left, right, 100, true);
        assertEquals("index", result.get("mode"));
        assertEquals("primary", result.get("copy_selection"));
        assertEquals(Boolean.TRUE, result.get("comparable"));
        assertEquals(Boolean.TRUE, result.get("equal"));
        assertEquals(2, ((Number) result.get("shard_count")).intValue());
        assertEquals(0, ((Number) result.get("divergent_shards")).intValue());
        assertEquals(0, ((Number) result.get("unavailable_shards")).intValue());
        assertEquals(2, list(result, "shards").size());
    }

    @SuppressWarnings("unchecked")
    public void testWholeIndexComparisonLocalizesDivergenceAndBoundsTotalMismatches() throws IOException {
        String left = "index-digest-whole-div-a";
        String right = "index-digest-whole-div-b";
        configurePlugin(left, right);
        Request disableHealing = new Request("PUT", "/_cluster/settings");
        disableHealing.setJsonEntity("{\"persistent\":{\"plugins.index_digest.auto_reseal\":false}}");
        client().performRequest(disableHealing);
        createVersionedIndex(left, 2, null);
        createVersionedIndex(right, 2, null);
        for (int shard = 0; shard < 2; shard++) {
            String routing = routingForShard(left, shard);
            for (String index : List.of(left, right)) {
                indexRoutedDoc(index, "shared-" + shard, 1000, routing);
                indexRoutedDoc(index, "frontier-" + shard, FRONTIER_VERSION, routing);
            }
            indexRoutedDoc(left, "extra-" + shard, 5000, routing);
        }
        refresh(left);
        refresh(right);
        runOnce();

        Map<String, Object> result = compareIndices(left, right, 100, false);
        assertEquals(Boolean.TRUE, result.get("comparable"));
        assertEquals(Boolean.FALSE, result.get("equal"));
        assertEquals(2, ((Number) result.get("divergent_shards")).intValue());
        assertEquals(2, ((Number) result.get("mismatch_count")).intValue());
        for (int shard = 0; shard < 2; shard++) {
            Map<String, Object> shardResult = (Map<String, Object>) list(result, "shards").get(shard);
            assertEquals(shard, ((Number) shardResult.get("shard_id")).intValue());
            Map<String, Object> comparison = sub(shardResult, "comparison");
            Map<String, Object> mismatch = (Map<String, Object>) list(comparison, "mismatches").get(0);
            assertEquals(Boolean.TRUE, mismatch.get("leaf"));
            assertEquals(4096L, ((Number) mismatch.get("bucket_id")).longValue());
            assertEquals("missing_right", mismatch.get("reason"));
            assertFalse(sub(mismatch, "left").containsKey("digest"));
        }
        Map<String, Object> limited = compareIndices(left, right, 1, true);
        assertEquals(Boolean.TRUE, limited.get("truncated"));
        assertEquals(Boolean.FALSE, limited.get("comparable"));
        assertEquals(Boolean.FALSE, limited.get("equal"));
        assertEquals(1, ((Number) limited.get("mismatch_count")).intValue());
        Map<String, Object> skipped = (Map<String, Object>) list(limited, "shards").get(1);
        assertEquals("mismatch_limit_reached", skipped.get("reason"));
    }

    @SuppressWarnings("unchecked")
    public void testWholeIndexComparisonReportsMissingProgress() throws IOException {
        String left = "index-digest-whole-missing-a";
        String right = "index-digest-whole-missing-b";
        configurePlugin(left, right);
        createVersionedIndex(left, 2, null);
        createVersionedIndex(right, 2, null);
        Map<String, Object> result = compareIndices(left, right, 100, true);
        assertEquals(Boolean.FALSE, result.get("comparable"));
        assertEquals(Boolean.FALSE, result.get("equal"));
        assertEquals(2, ((Number) result.get("unavailable_shards")).intValue());
        for (Object shard : list(result, "shards")) {
            assertEquals("missing_progress", sub((Map<String, Object>) shard, "comparison").get("reason"));
        }
    }

    public void testWholeIndexComparisonRejectsIncompatibleLayouts() throws IOException {
        String left = "index-digest-whole-layout-a";
        String right = "index-digest-whole-layout-b";
        String other = "index-digest-whole-layout-c";
        configurePlugin(left, right, other);
        createVersionedIndex(left, 2, "\"number_of_routing_shards\":4");
        createVersionedIndex(right, 3, null);
        createVersionedIndex(other, 2, "\"number_of_routing_shards\":8");
        ResponseException shards = expectThrows(ResponseException.class, () -> compareIndices(left, right, 100, true));
        assertEquals(400, shards.getResponse().getStatusLine().getStatusCode());
        assertTrue(shards.getMessage().contains("incompatible_shard_counts"));
        ResponseException routing = expectThrows(ResponseException.class, () -> compareIndices(left, other, 100, true));
        assertEquals(400, routing.getResponse().getStatusLine().getStatusCode());
        assertTrue(routing.getMessage().contains("incompatible_routing"));
    }

    private Map<String, Object> compareIndices(String left, String right, int maxMismatches, boolean includeDigest) throws IOException {
        Request request = new Request("GET", "/_plugins/_index_digest/_compare");
        request.addParameter("left_index", left);
        request.addParameter("right_index", right);
        request.addParameter("max_mismatches", Integer.toString(maxMismatches));
        request.addParameter("include_digest", Boolean.toString(includeDigest));
        return entityAsMap(client().performRequest(request));
    }

    @SuppressWarnings("unchecked")
    private String routingForShard(String index, int shard) throws IOException {
        for (int i = 0; i < 100; i++) {
            String routing = "route-" + i;
            Request request = new Request("GET", "/" + index + "/_search_shards");
            request.addParameter("routing", routing);
            Map<String, Object> state = entityAsMap(client().performRequest(request));
            List<Object> copies = (List<Object>) list(state, "shards").get(0);
            Map<String, Object> primary = (Map<String, Object>) copies.get(0);
            if (((Number) primary.get("shard")).intValue() == shard) {
                return routing;
            }
        }
        throw new AssertionError("no routing key found for shard " + shard);
    }

    private void indexRoutedDoc(String index, String id, long version, String routing) throws IOException {
        Request request = new Request("PUT", "/" + index + "/_doc/" + id);
        request.addParameter("routing", routing);
        request.setJsonEntity("{\"version_ts\":" + version + "}");
        client().performRequest(request);
    }

    public void testDigestsAreDeterministicAcrossSegmentLayoutsAndUpdates() throws IOException {
        String left = "index-digest-det-a";
        String right = "index-digest-det-b";
        configurePlugin(left, right);
        createVersionedIndex(left);
        createVersionedIndex(right);

        // Left: one segment per doc, and doc "u" reaches 2500 via an update.
        indexDoc(left, "d1", 1000);
        refresh(left);
        indexDoc(left, "u", 1500);
        refresh(left);
        indexDoc(left, "u", 2500);
        refresh(left);
        indexDoc(left, "d2", 500_000);
        refresh(left);
        indexDoc(left, "frontier", FRONTIER_VERSION);
        refresh(left);

        // Right: same final logical state, single segment.
        indexDoc(right, "d1", 1000);
        indexDoc(right, "u", 2500);
        indexDoc(right, "d2", 500_000);
        indexDoc(right, "frontier", FRONTIER_VERSION);
        refresh(right);
        forceMerge(right);

        runOnce();

        Map<String, Object> compare = compare(left, right);
        assertEquals(Boolean.TRUE, compare.get("comparable"));
        assertEquals(Boolean.TRUE, compare.get("equal"));
        assertEquals(0, ((Number) compare.get("mismatch_count")).intValue());

        Map<String, Object> leftSide = sub(compare, "left");
        Map<String, Object> rightSide = sub(compare, "right");
        assertEquals(Boolean.TRUE, leftSide.get("progress_found"));
        assertEquals(
                ((Number) leftSide.get("last_sealed_leaf_bucket")).longValue(),
                ((Number) rightSide.get("last_sealed_leaf_bucket")).longValue()
        );
    }

    public void testCompareLocalizesDivergenceToLeafBucket() throws IOException {
        String left = "index-digest-div-a";
        String right = "index-digest-div-b";
        configurePlugin(left, right);
        createVersionedIndex(left);
        createVersionedIndex(right);

        for (String index : List.of(left, right)) {
            indexDoc(index, "shared-1", 1000);
            indexDoc(index, "shared-2", 250_000);
            indexDoc(index, "frontier", FRONTIER_VERSION);
        }
        long divergentVersion = 5000;
        indexDoc(left, "only-in-left", divergentVersion);
        refresh(left);
        refresh(right);

        runOnce();

        Map<String, Object> compare = compare(left, right);
        assertEquals(Boolean.TRUE, compare.get("comparable"));
        assertEquals(Boolean.FALSE, compare.get("equal"));
        assertTrue(((Number) compare.get("mismatch_count")).intValue() >= 1);

        long expectedLeafBucket = (divergentVersion >> 10) << 10;
        boolean localized = false;
        for (Object o : list(compare, "mismatches")) {
            @SuppressWarnings("unchecked")
            Map<String, Object> mismatch = (Map<String, Object>) o;
            if (Boolean.TRUE.equals(mismatch.get("leaf"))
                    && ((Number) mismatch.get("bucket_id")).longValue() == expectedLeafBucket) {
                assertEquals("missing_right", mismatch.get("reason"));
                localized = true;
            }
        }
        assertTrue(
                "compare must localize the divergence to leaf bucket " + expectedLeafBucket,
                localized
        );

        // Idempotence: rescanning sealed windows must not change the verdict.
        runOnce();
        Map<String, Object> again = compare(left, right);
        assertEquals(Boolean.FALSE, again.get("equal"));
        assertEquals(
                ((Number) compare.get("mismatch_count")).intValue(),
                ((Number) again.get("mismatch_count")).intValue()
        );
    }

    public void testMissedDeleteIsDetectedViaTombstoneEvents() throws IOException {
        String left = "index-digest-del-a";
        String right = "index-digest-del-b";
        configurePlugin(left, right);
        createVersionedIndex(left);
        createVersionedIndex(right);

        // Round 1: identical docs on both sides; a window-2 frontier seals
        // window 0 with the ADD entries for x, y and shared on both sides.
        for (String index : List.of(left, right)) {
            indexDoc(index, "x", 100_000);
            indexDoc(index, "y", 150_000);
            indexDoc(index, "shared", 200_000);
            indexDoc(index, "frontier-1", 2 * WINDOW + 7);
            refresh(index);
        }
        runOnce();
        assertEquals(Boolean.TRUE, compare(left, right).get("equal"));

        // Round 2: window 0 is sealed on both sides. Delete of x replicates to
        // BOTH sides; delete of y reaches only the left side. Both deletes carry
        // fresh external versions in the still-open window 1, and a window-4
        // frontier seals it.
        long xDeleteVersion = WINDOW + 400_000;
        long yDeleteVersion = WINDOW + 500_000;
        deleteDocExternal(left, "x", xDeleteVersion);
        deleteDocExternal(right, "x", xDeleteVersion);
        deleteDocExternal(left, "y", yDeleteVersion);
        indexDoc(left, "frontier-2", 4 * WINDOW + 7);
        indexDoc(right, "frontier-2", 4 * WINDOW + 7);
        refresh(left);
        refresh(right);

        runOnce();

        Map<String, Object> compare = compare(left, right);
        assertEquals(Boolean.TRUE, compare.get("comparable"));
        assertEquals(Boolean.FALSE, compare.get("equal"));

        long yLeafBucket = (yDeleteVersion >> 10) << 10;
        long xLeafBucket = (xDeleteVersion >> 10) << 10;
        boolean localized = false;
        for (Object o : list(compare, "mismatches")) {
            @SuppressWarnings("unchecked")
            Map<String, Object> mismatch = (Map<String, Object>) o;
            long bucketId = ((Number) mismatch.get("bucket_id")).longValue();
            // x's delete event exists identically on both sides: never divergent.
            assertNotEquals(xLeafBucket, bucketId);
            // Window 0 stays sealed and identical on both sides: x and y keep
            // their ADD entries there (the "shadow"), and the deletes appear
            // only as events in window 1 -- appends, not mutations.
            assertTrue("window 0 must not be reported divergent", bucketId >= WINDOW);
            if (Boolean.TRUE.equals(mismatch.get("leaf")) && bucketId == yLeafBucket) {
                assertEquals("missing_right", mismatch.get("reason"));
                localized = true;
            }
        }
        assertTrue("missed delete must surface as a leaf mismatch at bucket " + yLeafBucket, localized);

        // Replaying the missed delete AFTER the right side sealed that window
        // is a late event (below its watermark). The repair is surgical: only
        // the window holding that version is resealed, and it refolds the now-
        // present delete event -- so the two sides CONVERGE, without rebuilding
        // any of the older history.
        deleteDocExternal(right, "y", yDeleteVersion);
        refresh(right);
        runOnce();   // detects the late event, requests the reseal
        runOnce();   // executes it

        Map<String, Object> repaired = wait_equal_helper(left, right);
        assertEquals(Boolean.TRUE, repaired.get("comparable"));
        assertEquals(
                "targeted reseal must converge the two sides after a late delete replay",
                Boolean.TRUE,
                repaired.get("equal")
        );
    }

    /** Polls compare until the trees are equal, or fails after a bounded wait. */
    private Map<String, Object> wait_equal_helper(String left, String right) throws IOException {
        Map<String, Object> last = null;
        for (int i = 0; i < 6; i++) {
            last = compare(left, right);
            if (Boolean.TRUE.equals(last.get("equal"))) {
                return last;
            }
            runOnce();
        }
        return last;
    }

    public void testLateWriteIsRepairedByTargetedReseal() throws IOException {
        String index = "index-digest-late-a";
        configurePlugin(index);
        createVersionedIndex(index);

        indexDoc(index, "d1", 1000);
        indexDoc(index, "d2", 2000);
        indexDoc(index, "frontier", FRONTIER_VERSION);
        refresh(index);
        runOnce();

        Map<String, Object> before = tree(index, 20, 0);
        assertEquals(2L, ((Number) sub(before, "root").get("doc_count")).longValue());

        // Contract violation: a write BELOW the sealed watermark. The scanner
        // detects it (new seq_no, old version) and repairs ONLY the window that
        // contains it - the rest of the tree is never rebuilt.
        indexDoc(index, "late", 3000);
        refresh(index);
        runOnce();   // detects, requests the reseal
        runOnce();   // executes it

        Map<String, Object> after = tree(index, 20, 0);
        assertEquals(
                "late write must be folded into the rebuilt window",
                3L,
                ((Number) sub(after, "root").get("doc_count")).longValue()
        );
        assertNotEquals(
                "the rebuilt digest must differ from the pre-late-write digest",
                sub(before, "root").get("digest"),
                sub(after, "root").get("digest")
        );

        // Idempotence: the detector must not re-fire on the folded doc.
        runOnce();
        Map<String, Object> stable = tree(index, 20, 0);
        assertEquals(sub(after, "root").get("digest"), sub(stable, "root").get("digest"));
        assertEquals(3L, ((Number) sub(stable, "root").get("doc_count")).longValue());
    }

    public void testSealTimingShadowIsAutoResealedToConvergence() throws IOException {
        String left = "index-digest-shadow-a";
        String right = "index-digest-shadow-b";
        createVersionedIndex(left);
        createVersionedIndex(right);

        // Identical docs on both sides, but only LEFT is allowlisted first, so
        // only LEFT seals windows 0..2 while x is still alive.
        for (String index : List.of(left, right)) {
            indexDoc(index, "x", 100_000);
            indexDoc(index, "shared", 200_000);
            indexDoc(index, "frontier", 4 * WINDOW + 7);
            refresh(index);
        }
        configurePlugin(left);
        runOnce();

        // The delete replicates to BOTH sides (fresh external version in the
        // still-open window 3), landing between the two sides' seal moments.
        long deleteVersion = 3 * WINDOW + 100_000;
        deleteDocExternal(left, "x", deleteVersion);
        deleteDocExternal(right, "x", deleteVersion);
        refresh(left);
        refresh(right);

        // Now RIGHT seals the same windows - without x. The classic shadow.
        configurePlugin(left, right);
        runOnce();

        long xAddBucket = (100_000L >> 10) << 10;
        Map<String, Object> mismatched = compare(left, right);
        assertEquals(Boolean.TRUE, mismatched.get("comparable"));
        assertEquals(Boolean.FALSE, mismatched.get("equal"));
        boolean shadowSeen = false;
        for (Object o : list(mismatched, "mismatches")) {
            @SuppressWarnings("unchecked")
            Map<String, Object> mismatch = (Map<String, Object>) o;
            if (((Number) mismatch.get("bucket_id")).longValue() == xAddBucket) {
                assertEquals("missing_right", mismatch.get("reason"));
                shadowSeen = true;
            }
        }
        assertTrue("the seal-timing shadow must surface at x's ADD bucket", shadowSeen);
        // ... and the compare must have requested automatic healing for EXACTLY
        // the shadowed window - no spurious extras.
        List<Object> requestedWindows = list(mismatched, "reseal_requested_windows");
        assertEquals("exactly one window must be requested", 1, requestedWindows.size());
        assertEquals(0L, ((Number) requestedWindows.get(0)).longValue());

        // Next scan tick executes the reseal on both sides; the shadow
        // dissolves because both recompute window 0 from current reality.
        runOnce();

        Map<String, Object> healed = compare(left, right);
        assertEquals(Boolean.TRUE, healed.get("comparable"));
        assertEquals("auto-reseal must converge the timing artifact", Boolean.TRUE, healed.get("equal"));
        assertTrue(list(healed, "reseal_requested_windows").isEmpty());
    }

    /**
     * Pins the safety half of the visibility bound. The scanner's bookmark must
     * never pass an operation the reader it holds cannot see, or that
     * operation's delete tombstone is skipped forever.
     * <p>
     * With scheduled refresh disabled, a flush refreshes only the engine's
     * INTERNAL reader and advances the last-refreshed checkpoint, while the
     * EXTERNAL reader still predates the delete. A scanner reading through the
     * external reader would see the bound move, find no tombstone, advance its
     * bookmark past it, and lose the delete permanently - and the two sides
     * would then compare EQUAL despite one having deleted x.
     */
    public void testUnrefreshedDeleteIsNotSkippedByBookmark() throws IOException {
        String left = "index-digest-vis-a";
        String right = "index-digest-vis-b";
        configurePlugin(left, right);
        createVersionedIndex(left, "\"refresh_interval\":\"-1\"");
        createVersionedIndex(right, "\"refresh_interval\":\"-1\"");

        // Round 1: identical, sealed window 0 on both sides.
        for (String index : List.of(left, right)) {
            indexDoc(index, "x", 100_000);
            indexDoc(index, "shared", 200_000);
            indexDoc(index, "frontier-1", 2 * WINDOW + 7);
            refresh(index);
        }
        runOnce();
        assertEquals(Boolean.TRUE, compare(left, right).get("equal"));

        // Round 2: x is deleted on LEFT only. No refresh anywhere - only a
        // flush on the left, which moves the internal reader and the refreshed
        // checkpoint but leaves the external reader where it was.
        long xDeleteVersion = WINDOW + 400_000;
        deleteDocExternal(left, "x", xDeleteVersion);
        indexDoc(left, "frontier-2", 4 * WINDOW + 7);
        indexDoc(right, "frontier-2", 4 * WINDOW + 7);
        flush(left);
        runOnce();   // the bookmark may only pass the tombstone if it was harvested

        // Everything becomes visible everywhere; both sides seal window 1.
        refresh(left);
        refresh(right);
        runOnce();

        Map<String, Object> compare = compare(left, right);
        assertEquals(Boolean.TRUE, compare.get("comparable"));
        assertEquals(
                "the left-only delete must have been harvested before the bookmark passed it",
                Boolean.FALSE,
                compare.get("equal")
        );
        long xDeleteBucket = (xDeleteVersion >> 10) << 10;
        boolean localized = false;
        for (Object o : list(compare, "mismatches")) {
            @SuppressWarnings("unchecked")
            Map<String, Object> mismatch = (Map<String, Object>) o;
            if (Boolean.TRUE.equals(mismatch.get("leaf"))
                    && ((Number) mismatch.get("bucket_id")).longValue() == xDeleteBucket) {
                assertEquals("missing_right", mismatch.get("reason"));
                localized = true;
            }
        }
        assertTrue("the harvested delete must surface as a leaf mismatch at bucket " + xDeleteBucket, localized);
    }

    private Map<String, Object> tree(String index, int rootLevel, long rootBucket) throws IOException {
        Request request = new Request("GET", "/_plugins/_index_digest/" + index + "/_tree");
        request.addParameter("shard_id", "0");
        request.addParameter("allocation_id", primaryAllocationId(index));
        request.addParameter("root_level", Integer.toString(rootLevel));
        request.addParameter("root_bucket", Long.toString(rootBucket));
        request.addParameter("depth", "8");
        return entityAsMap(client().performRequest(request));
    }

    public void testFailingResealsDoNotStarveLaterWindows() throws IOException {
        String index = "index-digest-reseal-fairness";
        configurePlugin(index);
        createVersionedIndex(index);
        indexDoc(index, "original", 1000);
        indexDoc(index, "frontier", 7 * WINDOW + 7);
        refresh(index);
        runOnce();

        Map<String, Object> initial = compare(index, index);
        assertEquals(Boolean.TRUE, initial.get("equal"));
        String indexUuid = (String) sub(initial, "left").get("index_uuid");
        String allocationId = primaryAllocationId(index);
        for (int window = 0; window < 5; window++) {
            ResealRequestDoc repair = ResealRequestDoc.pending(indexUuid, 0, allocationId, window * WINDOW, 1);
            putSystemDocument(repair.id, repair.toSource());
            if (window < 4) {
                // A malformed retained event fails only this window's repair, not harvesting.
                putSystemDocument("broken-event-" + window, Map.of(
                        "type", "delete_event", "index_uuid", indexUuid, "shard_id", 0,
                        "allocation_id", allocationId, "event_doc_id", "broken",
                        "event_external_version", window * WINDOW + 10));
            }
        }
        performSystemIndexRequest(new Request("POST", "/.index_digest/_refresh"));

        runOnce(); // All four attempts fail; the fifth must not exceed this tick's budget.
        String healthyId = ResealRequestDoc.docId(indexUuid, 0, allocationId, 4 * WINDOW);
        assertEquals("pending", getSystemDocument(healthyId).get("status"));
        assertEquals("pending_reseal", compare(index, index).get("reason"));

        for (int window = 0; window < 4; window++) {
            String id = ResealRequestDoc.docId(indexUuid, 0, allocationId, window * WINDOW);
            Map<String, Object> failed = getSystemDocument(id);
            assertEquals("pending", failed.get("status"));
            assertTrue("failed repairs must receive a persisted retry time",
                    ((Number) failed.get("next_attempt_at_epoch_millis")).longValue() > 2L);
            // Make retries eligible without sleeping. They must still follow the older healthy request.
            failed.put("next_attempt_at_epoch_millis", 2L);
            putSystemDocument(id, failed);
        }
        performSystemIndexRequest(new Request("POST", "/.index_digest/_refresh"));
        runOnce();

        assertEquals("a repeatedly failing prefix must not starve a later window",
                "done", getSystemDocument(healthyId).get("status"));
        Map<String, Object> stillPending = compare(index, index);
        assertEquals(Boolean.FALSE, stillPending.get("comparable"));
        assertEquals(Boolean.FALSE, stillPending.get("equal"));
        assertEquals("pending_reseal", stillPending.get("reason"));
    }

    public void testDeferredResealsStillInvalidateComparisonAndLegacyRequestsRemainEligible() throws IOException {
        String index = "index-digest-reseal-deferred";
        configurePlugin(index);
        createVersionedIndex(index);
        indexDoc(index, "original", 1000);
        indexDoc(index, "frontier", FRONTIER_VERSION);
        refresh(index);
        runOnce();
        Map<String, Object> initial = compare(index, index);
        String indexUuid = (String) sub(initial, "left").get("index_uuid");
        ResealRequestDoc repair = ResealRequestDoc.pending(indexUuid, 0, primaryAllocationId(index), 0, 1);
        putSystemDocument(repair.id, repair.retryAt(Long.MAX_VALUE).toSource());
        performSystemIndexRequest(new Request("POST", "/.index_digest/_refresh"));

        runOnce();
        assertEquals("pending", getSystemDocument(repair.id).get("status"));
        assertEquals("pending_reseal", compare(index, index).get("reason"));

        // A new legacy-format invalidation has no retry field and must be eligible immediately.
        Map<String, Object> legacy = repair.toSource();
        legacy.remove("next_attempt_at_epoch_millis");
        putSystemDocument(repair.id, legacy);
        performSystemIndexRequest(new Request("POST", "/.index_digest/_refresh"));
        runOnce();
        assertEquals("done", getSystemDocument(repair.id).get("status"));
        assertEquals(Boolean.TRUE, compare(index, index).get("equal"));
    }

    public void testResealPriorityIsAppliedBeforePendingLookupLimit() throws IOException {
        String index = "index-digest-reseal-large-queue";
        configurePlugin(index);
        Request settings = new Request("PUT", "/_cluster/settings");
        settings.setJsonEntity("{\"persistent\":{\"plugins.index_digest.max_top_buckets_per_run\":128}}");
        client().performRequest(settings);
        createVersionedIndex(index);
        indexDoc(index, "original", 1000);
        indexDoc(index, "frontier", 103 * WINDOW + 7);
        refresh(index);
        runOnce();
        Map<String, Object> initial = compare(index, index);
        String indexUuid = (String) sub(initial, "left").get("index_uuid");
        String allocationId = primaryAllocationId(index);
        StringBuilder bulk = new StringBuilder();
        for (int window = 0; window <= 100; window++) {
            ResealRequestDoc repair = ResealRequestDoc.pending(indexUuid, 0, allocationId, window * WINDOW, 1)
                    .retryAt(window == 100 ? 1 : 2);
            bulk.append(json(Map.of("index", Map.of("_index", ".index_digest", "_id", repair.id)))).append('\n');
            bulk.append(json(repair.toSource())).append('\n');
        }
        Request enqueue = new Request("POST", "/_bulk");
        enqueue.addParameter("refresh", "true");
        enqueue.setJsonEntity(bulk.toString());
        assertEquals(Boolean.FALSE, entityAsMap(performSystemIndexRequest(enqueue)).get("errors"));

        runOnce();
        assertEquals("priority must be applied before the 100-request search limit", "done",
                getSystemDocument(ResealRequestDoc.docId(indexUuid, 0, allocationId, 100 * WINDOW)).get("status"));
        for (int window = 0; window < 4; window++) {
            assertEquals(window < 3 ? "done" : "pending",
                    getSystemDocument(ResealRequestDoc.docId(indexUuid, 0, allocationId, window * WINDOW)).get("status"));
        }
    }

    public void testUnsealedResealsCannotHideSealedRepair() throws IOException {
        String index = "index-digest-reseal-unsealed-queue";
        configurePlugin(index);
        createVersionedIndex(index);
        indexDoc(index, "original", 1000);
        indexDoc(index, "frontier", FRONTIER_VERSION);
        refresh(index);
        runOnce();
        Map<String, Object> initial = compare(index, index);
        assertEquals(Boolean.TRUE, initial.get("equal"));
        String indexUuid = (String) sub(initial, "left").get("index_uuid");
        String allocationId = primaryAllocationId(index);
        // These older requests fill the entire queue page unless it filters out unsealed windows.
        enqueueUnsealedReseals(indexUuid, allocationId);
        ResealRequestDoc sealed = ResealRequestDoc.pending(indexUuid, 0, allocationId, WINDOW, 2);
        putSystemDocument(sealed.id, sealed.toSource());
        performSystemIndexRequest(new Request("POST", "/.index_digest/_refresh"));

        runOnce();
        assertEquals("unsealed windows must not hide a ready repair behind the lookup limit", "done",
                getSystemDocument(sealed.id).get("status"));
        assertEquals("pending", getSystemDocument(ResealRequestDoc.docId(indexUuid, 0, allocationId, 100 * WINDOW))
                .get("status"));
        assertEquals(Boolean.TRUE, compare(index, index).get("equal"));
    }

    public void testEarlierRepairRebuildIsIndependentOfRetryQueue() throws IOException {
        String index = "index-digest-reseal-earlier-history";
        configurePlugin(index);
        createVersionedIndex(index);
        indexDoc(index, "original", 10 * WINDOW + 1000);
        indexDoc(index, "frontier", 13 * WINDOW + 7);
        refresh(index);
        runOnce();
        Map<String, Object> initial = compare(index, index);
        assertEquals(Boolean.TRUE, initial.get("equal"));
        String indexUuid = (String) sub(initial, "left").get("index_uuid");
        String allocationId = primaryAllocationId(index);
        String progressId = IndexDigestIds.progressId(indexUuid, 0, allocationId);
        Map<String, Object> before = getSystemDocument(progressId);
        assertEquals(10 * WINDOW, ((Number) before.get("first_sealed_window")).longValue());
        enqueueUnsealedReseals(indexUuid, allocationId);
        // Retained requests may precede a rebuilt tree and have a deferred retry.
        ResealRequestDoc earlier = ResealRequestDoc.pending(indexUuid, 0, allocationId, 0, 2).retryAt(Long.MAX_VALUE);
        putSystemDocument(earlier.id, earlier.toSource());
        performSystemIndexRequest(new Request("POST", "/.index_digest/_refresh"));

        runOnce();
        Map<String, Object> after = getSystemDocument(progressId);
        assertEquals("earlier history must not be hidden by retry scheduling or the queue limit", 0L,
                ((Number) after.get("first_sealed_window")).longValue());
        assertNotEquals(before.get("tree_generation"), after.get("tree_generation"));
        assertEquals("pending", getSystemDocument(earlier.id).get("status"));
        assertEquals("pending_reseal", compare(index, index).get("reason"));
    }

    private void enqueueUnsealedReseals(String indexUuid, String allocationId) throws IOException {
        StringBuilder bulk = new StringBuilder();
        for (int window = 100; window < 200; window++) {
            ResealRequestDoc repair = ResealRequestDoc.pending(indexUuid, 0, allocationId, window * WINDOW, 1);
            bulk.append(json(Map.of("index", Map.of("_index", ".index_digest", "_id", repair.id)))).append('\n');
            bulk.append(json(repair.toSource())).append('\n');
        }
        Request enqueue = new Request("POST", "/_bulk");
        enqueue.addParameter("refresh", "true");
        enqueue.setJsonEntity(bulk.toString());
        assertEquals(Boolean.FALSE, entityAsMap(performSystemIndexRequest(enqueue)).get("errors"));
    }

    private void putSystemDocument(String id, Map<String, Object> source) throws IOException {
        Request request = new Request("PUT", "/.index_digest/_doc/" + id);
        request.setJsonEntity(json(source));
        performSystemIndexRequest(request);
    }

    private Map<String, Object> getSystemDocument(String id) throws IOException {
        return sub(entityAsMap(performSystemIndexRequest(new Request("GET", "/.index_digest/_doc/" + id))), "_source");
    }

    public void testMissingDigestHistoryNeverComparesEqualInEitherMode() throws IOException {
        String left = "index-digest-missing-history-a";
        String right = "index-digest-missing-history-b";
        configurePlugin(left, right);
        for (String index : List.of(left, right)) {
            createVersionedIndex(index);
            indexDoc(index, "shared", 1000);
            indexDoc(index, "frontier", FRONTIER_VERSION);
        }
        indexDoc(left, "different", 2000);
        refresh(left);
        refresh(right);
        runOnce();

        // Leave progress intact while removing the evidence it claimed was ready.
        performSystemIndexRequest(new Request("POST", "/.index_digest/_refresh"));
        Request erase = new Request("POST", "/.index_digest/_delete_by_query");
        erase.addParameter("refresh", "true");
        erase.setJsonEntity("{\"query\":{\"terms\":{\"type\":[\"bucket\",\"window_publication\"]}}}");
        Map<String, Object> erased = entityAsMap(performSystemIndexRequest(erase));
        assertTrue("the test must remove published history", ((Number) erased.get("deleted")).longValue() > 0);

        ResponseException missingTree = expectThrows(ResponseException.class, () -> tree(left, 20, 0));
        assertTrue(missingTree.getMessage().contains("missing_window_publication"));
        Map<String, Object> explicit = compare(left, right);
        assertEquals(Boolean.FALSE, explicit.get("comparable"));
        assertEquals(Boolean.FALSE, explicit.get("equal"));
        assertEquals("missing_window_publication", explicit.get("reason"));
        Map<String, Object> whole = compareIndices(left, right, 100, true);
        assertEquals(Boolean.FALSE, whole.get("comparable"));
        assertEquals(Boolean.FALSE, whole.get("equal"));
    }

    @SuppressWarnings("unchecked")
    public void testRecreatedStoreRejectsResurrectedProgress() throws IOException {
        String left = "index-digest-recreated-a";
        String right = "index-digest-recreated-b";
        configurePlugin(left, right);
        for (String index : List.of(left, right)) {
            createVersionedIndex(index);
            indexDoc(index, "shared", 1000);
            indexDoc(index, "frontier", FRONTIER_VERSION);
            refresh(index);
        }
        runOnce();
        assertEquals(Boolean.TRUE, compare(left, right).get("equal"));
        Request search = new Request("GET", "/.index_digest/_search");
        search.addParameter("size", "10000");
        List<Object> saved = list(sub(entityAsMap(performSystemIndexRequest(search)), "hits"), "hits");
        Map<String, Object> mapping = sub(sub(entityAsMap(performSystemIndexRequest(
                new Request("GET", "/.index_digest/_mapping"))), ".index_digest"), "mappings");
        performSystemIndexRequest(new Request("DELETE", "/.index_digest"));
        Request create = new Request("PUT", "/.index_digest");
        create.setJsonEntity(json(Map.of("settings", Map.of("number_of_shards", 1, "number_of_replicas", 0),
                "mappings", mapping)));
        performSystemIndexRequest(create);
        StringBuilder bulk = new StringBuilder();
        for (Object value : saved) {
            Map<String, Object> hit = (Map<String, Object>) value;
            bulk.append(json(Map.of("index", Map.of("_index", ".index_digest", "_id", hit.get("_id"))))).append('\n');
            bulk.append(json(sub(hit, "_source"))).append('\n');
        }
        Request restore = new Request("POST", "/_bulk");
        restore.addParameter("refresh", "true");
        restore.setJsonEntity(bulk.toString());
        assertEquals(Boolean.FALSE, entityAsMap(performSystemIndexRequest(restore)).get("errors"));

        Map<String, Object> result = compare(left, right);
        assertEquals(Boolean.FALSE, result.get("comparable"));
        assertEquals("digest_store_changed", result.get("reason"));
        assertEquals(Boolean.FALSE, compareIndices(left, right, 100, true).get("equal"));
        runOnce();
        assertEquals(Boolean.TRUE, compare(left, right).get("equal"));
    }

    private static String json(Map<String, Object> source) throws IOException {
        try (var builder = org.opensearch.common.xcontent.XContentFactory.jsonBuilder()) {
            builder.map(source);
            return org.opensearch.core.common.bytes.BytesReference.bytes(builder).utf8ToString();
        }
    }

    public void testLateWriteBeforeBootstrapMinimumExtendsCoverage() throws IOException {
        String left = "index-digest-earlier-a";
        String right = "index-digest-earlier-b";
        configurePlugin(left, right);
        for (String index : List.of(left, right)) {
            createVersionedIndex(index);
            indexDoc(index, "shared", WINDOW + 1000);
            indexDoc(index, "frontier", 4 * WINDOW + 7);
            refresh(index);
        }
        runOnce();
        assertEquals(Boolean.TRUE, compare(left, right).get("equal"));
        indexDoc(left, "earlier", 1000);
        refresh(left);
        runOnce();
        Map<String, Object> pending = compare(left, right);
        assertEquals(Boolean.FALSE, pending.get("equal"));
        assertEquals("pending_reseal", pending.get("reason"));
        runOnce(); // Rebuild with explicit coverage for the earlier prefix.
        runOnce(); // Complete the pending repair against that coverage.
        Map<String, Object> result = compare(left, right);
        assertEquals(Boolean.TRUE, result.get("comparable"));
        assertEquals(Boolean.FALSE, result.get("equal"));
        Map<?, ?> mismatch = (Map<?, ?>) list(result, "mismatches").get(0);
        assertEquals("missing_right", mismatch.get("reason"));
        assertEquals(0L, ((Number) mismatch.get("bucket_id")).longValue());
    }

    @SuppressWarnings("unchecked")
    public void testStalePublicationCannotOverwriteResealedWindow() throws IOException {
        String index = "index-digest-stale-publication";
        configurePlugin(index);
        createVersionedIndex(index);
        indexDoc(index, "original", 1000);
        indexDoc(index, "frontier", FRONTIER_VERSION);
        refresh(index);
        runOnce();
        performSystemIndexRequest(new Request("POST", "/.index_digest/_refresh"));

        Request search = new Request("GET", "/.index_digest/_search");
        search.addParameter("seq_no_primary_term", "true");
        search.setJsonEntity(json(Map.of("query", Map.of("bool", Map.of("filter", List.of(
                Map.of("term", Map.of("type", "window_publication")),
                Map.of("term", Map.of("allocation_id", primaryAllocationId(index))),
                Map.of("term", Map.of("bucket_id", 0))))))));
        List<Object> hits = list(sub(entityAsMap(performSystemIndexRequest(search)), "hits"), "hits");
        assertEquals(1, hits.size());
        Map<String, Object> oldPublication = (Map<String, Object>) hits.get(0);

        indexDoc(index, "late", 3000);
        refresh(index);
        runOnce();
        runOnce();
        Map<String, Object> repairedRoot = sub(tree(index, 20, 0), "root");
        assertEquals(2L, ((Number) repairedRoot.get("doc_count")).longValue());

        Request stale = new Request("PUT", "/.index_digest/_doc/" + oldPublication.get("_id"));
        stale.addParameter("if_seq_no", oldPublication.get("_seq_no").toString());
        stale.addParameter("if_primary_term", oldPublication.get("_primary_term").toString());
        stale.addParameter("refresh", "true");
        stale.setJsonEntity(json(sub(oldPublication, "_source")));
        org.opensearch.client.ResponseException conflict = expectThrows(org.opensearch.client.ResponseException.class,
                () -> performSystemIndexRequest(stale));
        assertEquals(409, conflict.getResponse().getStatusLine().getStatusCode());
        assertEquals(repairedRoot.get("digest"), sub(tree(index, 20, 0), "root").get("digest"));
    }

    public void testTreeEndpointReturnsEmptyBeforeFirstSealedWindow() throws IOException {
        String index = "index-digest-tree-unsealed";
        configurePlugin(index);
        createVersionedIndex(index);

        Map<String, Object> beforeScan = tree(index, 20, 0);
        assertTrue(beforeScan.containsKey("root"));
        assertNull(beforeScan.get("root"));
        assertEquals(Boolean.FALSE, beforeScan.get("truncated"));
        Map<String, Object> missing = compare(index, index);
        assertEquals("missing_progress", missing.get("reason"));
        assertEquals(Boolean.FALSE, missing.get("equal"));

        indexDoc(index, "unsealed", 1000);
        refresh(index);
        runOnce();

        Map<String, Object> afterScan = tree(index, 20, 0);
        assertTrue(afterScan.containsKey("root"));
        assertNull(afterScan.get("root"));
        assertEquals(Boolean.FALSE, afterScan.get("truncated"));
        Map<String, Object> unsealed = compare(index, index);
        assertEquals(Boolean.TRUE, sub(unsealed, "left").get("progress_found"));
        assertEquals("no_common_sealed_bucket", unsealed.get("reason"));
        assertEquals(Boolean.FALSE, unsealed.get("comparable"));
        assertEquals(Boolean.FALSE, unsealed.get("equal"));
    }

    public void testTreeEndpointReturnsSealedRoot() throws IOException {
        String index = "index-digest-tree-a";
        configurePlugin(index);
        createVersionedIndex(index);

        indexDoc(index, "d1", 1000);
        indexDoc(index, "d2", 2000);
        indexDoc(index, "frontier", FRONTIER_VERSION);
        refresh(index);

        runOnce();

        String allocationId = primaryAllocationId(index);
        Request request = new Request("GET", "/_plugins/_index_digest/" + index + "/_tree");
        request.addParameter("shard_id", "0");
        request.addParameter("allocation_id", allocationId);
        request.addParameter("root_level", "20");
        request.addParameter("root_bucket", "0");
        request.addParameter("depth", "8");
        Map<String, Object> tree = entityAsMap(client().performRequest(request));

        Map<String, Object> root = sub(tree, "root");
        assertNotNull("window 0 must have a sealed root", root);
        assertEquals(20, ((Number) root.get("level")).intValue());
        assertEquals(2L, ((Number) root.get("doc_count")).longValue());
        assertNotNull(root.get("digest"));
        // depth=8 stops above the leaf level (20 - 8 = 12 > 10).
        assertEquals(Boolean.TRUE, tree.get("truncated"));
    }

    private Response performSystemIndexRequest(Request request) throws IOException {
        // Fault-injection tests deliberately access the store; all other warnings must still fail.
        var options = request.getOptions().toBuilder();
        options.setWarningsHandler(warnings -> warnings.stream().anyMatch(
                warning -> SYSTEM_INDEX_ACCESS_WARNING.equals(warning) == false));
        request.setOptions(options);
        return client().performRequest(request);
    }

    private void configurePlugin(String... indices) throws IOException {
        StringBuilder indexList = new StringBuilder();
        for (String index : indices) {
            if (indexList.length() > 0) {
                indexList.append(',');
            }
            indexList.append('"').append(index).append('"');
        }
        Request request = new Request("PUT", "/_cluster/settings");
        request.setJsonEntity(
                "{\"persistent\":{"
                        + "\"plugins.index_digest.enabled\":false,"
                        + "\"plugins.index_digest.auto_reseal\":true,"
                        + "\"plugins.index_digest.indices\":[" + indexList + "],"
                        + "\"plugins.index_digest.max_top_buckets_per_run\":8"
                        + "}}"
        );
        client().performRequest(request);
    }

    private void createVersionedIndex(String index) throws IOException {
        createVersionedIndex(index, null);
    }

    /** @param extraSettingsJson additional `"key":value` pairs for the settings object, or null */
    private void createVersionedIndex(String index, String extraSettingsJson) throws IOException {
        createVersionedIndex(index, 1, extraSettingsJson);
    }

    private void createVersionedIndex(String index, int shards, String extraSettingsJson) throws IOException {
        Request request = new Request("PUT", "/" + index);
        request.setJsonEntity(
                "{\"settings\":{\"number_of_shards\":" + shards + ",\"number_of_replicas\":0"
                        + (extraSettingsJson == null ? "" : "," + extraSettingsJson) + "},"
                        + "\"mappings\":{\"properties\":{\"version_ts\":{\"type\":\"long\"}}}}"
        );
        client().performRequest(request);
    }

    private void flush(String index) throws IOException {
        client().performRequest(new Request("POST", "/" + index + "/_flush"));
    }

    private void indexDoc(String index, String id, long externalVersion) throws IOException {
        Request request = new Request("PUT", "/" + index + "/_doc/" + id);
        request.setJsonEntity("{\"version_ts\":" + externalVersion + "}");
        client().performRequest(request);
    }

    private void refresh(String index) throws IOException {
        client().performRequest(new Request("POST", "/" + index + "/_refresh"));
    }

    private void deleteDocExternal(String index, String id, long externalVersion) throws IOException {
        Request request = new Request("DELETE", "/" + index + "/_doc/" + id);
        request.addParameter("version", Long.toString(externalVersion));
        request.addParameter("version_type", "external");
        client().performRequest(request);
    }

    private void forceMerge(String index) throws IOException {
        Request request = new Request("POST", "/" + index + "/_forcemerge");
        request.addParameter("max_num_segments", "1");
        client().performRequest(request);
    }

    /**
     * The scanner never forces a refresh - it reads only as far as the shard's
     * last refreshed checkpoint proves visible. Tests therefore call
     * {@link #refresh(String)} after every write they expect a tick to see;
     * one tick per call then does the whole tick's work.
     */
    private void runOnce() throws IOException {
        triggerRunOnce();
    }

    private void triggerRunOnce() throws IOException {
        Response response = client().performRequest(new Request("POST", "/_plugins/_index_digest/_run_once"));
        Map<String, Object> body = entityAsMap(response);
        assertEquals(Boolean.TRUE, body.get("triggered"));
        assertEquals(0, ((Number) body.get("skipped_in_flight_shard_copies")).intValue());
        assertTrue(((Number) body.get("attempted_shard_copies")).intValue() >= 1);
    }

    private Map<String, Object> compare(String leftIndex, String rightIndex) throws IOException {
        Request request = new Request("GET", "/_plugins/_index_digest/_compare");
        request.addParameter("left_index", leftIndex);
        request.addParameter("left_shard_id", "0");
        request.addParameter("left_allocation_id", primaryAllocationId(leftIndex));
        request.addParameter("right_index", rightIndex);
        request.addParameter("right_shard_id", "0");
        request.addParameter("right_allocation_id", primaryAllocationId(rightIndex));
        return entityAsMap(client().performRequest(request));
    }

    @SuppressWarnings("unchecked")
    private String primaryAllocationId(String index) throws IOException {
        Response response = client().performRequest(
                new Request("GET", "/_cluster/state/routing_table/" + index)
        );
        Map<String, Object> state = entityAsMap(response);
        Map<String, Object> routingTable = sub(state, "routing_table");
        Map<String, Object> indices = sub(routingTable, "indices");
        Map<String, Object> indexRouting = sub(indices, index);
        Map<String, Object> shards = sub(indexRouting, "shards");
        for (Object shardCopy : (List<Object>) shards.get("0")) {
            Map<String, Object> copy = (Map<String, Object>) shardCopy;
            if (Boolean.TRUE.equals(copy.get("primary"))) {
                return (String) sub(copy, "allocation_id").get("id");
            }
        }
        throw new AssertionError("no started primary for index " + index);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> sub(Map<String, Object> map, String key) {
        return (Map<String, Object>) map.get(key);
    }

    @SuppressWarnings("unchecked")
    private static List<Object> list(Map<String, Object> map, String key) {
        return (List<Object>) map.get(key);
    }
}
