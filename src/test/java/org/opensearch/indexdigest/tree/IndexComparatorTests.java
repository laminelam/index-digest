/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.tree;

import org.opensearch.Version;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.IndexShardRoutingTable;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.TestShardRouting;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

public class IndexComparatorTests extends OpenSearchTestCase {
    public void testPairsPrimariesInShardOrderAndPinsIndexIdentity() {
        ClusterState state = state(index("left", 3, 6, 1), index("right", 3, 6, 1), false);
        List<Integer> visited = new ArrayList<>();
        IndexComparator comparator = new IndexComparator(() -> state, (request, leftUuid, rightUuid) -> {
            visited.add(request.leftShardId);
            assertEquals(request.leftShardId, request.rightShardId);
            assertEquals("left-uuid", leftUuid);
            assertEquals("right-uuid", rightUuid);
            assertEquals(primary(state, "left", request.leftShardId), request.leftAllocationId);
            assertEquals(primary(state, "right", request.rightShardId), request.rightAllocationId);
            assertEquals(20, request.rootLevel);
            assertFalse(request.includeDigest);
            return result(request, true, 0, false);
        });
        IndexComparisonResult result = comparator.compare(new IndexComparisonRequest("left", "right", 20, 5, false));
        assertEquals(List.of(0, 1, 2), visited);
        assertTrue(result.comparable());
        assertTrue(result.equal());
        assertFalse(result.truncated());
        assertEquals(0, result.unavailableShards());
        assertEquals(0, result.divergentShards());
    }

    public void testRejectsIncompatibleShardCountsBeforeReadingTrees() {
        assertRejected(state(index("left", 2, 4, 1), index("right", 4, 4, 1), false), "incompatible_shard_counts");
    }

    public void testRejectsDifferentRoutingShardCounts() {
        assertRejected(state(index("left", 2, 4, 1), index("right", 2, 8, 1), false), "incompatible_routing");
    }

    public void testRejectsDifferentRoutingPartitions() {
        assertRejected(state(index("left", 4, 4, 1), index("right", 4, 4, 2), false), "incompatible_routing");
    }

    public void testRejectsMissingIndex() {
        ClusterState state = state(index("left", 1, 1, 1), index("other", 1, 1, 1), false);
        assertRejected(state, "Concrete index not found");
    }

    public void testRejectsClosedIndex() {
        IndexMetadata closed = IndexMetadata.builder(index("right", 1, 1, 1)).state(IndexMetadata.State.CLOSE).build();
        assertRejected(state(index("left", 1, 1, 1), closed, false), "Index must be open");
    }

    public void testDoesNotSubstituteReplicaForUnavailablePrimary() {
        ClusterState state = state(index("left", 2, 2, 1), index("right", 2, 2, 1), true);
        List<Integer> visited = new ArrayList<>();
        IndexComparisonResult result = new IndexComparator(() -> state, (request, left, right) -> {
            visited.add(request.leftShardId);
            return result(request, true, 0, false);
        }).compare(request(10));
        assertEquals(List.of(1), visited);
        assertFalse(result.comparable());
        assertFalse(result.equal());
        assertEquals("primary_unavailable", result.shards().get(0).reason());
        assertNull(result.shards().get(0).rightAllocationId());
        assertEquals(1, result.unavailableShards());
    }

    public void testMissingProgressNeverMeansEqual() {
        ClusterState state = state(index("left", 2, 2, 1), index("right", 2, 2, 1), false);
        IndexComparisonResult result = new IndexComparator(() -> state, (request, left, right) ->
                result(request, request.leftShardId != 0, 0, false)).compare(request(10));
        assertFalse(result.comparable());
        assertFalse(result.equal());
        assertEquals("missing_progress", result.shards().get(0).comparison().reason);
        assertEquals(1, result.unavailableShards());
    }

    public void testMismatchBudgetIsSharedAcrossShards() {
        ClusterState state = state(index("left", 3, 3, 1), index("right", 3, 3, 1), false);
        List<Integer> budgets = new ArrayList<>();
        IndexComparisonResult result = new IndexComparator(() -> state, (request, left, right) -> {
            budgets.add(request.maxMismatches);
            return result(request, true, 1, false);
        }).compare(request(2));
        assertEquals(List.of(2, 1), budgets);
        assertEquals(2, result.mismatchCount());
        assertEquals(2, result.divergentShards());
        assertEquals("mismatch_limit_reached", result.shards().get(2).reason());
        assertTrue(result.truncated());
        assertFalse(result.equal());
        assertFalse(result.comparable());
    }

    public void testExactlyReachingBudgetOnLastShardIsNotTruncated() {
        ClusterState state = state(index("left", 2, 2, 1), index("right", 2, 2, 1), false);
        IndexComparisonResult result = new IndexComparator(() -> state, (request, left, right) ->
                result(request, true, 1, false)).compare(request(2));
        assertTrue(result.comparable());
        assertFalse(result.truncated());
        assertFalse(result.equal());
        assertEquals(2, result.mismatchCount());
    }

    public void testRejectsShardResultExceedingMismatchBudget() {
        ClusterState state = state(index("left", 2, 2, 1), index("right", 2, 2, 1), false);
        List<Integer> visited = new ArrayList<>();
        IndexComparator comparator = new IndexComparator(() -> state, (request, left, right) -> {
            visited.add(request.leftShardId);
            return result(request, true, 3, false);
        });

        IllegalStateException failure = expectThrows(IllegalStateException.class, () -> comparator.compare(request(2)));
        assertEquals("Shard comparator returned 3 mismatches for shard 0 with a budget of 2", failure.getMessage());
        assertEquals(List.of(0), visited);
    }

    public void testRejectsShardResultExceedingRemainingBudget() {
        ClusterState state = state(index("left", 3, 3, 1), index("right", 3, 3, 1), false);
        List<Integer> budgets = new ArrayList<>();
        IndexComparator comparator = new IndexComparator(() -> state, (request, left, right) -> {
            budgets.add(request.maxMismatches);
            return result(request, true, request.leftShardId == 0 ? 1 : 2, false);
        });

        IllegalStateException failure = expectThrows(IllegalStateException.class, () -> comparator.compare(request(2)));
        assertEquals("Shard comparator returned 2 mismatches for shard 1 with a budget of 1", failure.getMessage());
        assertEquals(List.of(2, 1), budgets);
    }

    public void testPropagatesShardTruncation() {
        ClusterState state = state(index("left", 1, 1, 1), index("right", 1, 1, 1), false);
        IndexComparisonResult result = new IndexComparator(() -> state, (request, left, right) ->
                result(request, true, 1, true)).compare(request(1));
        assertTrue(result.truncated());
        assertFalse(result.equal());
    }

    public void testFailoverInvalidatesPreviouslyComparedPrimaries() {
        IndexMetadata left = index("left", 2, 2, 1);
        IndexMetadata right = index("right", 2, 2, 1);
        AtomicReference<ClusterState> state = new AtomicReference<>(state(left, right, false));
        IndexComparisonResult result = new IndexComparator(state::get, (request, leftUuid, rightUuid) -> {
            if (request.leftShardId == 1) {
                state.set(state(left, right, false)); // new allocation IDs, same index UUIDs
            }
            return result(request, true, 0, false);
        }).compare(request(10));
        assertFalse(result.equal());
        assertFalse(result.comparable());
        assertEquals(2, result.unavailableShards());
        for (IndexComparisonResult.ShardResult shard : result.shards()) {
            assertEquals("primary_changed", shard.reason());
            assertNull(shard.comparison());
        }
    }

    public void testIndexRecreationInvalidatesComparisonEvenWithOldRouting() {
        IndexMetadata left = index("left", 1, 1, 1);
        IndexMetadata right = index("right", 1, 1, 1);
        AtomicReference<ClusterState> state = new AtomicReference<>(state(left, right, false));
        IndexComparisonResult result = new IndexComparator(state::get, (request, leftUuid, rightUuid) -> {
            IndexMetadata recreated = IndexMetadata.builder(right).settings(
                    Settings.builder().put(right.getSettings()).put(IndexMetadata.SETTING_INDEX_UUID, "replacement")
            ).build();
            state.set(ClusterState.builder(state.get()).metadata(Metadata.builder().put(left, false).put(recreated, false)).build());
            return result(request, true, 0, false);
        }).compare(request(10));
        assertFalse(result.equal());
        assertEquals("primary_changed", result.shards().get(0).reason());
    }

    public void testPrimaryTermChangeInvalidatesUnchangedAllocation() {
        IndexMetadata left = index("left", 1, 1, 1);
        IndexMetadata right = index("right", 1, 1, 1);
        AtomicReference<ClusterState> state = new AtomicReference<>(state(left, right, false));
        IndexComparisonResult result = new IndexComparator(state::get, (request, leftUuid, rightUuid) -> {
            IndexMetadata promoted = IndexMetadata.builder(right).primaryTerm(0, right.primaryTerm(0) + 1).build();
            state.set(ClusterState.builder(state.get()).metadata(Metadata.builder().put(left, false).put(promoted, false)).build());
            return result(request, true, 0, false);
        }).compare(request(10));
        assertFalse(result.equal());
        assertEquals("primary_changed", result.shards().get(0).reason());
    }

    public void testReadFailurePropagatesInsteadOfReturningEqual() {
        ClusterState state = state(index("left", 1, 1, 1), index("right", 1, 1, 1), false);
        IllegalStateException failure = new IllegalStateException("read failed");
        IndexComparator comparator = new IndexComparator(() -> state, (request, left, right) -> { throw failure; });
        assertSame(failure, expectThrows(IllegalStateException.class, () -> comparator.compare(request(10))));
    }

    private void assertRejected(ClusterState state, String reason) {
        IndexComparator comparator = new IndexComparator(() -> state, (request, left, right) -> {
            fail("must reject before reading trees");
            return null;
        });
        IllegalArgumentException failure = expectThrows(IllegalArgumentException.class, () -> comparator.compare(request(10)));
        assertTrue(failure.getMessage(), failure.getMessage().contains(reason));
    }

    private static IndexComparisonRequest request(int maxMismatches) {
        return new IndexComparisonRequest("left", "right", -1, maxMismatches, true);
    }

    private static IndexMetadata index(String name, int shards, int routingShards, int partitionSize) {
        return IndexMetadata.builder(name).settings(Settings.builder()
                .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                .put(IndexMetadata.SETTING_INDEX_UUID, name + "-uuid")
                .put(IndexMetadata.SETTING_ROUTING_PARTITION_SIZE, partitionSize))
                .numberOfShards(shards).numberOfReplicas(1).setRoutingNumShards(routingShards).build();
    }

    private static ClusterState state(IndexMetadata left, IndexMetadata right, boolean unavailableRight) {
        RoutingTable.Builder routing = RoutingTable.builder();
        for (IndexMetadata index : List.of(left, right)) {
            IndexRoutingTable.Builder indexRouting = IndexRoutingTable.builder(index.getIndex());
            for (int i = 0; i < index.getNumberOfShards(); i++) {
                ShardId shard = new ShardId(index.getIndex(), i);
                boolean unavailable = unavailableRight && index == right && i == 0;
                indexRouting.addIndexShard(new IndexShardRoutingTable.Builder(shard)
                        .addShard(TestShardRouting.newShardRouting(shard, unavailable ? null : "primary-node", true,
                                unavailable ? ShardRoutingState.UNASSIGNED : ShardRoutingState.STARTED))
                        .addShard(TestShardRouting.newShardRouting(shard, "replica-node", false, ShardRoutingState.STARTED))
                        .build());
            }
            routing.add(indexRouting.build());
        }
        return ClusterState.builder(new ClusterName("test"))
                .metadata(Metadata.builder().put(left, false).put(right, false)).routingTable(routing.build()).build();
    }

    private static String primary(ClusterState state, String index, int shard) {
        return state.routingTable().index(index).shard(shard).primaryShard().allocationId().getId();
    }

    private static IndexDigestCompareResult result(IndexDigestCompareRequest request, boolean comparable, int mismatches, boolean truncated) {
        List<IndexDigestCompareResult.Mismatch> differences = new ArrayList<>();
        for (int i = 0; i < mismatches; i++) {
            differences.add(new IndexDigestCompareResult.Mismatch(10, i * 1024L, i * 1024L, (i + 1) * 1024L,
                    true, "missing_right", null, null));
        }
        return new IndexDigestCompareResult(comparable, comparable && mismatches == 0, truncated,
                comparable ? null : "missing_progress", 10, 20, request.maxMismatches, 1047552L,
                0, 0, null, null, differences);
    }
}
