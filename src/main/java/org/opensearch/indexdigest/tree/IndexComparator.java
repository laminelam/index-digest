/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.tree;

import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.IndexShardRoutingTable;
import org.opensearch.cluster.routing.ShardRouting;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Coordinates bounded, sequential shard comparisons using primaries from one
 * cluster-state snapshot. It does not force scans or compare unsealed tails.
 */
public final class IndexComparator {
    private final Supplier<ClusterState> clusterState;
    private final ShardComparator shardComparator;

    public IndexComparator(Supplier<ClusterState> clusterState, ShardComparator shardComparator) {
        this.clusterState = clusterState;
        this.shardComparator = shardComparator;
    }

    public IndexComparisonResult compare(IndexComparisonRequest request) {
        ClusterState initialState = clusterState.get();
        IndexMetadata left = requireIndex(initialState, request.leftIndex());
        IndexMetadata right = requireIndex(initialState, request.rightIndex());
        requireCompatibleRouting(left, right);

        List<IndexComparisonResult.ShardResult> shards = new ArrayList<>();
        int remaining = request.maxMismatches();
        for (int shardId = 0; shardId < left.getNumberOfShards(); shardId++) {
            String leftAllocation = primaryAllocation(initialState, left, shardId);
            String rightAllocation = primaryAllocation(initialState, right, shardId);
            IndexDigestCompareResult comparison = null;
            String reason = null;
            if (leftAllocation == null || rightAllocation == null) {
                reason = "primary_unavailable";
            } else if (remaining <= 0) {
                reason = "mismatch_limit_reached";
            } else {
                IndexDigestCompareRequest shardRequest = new IndexDigestCompareRequest(
                        request.leftIndex(), shardId, leftAllocation,
                        request.rightIndex(), shardId, rightAllocation,
                        request.rootLevel(), remaining, request.includeDigest()
                );
                comparison = shardComparator.compare(shardRequest, left.getIndexUUID(), right.getIndexUUID());
                int mismatchCount = comparison.mismatches.size();
                if (mismatchCount > remaining) {
                    throw new IllegalStateException("Shard comparator returned " + mismatchCount
                            + " mismatches for shard " + shardId + " with a budget of " + remaining);
                }
                remaining -= mismatchCount;
            }
            shards.add(new IndexComparisonResult.ShardResult(shardId, leftAllocation, rightAllocation, comparison, reason));
        }

        // Do not certify a primary that changed while the DAO reads ran.
        // Pinning UUIDs also prevents an index recreated under the same name from
        // accidentally borrowing the deleted index's tree.
        ClusterState finalState = clusterState.get();
        for (int i = 0; i < shards.size(); i++) {
            IndexComparisonResult.ShardResult shard = shards.get(i);
            if (shard.comparison() != null
                    && (Objects.equals(shard.leftAllocationId(), primaryAllocation(finalState, left, i)) == false
                    || Objects.equals(shard.rightAllocationId(), primaryAllocation(finalState, right, i)) == false)) {
                shards.set(i, new IndexComparisonResult.ShardResult(
                        i, shard.leftAllocationId(), shard.rightAllocationId(), null, "primary_changed"
                ));
            }
        }
        return new IndexComparisonResult(
                request.leftIndex(), left.getIndexUUID(), request.rightIndex(), right.getIndexUUID(),
                request.maxMismatches(), shards
        );
    }

    private static IndexMetadata requireIndex(ClusterState state, String name) {
        IndexMetadata metadata = state.metadata().index(name);
        if (metadata == null) {
            throw new IllegalArgumentException("Concrete index not found: " + name + "; aliases and patterns are not supported");
        }
        if (metadata.getState() != IndexMetadata.State.OPEN) {
            throw new IllegalArgumentException("Index must be open: " + name);
        }
        return metadata;
    }

    private static void requireCompatibleRouting(IndexMetadata left, IndexMetadata right) {
        if (left.getNumberOfShards() != right.getNumberOfShards()) {
            throw new IllegalArgumentException("incompatible_shard_counts: indices must have the same number of primary shards");
        }
        if (left.getRoutingNumShards() != right.getRoutingNumShards()
                || left.getRoutingPartitionSize() != right.getRoutingPartitionSize()) {
            throw new IllegalArgumentException(
                    "incompatible_routing: indices must have the same number_of_routing_shards and routing_partition_size"
            );
        }
    }

    private static String primaryAllocation(ClusterState state, IndexMetadata expected, int shardId) {
        IndexMetadata current = state.metadata().index(expected.getIndex().getName());
        if (current == null || current.getIndex().equals(expected.getIndex()) == false
                || current.getState() != IndexMetadata.State.OPEN
                || current.primaryTerm(shardId) != expected.primaryTerm(shardId)) {
            return null;
        }
        IndexRoutingTable indexRouting = state.routingTable().index(expected.getIndex());
        IndexShardRoutingTable shardRouting = indexRouting == null ? null : indexRouting.shard(shardId);
        ShardRouting primary = shardRouting == null ? null : shardRouting.primaryShard();
        return primary != null && primary.active() && primary.allocationId() != null ? primary.allocationId().getId() : null;
    }

    @FunctionalInterface
    public interface ShardComparator {
        /** Return no more than {@code request.maxMismatches} mismatches. */
        IndexDigestCompareResult compare(IndexDigestCompareRequest request, String leftIndexUuid, String rightIndexUuid);
    }
}
