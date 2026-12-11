/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.tree;

import java.util.List;

/** Equality covers only each pair's common sealed range, not unsealed data. */
public record IndexComparisonResult(
        String leftIndex,
        String leftIndexUuid,
        String rightIndex,
        String rightIndexUuid,
        int maxMismatches,
        List<ShardResult> shards
) {
    public IndexComparisonResult {
        shards = List.copyOf(shards);
    }

    public boolean comparable() {
        return shards.isEmpty() == false && shards.stream().allMatch(ShardResult::comparable);
    }

    public boolean equal() {
        return comparable() && truncated() == false && shards.stream().allMatch(s -> s.comparison().equal);
    }

    public boolean truncated() {
        return shards.stream().anyMatch(s -> "mismatch_limit_reached".equals(s.reason())
                || (s.comparison() != null && s.comparison().truncated));
    }

    public int mismatchCount() {
        return shards.stream().filter(ShardResult::comparable).mapToInt(s -> s.comparison().mismatches.size()).sum();
    }

    public long divergentShards() {
        return shards.stream().filter(s -> s.comparable() && s.comparison().equal == false).count();
    }

    public long unavailableShards() {
        return shards.stream().filter(s -> s.comparable() == false).count();
    }

    public record ShardResult(
            int shardId,
            String leftAllocationId,
            String rightAllocationId,
            IndexDigestCompareResult comparison,
            String reason
    ) {
        public boolean comparable() {
            return reason == null && comparison != null && comparison.comparable;
        }
    }
}
