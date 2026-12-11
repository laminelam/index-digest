/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.tree;

/** Compares matching primary shards of two concrete indices in the local cluster. */
public record IndexComparisonRequest(
        String leftIndex,
        String rightIndex,
        int rootLevel,
        int maxMismatches,
        boolean includeDigest
) {
    public IndexComparisonRequest {
        if (leftIndex == null || leftIndex.isBlank() || rightIndex == null || rightIndex.isBlank()) {
            throw new IllegalArgumentException("[left_index] and [right_index] must not be empty");
        }
        if (maxMismatches < 1 || maxMismatches > 1000) {
            throw new IllegalArgumentException("[max_mismatches] must be between 1 and 1000");
        }
    }
}
