/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.persistence;

import org.opensearch.indexdigest.model.BucketDoc;
import org.opensearch.indexdigest.model.ProgressDoc;
import org.opensearch.indexdigest.model.ShardCopyKey;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Atomic publication of an immutable window, including an explicitly computed empty window. */
record WindowPublication(long window, String treeGeneration, String nodeGeneration,
                         BucketDoc root, Map<Integer, Long> levelCounts) {
    static final String TYPE = "window_publication";

    WindowPublication {
        levelCounts = Map.copyOf(levelCounts);
    }

    static String id(ProgressDoc progress, long window) {
        return "w:" + progress.id + ":" + progress.storage.generation() + ":" + window;
    }

    static WindowPublication create(ProgressDoc progress, long window, String generation, List<BucketDoc> nodes) {
        Map<Integer, Long> counts = new HashMap<>();
        BucketDoc root = null;
        for (BucketDoc node : nodes) {
            counts.merge(node.level, 1L, Long::sum);
            if (node.level == progress.maxLevel) {
                if (root != null || node.bucketId != window) {
                    throw new IllegalArgumentException("A publication must contain exactly one top-level root");
                }
                root = node;
            }
        }
        if (nodes.isEmpty() == false && root == null) {
            throw new IllegalArgumentException("A nonempty publication requires a root");
        }
        return new WindowPublication(window, progress.storage.generation(), generation, root, counts);
    }

    Map<String, Object> toSource(ShardCopyKey key) {
        Map<String, Object> source = new HashMap<>();
        source.put("type", TYPE);
        source.put("index_uuid", key.indexUUID);
        source.put("shard_id", key.shardId);
        source.put("allocation_id", key.allocationId);
        source.put("bucket_id", window);
        source.put("tree_generation", treeGeneration);
        source.put("node_generation", nodeGeneration);
        source.put("published_root", root == null ? null : root.toSource());
        Map<String, Long> counts = new HashMap<>();
        levelCounts.forEach((level, count) -> counts.put(Integer.toString(level), count));
        source.put("level_counts", counts);
        return source;
    }

    @SuppressWarnings("unchecked")
    static WindowPublication fromSource(Map<String, Object> source) {
        Map<Integer, Long> counts = new HashMap<>();
        ((Map<String, Object>) source.get("level_counts"))
                .forEach((level, count) -> counts.put(Integer.parseInt(level), ((Number) count).longValue()));
        Map<String, Object> rootSource = (Map<String, Object>) source.get("published_root");
        return new WindowPublication(((Number) source.get("bucket_id")).longValue(),
                (String) source.get("tree_generation"), (String) source.get("node_generation"),
                rootSource == null ? null : BucketDoc.fromSource("published-root", rootSource), counts);
    }
}
