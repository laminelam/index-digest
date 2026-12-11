/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.persistence;

import org.opensearch.indexdigest.bucket.BucketMath;
import org.opensearch.indexdigest.model.BucketDoc;
import org.opensearch.indexdigest.model.ProgressDoc;
import org.opensearch.indexdigest.tree.IndexDigestDiffer;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Progress and window publications from one search view; descendants are immutable generations. */
public final class PublishedTreeSnapshot implements IndexDigestDiffer.BucketReader {
    private final ProgressDoc progress;
    private final Map<Long, WindowPublication> windows = new TreeMap<>();
    private final List<Long> pendingRepairs;
    private final NodeReader nodes;
    private final BucketMath math = BucketMath.INSTANCE;

    PublishedTreeSnapshot(ProgressDoc progress, List<WindowPublication> publications,
                          List<Long> pendingRepairs, NodeReader nodes) {
        this.progress = progress;
        this.pendingRepairs = List.copyOf(pendingRepairs);
        this.nodes = nodes;
        if (progress.storage.generation() == null || progress.storage.firstWindow() < 0
                || progress.lastSealedLeafBucketId < 0) {
            throw new IncompleteDigestException("missing_publication");
        }
        long end = math.bucketId(progress.lastSealedLeafBucketId, progress.maxLevel);
        long first = progress.storage.firstWindow();
        if (math.getBucketBoundaries(end, progress.maxLevel, progress.minLevel).endBucket()
                != progress.lastSealedLeafBucketId) {
            throw new IncompleteDigestException("partial_window_publication");
        }
        for (WindowPublication publication : publications) {
            if (publication.window() >= first && publication.window() <= end) {
                if (progress.storage.generation().equals(publication.treeGeneration()) == false
                        || windows.put(publication.window(), publication) != null) {
                    throw new IncompleteDigestException("invalid_window_publication");
                }
            }
        }
        long expected = (end - first) / math.bucketSize(progress.maxLevel) + 1;
        if (first > end || first != math.bucketId(first, progress.maxLevel) || windows.size() != expected) {
            throw new IncompleteDigestException("missing_window_publication");
        }
        long next = first;
        for (long window : windows.keySet()) {
            if (window != next) {
                throw new IncompleteDigestException("missing_window_publication");
            }
            if (window != end) {
                next = math.nextBucket(window, progress.maxLevel);
            }
        }
    }

    @Override
    public List<BucketDoc> read(int level, long start, long end) {
        long firstWindow = math.bucketId(start, progress.maxLevel);
        long lastWindow = math.bucketId(end, progress.maxLevel);
        if (pendingRepairs.stream().anyMatch(window -> window >= firstWindow && window <= lastWindow)) {
            throw new IncompleteDigestException("pending_reseal");
        }
        List<WindowPublication> selected = windows.values().stream()
                .filter(window -> window.window() >= firstWindow && window.window() <= lastWindow).toList();
        List<BucketDoc> result = new ArrayList<>();
        if (level == progress.maxLevel) {
            for (WindowPublication window : selected) {
                if (window.root() != null) result.add(window.root());
            }
        } else {
            for (BucketDoc node : nodes.read(selected, level)) {
                if (node.bucketId >= start && node.bucketId <= end) result.add(node);
            }
        }
        return result;
    }

    @FunctionalInterface
    interface NodeReader {
        List<BucketDoc> read(List<WindowPublication> windows, int level);
    }
}
