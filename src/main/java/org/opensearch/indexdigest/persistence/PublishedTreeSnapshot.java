/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.persistence;

import org.opensearch.common.lease.Releasables;
import org.opensearch.indexdigest.bucket.BucketMath;
import org.opensearch.indexdigest.model.BucketDoc;
import org.opensearch.indexdigest.model.ProgressDoc;
import org.opensearch.indexdigest.tree.IndexDigestDiffer;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

/** A closeable, paged publication view. No retained-history-sized collections are kept in memory. */
public final class PublishedTreeSnapshot implements IndexDigestDiffer.BucketReader, AutoCloseable {
    private static final int MAX_INSPECTION_NODES = 10_000;
    private final ProgressDoc progress;
    private final ReadView view;
    private final BucketMath math = BucketMath.INSTANCE;

    PublishedTreeSnapshot(ProgressDoc progress, ReadView view) {
        this.progress = progress;
        this.view = view;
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
        if (first > end || first != math.bucketId(first, progress.maxLevel)) {
            throw new IncompleteDigestException("missing_window_publication");
        }
    }

    @Override
    public Iterator<BucketDoc> scan(int level, long start, long end) {
        if (end < start) return Collections.emptyIterator();
        long firstWindow = math.bucketId(start, progress.maxLevel);
        long lastWindow = Math.min(math.bucketId(end, progress.maxLevel),
                math.bucketId(progress.lastSealedLeafBucketId, progress.maxLevel));
        if (firstWindow > lastWindow) return Collections.emptyIterator();
        if (view.hasPendingRepair(firstWindow, lastWindow)) throw new IncompleteDigestException("pending_reseal");
        Iterator<WindowPublication> windows = validatedWindows(Math.max(firstWindow, progress.storage.firstWindow()), lastWindow);
        return new Iterator<>() {
            private Iterator<BucketDoc> nodes = Collections.emptyIterator();
            private BucketDoc next;

            @Override
            public boolean hasNext() {
                while (next == null) {
                    while (nodes.hasNext()) {
                        BucketDoc node = nodes.next();
                        if (node.bucketId >= start && node.bucketId <= end) {
                            next = node;
                            return true;
                        }
                    }
                    if (windows.hasNext() == false) return false;
                    WindowPublication window = windows.next();
                    nodes = level == progress.maxLevel
                            ? (window.root() == null ? Collections.emptyIterator() : List.of(window.root()).iterator())
                            : view.nodes(window, level);
                }
                return true;
            }

            @Override
            public BucketDoc next() {
                if (hasNext() == false) throw new NoSuchElementException();
                BucketDoc result = next;
                next = null;
                return result;
            }
        };
    }

    private Iterator<WindowPublication> validatedWindows(long first, long last) {
        if (first > last) return Collections.emptyIterator();
        Iterator<WindowPublication> windows = view.windows(first, last);
        return new Iterator<>() {
            private long expected = first;
            private boolean complete;

            @Override
            public boolean hasNext() {
                boolean more = windows.hasNext();
                if (more == false && complete == false) {
                    throw new IncompleteDigestException("missing_window_publication");
                }
                return more;
            }

            @Override
            public WindowPublication next() {
                if (hasNext() == false) throw new NoSuchElementException();
                WindowPublication window = windows.next();
                if (complete || window.window() != expected
                        || progress.storage.generation().equals(window.treeGeneration()) == false) {
                    throw new IncompleteDigestException("missing_window_publication");
                }
                complete = expected == last;
                if (complete == false) expected = math.nextBucket(expected, progress.maxLevel);
                return window;
            }
        };
    }

    /**
     * Owns both views, which may use shared or independent read sessions.
     * Shared sessions must make close idempotent. Both cleanups are attempted
     * even when one fails, preserving subsequent failures as suppressed exceptions.
     */
    public record Pair(PublishedTreeSnapshot left, PublishedTreeSnapshot right) implements AutoCloseable {
        @Override
        public void close() {
            Releasables.close(left::close, right::close);
        }
    }

    /** Bounded materialization for inspection; comparison uses {@link #scan} instead. */
    @Override
    public List<BucketDoc> read(int level, long start, long end) {
        List<BucketDoc> result = new ArrayList<>();
        Iterator<BucketDoc> nodes = scan(level, start, end);
        while (nodes.hasNext()) {
            if (result.size() == MAX_INSPECTION_NODES) throw new IncompleteDigestException("tree_read_limit");
            result.add(nodes.next());
        }
        return result;
    }

    @Override
    public void close() {
        view.close();
    }

    interface ReadView extends AutoCloseable {
        Iterator<WindowPublication> windows(long start, long end);
        boolean hasPendingRepair(long start, long end);
        Iterator<BucketDoc> nodes(WindowPublication window, int level);
        @Override
        void close();
    }
}
