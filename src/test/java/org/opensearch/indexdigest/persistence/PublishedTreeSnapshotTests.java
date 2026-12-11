/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.persistence;

import org.opensearch.indexdigest.bucket.BucketMath;
import org.opensearch.indexdigest.model.BucketDoc;
import org.opensearch.indexdigest.model.ProgressDoc;
import org.opensearch.indexdigest.model.ShardCopyKey;
import org.opensearch.indexdigest.tree.IndexDigestCompareResult;
import org.opensearch.indexdigest.tree.IndexDigestDiffer;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

public class PublishedTreeSnapshotTests extends OpenSearchTestCase {
    private static final ShardCopyKey KEY = new ShardCopyKey("source", 0, "allocation");

    private ProgressDoc progress(long last) {
        return ProgressDoc.initialForShardCopy(KEY, 1L, 0, 2, 4).advance(1L, last)
                .withStorage(new ProgressDoc.StorageState("store", "epoch", 0L, 7L, 1L));
    }

    private WindowPublication empty(long window) {
        return new WindowPublication(window, "epoch", "nodes-" + window, null, Map.of());
    }

    public void testMissingBothTreesIsNotKnownEmpty() {
        IncompleteDigestException e = expectThrows(IncompleteDigestException.class,
                () -> snapshot(progress(3), List.of(), List.of(), (windows, level) -> List.of()).read(2, 0, 0));
        assertEquals("missing_window_publication", e.getMessage());
    }

    public void testPublishedEmptyWindowIsKnownEmpty() {
        PublishedTreeSnapshot snapshot = snapshot(progress(3), List.of(empty(0)), List.of(),
                (windows, level) -> { fail("An empty publication needs no descendant read"); return List.of(); });
        assertTrue(snapshot.read(2, 0, 0).isEmpty());
    }

    public void testMissingWindowInOtherwiseCompleteHistoryIsRejected() {
        expectThrows(IncompleteDigestException.class, () -> snapshot(progress(11),
                List.of(empty(0), empty(8)), List.of(), (windows, level) -> List.of()).read(2, 0, 8));
    }

    public void testMisalignedPublicationCannotSubstituteForMissingWindow() {
        expectThrows(IncompleteDigestException.class, () -> snapshot(progress(7),
                List.of(empty(0), empty(5)), List.of(), (windows, level) -> List.of()).read(2, 0, 4));
    }

    public void testPendingRepairPreventsEqualityAtTopAndLeafLevels() {
        PublishedTreeSnapshot snapshot = snapshot(progress(3), List.of(empty(0)), List.of(0L),
                (windows, level) -> List.of());
        assertEquals("pending_reseal", expectThrows(IncompleteDigestException.class,
                () -> snapshot.read(2, 0, 0)).getMessage());
        expectThrows(IncompleteDigestException.class, () -> snapshot.read(0, 2, 3));
    }

    public void testRepairOutsideComparedCoverageDoesNotBlockRead() {
        PublishedTreeSnapshot snapshot = snapshot(progress(7), List.of(empty(0), empty(4)), List.of(4L),
                (windows, level) -> List.of());
        assertTrue(snapshot.read(2, 0, 0).isEmpty());
    }

    public void testReadCannotIncludeWindowsBeyondPublishedWatermark() {
        PublishedTreeSnapshot snapshot = snapshot(progress(3), List.of(empty(0), empty(4)), List.of(4L),
                (windows, level) -> { fail("Unsealed descendants must not be read"); return List.of(); });
        assertFalse(snapshot.scan(0, 4, 7).hasNext());
        assertFalse(snapshot.scan(0, 7, 4).hasNext());
    }

    public void testInspectionValidatesOnlyRequestedRangeAndMissingTailFailsOnExhaustion() {
        PublishedTreeSnapshot snapshot = snapshot(progress(11), List.of(empty(4)), List.of(), (windows, level) -> List.of());
        assertTrue(snapshot.read(2, 4, 4).isEmpty());
        expectThrows(IncompleteDigestException.class, () -> snapshot.read(2, 4, 8));
    }

    public void testResetAndRebuildToSameWatermarkIsRejected() {
        ProgressDoc before = progress(3);
        ProgressDoc after = before.withStorage(new ProgressDoc.StorageState("store", "different-epoch", 0L, 9L, 1L));
        expectThrows(IncompleteDigestException.class, () -> DigestPublicationStore.validateProgress(before, after));
    }

    public void testStoreReplacementAndRewindAreRejected() {
        ProgressDoc before = progress(7);
        expectThrows(IncompleteDigestException.class,
                () -> DigestPublicationStore.validateProgress(before, before.advance(2L, 3L)));
        expectThrows(IncompleteDigestException.class, () -> DigestPublicationStore.validateProgress(before,
                before.withStorage(new ProgressDoc.StorageState("new-store", "epoch", 0L, 7L, 1L))));
    }

    public void testOrdinaryProgressAdvanceDoesNotInvalidateEarlierCoverage() {
        DigestPublicationStore.validateProgress(progress(3), progress(7));
    }

    public void testPublicationRoundTripAndMissingRootValidation() {
        BucketDoc root = new BucketDoc("root", "source", 0, "allocation", 2, 0, false, 0, 4, "digest", 1, 1, 12);
        WindowPublication publication = WindowPublication.create(progress(3), 0, "nodes", List.of(root));
        WindowPublication restored = WindowPublication.fromSource(publication.toSource(KEY));
        assertEquals("digest", restored.root().digest);
        assertEquals(Map.of(2, 1L), restored.levelCounts());
        BucketDoc leaf = new BucketDoc("leaf", "source", 0, "allocation", 0, 0, true, 0, 1, "digest", 1, 0, 12);
        expectThrows(IllegalArgumentException.class,
                () -> WindowPublication.create(progress(3), 0, "nodes", List.of(leaf)));
    }

    public void testProgressMutationsPreservePublicationAndCasToken() {
        ProgressDoc before = progress(3);
        assertEquals(before.storage, before.withUpdatedHeartbeat(2L).storage);
        assertEquals(before.storage, before.withUpdatedHeartbeat(KEY, 2L).storage);
        assertEquals(before.storage, before.withProcessedSeqNo(KEY, 2L, 10L, 12L).storage);
        assertEquals(before.storage, before.advance(KEY, 2L, 7L).storage);
        ProgressDoc restored = ProgressDoc.fromSource(before.id, before.toSource());
        assertEquals("epoch", restored.storage.generation());
        assertEquals("store", restored.storage.storeUuid());
        assertEquals(0L, restored.storage.firstWindow());
        assertEquals(-2L, restored.storage.seqNo());
    }

    public void testIndependentStoresCompareOnlyCommonSealedRange() {
        IndexDigestCompareResult result = compareIndependentStores("same");
        assertTrue(result.comparable);
        assertTrue(result.equal);
        assertFalse(result.truncated);
        assertEquals(3L, result.commonLastSealedLeafBucketId);
        assertEquals(0L, result.endRootBucket);
        assertEquals(7L, result.right.lastSealedLeafBucketId);
    }

    public void testIndependentStoresLocalizeDivergence() {
        IndexDigestCompareResult result = compareIndependentStores("different");
        assertTrue(result.comparable);
        assertFalse(result.equal);
        assertFalse(result.truncated);
        assertEquals(1, result.mismatches.size());
        assertEquals("digest_mismatch", result.mismatches.get(0).reason);
        assertEquals(0, result.mismatches.get(0).level);
        assertEquals(0L, result.mismatches.get(0).bucketId);
    }

    public void testIndependentStorePendingRepairAndMissingPublicationFailClosed() {
        ProgressDoc left = independentProgress("east", 3);
        ProgressDoc right = independentProgress("west", 7);
        for (boolean pending : new boolean[] { true, false }) {
            PublishedTreeSnapshot rightSnapshot = pending
                    ? independentSnapshot(right, "same", List.of(0L))
                    : snapshot(right, List.of(), List.of(), (windows, level) -> List.of());
            try (var pair = new PublishedTreeSnapshot.Pair(independentSnapshot(left, "same", List.of()), rightSnapshot)) {
                IncompleteDigestException failure = expectThrows(IncompleteDigestException.class,
                        () -> compare(left, right, pair));
                assertEquals(pending ? "pending_reseal" : "missing_window_publication", failure.getMessage());
            }
        }
    }

    public void testPairClosesBothIndependentViews() {
        PublishedTreeSnapshot.ReadView left = mock(PublishedTreeSnapshot.ReadView.class);
        PublishedTreeSnapshot.ReadView right = mock(PublishedTreeSnapshot.ReadView.class);
        new PublishedTreeSnapshot.Pair(new PublishedTreeSnapshot(progress(3), left),
                new PublishedTreeSnapshot(progress(3), right)).close();
        verify(left).close();
        verify(right).close();
    }

    public void testPairAttemptsBothCleanupsAndPreservesFailures() {
        PublishedTreeSnapshot.ReadView left = mock(PublishedTreeSnapshot.ReadView.class);
        PublishedTreeSnapshot.ReadView right = mock(PublishedTreeSnapshot.ReadView.class);
        RuntimeException leftFailure = new IllegalStateException("left cleanup failed");
        RuntimeException rightFailure = new IllegalStateException("right cleanup failed");
        doThrow(leftFailure).when(left).close();
        doThrow(rightFailure).when(right).close();
        var pair = new PublishedTreeSnapshot.Pair(new PublishedTreeSnapshot(progress(3), left),
                new PublishedTreeSnapshot(progress(3), right));

        assertSame(leftFailure, expectThrows(IllegalStateException.class, pair::close));
        assertArrayEquals(new Throwable[] { rightFailure }, leftFailure.getSuppressed());
        verify(left).close();
        verify(right).close();
    }

    private IndexDigestCompareResult compareIndependentStores(String rightDigest) {
        ProgressDoc left = independentProgress("east", 3);
        ProgressDoc right = independentProgress("west", 7);
        try (var pair = new PublishedTreeSnapshot.Pair(independentSnapshot(left, "same", List.of()),
                independentSnapshot(right, rightDigest, List.of(4L)))) {
            return compare(left, right, pair);
        }
    }

    private IndexDigestCompareResult compare(ProgressDoc left, ProgressDoc right, PublishedTreeSnapshot.Pair pair) {
        return new IndexDigestDiffer(BucketMath.INSTANCE, 0, 2)
                .compare(side(left), side(right), 2, 10, pair.left(), pair.right());
    }

    private IndexDigestCompareResult.Side side(ProgressDoc progress) {
        return new IndexDigestCompareResult.Side(progress.indexUuid, progress.indexUuid, progress.shardId,
                progress.allocationId, true, progress.lastSealedLeafBucketId, progress.lastSeenEpochMillis,
                progress.minLevel, progress.maxLevel, progress.formatVersion);
    }

    private ProgressDoc independentProgress(String name, long last) {
        ShardCopyKey key = new ShardCopyKey(name + "-index", 0, name + "-allocation");
        return ProgressDoc.initialForShardCopy(key, 1L, 0, 2, 4).advance(1L, last)
                .withStorage(new ProgressDoc.StorageState(name + "-store", name + "-epoch", 0L, 7L, 1L));
    }

    private PublishedTreeSnapshot independentSnapshot(ProgressDoc progress, String digest, List<Long> pending) {
        List<BucketDoc> nodes = new ArrayList<>();
        for (int level = 0; level <= 2; level++) {
            nodes.add(new BucketDoc(progress.id + ":" + level, progress.indexUuid, progress.shardId, progress.allocationId,
                    level, 0, level == 0, 0, 1L << level, digest + "-" + level, 1, level == 0 ? 0 : 1, 12));
        }
        List<WindowPublication> windows = new ArrayList<>();
        windows.add(WindowPublication.create(progress, 0, progress.id + "-nodes", nodes));
        if (progress.lastSealedLeafBucketId >= 7) {
            windows.add(WindowPublication.create(progress, 4, progress.id + "-empty", List.of()));
        }
        return snapshot(progress, windows, pending,
                (selected, level) -> nodes.stream().filter(node -> node.level == level).toList());
    }

    private PublishedTreeSnapshot snapshot(ProgressDoc progress, List<WindowPublication> windows, List<Long> pending,
            java.util.function.BiFunction<List<WindowPublication>, Integer, List<BucketDoc>> nodes) {
        return new PublishedTreeSnapshot(progress, new PublishedTreeSnapshot.ReadView() {
            @Override
            public java.util.Iterator<WindowPublication> windows(long start, long end) {
                return windows.stream().filter(w -> w.window() >= start && w.window() <= end).iterator();
            }

            @Override
            public boolean hasPendingRepair(long start, long end) {
                return pending.stream().anyMatch(w -> w >= start && w <= end);
            }

            @Override
            public java.util.Iterator<BucketDoc> nodes(WindowPublication window, int level) {
                return nodes.apply(List.of(window), level).iterator();
            }

            @Override
            public void close() {}
        });
    }
}
