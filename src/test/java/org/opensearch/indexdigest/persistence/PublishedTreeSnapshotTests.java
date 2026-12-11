/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.persistence;

import org.opensearch.indexdigest.model.BucketDoc;
import org.opensearch.indexdigest.model.ProgressDoc;
import org.opensearch.indexdigest.model.ShardCopyKey;
import org.opensearch.test.OpenSearchTestCase;

import java.util.List;
import java.util.Map;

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
                () -> new PublishedTreeSnapshot(progress(3), List.of(), List.of(), (windows, level) -> List.of()));
        assertEquals("missing_window_publication", e.getMessage());
    }

    public void testPublishedEmptyWindowIsKnownEmpty() {
        PublishedTreeSnapshot snapshot = new PublishedTreeSnapshot(progress(3), List.of(empty(0)), List.of(),
                (windows, level) -> { fail("An empty publication needs no descendant read"); return List.of(); });
        assertTrue(snapshot.read(2, 0, 0).isEmpty());
    }

    public void testMissingWindowInOtherwiseCompleteHistoryIsRejected() {
        expectThrows(IncompleteDigestException.class, () -> new PublishedTreeSnapshot(progress(11),
                List.of(empty(0), empty(8)), List.of(), (windows, level) -> List.of()));
    }

    public void testMisalignedPublicationCannotSubstituteForMissingWindow() {
        expectThrows(IncompleteDigestException.class, () -> new PublishedTreeSnapshot(progress(7),
                List.of(empty(0), empty(5)), List.of(), (windows, level) -> List.of()));
    }

    public void testPendingRepairPreventsEqualityAtTopAndLeafLevels() {
        PublishedTreeSnapshot snapshot = new PublishedTreeSnapshot(progress(3), List.of(empty(0)), List.of(0L),
                (windows, level) -> List.of());
        assertEquals("pending_reseal", expectThrows(IncompleteDigestException.class,
                () -> snapshot.read(2, 0, 0)).getMessage());
        expectThrows(IncompleteDigestException.class, () -> snapshot.read(0, 2, 3));
    }

    public void testRepairOutsideComparedCoverageDoesNotBlockRead() {
        PublishedTreeSnapshot snapshot = new PublishedTreeSnapshot(progress(7), List.of(empty(0), empty(4)), List.of(4L),
                (windows, level) -> List.of());
        assertTrue(snapshot.read(2, 0, 0).isEmpty());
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
}
