/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.persistence;

import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.common.settings.Settings;
import org.opensearch.indexdigest.bucket.BucketMath;
import org.opensearch.indexdigest.bucket.BucketReducer;
import org.opensearch.indexdigest.client.PluginClient;
import org.opensearch.indexdigest.model.BucketDoc;
import org.opensearch.indexdigest.model.ProgressDoc;
import org.opensearch.indexdigest.model.ResealRequestDoc;
import org.opensearch.indexdigest.model.ShardCopyKey;
import org.opensearch.test.OpenSearchSingleNodeTestCase;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/** Deterministic interleavings against a real engine, between page one and page two. */
public class DigestSnapshotIsolationTests extends OpenSearchSingleNodeTestCase {
    private static final String INDEX = IndexDigestSystemIndex.INDEX_NAME;
    private static final ShardCopyKey KEY = new ShardCopyKey("source", 0, "allocation");
    private static final int WINDOWS = DigestReadSession.PAGE_SIZE + 3;
    private final BucketReducer reducer = new BucketReducer(BucketMath.INSTANCE);

    public void testConcurrentResealCannotMixPublicationGenerationsAcrossPages() throws IOException {
        ProgressDoc progress = initialize();
        DigestPublicationStore store = new DigestPublicationStore(new PluginClient(client()));
        try (PublishedTreeSnapshot snapshot = store.snapshot(KEY, progress)) {
            Iterator<BucketDoc> roots = snapshot.scan(1, 0, (WINDOWS - 1) * 2L);
            assertEquals(0L, roots.next().bucketId);
            long changed = DigestReadSession.PAGE_SIZE * 2L;
            store.publishWindow(store.prepareWindow(KEY, progress, changed), nodes(changed, "bb"));
            refresh();
            int seen = 1;
            while (roots.hasNext()) {
                BucketDoc root = roots.next();
                assertEquals(reducer.reduce(KEY, 1, root.bucketId, List.of(leaf(root.bucketId, "aa")), 1).digest, root.digest);
                seen++;
            }
            assertEquals(WINDOWS, seen);
            assertEquals("aa", snapshot.scan(0, changed, changed).next().digest);
        }
        try (PublishedTreeSnapshot current = store.snapshot(KEY, progress)) {
            assertEquals("bb", current.scan(0, DigestReadSession.PAGE_SIZE * 2L, DigestReadSession.PAGE_SIZE * 2L).next().digest);
        }
    }

    public void testResetAtSameWatermarkCannotMixEpochsAcrossPages() throws IOException {
        ProgressDoc before = initialize();
        DigestPublicationStore store = new DigestPublicationStore(new PluginClient(client()));
        try (PublishedTreeSnapshot snapshot = store.snapshot(KEY, before)) {
            Iterator<BucketDoc> roots = snapshot.scan(1, 0, (WINDOWS - 1) * 2L);
            roots.next();
            ProgressDoc after = before.withStorage(new ProgressDoc.StorageState(before.storage.storeUuid(), "reset", 0, -2, 0));
            seed(after, "bb");
            refresh();
            int seen = 1;
            while (roots.hasNext()) {
                BucketDoc root = roots.next();
                assertEquals(nodes(root.bucketId, "aa").get(1).digest, root.digest);
                seen++;
            }
            assertEquals(WINDOWS, seen);
            assertEquals("publication_changed", expectThrows(IncompleteDigestException.class,
                    () -> store.snapshot(KEY, before)).getMessage());
            try (PublishedTreeSnapshot current = store.snapshot(KEY, after)) {
                assertEquals("bb", current.scan(0, 0, 0).next().digest);
            }
        }
    }

    public void testPendingRepairRemainsVisibleInPinnedViewAfterCompletion() throws IOException {
        ProgressDoc progress = initialize();
        ResealRequestDoc repair = ResealRequestDoc.pending(KEY.indexUUID, 0, KEY.allocationId, 0, 1);
        client().index(new IndexRequest(INDEX).id(repair.id).source(repair.toSource())).actionGet();
        refresh();
        DigestPublicationStore store = new DigestPublicationStore(new PluginClient(client()));
        try (PublishedTreeSnapshot snapshot = store.snapshot(KEY, progress)) {
            client().index(new IndexRequest(INDEX).id(repair.id).source(repair.done(2).toSource())).actionGet();
            refresh();
            assertEquals("pending_reseal", expectThrows(IncompleteDigestException.class,
                    () -> snapshot.scan(1, 0, 0)).getMessage());
        }
        try (PublishedTreeSnapshot current = store.snapshot(KEY, progress)) {
            assertTrue(current.scan(1, 0, 0).hasNext());
        }
    }

    public void testStoreRecreationBetweenPagesFailsClosed() throws IOException {
        ProgressDoc before = initialize();
        DigestPublicationStore store = new DigestPublicationStore(new PluginClient(client()));
        try (PublishedTreeSnapshot snapshot = store.snapshot(KEY, before)) {
            Iterator<BucketDoc> roots = snapshot.scan(1, 0, (WINDOWS - 1) * 2L);
            roots.next();
            client().admin().indices().prepareDelete(INDEX).get();
            createStore();
            seed(before, "aa");
            refresh();
            expectThrows(IncompleteDigestException.class, () -> roots.forEachRemaining(root -> {}));
            assertEquals("digest_store_changed", expectThrows(IncompleteDigestException.class,
                    () -> store.snapshot(KEY, before)).getMessage());
        }
    }

    private ProgressDoc initialize() throws IOException {
        String uuid = createStore();
        ProgressDoc progress = ProgressDoc.initialForShardCopy(KEY, 1, 0, 1, 4).advance(1, WINDOWS * 2L - 1)
                .withStorage(new ProgressDoc.StorageState(uuid, "original", 0, -2, 0));
        seed(progress, "aa");
        refresh();
        return progress;
    }

    private String createStore() throws IOException {
        try (var mapping = IndexDigestIndexDao.systemIndexMapping()) {
            return createIndex(INDEX, Settings.builder().put("index.number_of_shards", 1)
                    .put("index.number_of_replicas", 0).build(), mapping).index().getUUID();
        }
    }

    private void seed(ProgressDoc progress, String digest) {
        BulkRequest bulk = new BulkRequest();
        for (int w = 0; w < WINDOWS; w++) {
            long window = w * 2L;
            String generation = progress.storage.generation() + "-" + window;
            List<BucketDoc> nodes = nodes(window, digest);
            for (BucketDoc node : nodes) {
                Map<String, Object> source = node.toSource();
                source.put("node_generation", generation);
                bulk.add(new IndexRequest(INDEX).id(node.id + ":" + generation).source(source));
            }
            bulk.add(new IndexRequest(INDEX).id(WindowPublication.id(progress, window))
                    .source(WindowPublication.create(progress, window, generation, nodes).toSource(KEY)));
        }
        bulk.add(new IndexRequest(INDEX).id(progress.id).source(progress.toSource()));
        IndexDigestIndexDao.throwIfBulkFailures(client().bulk(bulk).actionGet());
    }

    private List<BucketDoc> nodes(long window, String digest) {
        BucketDoc leaf = leaf(window, digest);
        return List.of(leaf, reducer.reduce(KEY, 1, window, List.of(leaf), 1));
    }

    private BucketDoc leaf(long window, String digest) {
        return new BucketDoc("leaf-" + window, KEY.indexUUID, 0, KEY.allocationId, 0,
                window, true, window, window + 1, digest, 1, 0, 1);
    }

    private void refresh() {
        client().admin().indices().prepareRefresh(INDEX).get();
    }
}
