/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.persistence;

import org.apache.lucene.search.TotalHits;
import org.mockito.ArgumentCaptor;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.OriginalIndices;
import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.get.GetRequest;
import org.opensearch.action.get.GetResponse;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.common.action.ActionFuture;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.index.engine.VersionConflictEngineException;
import org.opensearch.indexdigest.client.PluginClient;
import org.opensearch.indexdigest.model.BucketDoc;
import org.opensearch.indexdigest.model.ProgressDoc;
import org.opensearch.indexdigest.model.ShardCopyKey;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.SearchShardTarget;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.transport.client.Client;

import java.util.List;
import java.util.Map;
import java.io.IOException;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DigestPublicationStoreTests extends OpenSearchTestCase {
    private static final ShardCopyKey KEY = new ShardCopyKey("source", 0, "allocation");
    private static final ShardId STORE = new ShardId(IndexDigestSystemIndex.INDEX_NAME, "store", 0);
    private Client client;
    private DigestPublicationStore store;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        client = mock(Client.class);
        store = new DigestPublicationStore(new PluginClient(client));
    }

    public void testProgressCreationAndAdvanceUseConditionalWrites() {
        IndexResponse response = mock(IndexResponse.class);
        when(response.getSeqNo()).thenReturn(10L);
        when(response.getPrimaryTerm()).thenReturn(2L);
        doReturn(future(response)).when(client).index(any(IndexRequest.class));

        ProgressDoc initial = progress().withStorage(new ProgressDoc.StorageState("store", "epoch", -1, -2, 0));
        ProgressDoc saved = store.saveProgress(initial);
        assertEquals(10L, saved.storage.seqNo());
        assertEquals(2L, saved.storage.primaryTerm());
        store.saveProgress(saved.advance(KEY, 2L, 3L));

        var requests = ArgumentCaptor.forClass(IndexRequest.class);
        verify(client, times(2)).index(requests.capture());
        assertEquals(DocWriteRequest.OpType.CREATE, requests.getAllValues().get(0).opType());
        IndexRequest advance = requests.getAllValues().get(1);
        assertEquals(10L, advance.ifSeqNo());
        assertEquals(2L, advance.ifPrimaryTerm());
        verify(client, never()).admin();
    }

    public void testStaleProgressWriteIsNotRetried() {
        var conflict = new VersionConflictEngineException(STORE, "progress", "stale tick");
        ActionFuture<IndexResponse> result = future(null);
        when(result.actionGet()).thenThrow(conflict);
        when(client.index(any(IndexRequest.class))).thenReturn(result);
        assertSame(conflict, expectThrows(VersionConflictEngineException.class, () -> store.saveProgress(progress())));
        verify(client).index(any(IndexRequest.class));
        verify(client, never()).admin();
    }

    public void testPrepareWindowCapturesPublicationVersionBeforeComputation() {
        GetResponse response = mock(GetResponse.class);
        when(response.isExists()).thenReturn(true);
        when(response.getSeqNo()).thenReturn(17L);
        when(response.getPrimaryTerm()).thenReturn(2L);
        doReturn(future(response)).when(client).get(any(GetRequest.class));
        var write = store.prepareWindow(KEY, progress(), 0L);
        assertEquals(17L, write.seqNo());
        assertEquals(2L, write.primaryTerm());
        var requests = ArgumentCaptor.forClass(GetRequest.class);
        verify(client).get(requests.capture());
        assertEquals("_primary", requests.getValue().preference());
        assertEquals(WindowPublication.id(progress(), 0), requests.getValue().id());
    }

    public void testFailedBucketBulkCannotPublishWindow() {
        var failure = new BulkItemResponse(0, DocWriteRequest.OpType.CREATE,
                new BulkItemResponse.Failure(STORE.getIndexName(), "bucket", new IndexNotFoundException(STORE.getIndexName())));
        doReturn(future(new BulkResponse(new BulkItemResponse[] { failure }, 1))).when(client).bulk(any(BulkRequest.class));
        expectThrows(RuntimeException.class, () -> store.publishWindow(write(), List.of(root())));
        verify(client, never()).index(any(IndexRequest.class));
        verify(client, never()).admin();
    }

    public void testDelayedWriterCannotOverwritePublishedGeneration() {
        doReturn(future(new BulkResponse(new BulkItemResponse[0], 1))).when(client).bulk(any(BulkRequest.class));
        ActionFuture<IndexResponse> published = future(mock(IndexResponse.class));
        when(published.actionGet()).thenReturn(mock(IndexResponse.class))
                .thenThrow(new VersionConflictEngineException(STORE, "publication", "stale writer"));
        when(client.index(any(IndexRequest.class))).thenReturn(published);

        // Both writers prepared against the same publication. Only one may replace it.
        store.publishWindow(write(), List.of(root()));
        expectThrows(VersionConflictEngineException.class, () -> store.publishWindow(write(), List.of(root())));

        var bulks = ArgumentCaptor.forClass(BulkRequest.class);
        var publications = ArgumentCaptor.forClass(IndexRequest.class);
        var order = inOrder(client);
        order.verify(client).bulk(bulks.capture());
        order.verify(client).index(publications.capture());
        order.verify(client).bulk(bulks.capture());
        order.verify(client).index(publications.capture());
        DocWriteRequest<?> firstNode = bulks.getAllValues().get(0).requests().get(0);
        DocWriteRequest<?> secondNode = bulks.getAllValues().get(1).requests().get(0);
        assertNotEquals(firstNode.id(), secondNode.id());
        assertEquals(DocWriteRequest.OpType.CREATE, firstNode.opType());
        assertEquals(DocWriteRequest.OpType.CREATE, secondNode.opType());
        for (IndexRequest publication : publications.getAllValues()) {
            assertEquals(7L, publication.ifSeqNo());
            assertEquals(1L, publication.ifPrimaryTerm());
        }
    }

    public void testEmptyWindowStillRequiresAnExplicitPublication() {
        doReturn(future(mock(IndexResponse.class))).when(client).index(any(IndexRequest.class));
        store.publishWindow(write(), List.of());
        verify(client, never()).bulk(any(BulkRequest.class));
        verify(client).index(any(IndexRequest.class));
    }

    public void testMissingProgressCannotBeReadAsAnEmptyPublishedTree() {
        assertEquals("missing_progress", expectThrows(IncompleteDigestException.class,
                () -> store.snapshot(KEY, null)).getMessage());
        verify(client, never()).search(any(SearchRequest.class));
    }

    public void testUnsealedProgressCannotBeReadAsAnEmptyPublishedTree() {
        ProgressDoc unsealed = ProgressDoc.initialForShardCopy(KEY, 1, 0, 2, 4)
                .withStorage(new ProgressDoc.StorageState("store", "epoch", -1, 7, 1));
        assertEquals("no_common_sealed_bucket", expectThrows(IncompleteDigestException.class,
                () -> store.snapshot(KEY, unsealed)).getMessage());
        verify(client, never()).search(any(SearchRequest.class));
    }

    public void testProgressAndRootsAreReadInOnePrimaryView() throws IOException {
        doReturn(future(view("store"))).when(client).search(any(SearchRequest.class));
        PublishedTreeSnapshot snapshot = store.snapshot(KEY, progress());
        assertEquals("digest", snapshot.read(2, 0, 0).get(0).digest);
        var requests = ArgumentCaptor.forClass(SearchRequest.class);
        verify(client).search(requests.capture());
        assertEquals("_primary", requests.getValue().preference());
        assertEquals(Boolean.FALSE, requests.getValue().allowPartialSearchResults());
        assertArrayEquals(new String[] { STORE.getIndexName() }, requests.getValue().indices());
    }

    public void testRecreatedStoreRejectsEvenIdenticalProgressAndRoots() throws IOException {
        doReturn(future(view("replacement-store"))).when(client).search(any(SearchRequest.class));
        assertEquals("digest_store_changed", expectThrows(IncompleteDigestException.class,
                () -> store.snapshot(KEY, progress())).getMessage());
    }

    public void testTimeoutPartialAndTruncatedViewsAreRejected() throws IOException {
        SearchResponse timedOut = view("store");
        when(timedOut.isTimedOut()).thenReturn(true);
        SearchResponse early = view("store");
        when(early.isTerminatedEarly()).thenReturn(true);
        SearchResponse partial = view("store");
        when(partial.getTotalShards()).thenReturn(2);
        SearchResponse capped = view("store");
        SearchHits cappedHits = new SearchHits(capped.getHits().getHits(), new TotalHits(10_001, TotalHits.Relation.EQUAL_TO), 0);
        when(capped.getHits()).thenReturn(cappedHits);
        SearchResponse inexact = view("store");
        SearchHits inexactHits = new SearchHits(inexact.getHits().getHits(),
                new TotalHits(2, TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO), 0);
        when(inexact.getHits()).thenReturn(inexactHits);
        for (SearchResponse response : List.of(timedOut, early, partial, capped, inexact)) {
            doReturn(future(response)).when(client).search(any(SearchRequest.class));
            assertEquals("incomplete_publication_read", expectThrows(IncompleteDigestException.class,
                    () -> store.snapshot(KEY, progress())).getMessage());
        }
    }

    public void testMissingPublishedDescendantsCannotLookEmpty() throws IOException {
        WindowPublication publication = new WindowPublication(0, "epoch", "nodes", root(), Map.of(0, 1L, 2, 1L));
        SearchResponse roots = response(hit(progress().id, progress().toSource(), "store"),
                hit("window", publication.toSource(KEY), "store"));
        ActionFuture<SearchResponse> result = future(roots);
        SearchResponse missingNodes = response();
        when(result.actionGet()).thenReturn(roots, missingNodes);
        when(client.search(any(SearchRequest.class))).thenReturn(result);
        PublishedTreeSnapshot snapshot = store.snapshot(KEY, progress());
        assertEquals("missing_published_nodes", expectThrows(IncompleteDigestException.class,
                () -> snapshot.read(0, 0, 3)).getMessage());
    }

    private SearchResponse view(String uuid) throws IOException {
        WindowPublication publication = WindowPublication.create(progress(), 0, "nodes", List.of(root()));
        return response(hit(progress().id, progress().toSource(), uuid), hit("window", publication.toSource(KEY), uuid));
    }

    private SearchHit hit(String id, Map<String, Object> source, String uuid) throws IOException {
        SearchHit hit = new SearchHit(0, id, Map.of(), Map.of());
        try (var builder = XContentFactory.jsonBuilder()) {
            hit.sourceRef(BytesReference.bytes(builder.map(source)));
        }
        hit.shard(new SearchShardTarget("node", new ShardId(STORE.getIndexName(), uuid, 0), null, OriginalIndices.NONE));
        return hit;
    }

    private SearchResponse response(SearchHit... hits) {
        SearchHits results = new SearchHits(hits, new TotalHits(hits.length, TotalHits.Relation.EQUAL_TO), 0);
        SearchResponse response = mock(SearchResponse.class);
        when(response.getHits()).thenReturn(results);
        when(response.getTotalShards()).thenReturn(1);
        when(response.getSuccessfulShards()).thenReturn(1);
        return response;
    }

    private ProgressDoc progress() {
        return ProgressDoc.initialForShardCopy(KEY, 1, 0, 2, 4).advance(1L, 3L)
                .withStorage(new ProgressDoc.StorageState("store", "epoch", 0, 7, 1));
    }

    private DigestPublicationStore.WindowWrite write() {
        return new DigestPublicationStore.WindowWrite(KEY, progress(), 0, 7, 1);
    }

    private BucketDoc root() {
        return new BucketDoc("root", "source", 0, "allocation", 2, 0, false, 0, 4, "digest", 1, 1, 12);
    }

    @SuppressWarnings("unchecked")
    private static <T> ActionFuture<T> future(T value) {
        ActionFuture<T> result = mock(ActionFuture.class);
        when(result.actionGet()).thenReturn(value);
        return result;
    }
}
