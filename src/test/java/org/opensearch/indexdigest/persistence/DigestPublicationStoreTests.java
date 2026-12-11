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
import org.opensearch.action.search.CreatePitAction;
import org.opensearch.action.search.CreatePitRequest;
import org.opensearch.action.search.CreatePitResponse;
import org.opensearch.action.search.DeletePitAction;
import org.opensearch.action.search.DeletePitRequest;
import org.opensearch.action.search.DeletePitResponse;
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
import org.opensearch.search.DocValueFormat;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.transport.client.Client;

import java.util.List;
import java.util.Map;
import java.io.IOException;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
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
        CreatePitResponse pit = mock(CreatePitResponse.class);
        when(pit.getId()).thenReturn("pit");
        when(pit.getTotalShards()).thenReturn(1);
        when(pit.getSuccessfulShards()).thenReturn(1);
        doReturn(future(pit)).when(client).execute(eq(CreatePitAction.INSTANCE), any(CreatePitRequest.class));
        doReturn(future(new DeletePitResponse(List.of())))
                .when(client).execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class));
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
        stubView(WindowPublication.create(progress(), 0, "nodes", List.of(root())), response());
        try (PublishedTreeSnapshot snapshot = store.snapshot(KEY, progress())) {
            assertEquals("digest", snapshot.read(2, 0, 0).get(0).digest);
        }
        var opens = ArgumentCaptor.forClass(CreatePitRequest.class);
        verify(client).execute(eq(CreatePitAction.INSTANCE), opens.capture());
        assertEquals("_primary", opens.getValue().getPreference());
        assertFalse(opens.getValue().shouldAllowPartialPitCreation());
        var requests = ArgumentCaptor.forClass(SearchRequest.class);
        verify(client, times(3)).search(requests.capture());
        for (SearchRequest request : requests.getAllValues()) {
            assertEquals("pit", request.source().pointInTimeBuilder().getId());
            assertEquals(Boolean.FALSE, request.allowPartialSearchResults());
            assertArrayEquals(new String[] { STORE.getIndexName() }, request.indices());
        }
        verify(client).execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class));
    }

    public void testPairUsesOnePitAndChecksBothSidesBeforeOpening() throws IOException {
        assertEquals("missing_progress", expectThrows(IncompleteDigestException.class,
                () -> store.snapshots(KEY, progress(), KEY, null, () -> false)).getMessage());
        ProgressDoc wrongStore = progress().withStorage(new ProgressDoc.StorageState("other", "epoch", 0, 7, 1));
        assertEquals("digest_store_changed", expectThrows(IncompleteDigestException.class,
                () -> store.snapshots(KEY, progress(), KEY, wrongStore, () -> false)).getMessage());
        verify(client, never()).execute(eq(CreatePitAction.INSTANCE), any(CreatePitRequest.class));

        stubView(WindowPublication.create(progress(), 0, "nodes", List.of(root())), response());
        try (var pair = store.snapshots(KEY, progress(), KEY, progress(), () -> false)) {
            assertEquals(pair.left().read(2, 0, 0).get(0).digest, pair.right().read(2, 0, 0).get(0).digest);
        }
        verify(client).execute(eq(CreatePitAction.INSTANCE), any(CreatePitRequest.class));
        verify(client).execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class));
    }

    public void testRightSideFailureClosesSharedPit() throws IOException {
        doReturn(future(view("store")), future(response())).when(client).search(any(SearchRequest.class));
        assertEquals("publication_changed", expectThrows(IncompleteDigestException.class,
                () -> store.snapshots(KEY, progress(), KEY, progress(), () -> false)).getMessage());
        verify(client).execute(eq(CreatePitAction.INSTANCE), any(CreatePitRequest.class));
        verify(client).execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class));
    }

    public void testRecreatedStoreRejectsEvenIdenticalProgressAndRoots() throws IOException {
        doReturn(future(view("replacement-store"))).when(client).search(any(SearchRequest.class));
        assertEquals("digest_store_changed", expectThrows(IncompleteDigestException.class,
                () -> store.snapshot(KEY, progress())).getMessage());
        verify(client).execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class));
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
                new TotalHits(1, TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO), 0);
        when(inexact.getHits()).thenReturn(inexactHits);
        for (SearchResponse response : List.of(timedOut, early, partial, capped, inexact)) {
            doReturn(future(response)).when(client).search(any(SearchRequest.class));
            assertEquals("incomplete_publication_read", expectThrows(IncompleteDigestException.class,
                    () -> store.snapshot(KEY, progress())).getMessage());
        }
    }

    public void testMissingPublishedDescendantsCannotLookEmpty() throws IOException {
        WindowPublication publication = new WindowPublication(0, "epoch", "nodes", root(), Map.of(0, 1L, 2, 1L));
        stubView(publication, response());
        try (PublishedTreeSnapshot snapshot = store.snapshot(KEY, progress())) {
            assertEquals("missing_published_nodes", expectThrows(IncompleteDigestException.class,
                    () -> snapshot.read(0, 0, 3)).getMessage());
        }
    }

    private void stubView(WindowPublication publication, SearchResponse nodes) throws IOException {
        SearchResponse progress = view("store");
        SearchResponse windows = response(hit("window", publication.toSource(KEY), "store"));
        when(client.search(any(SearchRequest.class))).thenAnswer(invocation -> {
            String query = ((SearchRequest) invocation.getArgument(0)).source().query().toString();
            if (query.contains("\"ids\"")) return future(progress);
            if (query.contains(WindowPublication.TYPE)) return future(windows);
            if (query.contains("reseal_request")) return future(response());
            return future(nodes);
        });
    }

    private SearchResponse view(String uuid) throws IOException {
        return response(hit(progress().id, progress().toSource(), uuid));
    }

    private SearchHit hit(String id, Map<String, Object> source, String uuid) throws IOException {
        SearchHit hit = new SearchHit(0, id, Map.of(), Map.of());
        try (var builder = XContentFactory.jsonBuilder()) {
            hit.sourceRef(BytesReference.bytes(builder.map(source)));
        }
        hit.shard(new SearchShardTarget("node", new ShardId(STORE.getIndexName(), uuid, 0), null, OriginalIndices.NONE));
        hit.sortValues(new Object[] { source.getOrDefault("bucket_id", Long.MIN_VALUE), 0L },
                new DocValueFormat[] { DocValueFormat.RAW, DocValueFormat.RAW });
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
