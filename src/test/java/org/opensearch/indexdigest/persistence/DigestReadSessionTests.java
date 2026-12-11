/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.persistence;

import org.apache.lucene.search.TotalHits;
import org.mockito.ArgumentCaptor;
import org.opensearch.OpenSearchSecurityException;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.search.SearchContextMissingException;
import org.opensearch.search.internal.ShardSearchContextId;
import org.opensearch.action.OriginalIndices;
import org.opensearch.action.search.CreatePitAction;
import org.opensearch.action.search.CreatePitRequest;
import org.opensearch.action.search.CreatePitResponse;
import org.opensearch.action.search.DeletePitAction;
import org.opensearch.action.search.DeletePitRequest;
import org.opensearch.action.search.DeletePitResponse;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.common.action.ActionFuture;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.indexdigest.client.PluginClient;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.SearchShardTarget;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.transport.client.Client;

import java.util.Iterator;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.index.query.QueryBuilders.matchAllQuery;

public class DigestReadSessionTests extends OpenSearchTestCase {
    private Client client;
    private PluginClient pluginClient;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        client = mock(Client.class);
        pluginClient = new PluginClient(client);
        CreatePitResponse created = mock(CreatePitResponse.class);
        when(created.getId()).thenReturn("pit");
        when(created.getTotalShards()).thenReturn(1);
        when(created.getSuccessfulShards()).thenReturn(1);
        doReturn(future(created)).when(client).execute(eq(CreatePitAction.INSTANCE), any(CreatePitRequest.class));
        doReturn(future(new DeletePitResponse(java.util.List.of())))
                .when(client).execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class));
    }

    public void testPaginationBeyondTenThousandAndExactPageBoundary() {
        for (int size : new int[] { 0, 1, DigestReadSession.PAGE_SIZE, DigestReadSession.PAGE_SIZE + 1, 10_003 }) {
            java.util.concurrent.atomic.AtomicInteger pages = new java.util.concurrent.atomic.AtomicInteger();
            when(client.search(any(SearchRequest.class))).thenAnswer(invocation -> {
                SearchRequest request = invocation.getArgument(0);
                assertEquals("pit", request.source().pointInTimeBuilder().getId());
                assertEquals(Boolean.FALSE, request.allowPartialSearchResults());
                assertEquals(DigestReadSession.PAGE_SIZE, request.source().size());
                Object[] after = request.source().searchAfter();
                assertArrayEquals(new String[] { IndexDigestSystemIndex.INDEX_NAME }, request.indices());
                assertEquals(after == null ? Integer.MAX_VALUE : -1, request.source().trackTotalHitsUpTo().intValue());
                pages.incrementAndGet();
                int start = after == null ? 0 : ((Number) after[1]).intValue() + 1;
                SearchResponse response = page(start, Math.min(DigestReadSession.PAGE_SIZE, size - start), size, "store");
                if (after != null) {
                    doReturn(new SearchHits(response.getHits().getHits(), null, 0)).when(response).getHits();
                }
                return future(response);
            });
            try (DigestReadSession session = DigestReadSession.open(pluginClient, "store")) {
                Iterator<SearchHit> hits = session.search(matchAllQuery());
                int seen = 0;
                while (hits.hasNext()) {
                    assertEquals(seen++, ((Number) hits.next().getSortValues()[1]).intValue());
                }
                assertEquals(size, seen);
                assertFalse(hits.hasNext());
                assertEquals(Math.max(1, (size + DigestReadSession.PAGE_SIZE - 1) / DigestReadSession.PAGE_SIZE), pages.get());
            }
        }
        verify(client, times(5)).execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class));
    }

    public void testEmptyOrRepeatedSecondPageAndChangingTotalsFailClosed() {
        int pageSize = DigestReadSession.PAGE_SIZE;
        for (SearchResponse second : new SearchResponse[] {
                page(pageSize, 0, pageSize + 1, "store"),
                page(0, 1, pageSize + 1, "store"),
                page(pageSize, 1, pageSize + 2, "store")
        }) {
            doReturn(future(page(0, pageSize, pageSize + 1, "store")), future(second))
                    .when(client).search(any(SearchRequest.class));
            try (DigestReadSession session = DigestReadSession.open(pluginClient, "store")) {
                assertEquals("incomplete_publication_read", expectThrows(IncompleteDigestException.class,
                        () -> session.search(matchAllQuery()).forEachRemaining(hit -> {})).getMessage());
            }
        }
    }

    public void testStoreReplacementOnLaterPageCannotMixIncarnations() {
        int size = DigestReadSession.PAGE_SIZE;
        doReturn(future(page(0, size, size + 1, "store")), future(page(size, 1, size + 1, "replacement")))
                .when(client).search(any(SearchRequest.class));
        try (DigestReadSession session = DigestReadSession.open(pluginClient, "store")) {
            assertEquals("digest_store_changed", expectThrows(IncompleteDigestException.class,
                    () -> session.search(matchAllQuery()).forEachRemaining(hit -> {})).getMessage());
        }
        verify(client).execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class));
    }

    public void testPartialOrTimedOutLaterPageCannotCompleteComparison() {
        int size = DigestReadSession.PAGE_SIZE;
        SearchResponse timedOut = page(size, 1, size + 1, "store");
        when(timedOut.isTimedOut()).thenReturn(true);
        SearchResponse partial = page(size, 1, size + 1, "store");
        when(partial.getSuccessfulShards()).thenReturn(0);
        SearchResponse early = page(size, 1, size + 1, "store");
        when(early.isTerminatedEarly()).thenReturn(true);
        for (SearchResponse second : new SearchResponse[] { timedOut, partial, early }) {
            doReturn(future(page(0, size, size + 1, "store")), future(second))
                    .when(client).search(any(SearchRequest.class));
            try (DigestReadSession session = DigestReadSession.open(pluginClient, "store")) {
                assertEquals("incomplete_publication_read", expectThrows(IncompleteDigestException.class,
                        () -> session.search(matchAllQuery()).forEachRemaining(hit -> {})).getMessage());
            }
        }
    }

    public void testPartialPitCreationReleasesContextBeforeFailing() {
        CreatePitResponse created = mock(CreatePitResponse.class);
        when(created.getId()).thenReturn("partial");
        when(created.getTotalShards()).thenReturn(2);
        when(created.getSuccessfulShards()).thenReturn(1);
        doReturn(future(created)).when(client).execute(eq(CreatePitAction.INSTANCE), any(CreatePitRequest.class));
        expectThrows(IncompleteDigestException.class, () -> DigestReadSession.open(pluginClient, "store"));
        verify(client).execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class));
    }

    public void testExpiredPitIsNotReopenedAndIsClosedOnFailure() {
        when(client.search(any(SearchRequest.class)))
                .thenThrow(new SearchContextMissingException(new ShardSearchContextId("session", 1)));
        assertEquals("incomplete_publication_read", expectThrows(IncompleteDigestException.class, () -> {
            try (DigestReadSession session = DigestReadSession.open(pluginClient, "store")) {
                session.search(matchAllQuery()).hasNext();
            }
        }).getMessage());
        verify(client).execute(eq(CreatePitAction.INSTANCE), any(CreatePitRequest.class));
        verify(client).execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class));
    }

    public void testInterruptedReadStillClosesPitAndPreservesInterrupt() {
        DigestReadSession session = DigestReadSession.open(pluginClient, "store");
        try {
            Thread.currentThread().interrupt();
            expectThrows(TaskCancelledException.class, () -> {
                try (session) {
                    session.search(matchAllQuery()).hasNext();
                }
            });
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
        verify(client).execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class));
    }

    public void testCloseIsIdempotentAndClosedSnapshotsCannotBeReused() {
        DigestReadSession session = DigestReadSession.open(pluginClient, "store");
        session.close();
        session.close();
        expectThrows(IllegalStateException.class, () -> session.search(matchAllQuery()).hasNext());
        var deletes = ArgumentCaptor.forClass(DeletePitRequest.class);
        verify(client).execute(eq(DeletePitAction.INSTANCE), deletes.capture());
        assertEquals(java.util.List.of("pit"), deletes.getValue().getPitIds());
    }

    public void testClientCancellationStopsPagingAndReleasesSnapshot() {
        var cancelled = new java.util.concurrent.atomic.AtomicBoolean();
        doReturn(future(page(0, DigestReadSession.PAGE_SIZE, 10_001, "store")))
                .when(client).search(any(SearchRequest.class));
        try (DigestReadSession session = DigestReadSession.open(pluginClient, "store", cancelled::get)) {
            Iterator<SearchHit> hits = session.search(matchAllQuery());
            assertTrue(hits.hasNext());
            cancelled.set(true);
            expectThrows(TaskCancelledException.class, hits::hasNext);
        }
        verify(client).search(any(SearchRequest.class));
        verify(client).execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class));
    }

    public void testAuthorizationAndProgrammingErrorsAreNotIncompleteReads() {
        for (RuntimeException failure : new RuntimeException[] {
                new OpenSearchSecurityException("denied", RestStatus.FORBIDDEN),
                new OpenSearchSecurityException("authenticate", RestStatus.UNAUTHORIZED),
                new TaskCancelledException("cancelled"), new IllegalArgumentException("invalid request")
        }) {
            when(client.search(any(SearchRequest.class))).thenThrow(failure);
            try (DigestReadSession session = DigestReadSession.open(pluginClient, "store")) {
                assertSame(failure, expectThrows(failure.getClass(), () -> session.search(matchAllQuery()).hasNext()));
            }
        }
    }

    public void testAuthorizationFailureDuringClosePropagates() {
        for (RestStatus status : new RestStatus[] { RestStatus.UNAUTHORIZED, RestStatus.FORBIDDEN }) {
            OpenSearchSecurityException denied = new OpenSearchSecurityException("cannot close PIT", status);
            org.mockito.Mockito.doThrow(denied).when(client).execute(eq(DeletePitAction.INSTANCE), any(DeletePitRequest.class));
            DigestReadSession session = DigestReadSession.open(pluginClient, "store");
            assertSame(denied, expectThrows(OpenSearchSecurityException.class, session::close));
            session.close();
        }
    }

    public void testMissingStoreBeforePitOpenIsDistinguished() {
        when(client.execute(eq(CreatePitAction.INSTANCE), any(CreatePitRequest.class)))
                .thenThrow(new IndexNotFoundException(IndexDigestSystemIndex.INDEX_NAME));
        assertEquals("digest_store_changed", expectThrows(IncompleteDigestException.class,
                () -> DigestReadSession.open(pluginClient, "store")).getMessage());
    }

    private SearchResponse page(int start, int count, long total, String uuid) {
        SearchHit[] hits = new SearchHit[count];
        for (int i = 0; i < count; i++) {
            int position = start + i;
            SearchHit hit = new SearchHit(position);
            hit.shard(new SearchShardTarget("node", new ShardId(IndexDigestSystemIndex.INDEX_NAME, uuid, 0),
                    null, OriginalIndices.NONE));
            // Equal bucket IDs deliberately cross page boundaries: _shard_doc breaks the tie.
            hit.sortValues(new Object[] { (long) (position / 1000), (long) position },
                    new DocValueFormat[] { DocValueFormat.RAW, DocValueFormat.RAW });
            hits[i] = hit;
        }
        SearchResponse response = mock(SearchResponse.class);
        when(response.getTotalShards()).thenReturn(1);
        when(response.getSuccessfulShards()).thenReturn(1);
        when(response.getHits()).thenReturn(new SearchHits(hits, new TotalHits(total, TotalHits.Relation.EQUAL_TO), 0));
        return response;
    }

    @SuppressWarnings("unchecked")
    private static <T> ActionFuture<T> future(T value) {
        ActionFuture<T> result = mock(ActionFuture.class);
        when(result.actionGet()).thenReturn(value);
        return result;
    }
}
