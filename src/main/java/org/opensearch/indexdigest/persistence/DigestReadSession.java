/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.persistence;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.search.TotalHits;
import org.opensearch.ExceptionsHelper;
import org.opensearch.OpenSearchException;
import org.opensearch.action.search.CreatePitAction;
import org.opensearch.action.search.CreatePitRequest;
import org.opensearch.action.search.CreatePitResponse;
import org.opensearch.action.search.DeletePitAction;
import org.opensearch.action.search.DeletePitRequest;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.indexdigest.client.PluginClient;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.PointInTimeBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortBuilders;

import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.function.BooleanSupplier;

/** A primary PIT shared by a comparison's trees, with one bounded page per iterator. */
final class DigestReadSession implements AutoCloseable {
    static final int PAGE_SIZE = 512;
    private static final TimeValue KEEP_ALIVE = TimeValue.timeValueMinutes(2);
    private static final Logger logger = LogManager.getLogger(DigestReadSession.class);
    private final PluginClient client;
    private final String storeUuid;
    private final String pitId;
    private final BooleanSupplier cancelled;
    private boolean closed;

    private DigestReadSession(PluginClient client, String storeUuid, String pitId, BooleanSupplier cancelled) {
        this.client = client;
        this.storeUuid = storeUuid;
        this.pitId = pitId;
        this.cancelled = cancelled;
    }

    static DigestReadSession open(PluginClient client, String storeUuid) {
        return open(client, storeUuid, () -> false);
    }

    static DigestReadSession open(PluginClient client, String storeUuid, BooleanSupplier cancelled) {
        checkInterrupted();
        if (cancelled.getAsBoolean()) throw new TaskCancelledException("Digest read cancelled");
        CreatePitRequest request = new CreatePitRequest(KEEP_ALIVE, false, IndexDigestSystemIndex.INDEX_NAME);
        request.setPreference("_primary");
        final CreatePitResponse response;
        try {
            response = client.runAsResult(() -> client.client().execute(CreatePitAction.INSTANCE, request).actionGet());
        } catch (OpenSearchException e) {
            throw IncompleteDigestException.readFailure(e);
        }
        DigestReadSession session = new DigestReadSession(client, storeUuid, response.getId(), cancelled);
        if (response.getId() == null || response.getTotalShards() != 1 || response.getSuccessfulShards() != 1
                || response.getFailedShards() != 0) {
            session.close();
            throw new IncompleteDigestException("incomplete_publication_read");
        }
        return session;
    }

    Iterator<SearchHit> search(QueryBuilder query) {
        return new Iterator<>() {
            private SearchHit[] page = new SearchHit[0];
            private int position;
            private long total = -1;
            private long received;
            private Object[] after;

            @Override
            public boolean hasNext() {
                ensureOpen();
                if (position == page.length && (total < 0 || received < total)) fetch();
                ensureOpen();
                return position < page.length;
            }

            @Override
            public SearchHit next() {
                if (hasNext() == false) throw new NoSuchElementException();
                return page[position++];
            }

            private void fetch() {
                SearchSourceBuilder source = new SearchSourceBuilder().query(query).size(PAGE_SIZE).trackTotalHits(total < 0)
                        .pointInTimeBuilder(new PointInTimeBuilder(pitId).setKeepAlive(KEEP_ALIVE))
                        .sort(SortBuilders.fieldSort("bucket_id").missing(Long.MIN_VALUE))
                        .sort(SortBuilders.shardDocSort());
                if (after != null) source.searchAfter(after);
                final SearchResponse response;
                try {
                    response = client.runAsResult(() -> client.client().search(new SearchRequest(IndexDigestSystemIndex.INDEX_NAME)
                            .allowPartialSearchResults(false).source(source)).actionGet());
                } catch (OpenSearchException e) {
                    throw IncompleteDigestException.readFailure(e);
                }
                var hits = response.getHits();
                if (response.isTimedOut() || Boolean.TRUE.equals(response.isTerminatedEarly())
                        || response.getTotalShards() != 1 || response.getSuccessfulShards() != 1
                        || response.getFailedShards() != 0) {
                    throw new IncompleteDigestException("incomplete_publication_read");
                }
                TotalHits reported = hits.getTotalHits();
                if (total < 0) {
                    if (reported == null || reported.relation() != TotalHits.Relation.EQUAL_TO) {
                        throw new IncompleteDigestException("incomplete_publication_read");
                    }
                    total = reported.value();
                } else if (reported != null && (reported.relation() != TotalHits.Relation.EQUAL_TO || reported.value() != total)) {
                    throw new IncompleteDigestException("incomplete_publication_read");
                }
                SearchHit[] next = hits.getHits();
                if (next.length != Math.min(PAGE_SIZE, total - received)) {
                    throw new IncompleteDigestException("incomplete_publication_read");
                }
                for (SearchHit hit : next) {
                    if (hit.getShard() == null || IndexDigestSystemIndex.INDEX_NAME.equals(hit.getIndex()) == false
                            || storeUuid.equals(hit.getShard().getShardId().getIndex().getUUID()) == false) {
                        throw new IncompleteDigestException("digest_store_changed");
                    }
                    Object[] sort = hit.getSortValues();
                    if (validSort(sort) == false || (after != null && compareSort(after, sort) >= 0)) {
                        throw new IncompleteDigestException("incomplete_publication_read");
                    }
                    after = sort;
                }
                received += next.length;
                page = next;
                position = 0;
            }
        };
    }

    private static boolean validSort(Object[] sort) {
        return sort.length == 2 && sort[0] instanceof Number && sort[1] instanceof Number;
    }

    private static int compareSort(Object[] left, Object[] right) {
        int bucket = Long.compare(((Number) left[0]).longValue(), ((Number) right[0]).longValue());
        return bucket != 0 ? bucket : Long.compare(((Number) left[1]).longValue(), ((Number) right[1]).longValue());
    }

    private void ensureOpen() {
        checkInterrupted();
        if (cancelled.getAsBoolean()) throw new TaskCancelledException("Digest read cancelled");
        if (closed) throw new IllegalStateException("Digest snapshot is closed");
    }

    private static void checkInterrupted() {
        if (Thread.currentThread().isInterrupted()) throw new TaskCancelledException("Digest read interrupted");
    }

    @Override
    public void close() {
        if (closed) return;
        closed = true;
        if (pitId == null) return;
        // Attempt cleanup even when an interrupted reader unwinds; preserve the interrupt for its caller.
        boolean interrupted = Thread.interrupted();
        try {
            var response = client.runAsResult(() -> client.client()
                    .execute(DeletePitAction.INSTANCE, new DeletePitRequest(pitId)).actionGet());
            if (response.getDeletePitResults().stream().anyMatch(result -> result.isSuccessful() == false)) {
                logger.warn("index-digest PIT close was not acknowledged; its keep-alive will expire");
            }
        } catch (RuntimeException e) {
            logger.warn("index-digest could not close read PIT; its keep-alive will expire", e);
            if (ExceptionsHelper.status(e) == RestStatus.UNAUTHORIZED || ExceptionsHelper.status(e) == RestStatus.FORBIDDEN) {
                throw e;
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }
}
