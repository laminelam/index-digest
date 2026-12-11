/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.persistence;

import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.get.GetRequest;
import org.opensearch.action.get.GetResponse;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.indexdigest.client.PluginClient;
import org.opensearch.indexdigest.model.BucketDoc;
import org.opensearch.indexdigest.model.ProgressDoc;
import org.opensearch.indexdigest.model.ResealRequestDoc;
import org.opensearch.indexdigest.model.ShardCopyKey;
import org.opensearch.search.SearchHit;

import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

import static org.opensearch.index.query.QueryBuilders.boolQuery;
import static org.opensearch.index.query.QueryBuilders.idsQuery;
import static org.opensearch.index.query.QueryBuilders.rangeQuery;
import static org.opensearch.index.query.QueryBuilders.termQuery;

/**
 * Publication boundary for digest data. Operations bypass the DAO's recreate-and-retry path.
 * Readers validate the original store UUID even if an in-flight write auto-creates a new index.
 * Old generations are retained: an interrupted writer or reader cannot damage a published window.
 */
public final class DigestPublicationStore {
    private static final String INDEX = IndexDigestSystemIndex.INDEX_NAME;
    private static final int MAX_BULK_ACTIONS = 1000;
    private static final long MAX_BULK_BYTES = 5 * 1024 * 1024;
    private final PluginClient client;

    DigestPublicationStore(PluginClient client) {
        this.client = client;
    }

    ProgressDoc saveProgress(ProgressDoc progress) {
        return client.runAsResult(() -> {
            IndexRequest request = conditional(new IndexRequest(INDEX).id(progress.id).source(progress.toSource()),
                    progress.storage.seqNo(), progress.storage.primaryTerm());
            IndexResponse response = client.client().index(request).actionGet();
            return progress.withStorage(progress.storage.withToken(response.getSeqNo(), response.getPrimaryTerm()));
        });
    }

    public record WindowWrite(ShardCopyKey key, ProgressDoc progress, long window, long seqNo, long primaryTerm) {}

    WindowWrite prepareWindow(ShardCopyKey key, ProgressDoc progress, long window) {
        return client.runAsResult(() -> {
            GetResponse response = client.client().get(new GetRequest(INDEX, WindowPublication.id(progress, window))
                    .preference("_primary")).actionGet();
            return new WindowWrite(key, progress, window,
                    response.isExists() ? response.getSeqNo() : -2L,
                    response.isExists() ? response.getPrimaryTerm() : 0L);
        });
    }

    void publishWindow(WindowWrite write, List<BucketDoc> nodes) {
        String generation = UUID.randomUUID().toString();
        WindowPublication publication = WindowPublication.create(write.progress(), write.window(), generation, nodes);
        client.runAs(() -> {
            BulkRequest bulk = new BulkRequest();
            for (BucketDoc node : nodes) {
                Map<String, Object> source = node.toSource();
                source.put("node_generation", generation);
                bulk.add(new IndexRequest(INDEX).id(node.id + ":" + generation)
                        .opType(DocWriteRequest.OpType.CREATE).source(source));
                if (bulk.numberOfActions() >= MAX_BULK_ACTIONS || bulk.estimatedSizeInBytes() >= MAX_BULK_BYTES) {
                    IndexDigestIndexDao.throwIfBulkFailures(client.client().bulk(bulk).actionGet());
                    bulk = new BulkRequest();
                }
            }
            if (bulk.numberOfActions() > 0) {
                IndexDigestIndexDao.throwIfBulkFailures(client.client().bulk(bulk).actionGet());
            }
            IndexRequest publish = conditional(new IndexRequest(INDEX)
                    .id(WindowPublication.id(write.progress(), write.window())).source(publication.toSource(write.key())),
                    write.seqNo(), write.primaryTerm());
            client.client().index(publish).actionGet();
        });
    }

    private static IndexRequest conditional(IndexRequest request, long seqNo, long primaryTerm) {
        return seqNo < 0 ? request.opType(DocWriteRequest.OpType.CREATE)
                : request.setIfSeqNo(seqNo).setIfPrimaryTerm(primaryTerm);
    }

    PublishedTreeSnapshot snapshot(ShardCopyKey key, ProgressDoc expected) {
        return snapshot(key, expected, () -> false);
    }

    PublishedTreeSnapshot snapshot(ShardCopyKey key, ProgressDoc expected, BooleanSupplier cancelled) {
        validateExpectedProgress(expected);
        DigestReadSession session = DigestReadSession.open(client, expected.storage.storeUuid(), cancelled);
        try {
            return snapshot(session, key, expected);
        } catch (RuntimeException | Error e) {
            session.close();
            throw e;
        }
    }

    /**
     * Opens two views in this local store, sharing one PIT as an optimization.
     * Matching store UUIDs are required for sharing, not for digest comparison:
     * a future remote reader must pin and validate its own store independently.
     */
    PublishedTreeSnapshot.Pair snapshots(ShardCopyKey leftKey, ProgressDoc left, ShardCopyKey rightKey,
                                         ProgressDoc right, BooleanSupplier cancelled) {
        validateExpectedProgress(left);
        validateExpectedProgress(right);
        if (left.storage.storeUuid().equals(right.storage.storeUuid()) == false) {
            throw new IncompleteDigestException("digest_store_changed");
        }
        DigestReadSession session = DigestReadSession.open(client, left.storage.storeUuid(), cancelled);
        try {
            return new PublishedTreeSnapshot.Pair(snapshot(session, leftKey, left), snapshot(session, rightKey, right));
        } catch (RuntimeException | Error e) {
            session.close();
            throw e;
        }
    }

    private static void validateExpectedProgress(ProgressDoc expected) {
        if (expected == null) throw new IncompleteDigestException("missing_progress");
        if (expected.storage.generation() == null || expected.storage.storeUuid() == null) {
            throw new IncompleteDigestException("unpublished_progress");
        }
        if (expected.lastSealedLeafBucketId < 0) throw new IncompleteDigestException("no_common_sealed_bucket");
    }

    private PublishedTreeSnapshot snapshot(DigestReadSession session, ShardCopyKey key, ProgressDoc expected) {
        Iterator<SearchHit> hits = session.search(owner(key).filter(idsQuery().addIds(expected.id)));
        ProgressDoc actual = null;
        if (hits.hasNext()) {
            SearchHit hit = hits.next();
            if (expected.id.equals(hit.getId()) == false || ProgressDoc.TYPE.equals(hit.getSourceAsMap().get("type")) == false
                    || hits.hasNext()) throw new IncompleteDigestException("invalid_progress");
            actual = ProgressDoc.fromSource(hit.getId(), hit.getSourceAsMap());
        }
        validateProgress(expected, actual);
        return new PublishedTreeSnapshot(expected, new PublishedTreeSnapshot.ReadView() {
            @Override
            public Iterator<WindowPublication> windows(long start, long end) {
                return map(session.search(owner(key).filter(termQuery("type", WindowPublication.TYPE))
                        .filter(termQuery("tree_generation", expected.storage.generation()))
                        .filter(rangeQuery("bucket_id").gte(start).lte(end))),
                        hit -> WindowPublication.fromSource(hit.getSourceAsMap()));
            }

            @Override
            public boolean hasPendingRepair(long start, long end) {
                return session.search(owner(key).filter(termQuery("type", ResealRequestDoc.TYPE))
                        .filter(termQuery("status", ResealRequestDoc.STATUS_PENDING))
                        .filter(rangeQuery("bucket_id").gte(start).lte(end))).hasNext();
            }

            @Override
            public Iterator<BucketDoc> nodes(WindowPublication window, int level) {
                return readNodes(session, key, window, level);
            }

            @Override
            public void close() {
                session.close();
            }
        });
    }

    static void validateProgress(ProgressDoc expected, ProgressDoc actual) {
        if (actual == null || actual.formatVersion != expected.formatVersion || actual.minLevel != expected.minLevel
                || actual.maxLevel != expected.maxLevel || actual.lastSealedLeafBucketId < expected.lastSealedLeafBucketId
                || actual.storage.firstWindow() != expected.storage.firstWindow()
                || Objects.equals(actual.storage.generation(), expected.storage.generation()) == false
                || Objects.equals(actual.storage.storeUuid(), expected.storage.storeUuid()) == false) {
            throw new IncompleteDigestException("publication_changed");
        }
    }

    private Iterator<BucketDoc> readNodes(DigestReadSession session, ShardCopyKey key, WindowPublication window, int level) {
        long expected = window.levelCounts().getOrDefault(level, 0L);
        if (expected == 0) return Collections.emptyIterator();
        Iterator<SearchHit> hits = session.search(owner(key).filter(termQuery("type", BucketDoc.TYPE))
                .filter(termQuery("level", level)).filter(termQuery("node_generation", window.nodeGeneration())));
        return new Iterator<>() {
            private long count;
            private long previous = -1;

            @Override
            public boolean hasNext() {
                boolean more = hits.hasNext();
                if (more == false && count != expected) throw new IncompleteDigestException("missing_published_nodes");
                return more;
            }

            @Override
            public BucketDoc next() {
                SearchHit hit = hits.next();
                BucketDoc node = BucketDoc.fromSource(hit.getId(), hit.getSourceAsMap());
                if (++count > expected || node.bucketId <= previous
                        || window.nodeGeneration().equals(hit.getSourceAsMap().get("node_generation")) == false) {
                    throw new IncompleteDigestException("missing_published_nodes");
                }
                previous = node.bucketId;
                return node;
            }
        };
    }

    private static <T> Iterator<T> map(Iterator<SearchHit> hits, Function<SearchHit, T> mapper) {
        return new Iterator<>() {
            @Override
            public boolean hasNext() {
                return hits.hasNext();
            }

            @Override
            public T next() {
                return mapper.apply(hits.next());
            }
        };
    }

    private static BoolQueryBuilder owner(ShardCopyKey key) {
        return boolQuery().filter(termQuery("index_uuid", key.indexUUID)).filter(termQuery("shard_id", key.shardId))
                .filter(termQuery("allocation_id", key.allocationId));
    }
}
