/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.persistence;

import org.apache.lucene.search.TotalHits;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.get.GetRequest;
import org.opensearch.action.get.GetResponse;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.indexdigest.client.PluginClient;
import org.opensearch.indexdigest.model.BucketDoc;
import org.opensearch.indexdigest.model.ProgressDoc;
import org.opensearch.indexdigest.model.ResealRequestDoc;
import org.opensearch.indexdigest.model.ShardCopyKey;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import static org.opensearch.index.query.QueryBuilders.boolQuery;
import static org.opensearch.index.query.QueryBuilders.idsQuery;
import static org.opensearch.index.query.QueryBuilders.rangeQuery;
import static org.opensearch.index.query.QueryBuilders.termQuery;
import static org.opensearch.index.query.QueryBuilders.termsQuery;

/**
 * Publication boundary for digest data. Operations bypass the DAO's recreate-and-retry path.
 * Readers validate the original store UUID even if an in-flight write auto-creates a new index.
 * Old generations are retained: an interrupted writer or reader cannot damage a published window.
 */
public final class DigestPublicationStore {
    private static final String INDEX = IndexDigestSystemIndex.INDEX_NAME;
    private static final int MAX_HITS = 10_000;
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
        if (expected == null) throw new IncompleteDigestException("missing_progress");
        if (expected.storage.generation() == null || expected.storage.storeUuid() == null) {
            throw new IncompleteDigestException("unpublished_progress");
        }
        if (expected.lastSealedLeafBucketId < 0) throw new IncompleteDigestException("no_common_sealed_bucket");
        return client.runAsResult(() -> {
            BoolQueryBuilder query = owner(key).minimumShouldMatch(1)
                    .should(idsQuery().addIds(expected.id))
                    .should(boolQuery().filter(termQuery("type", WindowPublication.TYPE))
                            .filter(termQuery("tree_generation", expected.storage.generation()))
                            .filter(rangeQuery("bucket_id").lte(expected.lastSealedLeafBucketId)))
                    .should(boolQuery().filter(termQuery("type", ResealRequestDoc.TYPE))
                            .filter(termQuery("status", ResealRequestDoc.STATUS_PENDING))
                            .filter(rangeQuery("bucket_id").lte(expected.lastSealedLeafBucketId)));
            SearchHit[] hits = search(query, expected.storage.storeUuid());
            ProgressDoc actual = null;
            List<WindowPublication> windows = new ArrayList<>();
            List<Long> pending = new ArrayList<>();
            for (SearchHit hit : hits) {
                Map<String, Object> source = hit.getSourceAsMap();
                String type = (String) source.get("type");
                if (ProgressDoc.TYPE.equals(type) && expected.id.equals(hit.getId())) {
                    if (actual != null) throw new IncompleteDigestException("invalid_progress");
                    actual = ProgressDoc.fromSource(hit.getId(), source);
                } else if (WindowPublication.TYPE.equals(type)) {
                    windows.add(WindowPublication.fromSource(source));
                } else if (ResealRequestDoc.TYPE.equals(type)) {
                    pending.add(((Number) source.get("bucket_id")).longValue());
                }
            }
            validateProgress(expected, actual);
            return new PublishedTreeSnapshot(expected, windows, pending,
                    (selected, level) -> readNodes(key, expected.storage.storeUuid(), selected, level));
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

    private List<BucketDoc> readNodes(ShardCopyKey key, String storeUuid, List<WindowPublication> windows, int level) {
        Map<String, Long> expected = new HashMap<>();
        for (WindowPublication window : windows) {
            long count = window.levelCounts().getOrDefault(level, 0L);
            if (count > 0) expected.put(window.nodeGeneration(), count);
        }
        if (expected.isEmpty()) return List.of();
        return client.runAsResult(() -> {
            SearchHit[] hits = search(owner(key).filter(termQuery("type", BucketDoc.TYPE))
                    .filter(termQuery("level", level)).filter(termsQuery("node_generation", expected.keySet())), storeUuid);
            Map<String, Long> actual = new HashMap<>();
            List<BucketDoc> result = new ArrayList<>();
            for (SearchHit hit : hits) {
                Map<String, Object> source = hit.getSourceAsMap();
                actual.merge((String) source.get("node_generation"), 1L, Long::sum);
                result.add(BucketDoc.fromSource(hit.getId(), source));
            }
            if (expected.equals(actual) == false) throw new IncompleteDigestException("missing_published_nodes");
            return result;
        });
    }

    private SearchHit[] search(BoolQueryBuilder query, String storeUuid) {
        SearchResponse response = client.client().search(new SearchRequest(INDEX).preference("_primary")
                .allowPartialSearchResults(false).source(new SearchSourceBuilder().query(query).size(MAX_HITS)
                        .trackTotalHits(true))).actionGet();
        SearchHit[] hits = response.getHits().getHits();
        if (response.isTimedOut() || Boolean.TRUE.equals(response.isTerminatedEarly())
                || response.getTotalShards() != 1 || response.getSuccessfulShards() != 1
                || response.getFailedShards() != 0 || response.getHits().getTotalHits() == null
                || response.getHits().getTotalHits().relation() != TotalHits.Relation.EQUAL_TO
                || response.getHits().getTotalHits().value() != hits.length) {
            throw new IncompleteDigestException("incomplete_publication_read");
        }
        for (SearchHit hit : hits) {
            if (hit.getShard() == null || INDEX.equals(hit.getIndex()) == false
                    || storeUuid.equals(hit.getShard().getShardId().getIndex().getUUID()) == false) {
                throw new IncompleteDigestException("digest_store_changed");
            }
        }
        return hits;
    }

    private static BoolQueryBuilder owner(ShardCopyKey key) {
        return boolQuery().filter(termQuery("index_uuid", key.indexUUID)).filter(termQuery("shard_id", key.shardId))
                .filter(termQuery("allocation_id", key.allocationId));
    }
}
