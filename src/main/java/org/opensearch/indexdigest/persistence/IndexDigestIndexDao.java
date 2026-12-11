/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.persistence;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.ResourceAlreadyExistsException;
import org.opensearch.action.admin.indices.create.CreateIndexRequest;
import org.opensearch.action.admin.indices.exists.indices.IndicesExistsRequest;
import org.opensearch.action.admin.indices.mapping.get.GetMappingsRequest;
import org.opensearch.action.admin.indices.mapping.get.GetMappingsResponse;
import org.opensearch.action.admin.indices.mapping.put.PutMappingRequest;
import org.opensearch.action.admin.indices.refresh.RefreshRequest;
import org.opensearch.action.admin.indices.refresh.RefreshResponse;
import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.get.GetRequest;
import org.opensearch.action.get.GetResponse;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.support.WriteRequest;
import org.opensearch.cluster.metadata.MappingMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.indexdigest.client.PluginClient;
import org.opensearch.indexdigest.model.BucketDoc;
import org.opensearch.indexdigest.model.DeleteEventDoc;
import org.opensearch.indexdigest.model.ProgressDoc;
import org.opensearch.indexdigest.model.ResealRequestDoc;
import org.opensearch.indexdigest.model.ShardCopyKey;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.threadpool.ThreadPool;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.opensearch.common.xcontent.XContentFactory.jsonBuilder;

/**
 * Persistence layer for .index_digest.
 *
 * Production notes:
 * - The system index may be deleted externally.
 * - indexEnsured is only an optimization, not a correctness guarantee.
 * - Bootstrap and idempotent event operations retry once after IndexNotFoundException.
 * - Progress and window publication use conditional writes outside this retry policy.
 * - Index creation is idempotent and handles races.
 */
public final class IndexDigestIndexDao {
    private static final Logger logger = LogManager.getLogger(IndexDigestIndexDao.class);
    private static final int MAX_TREE_BUCKET_DOCS = 10_000;
    private static final String MAPPING_DRIFT_MESSAGE =
            "index-digest system index mapping is incompatible; delete and rebuild " + IndexDigestSystemIndex.INDEX_NAME;

    private static final long MAPPING_VERIFY_INTERVAL_MILLIS = 10_000;

    private final PluginClient pluginClient;
    private final ThreadPool threadPool;
    private final DigestPublicationStore publications;
    private final AtomicBoolean indexEnsured = new AtomicBoolean(false);
    private volatile long lastMappingVerifyEpochMillis = 0L;

    public IndexDigestIndexDao(PluginClient pluginClient, ThreadPool threadPool) {
        this.pluginClient = pluginClient;
        this.threadPool = threadPool;
        this.publications = new DigestPublicationStore(pluginClient);
    }

    public ProgressDoc getProgress(ShardCopyKey key) {
        return withSystemIndexRetry(() -> {
            String id = IndexDigestIds.progressId(key.indexUUID, key.shardId, key.allocationId);

            GetResponse response = pluginClient.client()
                    .get(new GetRequest(IndexDigestSystemIndex.INDEX_NAME, id).preference("_primary"))
                    .actionGet();

            if (response.isExists() == false) {
                return null;
            }

            ProgressDoc progress = ProgressDoc.fromSource(id, response.getSourceAsMap());
            return progress.withStorage(progress.storage.withToken(response.getSeqNo(), response.getPrimaryTerm()));
        });
    }

    public ProgressDoc upsertProgress(ProgressDoc doc) {
        return publications.saveProgress(doc);
    }

    public String systemIndexUuid() {
        return withSystemIndexRetry(() -> {
            maybeVerifySystemIndexMapping();
            return pluginClient.client().admin().indices().getSettings(
                new org.opensearch.action.admin.indices.settings.get.GetSettingsRequest()
                        .indices(IndexDigestSystemIndex.INDEX_NAME).names("index.uuid")
            ).actionGet().getSetting(IndexDigestSystemIndex.INDEX_NAME, "index.uuid");
        });
    }

    public DigestPublicationStore.WindowWrite prepareWindow(ShardCopyKey key, ProgressDoc progress, long window) {
        return publications.prepareWindow(key, progress, window);
    }

    public void publishWindow(DigestPublicationStore.WindowWrite write, List<BucketDoc> nodes) {
        publications.publishWindow(write, nodes);
    }

    public PublishedTreeSnapshot readPublishedTree(ShardCopyKey key, ProgressDoc progress) {
        return publications.snapshot(key, progress);
    }

    public PublishedTreeSnapshot readPublishedTree(ShardCopyKey key, ProgressDoc progress,
                                               BooleanSupplier cancelled) {
        return publications.snapshot(key, progress, cancelled);
    }

    public PublishedTreeSnapshot.Pair readPublishedTrees(ShardCopyKey leftKey, ProgressDoc left,
                                                         ShardCopyKey rightKey, ProgressDoc right,
                                                         BooleanSupplier cancelled) {
        return publications.snapshots(leftKey, left, rightKey, right, cancelled);
    }

    public void refreshSystemIndex() {
        withSystemIndexRetry(() -> {
            RefreshResponse response = pluginClient.client().admin().indices()
                    .refresh(new RefreshRequest(IndexDigestSystemIndex.INDEX_NAME))
                    .actionGet();
            requireSuccessfulRefresh(response);
            return null;
        });
    }

    static void requireSuccessfulRefresh(RefreshResponse response) {
        // Refresh counts replicas too; the store may auto-expand from one copy to two.
        if (response.getFailedShards() > 0 || response.getSuccessfulShards() == 0) {
            logger.warn("index-digest store refresh incomplete: successful={} failed={} failures={}",
                    response.getSuccessfulShards(), response.getFailedShards(), java.util.Arrays.toString(response.getShardFailures()));
            throw new IncompleteDigestException("incomplete_publication_read");
        }
    }

    private void executeBulk(BulkRequest bulk) {
        throwIfBulkFailures(pluginClient.client().bulk(bulk).actionGet());
    }

    // Package-private for tests. Preserves the typed item-failure cause so the
    // IndexNotFoundException retry in withSystemIndexRetry stays reachable.
    static void throwIfBulkFailures(BulkResponse resp) {
        if (resp.hasFailures()) {
            for (BulkItemResponse item : resp.getItems()) {
                if (item.isFailed()) {
                    BulkItemResponse.Failure failure = item.getFailure();
                    throw new RuntimeException(
                            "Bulk failure writing index-digest system index: " + failure.getMessage(),
                            failure.getCause()
                    );
                }
            }
            throw new RuntimeException("Bulk failure writing index-digest system index: " + resp.buildFailureMessage());
        }
    }

    private <T> T withSystemIndexRetry(SystemIndexOperation<T> op) {
        try {
            ensureSystemIndex();
            return pluginClient.runAsResult(op::run);
        } catch (RuntimeException e) {
            if (isIndexNotFound(e) == false) {
                throw e;
            }

            logger.warn(
                    "index-digest system index {} disappeared or was missing; recreating and retrying once",
                    IndexDigestSystemIndex.INDEX_NAME
            );

            invalidateSystemIndexCache();
            ensureSystemIndex();
            return pluginClient.runAsResult(op::run);
        }
    }

    private void ensureSystemIndex() {
        if (indexEnsured.get()) {
            return;
        }

        synchronized (indexEnsured) {
            if (indexEnsured.get()) {
                return;
            }

            pluginClient.runAs(() -> {
                boolean exists = pluginClient.client().admin().indices()
                        .exists(new IndicesExistsRequest(IndexDigestSystemIndex.INDEX_NAME))
                        .actionGet()
                        .isExists();

                if (exists) {
                    updateSystemIndexMapping();
                    verifySystemIndexMapping();
                    indexEnsured.set(true);
                    return;
                }

                try {
                    CreateIndexRequest create = new CreateIndexRequest(IndexDigestSystemIndex.INDEX_NAME)
                            .settings(systemIndexSettings());

                    create.mapping(systemIndexMapping());

                    pluginClient.client().admin().indices().create(create).actionGet();
                    logger.info("index-digest created system index {}", IndexDigestSystemIndex.INDEX_NAME);
                } catch (ResourceAlreadyExistsException e) {
                    logger.debug("index-digest system index already exists after create race", e);
                    updateSystemIndexMapping();
                    verifySystemIndexMapping();
                }

                indexEnsured.set(true);
            });
        }
    }

    private Settings systemIndexSettings() {
        return Settings.builder()
                .put("index.hidden", true)
                .put("index.number_of_shards", 1)
                .put("index.number_of_replicas", 0)
                .put("index.auto_expand_replicas", "0-1")
                .build();
    }

    // Package-private for tests: the canonical mapping must always pass verifyMappingProperties.
    static org.opensearch.core.xcontent.XContentBuilder systemIndexMapping() throws java.io.IOException {
        return jsonBuilder()
                .startObject()
                .startObject("properties")

                .startObject("type").field("type", "keyword").endObject()
                .startObject("index_uuid").field("type", "keyword").endObject()
                .startObject("shard_id").field("type", "integer").endObject()
                .startObject("allocation_id").field("type", "keyword").endObject()
                .startObject("node_id").field("type", "keyword").endObject()
                .startObject("shard_role").field("type", "keyword").endObject()
                .startObject("scan_mode").field("type", "keyword").endObject()
                .startObject("min_level").field("type", "integer").endObject()
                .startObject("max_level").field("type", "integer").endObject()

                .startObject("last_seen_epoch_millis").field("type", "date").field("format", "epoch_millis").endObject()
                .startObject("last_sealed_leaf_bucket_id").field("type", "long").endObject()
                .startObject("last_processed_seq_no").field("type", "long").endObject()
                .startObject("format_version").field("type", "integer").endObject()
                .startObject("last_harvest_max_external_version").field("type", "long").endObject()
                .startObject("store_uuid").field("type", "keyword").endObject()
                .startObject("tree_generation").field("type", "keyword").endObject()
                .startObject("node_generation").field("type", "keyword").endObject()
                .startObject("first_sealed_window").field("type", "long").endObject()
                .startObject("published_root").field("type", "object").field("enabled", false).endObject()
                .startObject("level_counts").field("type", "object").field("enabled", false).endObject()

                .startObject("seq_no").field("type", "long").endObject()
                .startObject("event_doc_id").field("type", "keyword").endObject()
                .startObject("event_external_version").field("type", "long").endObject()
                .startObject("status").field("type", "keyword").endObject()
                .startObject("requested_at_epoch_millis").field("type", "long").endObject()
                .startObject("resealed_at_epoch_millis").field("type", "long").endObject()
                .startObject("next_attempt_at_epoch_millis").field("type", "long").endObject()

                .startObject("level").field("type", "integer").endObject()
                .startObject("bucket_id").field("type", "long").endObject()
                .startObject("leaf").field("type", "boolean").endObject()
                .startObject("bucket_start_millis").field("type", "long").endObject()
                .startObject("bucket_end_millis").field("type", "long").endObject()

                .startObject("digest").field("type", "keyword").endObject()

                .startObject("doc_count").field("type", "long").endObject()
                .startObject("child_count").field("type", "long").endObject()
                .startObject("delete_event_count").field("type", "long").endObject()
                .startObject("sealed_by_max_external_version").field("type", "long").endObject()

                .endObject()
                .endObject();
    }

    private void invalidateSystemIndexCache() {
        indexEnsured.set(false);
    }

    /**
     * Additively updates the mapping of an existing system index so that fields
     * introduced by newer plugin versions are mapped with their canonical types
     * before any write can dynamic-map them (dynamic mapping would type integers
     * as [long], which verifySystemIndexMapping rejects). Type conflicts cannot
     * be updated in place; those fall through to verifySystemIndexMapping, which
     * reports the precise drift.
     */
    private void updateSystemIndexMapping() {
        try {
            pluginClient.client().admin().indices()
                    .putMapping(
                            new PutMappingRequest(IndexDigestSystemIndex.INDEX_NAME)
                                    .source(systemIndexMapping())
                    )
                    .actionGet();
        } catch (Exception e) {
            logger.warn(
                    "index-digest could not update system index mapping; drift check will report specifics",
                    e
            );
        }
    }

    /**
     * Post-write drift check, throttled: GetMappings is a cluster-manager-coordinated
     * read, so paying it on every write is too expensive. Throttling bounds the
     * undetected window after an external delete + auto-create to the interval;
     * ensureSystemIndex still verifies unconditionally.
     */
    private void maybeVerifySystemIndexMapping() {
        long now = threadPool.absoluteTimeInMillis();
        if (now - lastMappingVerifyEpochMillis < MAPPING_VERIFY_INTERVAL_MILLIS) {
            return;
        }
        verifySystemIndexMapping();
    }

    private void verifySystemIndexMapping() {
        GetMappingsResponse response = pluginClient.client().admin().indices()
                .getMappings(new GetMappingsRequest().indices(IndexDigestSystemIndex.INDEX_NAME))
                .actionGet();

        MappingMetadata mapping = response.mappings().get(IndexDigestSystemIndex.INDEX_NAME);
        try {
            if (mapping == null) {
                throw new IllegalStateException(MAPPING_DRIFT_MESSAGE + ": missing mappings");
            }
            verifyMappingProperties(mapping.sourceAsMap());
        } catch (IllegalStateException e) {
            invalidateSystemIndexCache();
            throw e;
        }

        lastMappingVerifyEpochMillis = threadPool.absoluteTimeInMillis();
    }

    // Package-private for tests: pure drift check over a mapping source map.
    @SuppressWarnings("unchecked")
    static void verifyMappingProperties(Map<String, Object> mappingSource) {
        Object propertiesObject = mappingSource.get("properties");
        if ((propertiesObject instanceof Map) == false) {
            throw new IllegalStateException(MAPPING_DRIFT_MESSAGE + ": missing properties");
        }

        Map<String, Object> properties = (Map<String, Object>) propertiesObject;
        requireFieldType(properties, "type", "keyword");
        requireFieldType(properties, "index_uuid", "keyword");
        requireFieldType(properties, "allocation_id", "keyword");
        requireFieldType(properties, "node_id", "keyword");
        requireFieldType(properties, "shard_role", "keyword");
        requireFieldType(properties, "scan_mode", "keyword");
        requireFieldType(properties, "digest", "keyword");
        requireFieldType(properties, "shard_id", "integer");
        requireFieldType(properties, "min_level", "integer");
        requireFieldType(properties, "max_level", "integer");
        requireFieldType(properties, "level", "integer");
        requireFieldType(properties, "bucket_id", "long");
        requireFieldType(properties, "bucket_start_millis", "long");
        requireFieldType(properties, "bucket_end_millis", "long");
        requireFieldType(properties, "doc_count", "long");
        requireFieldType(properties, "child_count", "long");
        requireFieldType(properties, "sealed_by_max_external_version", "long");
        requireFieldType(properties, "last_sealed_leaf_bucket_id", "long");
        requireFieldType(properties, "last_processed_seq_no", "long");
        requireFieldType(properties, "format_version", "integer");
        requireFieldType(properties, "last_harvest_max_external_version", "long");
        requireFieldType(properties, "store_uuid", "keyword");
        requireFieldType(properties, "tree_generation", "keyword");
        requireFieldType(properties, "node_generation", "keyword");
        requireFieldType(properties, "first_sealed_window", "long");
        requireFieldType(properties, "published_root", "object");
        requireFieldType(properties, "level_counts", "object");
        requireFieldType(properties, "delete_event_count", "long");
        requireFieldType(properties, "seq_no", "long");
        requireFieldType(properties, "event_doc_id", "keyword");
        requireFieldType(properties, "event_external_version", "long");
        requireFieldType(properties, "status", "keyword");
        requireFieldType(properties, "requested_at_epoch_millis", "long");
        requireFieldType(properties, "resealed_at_epoch_millis", "long");
        requireFieldType(properties, "next_attempt_at_epoch_millis", "long");
        requireFieldType(properties, "last_seen_epoch_millis", "date");
        requireFieldType(properties, "leaf", "boolean");
    }

    @SuppressWarnings("unchecked")
    private static void requireFieldType(Map<String, Object> properties, String fieldName, String expectedType) {
        Object fieldObject = properties.get(fieldName);
        if ((fieldObject instanceof Map) == false) {
            throw new IllegalStateException(MAPPING_DRIFT_MESSAGE + ": missing field [" + fieldName + "]");
        }

        Object actualType = ((Map<String, Object>) fieldObject).get("type");
        if (expectedType.equals(actualType) == false) {
            throw new IllegalStateException(
                    MAPPING_DRIFT_MESSAGE + ": field [" + fieldName + "] expected type ["
                            + expectedType + "] but found [" + actualType + "]"
            );
        }
    }

    private boolean isIndexNotFound(Throwable t) {
        Throwable cur = t;
        while (cur != null) {
            if (cur instanceof IndexNotFoundException) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    @FunctionalInterface
    private interface SystemIndexOperation<T> {
        T run();
    }


    public void upsertDeleteEvents(List<DeleteEventDoc> events) {
        if (events == null || events.isEmpty()) return;

        withSystemIndexRetry(() -> {
            BulkRequest bulk = new BulkRequest();
            bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.NONE);
            for (DeleteEventDoc event : events) {
                bulk.add(new IndexRequest(IndexDigestSystemIndex.INDEX_NAME).id(event.id).source(event.toSource()));
                if (bulk.numberOfActions() >= 1000) {
                    executeBulk(bulk);
                    bulk = new BulkRequest();
                    bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.NONE);
                }
            }
            if (bulk.numberOfActions() > 0) {
                executeBulk(bulk);
            }
            maybeVerifySystemIndexMapping();
            return null;
        });
        // The same scan tick reads pending events back via search; one refresh
        // after the batch makes them visible without per-chunk refresh cost.
        refreshSystemIndex();
    }

    /**
     * Delete events for one shard copy whose external version falls in
     * [fromExternalVersionInclusive, toExternalVersionExclusive), ordered by seq_no. Folded
     * events are retained permanently (reseal recomputes windows from them),
     * so callers scope the range: pending events via the sealed watermark
     * boundary, reseal via the window's version range.
     */
    public List<DeleteEventDoc> searchDeleteEventsInRange(
            ShardCopyKey key,
            long fromExternalVersionInclusive,
            long toExternalVersionExclusive
    ) {
        return withSystemIndexRetry(() -> {
            final int pageSize = 1000;
            Object[] searchAfter = null;
            List<DeleteEventDoc> out = new java.util.ArrayList<>();

            while (true) {
                org.opensearch.index.query.BoolQueryBuilder externalVersionRange =
                        org.opensearch.index.query.QueryBuilders.boolQuery()
                                .should(org.opensearch.index.query.QueryBuilders.rangeQuery("event_external_version")
                                        .gte(fromExternalVersionInclusive)
                                        .lt(toExternalVersionExclusive))
                                .should(org.opensearch.index.query.QueryBuilders.rangeQuery("event_version_ts")
                                        .gte(fromExternalVersionInclusive)
                                        .lt(toExternalVersionExclusive))
                                .minimumShouldMatch(1);

                org.opensearch.index.query.BoolQueryBuilder q =
                        org.opensearch.index.query.QueryBuilders.boolQuery()
                                .filter(org.opensearch.index.query.QueryBuilders.termQuery("type", DeleteEventDoc.TYPE))
                                .filter(org.opensearch.index.query.QueryBuilders.termQuery("index_uuid", key.indexUUID))
                                .filter(org.opensearch.index.query.QueryBuilders.termQuery("shard_id", key.shardId))
                                .filter(org.opensearch.index.query.QueryBuilders.termQuery("allocation_id", key.allocationId))
                                .filter(externalVersionRange);

                org.opensearch.search.builder.SearchSourceBuilder source =
                        new org.opensearch.search.builder.SearchSourceBuilder()
                                .size(pageSize)
                                .query(q)
                                .sort("seq_no");

                if (searchAfter != null) {
                    source.searchAfter(searchAfter);
                }

                org.opensearch.action.search.SearchRequest req =
                        new org.opensearch.action.search.SearchRequest(IndexDigestSystemIndex.INDEX_NAME)
                                .preference("_primary").allowPartialSearchResults(false)
                                .source(source);

                org.opensearch.action.search.SearchResponse res =
                        pluginClient.client().search(req).actionGet();

                if (res.isTimedOut() || Boolean.TRUE.equals(res.isTerminatedEarly())
                        || res.getFailedShards() != 0 || res.getTotalShards() != 1 || res.getSuccessfulShards() != 1) {
                    throw new IncompleteDigestException("incomplete_delete_event_read");
                }
                org.opensearch.search.SearchHit[] hits = res.getHits().getHits();
                if (hits.length == 0) {
                    break;
                }

                for (org.opensearch.search.SearchHit hit : hits) {
                    out.add(DeleteEventDoc.fromSource(hit.getId(), hit.getSourceAsMap()));
                }

                if (hits.length < pageSize) {
                    break;
                }

                searchAfter = hits[hits.length - 1].getSortValues();
            }

            return out;
        });
    }

    public ResealRequestDoc getResealRequest(String indexUuid, int shardId, String allocationId, long windowBucketId) {
        return withSystemIndexRetry(() -> {
            String id = ResealRequestDoc.docId(indexUuid, shardId, allocationId, windowBucketId);
            GetResponse response = pluginClient.client()
                    .get(new GetRequest(IndexDigestSystemIndex.INDEX_NAME, id))
                    .actionGet();
            if (response.isExists() == false) {
                return null;
            }
            return ResealRequestDoc.fromSource(id, response.getSourceAsMap());
        });
    }

    public void upsertResealRequest(ResealRequestDoc doc) {
        upsertResealRequests(List.of(doc));
    }

    /** Do not clear a newer invalidation, or recreate a missing store to mark a repair complete. */
    public void completeReseal(ResealRequestDoc request, long nowMillis) {
        updateResealRequest(request, request.done(nowMillis));
    }

    /** A failed repair stays pending; an intervening invalidation must not inherit its retry delay. */
    public void deferReseal(ResealRequestDoc request, long nextAttemptMillis) {
        updateResealRequest(request, request.retryAt(nextAttemptMillis));
    }

    private void updateResealRequest(ResealRequestDoc request, ResealRequestDoc updated) {
        if (request.seqNo < 0) throw new IllegalArgumentException("A repair requires a persisted version token");
        pluginClient.runAs(() -> pluginClient.client().index(new IndexRequest(IndexDigestSystemIndex.INDEX_NAME)
                .id(request.id).source(updated.toSource())
                .setIfSeqNo(request.seqNo).setIfPrimaryTerm(request.primaryTerm)).actionGet());
    }

    /**
     * One bulk + one refresh: requests must be visible to the owning node's
     * scanner search on its next tick, without per-request refresh amplification
     * on the compare path.
     */
    public void upsertResealRequests(List<ResealRequestDoc> docs) {
        if (docs == null || docs.isEmpty()) return;
        withSystemIndexRetry(() -> {
            BulkRequest bulk = new BulkRequest();
            bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.NONE);
            for (ResealRequestDoc doc : docs) {
                bulk.add(new IndexRequest(IndexDigestSystemIndex.INDEX_NAME).id(doc.id).source(doc.toSource()));
            }
            executeBulk(bulk);
            return null;
        });
        refreshSystemIndex();
    }

    /**
     * Oldest eligible attempts first, including legacy requests without retry metadata.
     * Progress advances only over complete top windows, so the sealed leaf watermark
     * also bounds their start IDs. Apply that bound before the queue's size limit.
     */
    public List<ResealRequestDoc> searchPendingResealRequests(ShardCopyKey key, long sealedWatermark, long nowMillis) {
        if (sealedWatermark < 0L) return List.of();
        return withSystemIndexRetry(() -> {
            org.opensearch.index.query.BoolQueryBuilder q =
                    pendingResealQuery(key)
                            .filter(org.opensearch.index.query.QueryBuilders.rangeQuery("bucket_id").lte(sealedWatermark))
                            .filter(org.opensearch.index.query.QueryBuilders.boolQuery()
                                    .should(org.opensearch.index.query.QueryBuilders.rangeQuery("next_attempt_at_epoch_millis")
                                            .lte(nowMillis))
                                    .should(org.opensearch.index.query.QueryBuilders.boolQuery().mustNot(
                                            org.opensearch.index.query.QueryBuilders.existsQuery("next_attempt_at_epoch_millis")))
                                    .minimumShouldMatch(1));

            org.opensearch.search.builder.SearchSourceBuilder source =
                    new org.opensearch.search.builder.SearchSourceBuilder()
                            .size(100).seqNoAndPrimaryTerm(true)
                            .query(q)
                            .sort(new org.opensearch.search.sort.FieldSortBuilder("next_attempt_at_epoch_millis")
                                    .unmappedType("long").missing("_first"))
                            .sort("bucket_id");

            org.opensearch.action.search.SearchRequest req =
                    new org.opensearch.action.search.SearchRequest(IndexDigestSystemIndex.INDEX_NAME)
                            .preference("_primary").allowPartialSearchResults(false)
                            .source(source);

            org.opensearch.action.search.SearchResponse res =
                    pluginClient.client().search(req).actionGet();

            List<ResealRequestDoc> out = new java.util.ArrayList<>();
            for (org.opensearch.search.SearchHit hit : res.getHits().getHits()) {
                out.add(ResealRequestDoc.fromSource(hit.getId(), hit.getSourceAsMap())
                        .withVersion(hit.getSeqNo(), hit.getPrimaryTerm()));
            }
            return out;
        });
    }

    /** Earliest pending window before coverage, regardless of retry scheduling; MAX_VALUE if none. */
    public long findEarlierPendingResealWindow(ShardCopyKey key, long firstWindow) {
        if (firstWindow <= 0L) return Long.MAX_VALUE;
        return withSystemIndexRetry(() -> {
            var source = new org.opensearch.search.builder.SearchSourceBuilder()
                    .size(1).trackTotalHits(false)
                    .query(pendingResealQuery(key)
                            .filter(org.opensearch.index.query.QueryBuilders.rangeQuery("bucket_id").lt(firstWindow)))
                    .sort("bucket_id");
            var request = new org.opensearch.action.search.SearchRequest(IndexDigestSystemIndex.INDEX_NAME)
                    .preference("_primary").allowPartialSearchResults(false).source(source);
            var response = pluginClient.client().search(request).actionGet();
            if (response.isTimedOut() || Boolean.TRUE.equals(response.isTerminatedEarly())
                    || response.getFailedShards() != 0 || response.getTotalShards() != 1 || response.getSuccessfulShards() != 1) {
                throw new IncompleteDigestException("incomplete_reseal_read");
            }
            var hits = response.getHits().getHits();
            return hits.length == 0 ? Long.MAX_VALUE
                    : ResealRequestDoc.fromSource(hits[0].getId(), hits[0].getSourceAsMap()).windowBucketId;
        });
    }

    private static org.opensearch.index.query.BoolQueryBuilder pendingResealQuery(ShardCopyKey key) {
        return org.opensearch.index.query.QueryBuilders.boolQuery()
                .filter(org.opensearch.index.query.QueryBuilders.termQuery("type", ResealRequestDoc.TYPE))
                .filter(org.opensearch.index.query.QueryBuilders.termQuery("index_uuid", key.indexUUID))
                .filter(org.opensearch.index.query.QueryBuilders.termQuery("shard_id", key.shardId))
                .filter(org.opensearch.index.query.QueryBuilders.termQuery("allocation_id", key.allocationId))
                .filter(org.opensearch.index.query.QueryBuilders.termQuery("status", ResealRequestDoc.STATUS_PENDING));
    }

    public List<BucketDoc> searchBucketDocsForSubtree(
            String indexUuid, int shardId, String allocationId, int minLevel, int rootLevel,
            long startLeafBucket, long endLeafBucket, BooleanSupplier cancelled
    ) {
        if (endLeafBucket < startLeafBucket) return List.of();
        ShardCopyKey key = new ShardCopyKey(indexUuid, shardId, allocationId);
        ProgressDoc progress = getProgress(key);
        // Inspection has no tree to return before the first sealed window. Published history must still validate.
        if (progress == null || progress.lastSealedLeafBucketId < 0L) {
            return List.of();
        }
        refreshSystemIndex();
        List<BucketDoc> result = new java.util.ArrayList<>();
        try (PublishedTreeSnapshot snapshot = readPublishedTree(key, progress, cancelled)) {
            for (int level = minLevel; level <= rootLevel; level++) {
                result.addAll(snapshot.read(level, startLeafBucket, endLeafBucket));
                if (result.size() > MAX_TREE_BUCKET_DOCS) {
                    throw new IncompleteDigestException("tree_read_limit");
                }
            }
        }
        return result;
    }
}
