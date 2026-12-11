/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.persistence;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.admin.indices.refresh.RefreshAction;
import org.opensearch.action.admin.indices.refresh.RefreshResponse;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.search.DeletePitAction;
import org.opensearch.action.search.DeletePitRequest;
import org.opensearch.action.search.GetAllPitsAction;
import org.opensearch.action.search.GetAllPitNodesRequest;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.support.ActionFilter;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.action.ActionListener;
import org.opensearch.indexdigest.IndexDigestPlugin;
import org.opensearch.indexdigest.IndexDigestService;
import org.opensearch.indexdigest.model.ProgressDoc;
import org.opensearch.indexdigest.model.ResealRequestDoc;
import org.opensearch.indexdigest.model.ShardCopyKey;
import org.opensearch.indexdigest.tree.IndexDigestCompareRequest;
import org.opensearch.indexdigest.tree.IndexDigestCompareResult;
import org.opensearch.plugins.ActionPlugin;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.OpenSearchSingleNodeTestCase;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

/** Faults are injected at transport boundaries, with real PITs and the public service entry point. */
public class DigestReadFailureTests extends OpenSearchSingleNodeTestCase {
    private ShardCopyKey key;

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return pluginList(IndexDigestPlugin.class, FaultPlugin.class);
    }

    @Override
    protected Settings nodeSettings() {
        return Settings.builder().put(super.nodeSettings()).put("plugins.index_digest.enabled", false).build();
    }

    @Override
    public void tearDown() throws Exception {
        FaultPlugin.hook = null;
        FaultPlugin.failRefresh = false;
        super.tearDown();
    }

    public void testComparisonSearchCountAndFirstPageTotals() throws Exception {
        initialize();
        var searches = new java.util.concurrent.atomic.AtomicInteger();
        var counted = new java.util.concurrent.atomic.AtomicInteger();
        var pitIds = java.util.concurrent.ConcurrentHashMap.<String>newKeySet();
        FaultPlugin.hook = (request, listener) -> {
            if (request instanceof SearchRequest search && search.source().pointInTimeBuilder() != null) {
                searches.incrementAndGet();
                pitIds.add(search.source().pointInTimeBuilder().getId());
                assertArrayEquals(new String[] { IndexDigestSystemIndex.INDEX_NAME }, search.indices());
                boolean first = search.source().searchAfter() == null;
                assertEquals(first ? Integer.MAX_VALUE : -1, search.source().trackTotalHitsUpTo().intValue());
                if (first) counted.incrementAndGet();
            }
        };
        assertTrue(compare().equal);
        // Each side reads progress, pending requests, and ceil(513 / 512) publication pages.
        assertEquals(2 * (2 + 2), searches.get());
        assertEquals(2 * 3, counted.get());
        assertEquals(1, pitIds.size());
        assertNoPits();
    }

    public void testPitDeletedBetweenPagesReturnsNotComparableAndReleasesResources() throws Exception {
        initialize();
        FaultPlugin.hook = (request, listener) -> {
            if (request instanceof SearchRequest search && search.source().pointInTimeBuilder() != null
                    && search.source().searchAfter() != null) {
                FaultPlugin.hook = null;
                client().execute(DeletePitAction.INSTANCE,
                        new DeletePitRequest(search.source().pointInTimeBuilder().getId())).actionGet();
            }
        };
        IndexDigestCompareResult result = compare();
        assertFalse(result.comparable);
        assertEquals("incomplete_publication_read", result.reason);
        assertNoPits();
        assertTrue(compare().equal);
    }

    public void testRefreshWithZeroSuccessPreventsComparison() throws Exception {
        initialize();
        FaultPlugin.failRefresh = true;
        try {
            IndexDigestCompareResult result = compare();
            assertFalse(result.comparable);
            assertEquals("incomplete_publication_read", result.reason);
            assertNoPits();
        } finally {
            FaultPlugin.failRefresh = false;
        }
    }

    public void testPendingInvalidationWithoutProgressBumpIsVisibleAfterRefresh() throws Exception {
        initialize();
        ResealRequestDoc pending = ResealRequestDoc.pending(key.indexUUID, 0, key.allocationId, 0, 1);
        client().index(new IndexRequest(IndexDigestSystemIndex.INDEX_NAME).id(pending.id).source(pending.toSource())).actionGet();
        IndexDigestCompareResult result = compare();
        assertFalse(result.comparable);
        assertEquals("pending_reseal", result.reason);
        assertNoPits();
    }

    private void initialize() throws Exception {
        var source = createIndex("failure-source", Settings.builder().put("index.number_of_shards", 1)
                .put("index.number_of_replicas", 0).build());
        key = new ShardCopyKey(source.index().getUUID(), 0, source.getShard(0).routingEntry().allocationId().getId());
        String storeUuid;
        try (var mapping = IndexDigestIndexDao.systemIndexMapping()) {
            storeUuid = createIndex(IndexDigestSystemIndex.INDEX_NAME, Settings.builder()
                    .put("index.number_of_shards", 1).put("index.number_of_replicas", 0)
                    .put("index.refresh_interval", "-1").build(), mapping).index().getUUID();
        }
        int windows = DigestReadSession.PAGE_SIZE + 1;
        ProgressDoc progress = ProgressDoc.initialForShardCopy(key, 1, 10, 20, 4)
                .advance(1, (windows * (1L << 20)) - (1L << 10))
                .withStorage(new ProgressDoc.StorageState(storeUuid, "epoch", 0, -2, 0));
        BulkRequest bulk = new BulkRequest();
        for (int i = 0; i < windows; i++) {
            long window = i * (1L << 20);
            bulk.add(new IndexRequest(IndexDigestSystemIndex.INDEX_NAME).id(WindowPublication.id(progress, window))
                    .source(new WindowPublication(window, "epoch", "nodes-" + i, null, Map.of()).toSource(key)));
        }
        bulk.add(new IndexRequest(IndexDigestSystemIndex.INDEX_NAME).id(progress.id).source(progress.toSource()));
        IndexDigestIndexDao.throwIfBulkFailures(client().bulk(bulk).actionGet());
    }

    private IndexDigestCompareResult compare() throws Exception {
        CompletableFuture<IndexDigestCompareResult> result = new CompletableFuture<>();
        getInstanceFromNode(IndexDigestService.class).compareAsync(new IndexDigestCompareRequest(
                "failure-source", 0, key.allocationId, "failure-source", 0, key.allocationId, 20, 10, false),
                () -> false, result::complete, result::completeExceptionally);
        return result.get(30, TimeUnit.SECONDS);
    }

    private void assertNoPits() {
        assertTrue(client().execute(GetAllPitsAction.INSTANCE, new GetAllPitNodesRequest()).actionGet().getPitInfos().isEmpty());
    }

    public static class FaultPlugin extends Plugin implements ActionPlugin {
        private static volatile BiConsumer<ActionRequest, ActionListener<?>> hook;
        private static volatile boolean failRefresh;

        @Override
        public List<ActionFilter> getActionFilters() {
            return List.of(new ActionFilter.Simple() {
                @Override
                public int order() { return 0; }

                @Override
                @SuppressWarnings("unchecked")
                protected boolean apply(String action, ActionRequest request, ActionListener<?> listener) {
                    if (failRefresh && RefreshAction.NAME.equals(action)) {
                        RefreshResponse response = org.mockito.Mockito.mock(RefreshResponse.class);
                        org.mockito.Mockito.when(response.getTotalShards()).thenReturn(1);
                        ((ActionListener<RefreshResponse>) listener).onResponse(response);
                        return false;
                    }
                    var current = hook;
                    if (current != null) current.accept(request, listener);
                    return true;
                }
            });
        }
    }
}
