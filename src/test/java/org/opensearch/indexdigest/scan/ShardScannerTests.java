/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.scan;

import org.opensearch.action.get.GetRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.common.action.ActionFuture;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.engine.VersionConflictEngineException;
import org.opensearch.indexdigest.IndexDigestSettings;
import org.opensearch.indexdigest.bucket.BucketMath;
import org.opensearch.indexdigest.client.PluginClient;
import org.opensearch.indexdigest.model.ProgressDoc;
import org.opensearch.indexdigest.model.ResealRequestDoc;
import org.opensearch.indexdigest.model.ShardCopyKey;
import org.opensearch.indexdigest.persistence.IndexDigestIndexDao;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.client.Client;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ShardScannerTests extends OpenSearchTestCase {
    public void testFailuresConsumeAttemptBudgetAndAreDeferred() {
        assertFailureBudget(null);
    }

    public void testNewerInvalidationDoesNotRemoveAttemptCap() {
        assertFailureBudget(new VersionConflictEngineException(
                new ShardId(".index_digest", "store", 0), "repair", "newer invalidation"));
    }

    public void testRetryPersistenceFailureDoesNotRemoveAttemptCap() {
        assertFailureBudget(new IllegalStateException("store unavailable"));
    }

    @SuppressWarnings("unchecked")
    private void assertFailureBudget(RuntimeException schedulingFailure) {
        Client client = mock(Client.class);
        when(client.get(any(GetRequest.class))).thenThrow(new IllegalStateException("repair failed"));
        ActionFuture<IndexResponse> response = mock(ActionFuture.class);
        when(client.index(any(IndexRequest.class))).thenReturn(response);
        if (schedulingFailure != null) {
            when(response.actionGet()).thenThrow(schedulingFailure);
        }
        ThreadPool clock = mock(ThreadPool.class);
        when(clock.absoluteTimeInMillis()).thenReturn(1000L);
        IndexDigestIndexDao dao = new IndexDigestIndexDao(new PluginClient(client), clock);
        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, Set.copyOf(IndexDigestSettings.ALL_SETTINGS));
        ShardScanner scanner = new ShardScanner(null, dao, clusterSettings,
                Settings.EMPTY, BucketMath.INSTANCE, "version_ts", clock);
        ShardCopyKey key = new ShardCopyKey("index", 0, "allocation");
        ProgressDoc progress = ProgressDoc.initialForShardCopy(key, 1, 10, 20)
                .advance(key, 1, (6L << 20) - (1L << 10));
        List<ResealRequestDoc> requests = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            requests.add(ResealRequestDoc.pending(key.indexUUID, key.shardId, key.allocationId, (long) i << 20, 1)
                    .withVersion(i, 1));
        }
        assertEquals(4, scanner.executePendingReseals(null, key, progress, requests, 1000L));
        verify(client, times(4)).get(any(GetRequest.class));
        var updates = org.mockito.ArgumentCaptor.forClass(IndexRequest.class);
        verify(client, times(4)).index(updates.capture());
        for (int i = 0; i < 4; i++) {
            IndexRequest update = updates.getAllValues().get(i);
            assertEquals(requests.get(i).id, update.id());
            assertEquals(requests.get(i).seqNo, update.ifSeqNo());
            ResealRequestDoc deferred = ResealRequestDoc.fromSource(update.id(), update.sourceAsMap());
            assertEquals(ResealRequestDoc.STATUS_PENDING, deferred.status);
            assertEquals(-1L, deferred.resealedAtEpochMillis);
            assertEquals(61_000L, deferred.nextAttemptAtEpochMillis);
        }
        verify(client, never()).admin();
    }
}
