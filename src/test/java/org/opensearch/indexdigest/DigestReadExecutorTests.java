/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest;

import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

public class DigestReadExecutorTests extends OpenSearchTestCase {
    public void testConcurrentDigestRequestSettingDefaultsValidationAndRegistration() {
        var setting = IndexDigestSettings.MAX_CONCURRENT_DIGEST_REQUESTS;
        assertEquals("plugins.index_digest.max_concurrent_digest_requests", setting.getKey());
        assertEquals(4, setting.get(Settings.EMPTY).intValue());
        assertEquals(8, setting.get(Settings.builder().put(setting.getKey(), 8).build()).intValue());
        assertTrue(setting.isDynamic());
        assertTrue(setting.hasNodeScope());
        assertTrue(new IndexDigestPlugin().getSettings().contains(setting));
        for (int invalid : new int[] { 0, -1 }) {
            expectThrows(IllegalArgumentException.class,
                    () -> setting.get(Settings.builder().put(setting.getKey(), invalid).build()));
        }
    }

    public void testDynamicLimitUpdatesPreserveInFlightRequests() {
        var setting = IndexDigestSettings.MAX_CONCURRENT_DIGEST_REQUESTS;
        Settings nodeSettings = Settings.builder().put(setting.getKey(), 2).build();
        ClusterSettings clusterSettings = new ClusterSettings(nodeSettings, Set.copyOf(IndexDigestSettings.ALL_SETTINGS));
        ArrayDeque<Runnable> queue = new ArrayDeque<>();
        DigestReadExecutor executor = new DigestReadExecutor(queue::add, setting.get(nodeSettings));
        clusterSettings.addSettingsUpdateConsumer(setting, executor::setMaxConcurrentDigestRequests);
        List<Integer> results = new ArrayList<>();

        executor.execute(() -> 1, results::add, e -> fail(e.toString()));
        executor.execute(() -> 2, results::add, e -> fail(e.toString()));
        assertRejected(executor);
        clusterSettings.applySettings(Settings.builder().put(setting.getKey(), 3).build());
        executor.execute(() -> 3, results::add, e -> fail(e.toString()));
        assertEquals(3, queue.size());

        clusterSettings.applySettings(Settings.builder().put(setting.getKey(), 1).build());
        assertRejected(executor);
        queue.remove().run();
        assertRejected(executor);
        queue.remove().run();
        assertRejected(executor);
        queue.remove().run();
        executor.execute(() -> 4, results::add, e -> fail(e.toString()));
        clusterSettings.applySettings(Settings.builder().put(setting.getKey(), 1).build());
        assertRejected(executor);

        // Clearing the dynamic setting restores the node's configured limit, not a new semaphore.
        clusterSettings.applySettings(Settings.EMPTY);
        executor.execute(() -> 5, results::add, e -> fail(e.toString()));
        assertRejected(executor);
        queue.remove().run();
        queue.remove().run();
        assertEquals(List.of(1, 2, 3, 4, 5), results);
        assertTrue(queue.isEmpty());
    }

    public void testInvalidLimitsDoNotChangeAdmissionCapacity() {
        ArrayDeque<Runnable> queue = new ArrayDeque<>();
        DigestReadExecutor executor = new DigestReadExecutor(queue::add, 1);
        for (int invalid : new int[] { 0, -1 }) {
            expectThrows(IllegalArgumentException.class, () -> new DigestReadExecutor(queue::add, invalid));
            expectThrows(IllegalArgumentException.class, () -> executor.setMaxConcurrentDigestRequests(invalid));
        }
        executor.execute(() -> 1, result -> assertEquals(1, result.intValue()), e -> fail(e.toString()));
        assertRejected(executor);
        queue.remove().run();
        executor.execute(() -> 2, result -> assertEquals(2, result.intValue()), e -> fail(e.toString()));
        queue.remove().run();
    }

    public void testCapRejectsBeforeDispatchAndReleasesOnSuccessAndCancellation() {
        ArrayDeque<Runnable> queue = new ArrayDeque<>();
        DigestReadExecutor executor = new DigestReadExecutor(queue::add, 2);
        List<Integer> results = new ArrayList<>();
        List<Exception> failures = new ArrayList<>();
        executor.execute(() -> 1, results::add, failures::add);
        executor.<Integer>execute(() -> { throw new TaskCancelledException("cancelled"); }, results::add, failures::add);
        executor.execute(() -> { fail("must not dispatch"); return 3; }, results::add, failures::add);
        assertEquals(2, queue.size());
        assertTrue(failures.get(0) instanceof OpenSearchRejectedExecutionException);
        assertEquals(RestStatus.TOO_MANY_REQUESTS, org.opensearch.ExceptionsHelper.status(failures.get(0)));
        queue.remove().run();
        queue.remove().run();
        assertTrue(failures.get(1) instanceof TaskCancelledException);
        executor.execute(() -> 4, results::add, failures::add);
        queue.remove().run();
        assertEquals(List.of(1, 4), results);
    }

    public void testExecutorRejectionDoesNotLeakPermit() {
        AtomicBoolean reject = new AtomicBoolean(true);
        DigestReadExecutor executor = new DigestReadExecutor(command -> {
            if (reject.get()) throw new RejectedExecutionException("stopped");
            command.run();
        }, 1);
        List<Exception> failures = new ArrayList<>();
        executor.execute(() -> 1, result -> fail("rejected"), failures::add);
        assertEquals(1, failures.size());
        reject.set(false);
        executor.execute(() -> 2, result -> assertEquals(2, result.intValue()), e -> fail(e.toString()));
    }

    public void testCallbackFailureNeverSendsSecondResponseOrReleasesTwice() {
        DigestReadExecutor executor = new DigestReadExecutor(Runnable::run, 1);
        IllegalStateException failure = new IllegalStateException("disconnected");
        assertSame(failure, expectThrows(IllegalStateException.class,
                () -> executor.execute(() -> 1, result -> { throw failure; }, e -> fail("second response"))));
        executor.execute(() -> 2, result -> assertEquals(2, result.intValue()), e -> fail(e.toString()));
    }

    private void assertRejected(DigestReadExecutor executor) {
        List<Exception> failures = new ArrayList<>();
        executor.execute(() -> { fail("must not dispatch"); return 0; }, result -> fail("must reject"), failures::add);
        assertEquals(1, failures.size());
        assertTrue(failures.get(0) instanceof OpenSearchRejectedExecutionException);
    }
}
