/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest;

import org.opensearch.common.util.concurrent.AbstractRunnable;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;

import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Bounds queued and running digest comparison and tree inspection requests on this node. */
final class DigestReadExecutor {
    private final Executor executor;
    private final AdjustableSemaphore permits;

    DigestReadExecutor(Executor executor, int limit) {
        this.executor = executor;
        this.permits = new AdjustableSemaphore(limit);
    }

    /** Changes admission capacity without cancelling already admitted requests. */
    void setMaxConcurrentDigestRequests(int limit) {
        permits.setMaxPermits(limit);
    }

    <T> void execute(Supplier<T> operation, Consumer<T> onSuccess, Consumer<Exception> onFailure) {
        if (permits.tryAcquire() == false) {
            onFailure.accept(new OpenSearchRejectedExecutionException("Too many concurrent digest requests; retry later"));
            return;
        }
        AtomicBoolean finished = new AtomicBoolean();
        AbstractRunnable task = new AbstractRunnable() {
            private T result;
            private Exception failure;
            private boolean computed;

            @Override
            protected void doRun() {
                result = operation.get();
                computed = true;
            }

            @Override
            public void onFailure(Exception e) {
                failure = e;
            }

            @Override
            public void onAfter() {
                if (finished.compareAndSet(false, true)) {
                    permits.release();
                    // Callbacks are outside computation's catch; never send a second response.
                    if (failure != null) onFailure.accept(failure);
                    else if (computed) onSuccess.accept(result);
                }
            }
        };
        try {
            executor.execute(task);
        } catch (RuntimeException e) {
            if (finished.get()) throw e;
            task.onRejection(e);
            task.onAfter();
        }
    }

    /** Follows the adjustable semaphore pattern used by OpenSearch's MappingUpdatedAction. */
    private static final class AdjustableSemaphore extends Semaphore {
        private int maxPermits;

        private AdjustableSemaphore(int limit) {
            super(0);
            setMaxPermits(limit);
        }

        private synchronized void setMaxPermits(int limit) {
            if (limit < 1) throw new IllegalArgumentException("Maximum concurrent digest requests must be at least 1");
            int difference = Math.subtractExact(limit, maxPermits);
            if (difference > 0) {
                release(difference);
            } else if (difference < 0) {
                // Negative available permits block new admissions until admitted requests finish.
                reducePermits(Math.negateExact(difference));
            }
            maxPermits = limit;
        }
    }
}
