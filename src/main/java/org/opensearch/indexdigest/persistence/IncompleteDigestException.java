/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.persistence;

import org.apache.logging.log4j.LogManager;
import org.opensearch.ExceptionsHelper;
import org.opensearch.OpenSearchException;
import org.opensearch.OpenSearchTimeoutException;
import org.opensearch.action.search.SearchPhaseExecutionException;
import org.opensearch.core.common.breaker.CircuitBreakingException;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.tasks.TaskCancelledException;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.search.SearchContextMissingException;
import org.opensearch.transport.TransportException;

/** The requested digest has no complete, readable publication. Never treat it as an empty tree. */
public final class IncompleteDigestException extends RuntimeException {
    public IncompleteDigestException(String reason) {
        super(reason);
    }

    IncompleteDigestException(String reason, Throwable cause) {
        super(reason, cause);
    }

    /** Only expected storage failures become a non-comparable verdict. */
    static RuntimeException readFailure(OpenSearchException failure) {
        Throwable cause = ExceptionsHelper.unwrapCause(failure);
        if (failure.status() == RestStatus.UNAUTHORIZED || failure.status() == RestStatus.FORBIDDEN
                || cause instanceof TaskCancelledException) {
            return cause instanceof RuntimeException runtime ? runtime : failure;
        }
        String reason;
        if (cause instanceof IndexNotFoundException) {
            reason = "digest_store_changed";
        } else if (cause instanceof SearchPhaseExecutionException || cause instanceof SearchContextMissingException
                || cause instanceof OpenSearchTimeoutException || cause instanceof OpenSearchRejectedExecutionException
                || cause instanceof CircuitBreakingException || cause instanceof TransportException) {
            reason = "incomplete_publication_read";
        } else {
            return failure;
        }
        LogManager.getLogger(IncompleteDigestException.class).warn("index-digest read failed: {}", reason, failure);
        return new IncompleteDigestException(reason, failure);
    }
}
