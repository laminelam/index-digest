/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.model;

import org.opensearch.test.OpenSearchTestCase;

import java.util.Map;

public class ResealRequestDocTests extends OpenSearchTestCase {
    public void testNewRequestIsEligibleAtItsCreationTime() {
        ResealRequestDoc request = ResealRequestDoc.pending("index", 0, "allocation", 0, 100);
        assertEquals(100L, request.nextAttemptAtEpochMillis);
        assertEquals(100L, ResealRequestDoc.fromSource(request.id, request.toSource()).nextAttemptAtEpochMillis);
    }

    public void testRetryRemainsPendingAndPreservesRequestIdentity() {
        ResealRequestDoc original = ResealRequestDoc.pending("index", 1, "allocation", 1024, 100).withVersion(7, 3);
        ResealRequestDoc retry = original.retryAt(60_100);
        assertEquals(original.id, retry.id);
        assertEquals(7L, retry.seqNo);
        assertEquals(3L, retry.primaryTerm);

        ResealRequestDoc parsed = ResealRequestDoc.fromSource(retry.id, retry.toSource()).withVersion(8, 3);
        assertEquals(ResealRequestDoc.STATUS_PENDING, parsed.status);
        assertEquals(100L, parsed.requestedAtEpochMillis);
        assertEquals(-1L, parsed.resealedAtEpochMillis);
        assertEquals(60_100L, parsed.nextAttemptAtEpochMillis);
        assertEquals(1024L, parsed.windowBucketId);
        assertEquals(60_100L, parsed.done(70_000).nextAttemptAtEpochMillis);
    }

    public void testLegacyRequestWithoutRetryTimeRetainsOriginalAge() {
        ResealRequestDoc request = ResealRequestDoc.pending("index", 0, "allocation", 0, 100);
        Map<String, Object> source = request.toSource();
        source.remove("next_attempt_at_epoch_millis");
        ResealRequestDoc legacy = ResealRequestDoc.fromSource(request.id, source);
        assertEquals(100L, legacy.nextAttemptAtEpochMillis);
        assertEquals(ResealRequestDoc.STATUS_PENDING, legacy.status);
    }
}
