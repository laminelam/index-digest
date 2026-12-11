/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.persistence;

/** The requested digest has no complete, readable publication. Never treat it as an empty tree. */
public final class IncompleteDigestException extends RuntimeException {
    public IncompleteDigestException(String reason) {
        super(reason);
    }
}
