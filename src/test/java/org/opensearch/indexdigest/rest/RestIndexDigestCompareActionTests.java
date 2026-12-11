/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest.rest;

import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.indexdigest.tree.IndexComparisonResult;
import org.opensearch.indexdigest.tree.IndexDigestCompareResult;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.test.rest.FakeRestRequest;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.opensearch.common.xcontent.XContentFactory.jsonBuilder;

public class RestIndexDigestCompareActionTests extends OpenSearchTestCase {
    public void testIndicesOnlyUsesWholeIndexMode() {
        FakeRestRequest request = request(Map.of("left_index", "left", "right_index", "right"));
        assertFalse(RestIndexDigestCompareAction.usesExplicitCopies(request));
        assertNotNull(new RestIndexDigestCompareAction(() -> null).prepareRequest(request, null));
    }

    public void testExplicitSelectorsAreAllOrNone() {
        List<String> selectors = List.of("left_shard_id", "left_allocation_id", "right_shard_id", "right_allocation_id");
        for (int mask = 1; mask < 16; mask++) {
            Map<String, String> params = new HashMap<>();
            params.put("left_index", "left");
            params.put("right_index", "right");
            for (int i = 0; i < selectors.size(); i++) {
                if ((mask & (1 << i)) != 0) {
                    params.put(selectors.get(i), selectors.get(i).endsWith("shard_id") ? "0" : "allocation");
                }
            }
            RestIndexDigestCompareAction action = new RestIndexDigestCompareAction(() -> null);
            if (mask == 15) {
                assertTrue(RestIndexDigestCompareAction.usesExplicitCopies(request(params)));
                assertNotNull(action.prepareRequest(request(params), null));
            } else {
                IllegalArgumentException error = expectThrows(IllegalArgumentException.class,
                        () -> action.prepareRequest(request(params), null));
                assertTrue(error.getMessage(), error.getMessage().contains("all four"));
            }
        }
    }

    public void testRejectsInvalidMismatchLimitsAndBlankIndex() {
        RestIndexDigestCompareAction action = new RestIndexDigestCompareAction(() -> null);
        for (String limit : List.of("0", "-1", "1001")) {
            expectThrows(IllegalArgumentException.class, () -> action.prepareRequest(
                    request(Map.of("left_index", "left", "right_index", "right", "max_mismatches", limit)), null));
        }
        expectThrows(IllegalArgumentException.class, () -> action.prepareRequest(
                request(Map.of("left_index", " ", "right_index", "right")), null));
    }

    @SuppressWarnings("unchecked")
    public void testIndexResponsePreservesCoverageAndHonorsIncludeDigest() throws Exception {
        IndexDigestCompareResult.Side left = new IndexDigestCompareResult.Side("left", "uuid-l", 0, "a", true, 3072, 123, 10, 12, 3);
        IndexDigestCompareResult.Side right = new IndexDigestCompareResult.Side("right", "uuid-r", 0, "b", true, 7168, 456, 10, 12, 3);
        IndexDigestCompareResult.Bucket bucket = new IndexDigestCompareResult.Bucket(true, 10, 1024, 1024, 2048,
                true, "digest", 1, 0, 0, 8192);
        IndexDigestCompareResult comparison = new IndexDigestCompareResult(true, false, false, null, 10, 12, 10, 3072,
                0, 0, left, right, List.of(new IndexDigestCompareResult.Mismatch(10, 1024, 1024, 2048, true,
                        "missing_right", bucket, IndexDigestCompareResult.Bucket.missing(10, 1024, 1024, 2048, true))));
        IndexComparisonResult result = new IndexComparisonResult("left", "uuid-l", "right", "uuid-r", 10,
                List.of(new IndexComparisonResult.ShardResult(0, "a", "b", comparison, null),
                        new IndexComparisonResult.ShardResult(1, "c", null, null, "primary_unavailable")));
        for (boolean includeDigest : List.of(true, false)) {
            try (XContentBuilder builder = jsonBuilder()) {
                RestIndexDigestCompareAction.writeIndexResponse(builder, result, includeDigest);
                Map<String, Object> response = XContentHelper.convertToMap(BytesReference.bytes(builder), false, MediaTypeRegistry.JSON).v2();
                assertEquals("common_sealed_windows_per_shard", response.get("comparison_scope"));
                assertEquals(false, response.get("equal"));
                assertEquals(false, response.get("comparable"));
                assertEquals(1, response.get("mismatch_count"));
                List<Map<String, Object>> shards = (List<Map<String, Object>>) response.get("shards");
                Map<String, Object> serialized = (Map<String, Object>) shards.get(0).get("comparison");
                assertEquals(3072, serialized.get("common_last_sealed_leaf_bucket"));
                List<Map<String, Object>> mismatches = (List<Map<String, Object>>) serialized.get("mismatches");
                Map<String, Object> serializedBucket = (Map<String, Object>) mismatches.get(0).get("left");
                assertEquals(includeDigest, serializedBucket.containsKey("digest"));
                assertEquals("primary_unavailable", shards.get(1).get("reason"));
                assertFalse(shards.get(1).containsKey("comparison"));
            }
        }
    }

    private FakeRestRequest request(Map<String, String> params) {
        return new FakeRestRequest.Builder(xContentRegistry()).withParams(new HashMap<>(params)).build();
    }
}
