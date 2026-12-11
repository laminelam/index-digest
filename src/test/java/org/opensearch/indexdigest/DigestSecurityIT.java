/*
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.indexdigest;

import org.opensearch.client.Request;
import org.opensearch.common.settings.Settings;
import org.opensearch.test.rest.OpenSearchRestTestCase;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;

/** Runs only in securityIntegTest, against the real Security plugin, never its noop subject. */
public class DigestSecurityIT extends OpenSearchRestTestCase {
    @Override
    protected Settings restClientSettings() {
        // The downloaded Security artifact supplies this public demo account in its test configuration.
        String credentials = Base64.getEncoder().encodeToString("admin:admin".getBytes(StandardCharsets.UTF_8));
        return Settings.builder().put(super.restClientSettings()).put("request.headers.Authorization", "Basic " + credentials).build();
    }

    @Override
    protected boolean preserveIndicesUponCompletion() {
        return true;
    }

    public void testProtectedStoreComparisonInspectionAndPitCleanup() throws Exception {
        assertBusy(() -> assertEquals(200, client().performRequest(new Request("GET", "/_cluster/health")).getStatusLine().getStatusCode()));
        Request settings = new Request("PUT", "/_cluster/settings");
        settings.setJsonEntity("{\"persistent\":{\"plugins.index_digest.indices\":[\"secure-left\",\"secure-right\"],"
                + "\"plugins.index_digest.auto_reseal\":false}}");
        client().performRequest(settings);
        for (String index : List.of("secure-left", "secure-right")) {
            Request create = new Request("PUT", "/" + index);
            create.setJsonEntity("{\"settings\":{\"number_of_shards\":1,\"number_of_replicas\":0},"
                    + "\"mappings\":{\"properties\":{\"version_ts\":{\"type\":\"long\"}}}}");
            client().performRequest(create);
            Request bulk = new Request("POST", "/" + index + "/_bulk");
            bulk.setJsonEntity("{\"index\":{\"_id\":\"one\"}}\n{\"version_ts\":1024}\n"
                    + "{\"index\":{\"_id\":\"frontier\"}}\n{\"version_ts\":4194304}\n");
            assertEquals(Boolean.FALSE, entityAsMap(client().performRequest(bulk)).get("errors"));
            client().performRequest(new Request("POST", "/" + index + "/_refresh"));
        }
        Map<String, Object> tick = entityAsMap(client().performRequest(new Request("POST", "/_plugins/_index_digest/_run_once")));
        assertEquals(tick.toString(), 2, ((Number) tick.get("attempted_shard_copies")).intValue());
        // Security can disable realtime GET; publish the fixture before advisory progress reads.
        client().performRequest(new Request("POST", "/.index_digest/_refresh"));

        // Security masks system-index documents for this non-admin-certificate HTTP identity.
        Map<String, Object> direct = entityAsMap(client().performRequest(new Request("GET", "/.index_digest/_search")));
        Map<?, ?> directHits = (Map<?, ?>) direct.get("hits");
        assertEquals(0L, ((Number) ((Map<?, ?>) directHits.get("total")).get("value")).longValue());

        Request compare = new Request("GET", "/_plugins/_index_digest/_compare");
        compare.addParameter("left_index", "secure-left");
        compare.addParameter("right_index", "secure-right");
        Map<String, Object> verdict = entityAsMap(client().performRequest(compare));
        assertEquals(verdict.toString(), Boolean.TRUE, verdict.get("comparable"));
        assertEquals(verdict.toString(), Boolean.TRUE, verdict.get("equal"));

        Request tree = new Request("GET", "/_plugins/_index_digest/secure-left/_tree");
        tree.addParameter("shard_id", "0");
        tree.addParameter("allocation_id", allocation("secure-left"));
        tree.addParameter("root_level", "20");
        tree.addParameter("root_bucket", "0");
        tree.addParameter("depth", "1");
        assertNotNull(entityAsMap(client().performRequest(tree)).get("root"));
        assertEquals(List.of(), entityAsMap(client().performRequest(new Request("GET", "/_search/point_in_time/_all"))).get("pits"));
    }

    @SuppressWarnings("unchecked")
    private String allocation(String index) throws Exception {
        Map<String, Object> state = entityAsMap(client().performRequest(new Request("GET", "/_cluster/state/routing_table/" + index)));
        Map<String, Object> routing = (Map<String, Object>) state.get("routing_table");
        Map<String, Object> indices = (Map<String, Object>) routing.get("indices");
        Map<String, Object> metadata = (Map<String, Object>) indices.get(index);
        Map<String, Object> shards = (Map<String, Object>) metadata.get("shards");
        Map<String, Object> copy = (Map<String, Object>) ((List<?>) shards.get("0")).get(0);
        return (String) ((Map<String, Object>) copy.get("allocation_id")).get("id");
    }
}
