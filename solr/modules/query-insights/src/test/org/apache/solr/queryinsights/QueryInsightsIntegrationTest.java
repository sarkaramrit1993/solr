/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.solr.queryinsights;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.solr.client.api.model.TopQueriesResponse;
import org.apache.solr.client.api.model.TopQueryRecord;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.QueryInsightsApi;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.common.util.Utils;
import org.apache.solr.security.Sha256AuthenticationProvider;
import org.apache.solr.util.ThreadCpuTimer;
import org.apache.solr.util.TimeOut;
import org.junit.BeforeClass;
import org.junit.Test;

public class QueryInsightsIntegrationTest extends SolrCloudTestCase {
  private static final String COLLECTION = "insights";
  private static final String EXCLUDED = "excluded";
  private static final String ADMIN = "admin";
  private static final String READER = "reader";
  private static final String MONITOR = "monitor";
  private static final String METRICS = "metrics";
  private static final String PASSWORD = "pwd";

  @BeforeClass
  public static void setupCluster() throws Exception {
    System.setProperty("solr.queryinsights.enabled", "true");
    System.setProperty("solr.queryinsights.params.hidden", "secret");
    System.setProperty("solr.queryinsights.collections.excluded", EXCLUDED);
    System.setProperty("solr.queryinsights.latency.size", "100");
    System.setProperty("solr.queryinsights.cpu.size", "100");
    System.setProperty(ThreadCpuTimer.ENABLE_CPU_TIME, "true");
    configureCluster(1)
        .addConfig("conf", getFile("solr/configsets/query-insights/conf"))
        .withSecurityJson(securityJson())
        .configure();
    createCollection(COLLECTION);
    createCollection(EXCLUDED);
  }

  private static String securityJson() {
    String hash = Sha256AuthenticationProvider.getSaltedHashedValue(PASSWORD);
    Map<String, Object> security =
        Map.of(
            "authentication",
            Map.of(
                "blockUnknown",
                true,
                "class",
                "solr.BasicAuthPlugin",
                "credentials",
                Map.of(ADMIN, hash, READER, hash, MONITOR, hash, METRICS, hash)),
            "authorization",
            Map.of(
                "class",
                "solr.RuleBasedAuthorizationPlugin",
                "permissions",
                List.of(
                    Map.of("name", "config-read", "role", List.of("admin", "monitor")),
                    Map.of("name", "metrics-read", "role", "metrics"),
                    Map.of("name", "read", "role", List.of("admin", "reader"))),
                "user-role",
                Map.of(ADMIN, "admin", READER, "reader", MONITOR, "monitor", METRICS, "metrics")));
    return Utils.toJSONString(security);
  }

  private static void createCollection(String name) throws Exception {
    CollectionAdminRequest.createCollection(name, "conf", 1, 1)
        .setBasicAuthCredentials(ADMIN, PASSWORD)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(name, 1, 1);
    UpdateRequest update = new UpdateRequest();
    for (int i = 0; i < 3; i++) {
      SolrInputDocument doc = new SolrInputDocument();
      doc.addField("id", Integer.toString(i));
      doc.addField("cat_s", "c" + (i % 2));
      doc.addField("vector", List.of(1f, i, 0f, 0f));
      update.add(doc);
    }
    update.setBasicAuthCredentials(ADMIN, PASSWORD);
    update.commit(cluster.getSolrClient(), name);
  }

  private static SolrClient nodeClient() {
    return cluster.getJettySolrRunner(0).getSolrClient();
  }

  private static QueryResponse query(String collection, String user, SolrParams params)
      throws Exception {
    QueryRequest req = new QueryRequest(params);
    req.setBasicAuthCredentials(user, PASSWORD);
    return req.process(nodeClient(), collection);
  }

  private static TopQueriesResponse topQueries(String type, String user) throws Exception {
    QueryInsightsApi.GetTopQueries req = new QueryInsightsApi.GetTopQueries();
    req.setType(type);
    req.setBasicAuthCredentials(user, PASSWORD);
    return req.process(nodeClient());
  }

  private static TopQueriesResponse awaitMarker(String type, String marker) throws Exception {
    AtomicReference<TopQueriesResponse> found = new AtomicReference<>();
    new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME)
        .waitFor(
            "marker " + marker + " recorded",
            () -> {
              try {
                TopQueriesResponse rsp = topQueries(type, ADMIN);
                found.set(rsp);
                return findByMarker(rsp, marker) != null;
              } catch (Exception e) {
                throw new RuntimeException(e);
              }
            });
    return found.get();
  }

  private static TopQueryRecord findByMarker(TopQueriesResponse rsp, String marker) {
    return rsp.topQueries.stream()
        .filter(r -> r.params != null && r.params.contains("marker=" + marker))
        .findFirst()
        .orElse(null);
  }

  @Test
  public void testLatencyTopQueries() throws Exception {
    QueryResponse rsp =
        query(
            COLLECTION,
            ADMIN,
            params(
                "q",
                "*:*",
                "facet",
                "true",
                "facet.field",
                "cat_s",
                "secret",
                "s",
                "marker",
                "latency"));
    TopQueriesResponse top = awaitMarker("latency", "latency");
    assertEquals("latency", top.type);
    TopQueryRecord record = findByMarker(top, "latency");
    assertNotNull(record);
    assertEquals(COLLECTION, record.collection);
    assertEquals("/select", record.handler);
    assertEquals(cluster.getJettySolrRunner(0).getNodeName(), record.node);
    assertEquals(ADMIN, record.user);
    assertEquals(Long.valueOf(rsp.getResults().getNumFound()), record.hits);
    assertTrue(record.params, record.params.contains("secret=--REDACTED--"));
    assertTrue(record.features.contains("facet"));
    assertTrue(record.latencyMs >= 0);
  }

  @Test
  public void testCpuTopQueries() throws Exception {
    query(COLLECTION, ADMIN, params("q", "*:*", "marker", "cpu"));
    TopQueriesResponse top = awaitMarker("cpu", "cpu");
    assertEquals("cpu", top.type);
    TopQueryRecord record = findByMarker(top, "cpu");
    assertNotNull(record);
    assertNotNull(record.cpuTimeMs);
  }

  @Test
  public void testFeatures() throws Exception {
    Map<String, SolrParams> searches =
        Map.of(
            "knn", params("q", "{!knn f=vector topK=2}[1.0,0.0,0.0,0.0]", "marker", "knn"),
            "rerank",
                params("q", "*:*", "rq", "{!rerank reRankQuery=cat_s:c0}", "marker", "rerank"),
            "grouping",
                params("q", "*:*", "group", "true", "group.field", "cat_s", "marker", "grouping"),
            "jsonFacet",
                params(
                    "q",
                    "*:*",
                    "json.facet",
                    "{c:{type:terms,field:cat_s}}",
                    "marker",
                    "jsonFacet"));
    for (Map.Entry<String, SolrParams> search : searches.entrySet()) {
      String feature = search.getKey();
      query(COLLECTION, ADMIN, search.getValue());
      TopQueryRecord record = findByMarker(awaitMarker("latency", feature), feature);
      assertNotNull(feature, record);
      assertTrue(feature, record.features.contains(feature));
    }
  }

  @Test
  public void testTraceIdRecorded() throws Exception {
    QueryRequest req = new QueryRequest(params("q", "*:*", "marker", "trace"));
    req.addHeader("X-Trace-Id", "qi-trace-1");
    req.setBasicAuthCredentials(ADMIN, PASSWORD);
    req.process(nodeClient(), COLLECTION);
    TopQueryRecord record = findByMarker(awaitMarker("latency", "trace"), "trace");
    assertNotNull(record);
    assertEquals("qi-trace-1", record.traceId);
  }

  @Test
  public void testFailedSearchRecorded() throws Exception {
    RemoteSolrException e =
        expectThrows(
            RemoteSolrException.class,
            () -> query(COLLECTION, ADMIN, params("q", "cat_s:[", "marker", "failed")));
    assertEquals(400, e.code());
    TopQueryRecord record = findByMarker(awaitMarker("latency", "failed"), "failed");
    assertNotNull(record);
    assertNotNull(record.error);
    assertFalse(record.error, record.error.contains("cat_s:["));
  }

  @Test
  public void testExcludedCollectionNotRecorded() throws Exception {
    String marker = "excl" + random().nextInt(Integer.MAX_VALUE);
    query(EXCLUDED, ADMIN, params("q", "*:*", "marker", marker));
    query(COLLECTION, ADMIN, params("q", "*:*", "marker", marker));
    List<TopQueryRecord> matches =
        awaitMarker("latency", marker).topQueries.stream()
            .filter(r -> r.params != null && r.params.contains("marker=" + marker))
            .toList();
    assertEquals(1, matches.size());
    assertEquals(COLLECTION, matches.get(0).collection);
  }

  @Test
  public void testUnknownType() {
    RemoteSolrException e =
        expectThrows(RemoteSolrException.class, () -> topQueries("memory", ADMIN));
    assertEquals(400, e.code());
    assertTrue(e.getMessage(), e.getMessage().contains("Unknown or disabled type 'memory'"));
  }

  @Test
  public void testConfigReadCanList() throws Exception {
    assertEquals("latency", topQueries("latency", MONITOR).type);
  }

  @Test
  public void testMetricsReadAloneIsForbidden() {
    RemoteSolrException e =
        expectThrows(RemoteSolrException.class, () -> topQueries("latency", METRICS));
    assertEquals(403, e.code());
  }

  @Test
  public void testReadOnlyUserIsForbidden() throws Exception {
    assertEquals(0, query(COLLECTION, READER, params("q", "*:*")).getStatus());
    RemoteSolrException e =
        expectThrows(RemoteSolrException.class, () -> topQueries("latency", READER));
    assertEquals(403, e.code());
  }
}
