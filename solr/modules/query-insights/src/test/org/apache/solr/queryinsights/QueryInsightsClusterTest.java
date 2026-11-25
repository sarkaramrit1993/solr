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

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.solr.client.api.model.TopQueriesResponse;
import org.apache.solr.client.api.model.TopQueryRecord;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.QueryInsightsApi;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.common.util.Utils;
import org.apache.solr.embedded.JettySolrRunner;
import org.apache.solr.security.Sha256AuthenticationProvider;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.TimeOut;
import org.junit.BeforeClass;
import org.junit.Test;

public class QueryInsightsClusterTest extends SolrCloudTestCase {
  private static final String COLLECTION = "insights";
  private static final String ADMIN = "admin";
  private static final String READER = "reader";
  private static final String MONITOR = "monitor";
  private static final String PASSWORD = "pwd";

  @BeforeClass
  public static void setupCluster() throws Exception {
    System.setProperty("solr.queryinsights.enabled", "true");
    System.setProperty("solr.queryinsights.latency.size", "100");
    configureCluster(1)
        .addConfig("conf", ExternalPaths.DEFAULT_CONFIGSET)
        .withSecurityJson(securityJson())
        .configure();
    cluster.startJettySolrRunner();
    System.setProperty("solr.queryinsights.enabled", "false");
    cluster.startJettySolrRunner();
    CollectionAdminRequest.createCollection(COLLECTION, "conf", 1, 3)
        .setBasicAuthCredentials(ADMIN, PASSWORD)
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(COLLECTION, 1, 3);
    UpdateRequest update = new UpdateRequest();
    SolrInputDocument doc = new SolrInputDocument();
    doc.addField("id", "1");
    update.add(doc);
    update.setBasicAuthCredentials(ADMIN, PASSWORD);
    update.commit(cluster.getSolrClient(), COLLECTION);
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
                Map.of(ADMIN, hash, READER, hash, MONITOR, hash)),
            "authorization",
            Map.of(
                "class",
                "solr.RuleBasedAuthorizationPlugin",
                "permissions",
                List.of(
                    Map.of("name", "config-read", "role", List.of("admin", "monitor")),
                    Map.of("name", "read", "role", List.of("admin", "reader"))),
                "user-role",
                Map.of(ADMIN, "admin", READER, "reader", MONITOR, "monitor")));
    return Utils.toJSONString(security);
  }

  private static JettySolrRunner jetty(int idx) {
    return cluster.getJettySolrRunner(idx);
  }

  private static void search(int idx, String marker) throws Exception {
    QueryRequest req = new QueryRequest(params("q", "*:*", "marker", marker));
    req.setBasicAuthCredentials(ADMIN, PASSWORD);
    req.process(jetty(idx).getSolrClient(), COLLECTION);
  }

  private static TopQueriesResponse topQueries(int idx, String nodes, String user)
      throws Exception {
    QueryInsightsApi.GetTopQueries req = new QueryInsightsApi.GetTopQueries();
    req.setNodes(nodes);
    req.setBasicAuthCredentials(user, PASSWORD);
    return req.process(jetty(idx).getSolrClient());
  }

  private static boolean hasMarker(TopQueriesResponse rsp, String marker) {
    return rsp.topQueries.stream()
        .anyMatch(r -> r.params != null && r.params.contains("marker=" + marker));
  }

  private static TopQueriesResponse awaitMarkers(String nodes, String user, String... markers)
      throws Exception {
    new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME)
        .waitFor(
            "searches recorded: " + Arrays.toString(markers),
            () -> {
              try {
                TopQueriesResponse rsp = topQueries(0, nodes, user);
                return Arrays.stream(markers).allMatch(m -> hasMarker(rsp, m));
              } catch (Exception e) {
                throw new RuntimeException(e);
              }
            });
    return topQueries(0, nodes, user);
  }

  @Test
  public void testMergesEnabledNodesAndReportsFailedNode() throws Exception {
    search(0, "m0");
    search(1, "m1");
    TopQueriesResponse rsp = awaitMarkers("all", ADMIN, "m0", "m1");
    assertEquals(List.of(jetty(2).getNodeName()), rsp.failedNodes);
    for (int i = 1; i < rsp.topQueries.size(); i++) {
      TopQueryRecord prev = rsp.topQueries.get(i - 1);
      assertTrue(prev.latencyMs >= rsp.topQueries.get(i).latencyMs);
    }
  }

  @Test
  public void testNamedNodeOnly() throws Exception {
    search(0, "n0");
    search(1, "n1");
    TopQueriesResponse rsp = awaitMarkers(jetty(1).getNodeName(), ADMIN, "n1");
    assertFalse(hasMarker(rsp, "n0"));
    assertTrue(rsp.failedNodes.isEmpty());
  }

  @Test
  public void testUnknownNode() {
    RemoteSolrException e =
        expectThrows(
            RemoteSolrException.class,
            () -> topQueries(0, "no-such-host.invalid:9999_solr", ADMIN));
    assertEquals(400, e.code());
    assertTrue(
        e.getMessage(), e.getMessage().contains("Requested nodes are not part of the cluster"));
  }

  @Test
  public void testBadNodeFormat() {
    RemoteSolrException e =
        expectThrows(RemoteSolrException.class, () -> topQueries(0, "bogus", ADMIN));
    assertEquals(400, e.code());
    assertTrue(e.getMessage(), e.getMessage().contains("Parameter nodes has wrong format"));
  }

  @Test
  public void testEmptyNodeListIsBadFormat() {
    for (String nodes : List.of(",", ",,")) {
      RemoteSolrException e =
          expectThrows(RemoteSolrException.class, () -> topQueries(0, nodes, ADMIN));
      assertEquals(nodes, 400, e.code());
      assertTrue(e.getMessage(), e.getMessage().contains("Parameter nodes has wrong format"));
    }
  }

  @Test
  public void testConfigReadUserGetsClusterView() throws Exception {
    search(0, "c0");
    search(1, "c1");
    TopQueriesResponse rsp = awaitMarkers("all", MONITOR, "c0", "c1");
    assertEquals(List.of(jetty(2).getNodeName()), rsp.failedNodes);
  }

  @Test
  public void testUserWithoutConfigReadIsForbiddenOnNamedNode() {
    RemoteSolrException e =
        expectThrows(
            RemoteSolrException.class, () -> topQueries(0, jetty(1).getNodeName(), READER));
    assertEquals(403, e.code());
  }

  @Test
  public void testUserWithoutConfigReadIsForbidden() {
    RemoteSolrException e =
        expectThrows(RemoteSolrException.class, () -> topQueries(0, "all", READER));
    assertEquals(403, e.code());
  }
}
