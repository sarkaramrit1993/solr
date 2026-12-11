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

import java.util.concurrent.TimeUnit;
import org.apache.solr.client.api.model.TopQueriesResponse;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.QueryInsightsApi;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.TimeOut;
import org.junit.BeforeClass;
import org.junit.Test;

public class QueryInsightsFilterTest extends SolrCloudTestCase {
  private static final String A = "filter_a";
  private static final String B = "filter_b";

  @BeforeClass
  public static void setupCluster() throws Exception {
    System.setProperty("solr.queryinsights.enabled", "true");
    configureCluster(2).addConfig("conf", ExternalPaths.DEFAULT_CONFIGSET).configure();
    create(A, 0);
    create(B, 1);
    search(A, "t-a", "a1");
    search(B, "t-b", "b1");
    TimeOut timeOut = new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME);
    timeOut.waitFor(
        "both searches recorded",
        () -> {
          try {
            TopQueriesResponse rsp = top("all", null, null);
            return hasMarker(rsp, "a1") && hasMarker(rsp, "b1");
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        });
  }

  private static void create(String name, int nodeIdx) throws Exception {
    CollectionAdminRequest.createCollection(name, "conf", 1, 1)
        .setCreateNodeSet(cluster.getJettySolrRunner(nodeIdx).getNodeName())
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(name, 1, 1);
    SolrInputDocument doc = new SolrInputDocument();
    doc.addField("id", "1");
    new UpdateRequest().add(doc).commit(cluster.getSolrClient(), name);
  }

  private static void search(String collection, String traceId, String marker) throws Exception {
    QueryRequest req = new QueryRequest(params("q", "*:*", "marker", marker));
    req.addHeader("X-Trace-Id", traceId);
    req.process(
        cluster.getJettySolrRunner(collection.equals(A) ? 0 : 1).getSolrClient(), collection);
  }

  private static TopQueriesResponse top(String nodes, String collection, String traceId)
      throws Exception {
    QueryInsightsApi.GetTopQueries req = new QueryInsightsApi.GetTopQueries();
    req.setNodes(nodes);
    req.setCollection(collection);
    req.setTraceId(traceId);
    return req.process(cluster.getJettySolrRunner(0).getSolrClient());
  }

  private static boolean hasMarker(TopQueriesResponse rsp, String marker) {
    return rsp.topQueries.stream()
        .anyMatch(r -> r.params != null && r.params.contains("marker=" + marker));
  }

  @Test
  public void testCollectionFilterOnLocalAndRemoteNodes() throws Exception {
    TopQueriesResponse onlyA = top("all", A, null);
    assertTrue(hasMarker(onlyA, "a1"));
    assertFalse(hasMarker(onlyA, "b1"));
    TopQueriesResponse onlyB = top("all", B, null);
    assertTrue(hasMarker(onlyB, "b1"));
    assertFalse(hasMarker(onlyB, "a1"));
  }

  @Test
  public void testTraceIdFilter() throws Exception {
    TopQueriesResponse rsp = top(null, null, "t-a");
    assertTrue(hasMarker(rsp, "a1"));
    assertTrue(rsp.topQueries.stream().allMatch(r -> "t-a".equals(r.traceId)));
  }

  @Test
  public void testFiltersCombineWithAnd() throws Exception {
    assertTrue(top("all", A, "t-a").topQueries.size() > 0);
    assertTrue(top("all", A, "t-b").topQueries.isEmpty());
  }

  @Test
  public void testNoFilterKeepsEverything() throws Exception {
    TopQueriesResponse rsp = top("all", null, null);
    assertTrue(hasMarker(rsp, "a1"));
    assertTrue(hasMarker(rsp, "b1"));
  }
}
