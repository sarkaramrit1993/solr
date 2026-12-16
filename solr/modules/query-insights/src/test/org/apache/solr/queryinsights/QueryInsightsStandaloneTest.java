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

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.TopQueriesResponse;
import org.apache.solr.client.api.model.TopQueryRecord;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.QueryInsightsApi;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.metrics.SolrMetricManager;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.SolrJettyTestRule;
import org.apache.solr.util.SolrMetricTestUtils;
import org.apache.solr.util.TimeOut;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

public class QueryInsightsStandaloneTest extends SolrTestCase {
  private static final String COLLECTION = "insights";

  @ClassRule public static SolrJettyTestRule solrTestRule = new SolrJettyTestRule();

  @BeforeClass
  public static void beforeClass() throws Exception {
    System.setProperty("solr.queryinsights.enabled", "true");
    System.setProperty("solr.queryinsights.params.hidden", "secret");
    Path configSet = ExternalPaths.DEFAULT_CONFIGSET;
    EnvUtils.setProperty(
        CoreContainer.ALLOW_PATHS_SYSPROP, ExternalPaths.SERVER_HOME.toAbsolutePath().toString());
    solrTestRule.startSolr();
    solrTestRule.newCollection(COLLECTION).withConfigSet(configSet).create();
    new QueryRequest(new SolrQuery("*:*")).process(solrTestRule.getSolrClient(COLLECTION));
  }

  private static TopQueriesResponse topQueries(String type) throws Exception {
    QueryInsightsApi.GetTopQueries req = new QueryInsightsApi.GetTopQueries();
    req.setType(type);
    return req.process(solrTestRule.getAdminClient());
  }

  @Test
  public void testJsonQueryBodyIsRecordedAsTheJsonParam() throws Exception {
    String recorded = postJson("jsonDsl", "{\"query\":\"jsonbodytext\"}");
    assertTrue(recorded, recorded.contains("jsonbodytext"));
    assertFalse(recorded, recorded.contains("q="));
  }

  @Test
  public void testHiddenNameInJsonQueryBodyIsRedacted() throws Exception {
    String recorded =
        postJson("jsonHidden", "{\"query\":\"*:*\",\"params\":{\"secret\":\"hunter2\"}}");
    assertFalse(recorded, recorded.contains("hunter2"));
    assertTrue(recorded, recorded.contains("--REDACTED--"));
  }

  private static String postJson(String marker, String body) throws Exception {
    GenericSolrRequest request =
        new GenericSolrRequest(
                SolrRequest.METHOD.POST,
                "/select",
                new ModifiableSolrParams().set("marker", marker))
            .withContent(body.getBytes(StandardCharsets.UTF_8), "application/json");
    request.setRequiresCollection(true);
    request.process(solrTestRule.getSolrClient(COLLECTION));
    TimeOut timeOut = new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME);
    timeOut.waitFor(
        "JSON request is recorded",
        () -> {
          try {
            return findByMarker(marker) != null;
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        });
    return findByMarker(marker).params;
  }

  private static TopQueryRecord findByMarker(String marker) throws Exception {
    return topQueries("latency").topQueries.stream()
        .filter(r -> r.params != null && r.params.contains("marker=" + marker))
        .findFirst()
        .orElse(null);
  }

  @Test
  public void testDefaultTypeIsLatency() throws Exception {
    TopQueriesResponse top = topQueries(null);
    assertEquals("latency", top.type);
    assertFalse(top.topQueries.isEmpty());
  }

  @Test
  public void testCpuEmptyWithoutCpuTiming() throws Exception {
    assertTrue(topQueries("cpu").topQueries.isEmpty());
  }

  @Test
  public void testNodesRequiresSolrCloud() {
    QueryInsightsApi.GetTopQueries req = new QueryInsightsApi.GetTopQueries();
    req.setNodes("all");
    RemoteSolrException e =
        expectThrows(RemoteSolrException.class, () -> req.process(solrTestRule.getAdminClient()));
    assertEquals(400, e.code());
    assertTrue(e.getMessage(), e.getMessage().contains("nodes requires SolrCloud"));
  }

  @Test
  public void testNodeNullStandalone() throws Exception {
    assertNull(topQueries("latency").topQueries.get(0).node);
  }

  @Test
  public void testRegistersNodeMetrics() {
    Set<String> names =
        SolrMetricTestUtils.getPrometheusMetricReader(
                solrTestRule.getJetty().getCoreContainer(), SolrMetricManager.NODE_REGISTRY)
            .collect()
            .stream()
            .map(snapshot -> snapshot.getMetadata().getPrometheusName())
            .collect(Collectors.toSet());
    assertTrue(names.toString(), names.contains("solr_queryinsights_recorded"));
    assertTrue(names.toString(), names.contains("solr_queryinsights_window_max"));
    assertTrue(names.toString(), names.contains("solr_search_listener_lost"));
  }
}
