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

import org.apache.solr.SolrTestCase;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.request.QueryInsightsApi;
import org.apache.solr.metrics.SolrMetricManager;
import org.apache.solr.util.SolrJettyTestRule;
import org.apache.solr.util.SolrMetricTestUtils;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

public class QueryInsightsDisabledTest extends SolrTestCase {

  @ClassRule public static SolrJettyTestRule solrTestRule = new SolrJettyTestRule();

  private static long deliveryThreads;

  private static long deliveryThreadCount() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(t -> t.getName().equals("searchRequestListener"))
        .count();
  }

  @BeforeClass
  public static void beforeClass() {
    deliveryThreads = deliveryThreadCount();
    solrTestRule.startSolr();
  }

  @Test
  public void testOffByDefault() {
    assertFalse(
        solrTestRule
            .getJetty()
            .getCoreContainer()
            .getSearchRequestListenerManager()
            .hasListeners());
    assertEquals(deliveryThreads, deliveryThreadCount());
    RemoteSolrException e =
        expectThrows(
            RemoteSolrException.class,
            () -> new QueryInsightsApi.GetTopQueries().process(solrTestRule.getAdminClient()));
    assertEquals(404, e.code());
  }

  @Test
  public void testRegistersNoMetrics() {
    assertTrue(
        SolrMetricTestUtils.getPrometheusMetricReader(
                solrTestRule.getJetty().getCoreContainer(), SolrMetricManager.NODE_REGISTRY)
            .collect()
            .stream()
            .noneMatch(
                snapshot -> {
                  String name = snapshot.getMetadata().getPrometheusName();
                  return name.startsWith("solr_queryinsights")
                      || name.startsWith("solr_search_listener");
                }));
  }
}
