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

import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.handler.component.SearchRequestInfo;
import org.apache.solr.handler.component.SearchRequestListener;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.util.EmbeddedSolrServerTestRule;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/** Settings changes swap the recorders the plugin hands to its listener and handler. */
public class QueryInsightsPluginSwapTest extends SolrTestCase {
  @ClassRule
  public static EmbeddedSolrServerTestRule solrTestRule = new EmbeddedSolrServerTestRule();

  private QueryInsightsPlugin plugin;

  @BeforeClass
  public static void beforeClass() {
    solrTestRule.startSolr();
  }

  @Before
  public void initPlugin() {
    plugin = new QueryInsightsPlugin();
    plugin.init(solrTestRule.getCoreContainer());
  }

  @After
  public void closePlugin() {
    plugin.close();
  }

  @Test
  public void testDisablingAndEnablingARecorder() {
    TopQueriesRecorder latency = plugin.recorders().get(QueryInsightsSettings.LATENCY);
    assertNotNull(plugin.recorders().get(QueryInsightsSettings.CPU));

    plugin.onChange(Map.of("ext.queryInsights.cpu.enabled", "false"));
    assertNull(plugin.recorders().get(QueryInsightsSettings.CPU));
    assertSame(latency, plugin.recorders().get(QueryInsightsSettings.LATENCY));

    plugin.onChange(Map.of());
    assertNotNull(plugin.recorders().get(QueryInsightsSettings.CPU));
    assertSame(latency, plugin.recorders().get(QueryInsightsSettings.LATENCY));
  }

  @Test
  public void testWindowChangeReplacesOnlyThatRecorder() {
    TopQueriesRecorder latency = plugin.recorders().get(QueryInsightsSettings.LATENCY);
    TopQueriesRecorder cpu = plugin.recorders().get(QueryInsightsSettings.CPU);

    plugin.onChange(Map.of("ext.queryInsights.latency.window", "30m"));
    TopQueriesRecorder swapped = plugin.recorders().get(QueryInsightsSettings.LATENCY);
    assertNotSame(latency, swapped);
    assertEquals(TimeUnit.MINUTES.toMillis(30), swapped.windowMs());
    assertSame(cpu, plugin.recorders().get(QueryInsightsSettings.CPU));
  }

  @Test
  public void testDeliveryAfterSwapReachesTheCurrentRecorders() {
    SearchRequestListener listener = plugin.listeners().get(0);
    plugin.onChange(Map.of("ext.queryInsights.latency.size", "4"));
    TopQueriesRecorder latency = plugin.recorders().get(QueryInsightsSettings.LATENCY);
    long now = TopQueriesRecorder.nowMs();
    SearchRequestInfo info =
        new SearchRequestInfo(
            "/select",
            "c1",
            "c1_shard1_replica_n1",
            null,
            null,
            0,
            9,
            null,
            1L,
            0,
            null,
            null,
            false);

    Object captured =
        listener.capture(
            info,
            new SolrQueryRequestBase(null, new ModifiableSolrParams().set("q", "swapped")) {},
            null,
            null);
    listener.onRequestEnd(info, captured);

    assertEquals(1, latency.topQueries(now).size());
    assertEquals("q=swapped", latency.topQueries(now).get(0).params);
  }
}
