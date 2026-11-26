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

import java.lang.reflect.Field;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.solr.client.api.model.TopQueriesResponse;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.QueryInsightsApi;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.cloud.ClusterProperties;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.common.util.SuppressForbidden;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.embedded.JettySolrRunner;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.LogListener;
import org.apache.solr.util.TimeOut;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

public class QueryInsightsRuntimeSettingsTest extends SolrCloudTestCase {
  private static final String COLLECTION = "runtime";
  private static final String PREFIX = "ext.queryInsights.";
  private static int searches;

  @BeforeClass
  public static void setupCluster() throws Exception {
    System.setProperty("solr.queryinsights.enabled", "true");
    System.setProperty("solr.queryinsights.latency.size", "3");
    configureCluster(1).addConfig("conf", ExternalPaths.DEFAULT_CONFIGSET).configure();
    System.setProperty("solr.queryinsights.enabled", "false");
    cluster.startJettySolrRunner();
    CollectionAdminRequest.createCollection(COLLECTION, "conf", 1, 1)
        .setCreateNodeSet(cluster.getJettySolrRunner(0).getNodeName())
        .process(cluster.getSolrClient());
    cluster.waitForActiveCollection(COLLECTION, 1, 1);
  }

  private static JettySolrRunner startNodeWithQueryInsights() throws Exception {
    System.setProperty("solr.queryinsights.enabled", "true");
    try {
      return cluster.startJettySolrRunner();
    } finally {
      System.setProperty("solr.queryinsights.enabled", "false");
    }
  }

  private static void setProp(String name, String value) throws Exception {
    new ClusterProperties(cluster.getZkClient()).setClusterProperty(PREFIX + name, value);
  }

  private static void searchFiveTimes() throws Exception {
    for (int i = 0; i < 5; i++) {
      new QueryRequest(params("q", "*:*", "marker", "s" + searches++))
          .process(cluster.getJettySolrRunner(0).getSolrClient(), COLLECTION);
    }
  }

  private static TopQueriesResponse top() throws Exception {
    return new QueryInsightsApi.GetTopQueries()
        .process(cluster.getJettySolrRunner(0).getSolrClient());
  }

  private static void waitForTopSize(int expected) throws Exception {
    TimeOut timeOut = new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME);
    timeOut.waitFor(
        "latency ranking holds " + expected,
        () -> {
          try {
            searchFiveTimes();
            return top().topQueries.size() == expected;
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        });
  }

  @Test
  public void testClusterPropertyBeatsSystemProperty() throws Exception {
    setProp("latency.size", "2");
    waitForTopSize(2);
    searchFiveTimes();
    assertEquals(2, top().topQueries.size());
  }

  @Test
  public void testInvalidValueKeepsOldStateAndWarnsOncePerChange() throws Exception {
    setProp("latency.size", "2");
    waitForTopSize(2);
    try (LogListener warn = LogListener.warn(QueryInsightsPlugin.class)) {
      setProp("latency.window", "7m");
      assertNotNull(warn.pollMessage(30, TimeUnit.SECONDS));
      assertEquals(2, top().topQueries.size());
      new ClusterProperties(cluster.getZkClient()).setClusterProperty("ext.unrelated", "1");
      setProp("latency.window", null);
      setProp("latency.size", "4");
      waitForTopSize(4);
      assertEquals(1, warn.getCount());
    }
  }

  @Test
  public void testUnknownKeyWarnsOnceWhenItChanges() throws Exception {
    try (LogListener warn = LogListener.warn(QueryInsightsPlugin.class)) {
      setProp("latency.sizee", "2");
      String message = warn.pollMessage(30, TimeUnit.SECONDS);
      assertNotNull(message);
      assertTrue(message, message.contains("ext.queryInsights.latency.sizee"));
      setProp("enabled", "true");
      new ClusterProperties(cluster.getZkClient()).setClusterProperty("ext.unrelated", "1");
      setProp("latency.size", "4");
      waitForTopSize(4);
      assertNull(warn.pollMessage(0, TimeUnit.SECONDS));
      setProp("latency.sizee", "3");
      assertNotNull(warn.pollMessage(30, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testDisabledNodeRegistersNoClusterPropertiesListener() throws Exception {
    assertEquals(1, queryInsightsListenerCount(0));
    assertEquals(0, queryInsightsListenerCount(1));
  }

  private static ZkStateReader zkStateReader(int node) {
    return cluster.getJettySolrRunner(node).getCoreContainer().getZkController().getZkStateReader();
  }

  private static long queryInsightsListenerCount(int node) throws Exception {
    return queryInsightsListenerCount(zkStateReader(node));
  }

  @SuppressForbidden(reason = "No public accessor for registered cluster properties listeners")
  private static long queryInsightsListenerCount(ZkStateReader reader) throws Exception {
    Field field = ZkStateReader.class.getDeclaredField("clusterPropertiesListeners");
    field.setAccessible(true);
    return ((Set<?>) field.get(reader))
        .stream().filter(QueryInsightsPlugin.class::isInstance).count();
  }

  @Test
  public void testCloseUnregistersClusterPropertiesListener() throws Exception {
    JettySolrRunner extra = startNodeWithQueryInsights();
    ZkStateReader reader = extra.getCoreContainer().getZkController().getZkStateReader();
    assertEquals(1, queryInsightsListenerCount(reader));
    cluster.stopJettySolrRunner(extra);
    assertEquals(0, queryInsightsListenerCount(reader));
  }

  @Test
  public void testUnknownKeyPresentAtStartupWarns() throws Exception {
    try (LogListener warn = LogListener.warn(QueryInsightsPlugin.class)) {
      setProp("latency.sizee", "2");
      assertNotNull(warn.pollMessage(30, TimeUnit.SECONDS));
      JettySolrRunner extra = startNodeWithQueryInsights();
      String message = warn.pollMessage(30, TimeUnit.SECONDS);
      assertNotNull(message);
      assertTrue(message, message.contains("ext.queryInsights.latency.sizee"));
      cluster.stopJettySolrRunner(extra);
    }
  }

  @Test
  public void testEnabledIsIgnoredAtRuntime() throws Exception {
    setProp("enabled", "false");
    setProp("latency.size", "6");
    waitForTopSize(6);
    assertEquals(6, top().topQueries.size());
    assertEquals(1, queryInsightsListenerCount(0));
  }

  @Test
  public void testHidingAParamDropsEntriesRetainedWithTheOldRedaction() throws Exception {
    setProp("latency.size", "5");
    TimeOut recorded = new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME);
    recorded.waitFor(
        "entry with the secret is retained",
        () -> {
          try {
            new QueryRequest(params("q", "*:*", "password", "hunter2"))
                .process(cluster.getJettySolrRunner(0).getSolrClient(), COLLECTION);
            return top().topQueries.stream()
                .anyMatch(r -> r.params != null && r.params.contains("hunter2"));
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        });
    setProp("params.hidden", "password");
    TimeOut timeOut = new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME);
    timeOut.waitFor(
        "old entries are gone",
        () -> {
          try {
            return top().topQueries.stream()
                .noneMatch(r -> r.params != null && r.params.contains("hunter2"));
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        });
  }

  @Test
  public void testExcludingACollectionDropsItsRetainedEntries() throws Exception {
    setProp("latency.size", "5");
    TimeOut recorded = new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME);
    recorded.waitFor(
        "entry for the collection is retained",
        () -> {
          try {
            new QueryRequest(params("q", "*:*"))
                .process(cluster.getJettySolrRunner(0).getSolrClient(), COLLECTION);
            return top().topQueries.stream().anyMatch(r -> COLLECTION.equals(r.collection));
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        });
    setProp("collections.excluded", COLLECTION);
    TimeOut timeOut = new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME);
    timeOut.waitFor(
        "old entries are gone",
        () -> {
          try {
            return top().topQueries.stream().noneMatch(r -> COLLECTION.equals(r.collection));
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        });
  }

  @After
  public void clearClusterProperties() throws Exception {
    for (String name :
        List.of(
            "enabled",
            "latency.size",
            "latency.sizee",
            "latency.window",
            "params.hidden",
            "collections.excluded")) {
      setProp(name, null);
    }
  }
}
