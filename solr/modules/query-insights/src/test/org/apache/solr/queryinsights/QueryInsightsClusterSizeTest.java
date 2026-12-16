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
import java.util.stream.Collectors;
import org.apache.solr.client.api.model.TopQueriesResponse;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.QueryInsightsApi;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.TimeOut;
import org.junit.BeforeClass;
import org.junit.Test;

/** The {@code nodes=all} view keeps at most {@code size} records per window across nodes. */
public class QueryInsightsClusterSizeTest extends SolrCloudTestCase {
  private static final String[] COLLECTIONS = {"a", "b"};

  @BeforeClass
  public static void setupCluster() throws Exception {
    System.setProperty("solr.queryinsights.enabled", "true");
    System.setProperty("solr.queryinsights.latency.size", "2");
    configureCluster(2).addConfig("conf", ExternalPaths.DEFAULT_CONFIGSET).configure();
    for (int i = 0; i < COLLECTIONS.length; i++) {
      CollectionAdminRequest.createCollection(COLLECTIONS[i], "conf", 1, 1)
          .setCreateNodeSet(cluster.getJettySolrRunner(i).getNodeName())
          .process(cluster.getSolrClient());
      cluster.waitForActiveCollection(COLLECTIONS[i], 1, 1);
    }
  }

  private static TopQueriesResponse top(String nodes) throws Exception {
    QueryInsightsApi.GetTopQueries req = new QueryInsightsApi.GetTopQueries();
    req.setNodes(nodes);
    return req.process(cluster.getJettySolrRunner(0).getSolrClient());
  }

  private static boolean holdsAtLeast(int nodeIdx, int count) {
    try {
      return top(cluster.getJettySolrRunner(nodeIdx).getNodeName()).topQueries.size() >= count;
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testClusterViewKeepsSizePerWindow() throws Exception {
    QueryInsightsSettings.MetricSettings latency =
        QueryInsightsSettings.fromSystemProperties().metrics().get(QueryInsightsSettings.LATENCY);
    for (int i = 0; i <= latency.size(); i++) {
      for (int node = 0; node < COLLECTIONS.length; node++) {
        new QueryRequest(params("q", "*:*"))
            .process(cluster.getJettySolrRunner(node).getSolrClient(), COLLECTIONS[node]);
      }
    }
    new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME)
        .waitFor(
            "both nodes hold a full ranking",
            () -> holdsAtLeast(0, latency.size()) && holdsAtLeast(1, latency.size()));

    TopQueriesResponse rsp = top("all");
    Map<Long, Long> perWindow =
        rsp.topQueries.stream()
            .collect(
                Collectors.groupingBy(
                    r -> TopQueriesRecorder.windowStart(r.timestamp, latency.windowMs()),
                    Collectors.counting()));
    assertTrue(rsp.topQueries.toString(), rsp.topQueries.size() >= latency.size());
    assertTrue(
        perWindow.toString(), perWindow.values().stream().allMatch(n -> n <= latency.size()));
  }
}
