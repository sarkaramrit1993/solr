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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.apache.solr.client.api.model.TopQueriesResponse;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.request.QueryInsightsApi;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.cloud.ClusterProperties;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.embedded.JettySolrRunner;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.TimeOut;
import org.junit.Test;

/** A setting from a cluster property wins over the system property, also for the snapshot. */
public class QueryInsightsSnapshotClusterTest extends SolrCloudTestCase {
  private static final String COLLECTION = "snapshot";

  private static TopQueriesResponse top(JettySolrRunner jetty) throws Exception {
    return new QueryInsightsApi.GetTopQueries().process(jetty.getSolrClient());
  }

  @Test
  public void testRankingSurvivesRestartWithClusterPropertyWindow() throws Exception {
    System.setProperty("solr.queryinsights.enabled", "false");
    System.setProperty("solr.queryinsights.snapshot.enabled", "true");
    configureCluster(1).addConfig("conf", ExternalPaths.DEFAULT_CONFIGSET).configure();
    try {
      new ClusterProperties(cluster.getZkClient())
          .setClusterProperty("ext.queryInsights.latency.window", "10m");
      System.setProperty("solr.queryinsights.enabled", "true");
      JettySolrRunner jetty = cluster.startJettySolrRunner();
      CollectionAdminRequest.createCollection(COLLECTION, "conf", 1, 1)
          .setCreateNodeSet(jetty.getNodeName())
          .process(cluster.getSolrClient());
      cluster.waitForActiveCollection(COLLECTION, 1, 1);
      new QueryRequest(params("q", "*:*", "snapshotmarker", "1"))
          .process(jetty.getSolrClient(), COLLECTION);
      new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME)
          .waitFor(
              "search recorded",
              () -> {
                try {
                  return top(jetty).topQueries.stream()
                      .anyMatch(r -> r.params.contains("snapshotmarker"));
                } catch (Exception e) {
                  throw new RuntimeException(e);
                }
              });

      Path snapshot = jetty.getCoreContainer().getSolrHome().resolve(TopQueriesSnapshot.FILE_NAME);
      cluster.stopJettySolrRunner(jetty);
      assertTrue(Files.exists(snapshot));

      cluster.startJettySolrRunner(jetty);
      assertTrue(top(jetty).topQueries.stream().anyMatch(r -> r.params.contains("snapshotmarker")));
    } finally {
      shutdownCluster();
    }
  }
}
