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
import java.util.concurrent.TimeoutException;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.TopQueriesResponse;
import org.apache.solr.client.solrj.request.QueryInsightsApi;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.common.util.TimeSource;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.SolrJettyTestRule;
import org.apache.solr.util.TimeOut;
import org.junit.Rule;
import org.junit.Test;

public class QueryInsightsSnapshotRestartTest extends SolrTestCase {
  private static final String COLLECTION = "insights";

  @Rule public SolrJettyTestRule solrTestRule = new SolrJettyTestRule();

  private TopQueriesResponse topQueries() throws Exception {
    return new QueryInsightsApi.GetTopQueries().process(solrTestRule.getJetty().getSolrClient());
  }

  private void awaitMarker() throws InterruptedException, TimeoutException {
    new TimeOut(30, TimeUnit.SECONDS, TimeSource.NANO_TIME)
        .waitFor(
            "search recorded",
            () -> {
              try {
                return topQueries().topQueries.stream()
                    .anyMatch(r -> r.params.contains("snapshotmarker"));
              } catch (Exception e) {
                throw new RuntimeException(e);
              }
            });
  }

  private Path startAndSearch(boolean snapshotEnabled) throws Exception {
    System.setProperty("solr.queryinsights.enabled", "true");
    System.setProperty("solr.queryinsights.snapshot.enabled", Boolean.toString(snapshotEnabled));
    Path configSet = ExternalPaths.DEFAULT_CONFIGSET;
    EnvUtils.setProperty(
        CoreContainer.ALLOW_PATHS_SYSPROP, ExternalPaths.SERVER_HOME.toAbsolutePath().toString());
    solrTestRule.startSolr();
    solrTestRule.newCollection(COLLECTION).withConfigSet(configSet).create();
    new QueryRequest(new SolrQuery("*:*").set("snapshotmarker", "1"))
        .process(solrTestRule.getSolrClient(COLLECTION));
    return solrTestRule
        .getJetty()
        .getCoreContainer()
        .getSolrHome()
        .resolve(TopQueriesSnapshot.FILE_NAME);
  }

  @Test
  public void testRankingSurvivesRestart() throws Exception {
    Path snapshot = startAndSearch(true);
    awaitMarker();
    assertFalse(Files.exists(snapshot));

    solrTestRule.getJetty().stop();
    assertTrue(Files.exists(snapshot));

    solrTestRule.getJetty().start();
    assertTrue(topQueries().topQueries.stream().anyMatch(r -> r.params.contains("snapshotmarker")));
  }

  @Test
  public void testNewlyHiddenParamIsNotRestored() throws Exception {
    Path snapshot = startAndSearch(true);
    awaitMarker();

    solrTestRule.getJetty().stop();
    assertTrue(Files.exists(snapshot));

    System.setProperty("solr.queryinsights.params.hidden", "snapshotmarker");
    solrTestRule.getJetty().start();
    assertTrue(
        topQueries().topQueries.stream().noneMatch(r -> r.params.contains("snapshotmarker")));
  }
}
