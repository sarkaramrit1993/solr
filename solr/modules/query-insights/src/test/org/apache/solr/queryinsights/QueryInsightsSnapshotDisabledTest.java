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
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.SolrJettyTestRule;
import org.junit.Rule;
import org.junit.Test;

public class QueryInsightsSnapshotDisabledTest extends SolrTestCase {
  private static final String COLLECTION = "insights";

  @Rule public SolrJettyTestRule solrTestRule = new SolrJettyTestRule();

  @Test
  public void testDisabledWritesNoFile() throws Exception {
    System.setProperty("solr.queryinsights.enabled", "true");
    Path configSet = ExternalPaths.DEFAULT_CONFIGSET;
    EnvUtils.setProperty(
        CoreContainer.ALLOW_PATHS_SYSPROP, ExternalPaths.SERVER_HOME.toAbsolutePath().toString());
    solrTestRule.startSolr();
    solrTestRule.newCollection(COLLECTION).withConfigSet(configSet).create();
    new QueryRequest(new SolrQuery("*:*")).process(solrTestRule.getSolrClient(COLLECTION));
    Path snapshot =
        solrTestRule
            .getJetty()
            .getCoreContainer()
            .getSolrHome()
            .resolve(TopQueriesSnapshot.FILE_NAME);
    solrTestRule.getJetty().stop();
    assertFalse(Files.exists(snapshot));
  }
}
