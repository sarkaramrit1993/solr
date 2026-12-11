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
package org.apache.solr.core;

import io.opentelemetry.api.common.Attributes;
import java.util.List;
import java.util.Map;
import org.apache.solr.SolrTestCase;
import org.apache.solr.handler.RequestHandlerBase;
import org.apache.solr.handler.component.SearchRequestListener;
import org.apache.solr.metrics.SolrMetricsContext;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.security.AuthorizationContext;
import org.apache.solr.util.EmbeddedSolrServerTestRule;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

public class QueryInsightsLoaderFailedStartTest extends SolrTestCase {

  @ClassRule
  public static EmbeddedSolrServerTestRule solrTestRule = new EmbeddedSolrServerTestRule();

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
  public void testHandlerMetricsFailureLeavesNoListenerOrThread() {
    CoreContainer cc = solrTestRule.getCoreContainer();
    assertNull(
        QueryInsightsLoader.load(cc, cc.getResourceLoader(), FailingHandlerPlugin.class.getName()));
    assertFalse(cc.getSearchRequestListenerManager().hasListeners());
    assertEquals(deliveryThreads, deliveryThreadCount());
    assertNull(cc.getRequestHandler(FailingHandlerPlugin.PATH));
  }

  public static class FailingHandlerPlugin implements QueryInsightsLoader.Plugin {
    static final String PATH = "/failing-handler-query-insights";
    private final SearchRequestListener listener = (info, captured) -> {};
    private CoreContainer cc;

    @Override
    public void init(CoreContainer cc) {
      this.cc = cc;
    }

    @Override
    public List<SearchRequestListener> listeners() {
      return List.of(listener);
    }

    @Override
    public Map<String, RequestHandlerBase> containerHandlers() {
      return Map.of(PATH, new FailingMetricsHandler());
    }

    @Override
    public void close() {
      cc.getSearchRequestListenerManager().remove(listener);
    }
  }

  private static class FailingMetricsHandler extends RequestHandlerBase {
    @Override
    public void initializeMetrics(SolrMetricsContext parentContext, Attributes attributes) {
      throw new IllegalStateException("metrics failure");
    }

    @Override
    public void handleRequestBody(SolrQueryRequest req, SolrQueryResponse rsp) {}

    @Override
    public String getDescription() {
      return "test";
    }

    @Override
    public Name getPermissionName(AuthorizationContext request) {
      return Name.ALL;
    }
  }
}
