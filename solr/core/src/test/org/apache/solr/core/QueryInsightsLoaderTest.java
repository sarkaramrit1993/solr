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

import java.util.AbstractList;
import java.util.List;
import java.util.Map;
import org.apache.solr.SolrTestCase;
import org.apache.solr.handler.RequestHandlerBase;
import org.apache.solr.handler.component.SearchRequestListener;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.security.AuthorizationContext;
import org.apache.solr.util.EmbeddedSolrServerTestRule;
import org.apache.solr.util.LogListener;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

public class QueryInsightsLoaderTest extends SolrTestCase {

  @ClassRule
  public static EmbeddedSolrServerTestRule solrTestRule = new EmbeddedSolrServerTestRule();

  @BeforeClass
  public static void beforeClass() {
    solrTestRule.startSolr();
  }

  private static CoreContainer cc() {
    return solrTestRule.getCoreContainer();
  }

  @Test
  public void testDisabledByDefault() {
    assertNull(QueryInsightsLoader.load(cc(), cc().getResourceLoader()));
    assertFalse(cc().getSearchRequestListenerManager().hasListeners());
  }

  @Test
  public void testEnabledWithoutModule() {
    System.setProperty(QueryInsightsLoader.ENABLED_PROP, "true");
    try (LogListener log = LogListener.error(QueryInsightsLoader.class).substring("SOLR_MODULES")) {
      assertNull(QueryInsightsLoader.load(cc(), cc().getResourceLoader()));
      assertNotNull(log.pollMessage());
    }
    assertFalse(cc().getSearchRequestListenerManager().hasListeners());
  }

  @Test
  public void testPluginInitFailure() {
    try (LogListener log =
        LogListener.error(QueryInsightsLoader.class).substring("failed to start")) {
      assertNull(
          QueryInsightsLoader.load(cc(), cc().getResourceLoader(), FailingPlugin.class.getName()));
      assertNotNull(log.pollMessage());
    }
    assertFalse(cc().getSearchRequestListenerManager().hasListeners());
  }

  @Test
  public void testLinkageErrorLeavesNothingRegistered() {
    assertNull(
        QueryInsightsLoader.load(
            cc(), cc().getResourceLoader(), BrokenListenersPlugin.class.getName()));
    assertFalse(cc().getSearchRequestListenerManager().hasListeners());
    assertNull(cc().getRequestHandler(BrokenListenersPlugin.PATH));
  }

  @Test
  public void testListenerRegistrationFailureLeavesNothingRegistered() {
    assertNull(
        QueryInsightsLoader.load(
            cc(), cc().getResourceLoader(), FailingListenersPlugin.class.getName()));
    assertFalse(cc().getSearchRequestListenerManager().hasListeners());
    assertNull(cc().getRequestHandler(FailingListenersPlugin.PATH));
  }

  @Test
  public void testPluginLoadedAndWired() throws Exception {
    try (QueryInsightsLoader.Plugin plugin =
        QueryInsightsLoader.load(cc(), cc().getResourceLoader(), TestPlugin.class.getName())) {
      assertTrue(plugin instanceof TestPlugin);
      assertSame(cc(), ((TestPlugin) plugin).cc);
      assertTrue(cc().getSearchRequestListenerManager().hasListeners());
      assertSame(
          plugin.containerHandlers().get(TestPlugin.PATH), cc().getRequestHandler(TestPlugin.PATH));
    }
    assertFalse(cc().getSearchRequestListenerManager().hasListeners());
  }

  public static class TestPlugin implements QueryInsightsLoader.Plugin {
    static final String PATH = "/test-query-insights";
    private final SearchRequestListener listener = (info, captured) -> {};
    private final RequestHandlerBase handler = new TestHandler();
    CoreContainer cc;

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
      return Map.of(PATH, handler);
    }

    @Override
    public void close() {
      cc.getSearchRequestListenerManager().remove(listener);
    }
  }

  public static class FailingPlugin extends TestPlugin {
    @Override
    public void init(CoreContainer cc) {
      throw new IllegalStateException("init failure");
    }
  }

  public static class BrokenListenersPlugin extends TestPlugin {
    static final String PATH = "/broken-query-insights";

    @Override
    public List<SearchRequestListener> listeners() {
      throw new NoClassDefFoundError("missing dependency");
    }

    @Override
    public Map<String, RequestHandlerBase> containerHandlers() {
      return Map.of(PATH, new TestHandler());
    }
  }

  public static class FailingListenersPlugin extends TestPlugin {
    static final String PATH = "/failing-listeners-query-insights";

    @Override
    public List<SearchRequestListener> listeners() {
      return new AbstractList<>() {
        @Override
        public SearchRequestListener get(int index) {
          throw new IllegalStateException("listener registration failure");
        }

        @Override
        public int size() {
          return 1;
        }
      };
    }

    @Override
    public Map<String, RequestHandlerBase> containerHandlers() {
      return Map.of(PATH, new TestHandler());
    }
  }

  private static class TestHandler extends RequestHandlerBase {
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
