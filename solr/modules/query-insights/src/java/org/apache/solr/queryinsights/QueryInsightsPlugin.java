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

import java.lang.invoke.MethodHandles;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.QueryInsightsLoader;
import org.apache.solr.handler.RequestHandlerBase;
import org.apache.solr.handler.component.SearchRequestListener;
import org.apache.solr.util.ThreadCpuTimer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Entry point of the query-insights module, loaded by {@link QueryInsightsLoader}.
 *
 * @lucene.experimental
 */
public class QueryInsightsPlugin implements QueryInsightsLoader.Plugin {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private CoreContainer cc;
  private List<SearchRequestListener> listeners = List.of();
  private Map<String, RequestHandlerBase> containerHandlers = Map.of();

  @Override
  public void init(CoreContainer cc) {
    this.cc = cc;
    QueryInsightsSettings settings = QueryInsightsSettings.fromSystemProperties();
    Map<String, TopQueriesRecorder> recorders = new LinkedHashMap<>();
    settings
        .metrics()
        .forEach(
            (type, metric) -> {
              if (metric.enabled()) {
                recorders.put(type, new TopQueriesRecorder(metric.size(), metric.windowMs()));
              }
            });
    if (recorders.containsKey(QueryInsightsSettings.CPU)
        && !EnvUtils.getPropertyAsBool(ThreadCpuTimer.ENABLE_CPU_TIME, false)) {
      log.info(
          "Query Insights CPU ranking stays empty unless {}=true", ThreadCpuTimer.ENABLE_CPU_TIME);
    }
    String nodeName = cc.isZooKeeperAware() ? cc.getZkController().getNodeName() : null;
    listeners =
        List.of(
            new QueryInsightsListener(
                settings,
                new RecordBuilder(settings, nodeName)::build,
                recorders,
                TopQueriesRecorder::nowMs));
    containerHandlers = Map.of(QueryInsightsHandler.PATH, new QueryInsightsHandler(recorders));
  }

  @Override
  public List<SearchRequestListener> listeners() {
    return listeners;
  }

  @Override
  public Map<String, RequestHandlerBase> containerHandlers() {
    return containerHandlers;
  }

  @Override
  public void close() {
    if (cc != null) {
      listeners.forEach(cc.getSearchRequestListenerManager()::remove);
    }
  }
}
