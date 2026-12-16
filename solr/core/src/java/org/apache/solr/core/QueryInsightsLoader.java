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

import static org.apache.solr.metrics.SolrMetricProducer.HANDLER_ATTR;

import io.opentelemetry.api.common.Attributes;
import java.io.Closeable;
import java.lang.invoke.MethodHandles;
import java.util.List;
import java.util.Map;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.common.util.IOUtils;
import org.apache.solr.handler.RequestHandlerBase;
import org.apache.solr.handler.component.SearchRequestListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Loads the optional query-insights module by class name, so core has no compile-time dependency on
 * it. Off unless {@code solr.queryinsights.enabled=true}.
 *
 * @lucene.experimental
 */
public final class QueryInsightsLoader {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  static final String ENABLED_PROP = "solr.queryinsights.enabled";
  static final String CLASS_NAME = "org.apache.solr.queryinsights.QueryInsightsPlugin";

  private QueryInsightsLoader() {}

  /**
   * Implemented by the query-insights module. {@link #close} removes the plugin's listeners.
   *
   * @lucene.experimental
   */
  public interface Plugin extends Closeable {
    void init(CoreContainer cc);

    List<SearchRequestListener> listeners();

    Map<String, RequestHandlerBase> containerHandlers();
  }

  static Plugin load(CoreContainer cc, SolrResourceLoader loader) {
    if (!EnvUtils.getPropertyAsBool(ENABLED_PROP, false)) {
      return null;
    }
    return load(cc, loader, CLASS_NAME);
  }

  static Plugin load(CoreContainer cc, SolrResourceLoader loader, String className) {
    Plugin plugin;
    try {
      plugin = loader.newInstance(className, Plugin.class);
    } catch (Exception | LinkageError e) {
      log.error(
          "Unable to load Query Insights class {}. Make sure you enabled the 'query-insights' module in SOLR_MODULES",
          className,
          e);
      return null;
    }
    Map<String, RequestHandlerBase> handlers = Map.of();
    try {
      plugin.init(cc);
      handlers = plugin.containerHandlers();
      List<SearchRequestListener> listeners = plugin.listeners();
      for (Map.Entry<String, RequestHandlerBase> entry : handlers.entrySet()) {
        entry
            .getValue()
            .initializeMetrics(
                cc.solrMetricsContext,
                Attributes.builder().put(HANDLER_ATTR, entry.getKey()).build());
      }
      listeners.forEach(cc.getSearchRequestListenerManager()::add);
      handlers.forEach(cc.getRequestHandlers()::put);
      log.info("Query Insights enabled");
      return plugin;
    } catch (Exception | LinkageError e) {
      log.error("Query Insights failed to start; it is disabled on this node", e);
      handlers.values().forEach(h -> IOUtils.closeQuietly(h.getSolrMetricsContext()));
      IOUtils.closeQuietly(plugin);
      return null;
    }
  }
}
